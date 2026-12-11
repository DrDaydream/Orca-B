// Copyright(C) Facebook, Inc. and its affiliates.
use crate::error::{DagError, DagResult};
use crate::messages::{worker_batch_key, Header};
use crate::payload_receiver::ReceiptCache;
use crate::primary::{PrimaryMessage, PrimaryWorkerMessage, Round};
use bytes::Bytes;
use config::{Committee, WorkerId};
use crypto::{Digest, PublicKey};
use futures::future::try_join_all;
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use log::{debug, error};
use network::{CancelHandler, ReliableSender, SimpleSender};
use rand::seq::SliceRandom;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use store::Store;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::time::{sleep, Duration, Instant};

/// The resolution of the timer that checks whether we received replies to our sync requests, and triggers
/// new sync requests if we didn't.
const TIMER_RESOLUTION: u64 = 1_000;
/// Upper bound (in ms) before retrying a pending worker batch sync request via another peer.
const BATCH_SYNC_RETRY_DELAY: u64 = 4_000;
/// Maximum number of overdue batches retried per 1s timer tick to avoid flooding the local worker.
const MAX_BATCH_RETRIES_PER_TICK: usize = 64;
/// Consecutive batch timeouts before routing new batch syncs for an author to a healthy peer.
const AUTHOR_TIMEOUT_THRESHOLD: usize = 2;

struct BatchSyncRequest {
    round: Round,
    author: PublicKey,
    last_sent_ms: u128,
    recovery: bool,
}

/// The commands that can be sent to the `Waiter`.
#[derive(Debug)]
pub enum WaiterMessage {
    SyncBatches(HashMap<Digest, WorkerId>, Header),
    SyncRecoveryBatches(HashMap<Digest, WorkerId>, Header),
    // Local completion records for strong/weak edges, proposal markers for virtual edges.
    // Retained for repair regression tests; the no-wait Core never queues it.
    #[cfg_attr(not(test), allow(dead_code))]
    SyncParents(Vec<Digest>, Vec<Digest>, Header),
    // (block digest, header ID) completed by local consensus commit.
    Committed(Vec<(Digest, Digest)>),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{committee, header, keys};
    use crate::messages::proposal_header_key;

    #[tokio::test]
    async fn repair_retry_switches_to_votes_only_after_complete_proposal_arrives() {
        use crate::common::proposal;
        use crate::messages::grade_one_key;
        use crate::proposal_store::store_verified_proposal;
        use crypto::Hash as _;
        use futures::SinkExt;
        use tokio::net::TcpListener;
        use tokio_util::codec::{Framed, LengthDelimitedCodec};

        let p = proposal();
        let digest = p.block().digest();
        let mut c = committee();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        // A one-peer repair fixture makes the retry destination deterministic.
        for authority in c.authorities.values_mut() {
            authority.primary.primary_to_primary = address;
        }
        let path = format!(".db_test_grbc_retry_kind_{}", std::process::id());
        let mut store = Store::new(&path).unwrap();
        // Grade metadata is not proof that all payload bytes are present.
        store.write(grade_one_key(&digest), vec![1]).await;
        let (tx_sync, rx_sync) = channel(10);
        let (tx_core, mut rx_core) = channel(10);
        HeaderWaiter::spawn(
            keys()[0].0,
            c,
            store.clone(),
            Arc::new(AtomicU64::new(0)),
            50,
            0,
            1,
            rx_sync,
            tx_core,
        );
        let mut child = header();
        child.parents = [digest.clone()].iter().cloned().collect();
        tx_sync
            .send(WaiterMessage::SyncParents(
                vec![digest.clone()],
                Vec::new(),
                child.clone(),
            ))
            .await
            .unwrap();
        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
        let bytes = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        stream.send(Bytes::from_static(b"Ack")).await.unwrap();
        assert!(
            matches!(bincode::deserialize::<PrimaryMessage>(&bytes).unwrap(),
            PrimaryMessage::CertificatesRequest(digests, _) if digests == vec![digest.clone()])
        );

        store_verified_proposal(&mut store, p.header).await.unwrap();
        let bytes = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        stream.send(Bytes::from_static(b"Ack")).await.unwrap();
        assert!(
            matches!(bincode::deserialize::<PrimaryMessage>(&bytes).unwrap(),
            PrimaryMessage::VotesRequest(digests, _) if digests == vec![digest.clone()])
        );
        assert!(
            rx_core.try_recv().is_err(),
            "Complete payload is not FINISH"
        );

        store.write(digest.to_vec(), vec![1]).await;
        let resumed = tokio::time::timeout(Duration::from_secs(2), rx_core.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, child.id);
        assert!(
            tokio::time::timeout(Duration::from_millis(1100), stream.next())
                .await
                .is_err(),
            "No repair frame is needed once all dependencies complete"
        );
    }

    #[tokio::test]
    async fn mixed_dependencies_resume_only_after_finish_and_proposal_arrive() {
        let path = format!(".db_test_grbc_mixed_waiter_{}", std::process::id());
        let mut store = Store::new(&path).unwrap();
        let (tx_sync, rx_sync) = channel(10);
        let (tx_core, mut rx_core) = channel(10);
        HeaderWaiter::spawn(
            keys()[0].0,
            committee(),
            store.clone(),
            Arc::new(AtomicU64::new(0)),
            50,
            1000,
            3,
            rx_sync,
            tx_core,
        );
        let mut h = header();
        let strong = Digest([81; 32]);
        let virtual_edge = Digest([82; 32]);
        h.parents = [strong.clone()].iter().cloned().collect();
        h.virtual_edges = [virtual_edge.clone()].iter().cloned().collect();
        tx_sync
            .send(WaiterMessage::SyncParents(
                vec![strong.clone()],
                vec![virtual_edge.clone()],
                h.clone(),
            ))
            .await
            .unwrap();
        store.write(strong.to_vec(), vec![1]).await;
        // A grade record is not the signed proposal needed for metadata checks.
        store
            .write(crate::messages::grade_one_key(&virtual_edge), vec![2])
            .await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), rx_core.recv())
                .await
                .is_err()
        );
        store
            .write(proposal_header_key(&virtual_edge), vec![3])
            .await;
        let resumed = tokio::time::timeout(Duration::from_secs(2), rx_core.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, h.id);
    }

    #[tokio::test]
    async fn batch_sync_uses_reliable_sender_and_retries_via_another_peer() {
        use futures::SinkExt;
        use tokio::net::TcpListener;
        use tokio_util::codec::{Framed, LengthDelimitedCodec};

        let self_name = keys()[0].0;
        let mut c = committee();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        c.authorities
            .get_mut(&self_name)
            .unwrap()
            .workers
            .get_mut(&0)
            .unwrap()
            .primary_to_worker = listener.local_addr().unwrap();

        let path = format!(".db_test_grbc_batch_retry_{}", std::process::id());
        let mut store = Store::new(&path).unwrap();
        let (tx_sync, rx_sync) = channel(10);
        let (tx_core, mut rx_core) = channel(10);
        HeaderWaiter::spawn(
            self_name,
            c,
            store.clone(),
            Arc::new(AtomicU64::new(0)),
            50,
            50,
            3,
            rx_sync,
            tx_core,
        );

        let mut h = crate::common::headers().remove(1);
        assert_ne!(h.author, self_name);
        let digest = Digest([93; 32]);
        h.payload.insert(digest.clone(), 0);
        let mut missing = HashMap::new();
        missing.insert(digest.clone(), 0);
        tx_sync
            .send(WaiterMessage::SyncBatches(missing, h.clone()))
            .await
            .unwrap();

        let (socket, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        stream.send(Bytes::from_static(b"Ack")).await.unwrap();
        match bincode::deserialize::<PrimaryWorkerMessage>(&first).unwrap() {
            PrimaryWorkerMessage::Synchronize(digests, target) => {
                assert_eq!(digests, vec![digest.clone()]);
                assert_eq!(target, h.author);
            }
            other => panic!("Expected initial Synchronize, got {:?}", other),
        }

        // Wait for the timer retry; it must pick a peer different from the original author.
        let retry = tokio::time::timeout(Duration::from_secs(3), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        stream.send(Bytes::from_static(b"Ack")).await.unwrap();
        match bincode::deserialize::<PrimaryWorkerMessage>(&retry).unwrap() {
            PrimaryWorkerMessage::Synchronize(digests, target) => {
                assert_eq!(digests, vec![digest.clone()]);
                assert_ne!(target, h.author);
                assert_ne!(target, self_name);
            }
            other => panic!("Expected retry Synchronize, got {:?}", other),
        }

        // Once the worker batch receipt arrives, the header resumes and retries stop.
        store.write(worker_batch_key(&digest, 0), vec![1]).await;
        let resumed = tokio::time::timeout(Duration::from_secs(2), rx_core.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed.id, h.id);
        assert!(
            tokio::time::timeout(Duration::from_millis(1200), stream.next())
                .await
                .is_err(),
            "No further batch sync retries should be sent after receipt arrives"
        );
    }
}

/// Waits for missing parent certificates and batches' digests.
pub struct HeaderWaiter {
    /// The name of this authority.
    name: PublicKey,
    /// The committee information.
    committee: Committee,
    /// The persistent storage.
    store: Store,
    /// The current consensus round (used for cleanup).
    consensus_round: Arc<AtomicU64>,
    /// The depth of the garbage collector.
    gc_depth: Round,
    gc_round: Round,
    /// The delay to wait before re-trying sync requests.
    sync_retry_delay: u64,
    /// Determine with how many nodes to sync when re-trying to send sync-request.
    sync_retry_nodes: usize,

    /// Receives sync commands from the `Synchronizer`.
    rx_synchronizer: Receiver<WaiterMessage>,
    /// Loops back to the core headers for which we got all parents and batches.
    tx_core: Sender<Header>,
    /// Optional shared in-memory worker receipt cache for low-latency batch notifications
    /// without queuing `NotifyRead` operations against the `Store` actor.
    receipts: Option<ReceiptCache>,

    /// Network driver allowing to send messages to peer primaries.
    network: SimpleSender,
    /// Reliable sender for local primary-to-worker batch synchronization.
    worker_network: ReliableSender,
    /// Keeps cancel handlers alive for in-flight local worker sync requests.
    worker_handlers: HashMap<Round, Vec<CancelHandler>>,
    /// Keeps the digests of the all certificates for which we sent a sync request,
    /// along with a timestamp (`u128`) indicating when we sent the request.
    parent_requests: HashMap<Digest, (Round, u128)>,
    virtual_requests: HashMap<Digest, (Round, u128)>,
    // The same digest on a different worker needs a separate availability receipt.
    batch_requests: HashMap<(Digest, WorkerId), BatchSyncRequest>,
    /// Tracks authors whose batches have repeatedly timed out so retries/new requests avoid them.
    author_timeouts: HashMap<PublicKey, usize>,
    /// List of digests (either certificates, headers or tx batch) that are waiting
    /// to be processed. Their processing will resume when we get all their dependencies.
    pending: HashMap<Digest, (Round, PublicKey, Sender<()>, bool)>,
}

impl HeaderWaiter {
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        store: Store,
        consensus_round: Arc<AtomicU64>,
        gc_depth: Round,
        sync_retry_delay: u64,
        sync_retry_nodes: usize,
        rx_synchronizer: Receiver<WaiterMessage>,
        tx_core: Sender<Header>,
    ) {
        Self::spawn_with_receipts(
            name,
            committee,
            store,
            consensus_round,
            gc_depth,
            sync_retry_delay,
            sync_retry_nodes,
            rx_synchronizer,
            tx_core,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn_with_receipts(
        name: PublicKey,
        committee: Committee,
        store: Store,
        consensus_round: Arc<AtomicU64>,
        gc_depth: Round,
        sync_retry_delay: u64,
        sync_retry_nodes: usize,
        rx_synchronizer: Receiver<WaiterMessage>,
        tx_core: Sender<Header>,
        receipts: Option<ReceiptCache>,
    ) {
        tokio::spawn(async move {
            Self {
                name,
                committee,
                store,
                consensus_round,
                gc_depth,
                gc_round: 0,
                sync_retry_delay,
                sync_retry_nodes,
                rx_synchronizer,
                tx_core,
                receipts,
                network: SimpleSender::new(),
                worker_network: ReliableSender::new(),
                worker_handlers: HashMap::new(),
                parent_requests: HashMap::new(),
                virtual_requests: HashMap::new(),
                batch_requests: HashMap::new(),
                author_timeouts: HashMap::new(),
                pending: HashMap::new(),
            }
            .run()
            .await;
        });
    }

    /// Helper function. It waits for particular data to become available in the storage
    /// (and/or in-memory receipt notifications) and then delivers the specified header.
    async fn waiter(
        mut missing_store: Vec<(Vec<u8>, Store)>,
        missing_receipts: Vec<oneshot::Receiver<()>>,
        deliver: Header,
        mut handler: Receiver<()>,
    ) -> DagResult<Option<Header>> {
        let store_fut = async {
            let waiting: Vec<_> = missing_store
                .iter_mut()
                .map(|(x, y)| y.notify_read(x.to_vec()))
                .collect();
            try_join_all(waiting).await.map(|_| ()).map_err(DagError::from)
        };
        let receipt_fut = async {
            for rx in missing_receipts {
                if rx.await.is_err() {
                    return Ok(false);
                }
            }
            Ok::<bool, DagError>(true)
        };
        tokio::select! {
            result = async {
                store_fut.await?;
                receipt_fut.await
            } => {
                match result {
                    Ok(true) => Ok(Some(deliver)),
                    Ok(false) => Ok(None),
                    Err(e) => Err(e),
                }
            }
            _ = handler.recv() => Ok(None),
        }
    }

    async fn request_parents(
        &mut self,
        digests: Vec<Digest>,
        mut addresses: Vec<SocketAddr>,
        nodes: usize,
    ) {
        if digests.is_empty() {
            return;
        }
        // Both request kinds use one peer set, preserving the total retry fanout.
        if addresses.len() > nodes {
            addresses.shuffle(&mut rand::thread_rng());
            addresses.truncate(nodes);
        }
        let mut proposals = Vec::new();
        let mut votes = Vec::new();
        for digest in digests {
            // A published header already has local worker availability.
            // Once it is present, repair needs only the missing votes.
            if self
                .store
                .read(crate::messages::proposal_header_key(&digest))
                .await
                .expect("Failed to read proposal marker")
                .is_some()
            {
                if self.parent_requests.contains_key(&digest) {
                    votes.push(digest);
                }
            } else {
                proposals.push(digest);
            }
        }
        for (digests, votes_only) in [(votes, true), (proposals, false)] {
            if digests.is_empty() {
                continue;
            }
            let message = if votes_only {
                PrimaryMessage::VotesRequest(digests, self.name)
            } else {
                PrimaryMessage::CertificatesRequest(digests, self.name)
            };
            let bytes =
                bincode::serialize(&message).expect("Failed to serialize dependency request");
            self.network
                .broadcast(addresses.clone(), Bytes::from(bytes))
                .await;
        }
    }

    async fn send_worker_sync(
        &mut self,
        worker_id: WorkerId,
        digests: Vec<Digest>,
        target: PublicKey,
        round: Round,
    ) {
        if digests.is_empty() {
            return;
        }
        let address = self
            .committee
            .worker(&self.name, &worker_id)
            .expect("Missing local worker for a verified header")
            .primary_to_worker;
        let message = PrimaryWorkerMessage::Synchronize(digests, target);
        let bytes =
            bincode::serialize(&message).expect("Failed to serialize batch sync request");
        let handler = self.worker_network.send(address, Bytes::from(bytes)).await;
        self.worker_handlers.entry(round).or_default().push(handler);
    }

    fn pick_batch_retry_target(&self, author: PublicKey) -> PublicKey {
        let others = self.committee.others_primaries(&self.name);
        let healthy: Vec<PublicKey> = others
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| {
                *name != author
                    && self.author_timeouts.get(name).copied().unwrap_or(0)
                        < AUTHOR_TIMEOUT_THRESHOLD
            })
            .collect();
        if let Some(&picked) = healthy.choose(&mut rand::thread_rng()) {
            return picked;
        }
        let alternatives: Vec<PublicKey> = others
            .iter()
            .map(|(name, _)| *name)
            .filter(|name| *name != author)
            .collect();
        alternatives
            .choose(&mut rand::thread_rng())
            .copied()
            .unwrap_or(author)
    }

    /// Main loop listening to the `Synchronizer` messages.
    async fn run(&mut self) {
        let mut waiting = FuturesUnordered::new();

        let timer = sleep(Duration::from_millis(TIMER_RESOLUTION));
        tokio::pin!(timer);

        loop {
            tokio::select! {
                Some(message) = self.rx_synchronizer.recv() => {
                    let recovery = matches!(&message, WaiterMessage::SyncRecoveryBatches(..));
                    match message {
                        WaiterMessage::SyncBatches(missing, header) | WaiterMessage::SyncRecoveryBatches(missing, header) => {
                            debug!("Synching the payload of {}", header);
                            let header_id = header.id.clone();
                            let round = header.round;
                            let author = header.author;

                            // Ensure we sync only once per header.
                            if (round < self.gc_round && !recovery)
                                || self.pending.contains_key(&header_id)
                            {
                                continue;
                            }
                            if missing.values().any(|worker_id| self.committee.worker(&self.name, worker_id).is_err()) {
                                log::warn!("Missing local worker for header {}", header);
                                continue;
                            }
                            // Bound outstanding waits from one author, including conflicting signed headers.
                            if self.pending.values().filter(|(_, origin, _, _)| origin == &author).count()
                                >= self.gc_depth.saturating_add(1).saturating_mul(2) as usize {
                                continue;
                            }

                            // Resume this header when all missing local worker receipts arrive.
                            let mut still_missing = Vec::with_capacity(missing.len());
                            let (wait_for_store, wait_for_receipts) = if let Some(cache) = &self.receipts {
                                let mut receivers = Vec::with_capacity(missing.len());
                                for (digest, worker_id) in missing {
                                    if let Some(rx) = cache.subscribe(digest.clone(), worker_id) {
                                        still_missing.push((digest, worker_id));
                                        receivers.push(rx);
                                    }
                                }
                                if receivers.is_empty() {
                                    self.tx_core.send(header).await.expect("Failed to send header");
                                    continue;
                                }
                                (Vec::new(), receivers)
                            } else {
                                let mut store_keys = Vec::with_capacity(missing.len());
                                for (digest, worker_id) in missing {
                                    store_keys.push((worker_batch_key(&digest, worker_id), self.store.clone()));
                                    still_missing.push((digest, worker_id));
                                }
                                (store_keys, Vec::new())
                            };
                            let (tx_cancel, rx_cancel) = channel(1);
                            self.pending.insert(header_id, (round, author, tx_cancel, recovery));
                            let fut = Self::waiter(wait_for_store, wait_for_receipts, header, rx_cancel);
                            waiting.push(fut);

                            // Ask our worker to fetch missing bytes from the header author's worker.
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .expect("Failed to measure time")
                                .as_millis();
                            let mut requires_sync = HashMap::new();
                            for (digest, worker_id) in still_missing {
                                self.batch_requests.entry((digest.clone(), worker_id))
                                    .and_modify(|req| {
                                        req.round = round.max(req.round);
                                        req.recovery |= recovery;
                                    })
                                    .or_insert_with(|| {
                                        requires_sync.entry(worker_id).or_insert_with(Vec::new).push(digest);
                                        BatchSyncRequest {
                                            round,
                                            author,
                                            last_sent_ms: now,
                                            recovery,
                                        }
                                    });
                            }
                            let initial_target = if self
                                .author_timeouts
                                .get(&author)
                                .copied()
                                .unwrap_or(0)
                                >= AUTHOR_TIMEOUT_THRESHOLD
                            {
                                self.pick_batch_retry_target(author)
                            } else {
                                author
                            };
                            for (worker_id, digests) in requires_sync {
                                self.send_worker_sync(worker_id, digests, initial_target, round).await;
                            }
                        }
                        WaiterMessage::Committed(blocks) => {
                            for (digest, header_id) in blocks {
                                self.parent_requests.remove(&digest);
                                self.virtual_requests.remove(&digest);
                                // Dropping the sender cancels this header's
                                // obsolete wait, while other children wake on
                                // the completion record written to storage.
                                self.pending.remove(&header_id);
                            }
                        }
                        WaiterMessage::SyncParents(missing, missing_virtual, header) => {
                            debug!("Synching the parents of {}", header);
                            let header_id = header.id.clone();
                            let round = header.round;
                            let author = header.author;

                            // Ensure we sync only once per header.
                            if round <= self.gc_round || self.pending.contains_key(&header_id) {
                                continue;
                            }

                            // Add the header to the waiter pool. The waiter will return it to us
                            // when all its parents are in the store.
                            let wait_for = missing
                                .iter()
                                .map(|x| (x.to_vec(), self.store.clone()))
                                .chain(missing_virtual.iter().map(|x|
                                    (crate::messages::proposal_header_key(x), self.store.clone())))
                                .collect();
                            let (tx_cancel, rx_cancel) = channel(1);
                            self.pending.insert(header_id, (round, author, tx_cancel, false));
                            let fut = Self::waiter(wait_for, Vec::new(), header, rx_cancel);
                            waiting.push(fut);

                            // Ensure we didn't already sent a sync request for these parents.
                            // Optimistically send the sync request to the node that created the certificate.
                            // If this fails (after a timeout), we broadcast the sync request.
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .expect("Failed to measure time")
                                .as_millis();
                            let mut requires_sync = Vec::new();
                            for missing in missing {
                                self.parent_requests.entry(missing.clone()).or_insert_with(|| {
                                    requires_sync.push(missing);
                                    (round, now)
                                });
                            }
                            for digest in missing_virtual {
                                self.virtual_requests.entry(digest.clone()).or_insert_with(|| {
                                    requires_sync.push(digest);
                                    (round, now)
                                });
                            }
                            if !requires_sync.is_empty() {
                                let address = self.committee
                                    .primary(&author)
                                    .expect("Author of valid header not in the committee")
                                    .primary_to_primary;
                                self.request_parents(requires_sync, vec![address], 1).await;
                            }
                        }
                    }
                },

                Some(result) = waiting.next() => match result {
                    Ok(Some(header)) => {
                        let _ = self.pending.remove(&header.id);
                        self.author_timeouts.remove(&header.author);
                        for (digest, &worker_id) in &header.payload {
                            self.batch_requests.remove(&(digest.clone(), worker_id));
                        }
                        for x in header
                            .parents
                            .iter()
                            .chain(&header.weak_edges)
                            .chain(&header.virtual_edges)
                        {
                            let _ = self.parent_requests.remove(x);
                            let _ = self.virtual_requests.remove(x);
                        }
                        self.tx_core.send(header).await.expect("Failed to send header");
                    },
                    Ok(None) => {
                        // This request has been canceled.
                    },
                    Err(e) => {
                        error!("{}", e);
                        panic!("Storage failure: killing node.");
                    }
                },

                () = &mut timer => {
                    // We optimistically sent sync requests to a single node. If this timer triggers,
                    // it means we were wrong to trust it. We are done waiting for a reply and we now
                    // broadcast the request to all nodes.
                    let now = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .expect("Failed to measure time")
                        .as_millis();

                    let mut retry = Vec::new();
                    for (digest, (_, timestamp)) in &self.parent_requests {
                        if timestamp + (self.sync_retry_delay as u128) < now {
                            debug!("Requesting sync for certificate {} (retry)", digest);
                            retry.push(digest.clone());
                        }
                    }
                    let virtual_digests: Vec<_> = self.virtual_requests.keys().cloned().collect();
                    for digest in virtual_digests {
                        if self.store.read(crate::messages::proposal_header_key(&digest)).await.ok().flatten().is_some() {
                            self.virtual_requests.remove(&digest);
                        } else if self.virtual_requests.get(&digest)
                            .map_or(false, |(_, timestamp)| timestamp + (self.sync_retry_delay as u128) < now)
                        {
                            retry.push(digest);
                        }
                    }

                    let addresses = self.committee
                        .others_primaries(&self.name)
                        .iter()
                        .map(|(_, x)| x.primary_to_primary)
                        .collect();
                    self.request_parents(retry, addresses, self.sync_retry_nodes).await;

                    // Reap completed local worker sync acknowledgements.
                    for handlers in self.worker_handlers.values_mut() {
                        handlers.retain_mut(|handler| {
                            matches!(
                                handler.try_recv(),
                                Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                            )
                        });
                    }
                    self.worker_handlers.retain(|_, handlers| !handlers.is_empty());

                    // Retry overdue worker batch sync requests via another committee peer,
                    // prioritizing consensus recovery batches and the highest rounds first so
                    // lagging nodes can catch up to the live tip before backfilling old rounds.
                    let batch_retry_delay = self.sync_retry_delay.min(BATCH_SYNC_RETRY_DELAY) as u128;
                    let mut due_batches: Vec<(Digest, WorkerId, Round, PublicKey, bool)> = self
                        .batch_requests
                        .iter()
                        .filter(|(_, req)| req.last_sent_ms + batch_retry_delay <= now)
                        .map(|((digest, worker_id), req)| {
                            (digest.clone(), *worker_id, req.round, req.author, req.recovery)
                        })
                        .collect();
                    due_batches.sort_unstable_by(|a, b| {
                        b.4.cmp(&a.4).then_with(|| b.2.cmp(&a.2))
                    });
                    let mut retry_batches: HashMap<(WorkerId, PublicKey), (Round, Vec<Digest>)> = HashMap::new();
                    let mut scheduled_retries = 0usize;
                    for (digest, worker_id, round, author, _) in due_batches {
                        let already_available = if let Some(cache) = &self.receipts {
                            cache.contains(&digest, worker_id)
                        } else {
                            self.store
                                .read(worker_batch_key(&digest, worker_id))
                                .await
                                .ok()
                                .flatten()
                                .is_some()
                        };
                        if already_available {
                            self.batch_requests.remove(&(digest, worker_id));
                            continue;
                        }
                        if scheduled_retries >= MAX_BATCH_RETRIES_PER_TICK {
                            break;
                        }
                        scheduled_retries += 1;
                        if let Some(req) = self.batch_requests.get_mut(&(digest.clone(), worker_id)) {
                            req.last_sent_ms = now;
                        }
                        let timeouts = self.author_timeouts.entry(author).or_insert(0);
                        *timeouts = (*timeouts + 1).min(10);
                        let entry = retry_batches
                            .entry((worker_id, author))
                            .or_insert_with(|| (round, Vec::new()));
                        entry.0 = entry.0.max(round);
                        entry.1.push(digest);
                    }
                    for ((worker_id, author), (round, digests)) in retry_batches {
                        let target = self.pick_batch_retry_target(author);
                        debug!(
                            "Retrying sync for {} worker {} batches via {:?}",
                            digests.len(),
                            worker_id,
                            target
                        );
                        self.send_worker_sync(worker_id, digests, target, round).await;
                    }

                    if let Some(cache) = &self.receipts {
                        cache.prune_closed_waiters();
                    }

                    // Reschedule the timer.
                    timer.as_mut().reset(Instant::now() + Duration::from_millis(TIMER_RESOLUTION));
                }
            }

            // Cleanup internal state.
            let round = self.consensus_round.load(Ordering::Relaxed);
            let gc_round = round.saturating_sub(self.gc_depth);
            if gc_round > self.gc_round {
                self.gc_round = gc_round;

                for (r, _, handler, recovery) in self.pending.values() {
                    if r < &gc_round && !recovery {
                        let _ = handler.send(()).await;
                    }
                }
                self.pending
                    .retain(|_, (r, _, _, recovery)| *r >= gc_round || *recovery);
                self.batch_requests.retain(|_, req| req.round >= gc_round);
                self.worker_handlers.retain(|r, _| *r >= gc_round);
                self.parent_requests.retain(|_, (r, _)| *r > gc_round);
                self.virtual_requests.retain(|_, (r, _)| *r > gc_round);
            }
        }
    }
}
