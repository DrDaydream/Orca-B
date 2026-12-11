//! Authenticate and relay digest proposals outside the GRBC vote processing loop.
use crate::error::{DagError, DagResult};
use crate::messages::Header;
#[cfg(test)]
use crate::messages::Proposal;
use crate::primary::{PrimaryMessage, Round};
use crate::proposal_store::{
    load_proposal, store_verified_proposal_cached, StoredHeaderCache,
};
use crate::synchronizer::Synchronizer;
use bytes::Bytes;
use config::Committee;
use crypto::{Digest, PublicKey, SignatureVerifier};
use futures::{stream::FuturesUnordered, FutureExt, StreamExt};
use log::{debug, warn};
use network::{CancelHandler, ReliableSender};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};

/// Presence means work is queued/in flight, never that the proposal is valid.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProposalTracker(Arc<Mutex<HashMap<Digest, usize>>>);

impl ProposalTracker {
    pub(crate) fn track(&self, header: &Header) -> ProposalGuard {
        let digest = header.block_digest();
        *self.0.lock().unwrap().entry(digest.clone()).or_default() += 1;
        ProposalGuard {
            tracker: self.clone(),
            digest,
        }
    }

    pub(crate) fn contains(&self, digest: &Digest) -> bool {
        self.0.lock().unwrap().contains_key(digest)
    }
}

/// Travels with the proposal through queueing, validation, storage and Core
/// registration. Failure, cancellation and closed queues release it too.
#[derive(Debug)]
pub(crate) struct ProposalGuard {
    tracker: ProposalTracker,
    digest: Digest,
}

impl Drop for ProposalGuard {
    fn drop(&mut self) {
        let mut pending = self.tracker.0.lock().unwrap();
        let count = pending.get_mut(&self.digest).expect("Untracked proposal");
        *count -= 1;
        if *count == 0 {
            pending.remove(&self.digest);
        }
    }
}

pub(crate) type QueuedProposal = (Header, ProposalGuard);

/// Publishes the same authenticated header to the leader FIFO and ordinary Core ingress.
#[derive(Clone)]
pub(crate) struct CoreHeaderSender {
    core: Sender<StoredProposalHeader>,
    leaders: Option<(Committee, Sender<Header>)>,
}

impl CoreHeaderSender {
    pub(crate) fn new(
        core: Sender<StoredProposalHeader>,
        leaders: Option<(Committee, Sender<Header>)>,
    ) -> Self {
        Self { core, leaders }
    }

    async fn send(&self, item: StoredProposalHeader, _route: &'static str) -> DagResult<()> {
        let (header, guard, stored) = item.into_parts();
        let side = self.leaders.as_ref().and_then(|(committee, side)| {
            (header.author == committee.leader_for_round(header.round)).then_some(side)
        });
        #[cfg(feature = "benchmark")]
        let ready_us = queue_epoch_us();
        // Wait for side capacity first, leaving every Core slot available to other authors.
        let side_permit = if let Some(side) = side {
            Some(tokio::select! {
                biased;
                _ = self.core.closed() => return Err(DagError::HeaderIngressClosed("Core")),
                permit = side.reserve() => permit.map_err(|_| DagError::HeaderIngressClosed("leader"))?,
            })
        } else {
            None
        };
        #[cfg(feature = "benchmark")]
        let side_permit_us = side_permit.as_ref().map(|_| queue_epoch_us());
        let core_permit = match side {
            Some(side) => tokio::select! {
                biased;
                _ = side.closed() => return Err(DagError::HeaderIngressClosed("leader")),
                permit = self.core.reserve() => permit,
            },
            None => self.core.reserve().await,
        }
        .map_err(|_| DagError::HeaderIngressClosed("Core"))?;
        #[cfg(feature = "benchmark")]
        let permit_us = queue_epoch_us();
        #[cfg(feature = "benchmark")]
        let log_entry = side_permit_us.map(|t| (header.round, header.block_digest(), t));
        // Cancellation can drop an outstanding permit. After publication begins there is no await.
        if let Some(permit) = side_permit {
            permit.send(header.clone());
        }
        #[cfg(feature = "benchmark")]
        core_permit.send(StoredProposalHeader::Queued {
            header,
            guard,
            stored,
            route: _route,
            ready_us,
            permit_us,
        });
        #[cfg(not(feature = "benchmark"))]
        core_permit.send(if stored {
            StoredProposalHeader::Stored(header, guard)
        } else {
            StoredProposalHeader::Metadata(header)
        });
        #[cfg(feature = "benchmark")]
        if let Some((round, block, t)) = log_entry {
            log::info!("Benchmark leader ingress route {} kind {} round {} block {:?} ready_us {} side_permit_us {} permit_us {}",
                _route, if stored { "stored" } else { "metadata" }, round, block, ready_us, t, permit_us);
        }
        Ok(())
    }
}

/// Metadata-only arrivals can satisfy other proposals' edge checks while their
/// worker receipts are pending. Only stored proposals can enter GRBC.
pub(crate) enum StoredProposalHeader {
    Stored(Header, Option<ProposalGuard>),
    Metadata(Header),
    #[cfg(feature = "benchmark")]
    Queued {
        header: Header,
        guard: Option<ProposalGuard>,
        stored: bool,
        route: &'static str,
        ready_us: u64,
        permit_us: u64,
    },
}

#[cfg(feature = "benchmark")]
fn queue_epoch_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("System clock precedes epoch")
        .as_micros() as u64
}

impl StoredProposalHeader {
    fn into_parts(self) -> (Header, Option<ProposalGuard>, bool) {
        match self {
            Self::Stored(header, guard) => (header, guard, true),
            Self::Metadata(header) => (header, None, false),
            #[cfg(feature = "benchmark")]
            Self::Queued {
                header,
                guard,
                stored,
                ..
            } => (header, guard, stored),
        }
    }

    pub(super) fn enter_core(self) -> (Header, bool, Digest) {
        #[cfg(feature = "benchmark")]
        let core_us = queue_epoch_us();
        #[cfg(feature = "benchmark")]
        let (route, ready_us, permit_us) = match &self {
            Self::Queued {
                route,
                ready_us,
                permit_us,
                ..
            } => (*route, *ready_us, *permit_us),
            // Core-internal and synchronous recovery calls did not use this channel.
            _ => ("direct", 0, 0),
        };
        let (header, _guard, stored) = self.into_parts();
        let block = header.block_digest();
        #[cfg(feature = "benchmark")]
        log::info!("Benchmark header queue route {} kind {} round {} block {:?} ready_us {} permit_us {} core_us {}",
            route, if stored { "stored" } else { "metadata" }, header.round, block, ready_us, permit_us, core_us);
        (header, stored, block)
    }

    #[cfg(test)]
    pub(super) async fn store(
        store: &mut Store,
        header: Header,
        guard: Option<ProposalGuard>,
    ) -> DagResult<Self> {
        Self::store_cached(store, header, guard, None).await
    }

    pub(super) async fn store_cached(
        store: &mut Store,
        header: Header,
        guard: Option<ProposalGuard>,
        cache: Option<&StoredHeaderCache>,
    ) -> DagResult<Self> {
        Ok(Self::Stored(
            store_verified_proposal_cached(store, header, cache).await?,
            guard,
        ))
    }

    #[cfg(test)]
    pub(crate) fn into_header(self) -> Header {
        let (header, _guard, stored) = self.into_parts();
        assert!(stored, "Expected a stored proposal");
        header
    }
}

fn verify_and_serialize_local_proposal(
    header: Header,
    committee: &Committee,
    verifier: Option<&SignatureVerifier>,
) -> DagResult<(Header, Bytes)> {
    match verifier {
        Some(verifier) => header.verify_with_verifier(committee, verifier)?,
        None => header.verify(committee)?,
    }
    let message = PrimaryMessage::Header(header);
    let bytes = Bytes::from(bincode::serialize(&message)?);
    match message {
        PrimaryMessage::Header(header) => Ok((header, bytes)),
        _ => unreachable!(),
    }
}

#[cfg(test)]
pub(crate) async fn prepare_proposal(
    proposal: Proposal,
    committee: Committee,
    store: &mut Store,
    in_flight: Option<ProposalGuard>,
) -> DagResult<StoredProposalHeader> {
    let header = proposal.header;
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let mut sync = Synchronizer::new(PublicKey::default(), store.clone(), tx);
    let arrival =
        prepare_remote_header(header, &committee, &mut sync, store, in_flight, false).await?;
    if matches!(arrival, StoredProposalHeader::Stored(..)) {
        return Ok(arrival);
    }
    match rx.try_recv().unwrap() {
        crate::header_waiter::WaiterMessage::SyncBatches(missing, _) => {
            Err(DagError::MissingBatch(missing.into_keys().next().unwrap()))
        }
        _ => unreachable!(),
    }
}

/// Authenticate a network header before scheduling recovery of any missing batches.
pub(crate) async fn prepare_remote_header(
    header: Header,
    committee: &Committee,
    synchronizer: &mut Synchronizer,
    store: &mut Store,
    guard: Option<ProposalGuard>,
    recovery_only: bool,
) -> DagResult<StoredProposalHeader> {
    header.verify(committee)?;
    prepare_verified_header(header, synchronizer, store, guard, recovery_only, None).await
}

async fn prepare_verified_header(
    header: Header,
    synchronizer: &mut Synchronizer,
    store: &mut Store,
    guard: Option<ProposalGuard>,
    recovery_only: bool,
    stored_headers: Option<&StoredHeaderCache>,
) -> DagResult<StoredProposalHeader> {
    if !recovery_only && synchronizer.missing_payload(&header).await? {
        return Ok(StoredProposalHeader::Metadata(header));
    }
    StoredProposalHeader::store_cached(store, header, guard, stored_headers).await
}

/// The reliable sender takes ownership on its first successful enqueue. Poll
/// each peer independently so a full connection cannot stall the remaining peers.
pub(crate) fn try_broadcast(
    network: &mut ReliableSender,
    addresses: Vec<SocketAddr>,
    bytes: Bytes,
) -> (Vec<CancelHandler>, Vec<SocketAddr>) {
    let mut handlers = Vec::new();
    let mut deferred = Vec::new();
    for address in addresses {
        // Only poll the bounded enqueue. Existing connection tasks own the
        // socket writes and retries. Bypass the task's cooperative budget so
        // only actual enqueue backpressure causes a deferred send.
        match tokio::task::unconstrained(network.send(address, bytes.clone())).now_or_never() {
            Some(handler) => handlers.push(handler),
            None => deferred.push(address),
        }
    }
    (handlers, deferred)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn prepare_local_proposal(
    header: Header,
    committee: Committee,
    store: &mut Store,
    outbound: (&mut ReliableSender, Vec<SocketAddr>),
    in_flight: ProposalGuard,
    tx: &CoreHeaderSender,
) -> DagResult<(Vec<CancelHandler>, Vec<SocketAddr>)> {
    prepare_local_proposal_with_verifier(
        header, &committee, None, store, outbound, in_flight, tx, None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_local_proposal_with_verifier(
    header: Header,
    committee: &Committee,
    verifier: Option<&SignatureVerifier>,
    store: &mut Store,
    outbound: (&mut ReliableSender, Vec<SocketAddr>),
    in_flight: ProposalGuard,
    tx: &CoreHeaderSender,
    stored_headers: Option<&StoredHeaderCache>,
) -> DagResult<(Vec<CancelHandler>, Vec<SocketAddr>)> {
    let (header, bytes) = verify_and_serialize_local_proposal(header, committee, verifier)?;
    let (network, addresses) = outbound;
    let dispatch = try_broadcast(network, addresses, bytes);
    let header = StoredProposalHeader::store_cached(store, header, Some(in_flight), stored_headers)
        .await?;
    tx.send(header, "local").await?;
    Ok(dispatch)
}

/// One recovery worker per peer. Its queue holds only on-disk digests and its
/// single active value is cancelled when the round expires or the primary stops.
pub(crate) fn spawn_proposal_retry(
    mut network: ReliableSender,
    address: SocketAddr,
    mut store: Store,
    consensus_round: Arc<AtomicU64>,
    gc_depth: Round,
) -> Sender<(Round, Digest)> {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(Round, Digest)>(gc_depth.max(1) as usize);
    tokio::spawn(async move {
        let mut cleanup = tokio::time::interval(std::time::Duration::from_secs(1));
        while let Some((round, digest)) = rx.recv().await {
            let is_old = || {
                round
                    < consensus_round
                        .load(Ordering::Relaxed)
                        .saturating_sub(gc_depth)
            };
            if is_old() {
                continue;
            }
            let send = async {
                if let Some(proposal) = load_proposal(&mut store, &digest).await? {
                    let bytes = tokio::task::spawn_blocking(move || {
                        bincode::serialize(&PrimaryMessage::Header(proposal))
                    })
                    .await
                    .expect("Proposal serialization task failed")?;
                    // Only an already-released frame can be deferred by try_broadcast.
                    let _ = network.send_released(address, Bytes::from(bytes)).await;
                }
                Ok(())
            };
            tokio::pin!(send);
            loop {
                tokio::select! {
                    result = &mut send => { report(result); break; }
                    _ = cleanup.tick() => {
                        if rx.is_closed() { return; }
                        if is_old() { break; }
                    }
                }
            }
        }
    });
    tx
}

pub(super) fn report(result: DagResult<()>) {
    match result {
        Ok(()) => (),
        Err(DagError::StoreError(e)) => panic!("Storage failure: {}", e),
        Err(e @ DagError::TooOld(..)) => debug!("{}", e),
        Err(e) => warn!("Ignoring invalid proposal: {}", e),
    }
}

/// HeaderWaiter returns authenticated headers once every missing worker receipt is in the store.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn spawn_repaired_headers(
    store: Store,
    repaired: Receiver<Header>,
    tx: CoreHeaderSender,
) {
    spawn_repaired_headers_with_cache(store, repaired, tx, StoredHeaderCache::default());
}

pub(crate) fn spawn_repaired_headers_with_cache(
    mut store: Store,
    mut repaired: Receiver<Header>,
    tx: CoreHeaderSender,
    stored_headers: StoredHeaderCache,
) {
    tokio::spawn(async move {
        while let Some(header) = repaired.recv().await {
            let stored = StoredProposalHeader::store_cached(
                &mut store,
                header,
                None,
                Some(&stored_headers),
            )
            .await
            .expect("Failed to store repaired header");
            report(tx.send(stored, "repaired").await);
        }
    });
}

#[derive(Default)]
struct DeliveredHeaders {
    ids: HashSet<Digest>,
    order: VecDeque<Digest>,
}

impl DeliveredHeaders {
    fn record(&mut self, id: Digest, capacity: usize) {
        if self.ids.insert(id.clone()) {
            self.order.push_back(id);
            if self.order.len() > capacity {
                self.ids.remove(&self.order.pop_front().unwrap());
            }
        }
    }
}

#[cfg_attr(not(test), allow(dead_code))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_proposal_processors(
    name: PublicKey,
    committee: Committee,
    store: Store,
    consensus_round: Arc<AtomicU64>,
    gc_depth: Round,
    rx_remote: Receiver<QueuedProposal>,
    synchronizer: Synchronizer,
    rx_local: Receiver<Header>,
    tx: CoreHeaderSender,
    in_flight: ProposalTracker,
) {
    spawn_proposal_processors_with_cache(
        name,
        committee,
        store,
        consensus_round,
        gc_depth,
        rx_remote,
        synchronizer,
        rx_local,
        tx,
        in_flight,
        StoredHeaderCache::default(),
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_proposal_processors_with_cache(
    name: PublicKey,
    committee: Committee,
    store: Store,
    consensus_round: Arc<AtomicU64>,
    gc_depth: Round,
    mut rx_remote: Receiver<QueuedProposal>,
    synchronizer: Synchronizer,
    mut rx_local: Receiver<Header>,
    tx: CoreHeaderSender,
    in_flight: ProposalTracker,
    stored_headers: StoredHeaderCache,
) {
    // A remote payload check cannot block local proposals or signed GRBC votes.
    let remote_committee = Arc::new(committee.clone());
    let shared_verifier = Arc::new(SignatureVerifier::new(
        committee.authorities.keys().copied(),
    ));
    let remote_verifier = Arc::clone(&shared_verifier);
    let remote_store = store.clone();
    let remote_round = consensus_round.clone();
    let remote_tx = tx.clone();
    let remote_stored_headers = stored_headers.clone();
    tokio::spawn(async move {
        let limit = remote_committee.size().max(1);
        let capacity = limit.saturating_mul(gc_depth as usize).max(1);
        let mut delivered = DeliveredHeaders::default();
        let mut checking =
            FuturesUnordered::<tokio::task::JoinHandle<DagResult<QueuedProposal>>>::new();
        let mut preparing = FuturesUnordered::new();
        // An authenticated ID occupies one preparation slot. Retain at most
        // one authenticated retry if a recovery/edge request overlaps that work.
        let mut active = HashMap::<Digest, Option<QueuedProposal>>::new();
        let old = |r: Round| {
            r < remote_round
                .load(Ordering::Relaxed)
                .saturating_sub(gc_depth)
        };
        let requested = |digest: &Digest| {
            synchronizer.edges.recovery_requested(digest) || synchronizer.edges.requested(digest)
        };
        let prepare = |(header, guard): QueuedProposal| {
            let id = header.id.clone();
            let mut sync = synchronizer.clone();
            let mut store = remote_store.clone();
            let stored_headers = remote_stored_headers.clone();
            let tx = &remote_tx;
            let old = old(header.round);
            async move {
                let result = async {
                    let recovery = sync.edges.recovery_requested(&guard.digest);
                    let stored = if old && !recovery {
                        if !sync.edges.requested(&guard.digest) {
                            return Ok(false);
                        }
                        StoredProposalHeader::Metadata(header)
                    } else {
                        prepare_verified_header(
                            header,
                            &mut sync,
                            &mut store,
                            Some(guard),
                            old && recovery,
                            Some(&stored_headers),
                        )
                        .await?
                    };
                    let payload_ready = matches!(stored, StoredProposalHeader::Stored(..));
                    tx.send(stored, "remote").await?;
                    Ok(payload_ready)
                }
                .await;
                (id, result)
            }
        };
        let mut open = true;
        loop {
            tokio::select! {
                biased;
                Some((id, result)) = preparing.next(), if !preparing.is_empty() => {
                    let retry = active.remove(&id).expect("Untracked remote preparation");
                    let stored = match result {
                        Ok(true) => {
                            delivered.record(id.clone(), capacity);
                            true
                        }
                        Ok(false) => false,
                        Err(error) => {
                            report(Err(error));
                            false
                        }
                    };
                    if !stored {
                        if let Some(proposal) = retry {
                            if requested(&proposal.1.digest) {
                                active.insert(id, None);
                                preparing.push(prepare(proposal));
                            }
                        }
                    }
                }
                Some(result) = checking.next(), if !checking.is_empty() && preparing.len() < limit => {
                    match result.expect("Proposal validation task failed") {
                        Ok((header, guard)) => {
                            let is_old = old(header.round);
                            let is_requested = requested(&guard.digest);
                            if let Some(retry) = active.get_mut(&header.id) {
                                if is_old && is_requested {
                                    *retry = Some((header, guard));
                                }
                            } else if is_old {
                                if is_requested {
                                    active.insert(header.id.clone(), None);
                                    preparing.push(prepare((header, guard)));
                                }
                            } else if !delivered.ids.contains(&header.id) {
                                active.insert(header.id.clone(), None);
                                preparing.push(prepare((header, guard)));
                            }
                        }
                        Err(error) => report(Err(error)),
                    }
                }
                proposal = rx_remote.recv(), if open && checking.len() < limit => {
                    match proposal {
                        Some((header, guard)) => {
                            let is_old = old(header.round);
                            let should_process = if is_old {
                                !active.contains_key(&header.id) && requested(&guard.digest)
                            } else {
                                !active.contains_key(&header.id) && !delivered.ids.contains(&header.id)
                            };
                            if should_process {
                                let committee = Arc::clone(&remote_committee);
                                let verifier = Arc::clone(&remote_verifier);
                                checking.push(tokio::task::spawn_blocking(move || {
                                    header.verify_with_verifier(&committee, &verifier)?;
                                    Ok((header, guard))
                                }));
                            }
                        }
                        None => open = false,
                    }
                }
                else => break,
            }
        }
    });
    tokio::spawn(async move {
        let mut store = store;
        let mut network = crate::adversary::reliable_sender();
        let addresses: Vec<_> = committee
            .others_primaries(&name)
            .iter()
            .map(|(_, a)| a.primary_to_primary)
            .collect();
        let retry: HashMap<_, _> = addresses
            .iter()
            .copied()
            .map(|address| {
                (
                    address,
                    spawn_proposal_retry(
                        ReliableSender::new(),
                        address,
                        store.clone(),
                        consensus_round.clone(),
                        gc_depth,
                    ),
                )
            })
            .collect();
        let mut pending = BTreeMap::<Round, Vec<CancelHandler>>::new();
        let mut cleanup = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            tokio::select! {
                header = rx_local.recv() => {
                    let header = match header { Some(header) => header, None => break };
                    if header.round < consensus_round.load(Ordering::Relaxed).saturating_sub(gc_depth) { continue; }
                    report(async {
                        let round = header.round;
                        let guard = in_flight.track(&header);
                        let digest = guard.digest.clone();
                        let (handlers, deferred) = prepare_local_proposal_with_verifier(
                            header,
                            &committee,
                            Some(&shared_verifier),
                            &mut store,
                            (&mut network, addresses.clone()),
                            guard,
                            &tx,
                            Some(&stored_headers),
                        )
                        .await?;
                        pending.entry(round).or_default().extend(handlers);
                        for address in deferred {
                            // A saturated replay queue leaves recovery to the
                            // normal signed-vote/missing-proposal repair path.
                            match retry[&address].try_send((round, digest.clone())) {
                                Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
                                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => panic!("Proposal retry worker stopped"),
                            }
                        }
                        Ok(())
                    }.await);
                }
                _ = cleanup.tick() => {}
            }
            let oldest = consensus_round
                .load(Ordering::Relaxed)
                .saturating_sub(gc_depth);
            pending.retain(|round, handlers| {
                if *round < oldest {
                    return false;
                }
                handlers.retain_mut(|handler| {
                    matches!(
                        handler.try_recv(),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                    )
                });
                !handlers.is_empty()
            });
        }
    });
}

#[cfg(test)]
mod leader_ingress_tests {
    use super::*;
    use crate::common::{committee, headers};
    use futures::FutureExt;
    use tokio::sync::mpsc::channel;

    fn examples() -> (Committee, Header, Header) {
        let committee = committee();
        let (mut leaders, mut others): (Vec<_>, Vec<_>) = headers()
            .into_iter()
            .partition(|h| h.author == committee.leader_for_round(h.round));
        (committee, leaders.pop().unwrap(), others.pop().unwrap())
    }

    #[tokio::test]
    async fn leader_ingress_routes_exact_signed_header_and_preserves_metadata_state() {
        let (committee, leader, other) = examples();
        let (core, mut regular) = channel(1);
        let (side, mut leaders) = channel(1);
        let sender = CoreHeaderSender::new(core, Some((committee, side)));
        for (route, stored) in [
            ("local", true),
            ("remote", true),
            ("remote", false),
            ("repaired", true),
        ] {
            let arrival = if stored {
                StoredProposalHeader::Stored(leader.clone(), None)
            } else {
                StoredProposalHeader::Metadata(leader.clone())
            };
            sender.send(arrival, route).await.unwrap();
            // Capture both bytes before interpreting the Core item's state.
            let mirror = leaders.try_recv().expect("leader must already be queued");
            let (normal, _, ready) = regular.try_recv().unwrap().into_parts();
            let expected = bincode::serialize(&leader).unwrap();
            assert_eq!(bincode::serialize(&mirror).unwrap(), expected);
            assert_eq!(bincode::serialize(&normal).unwrap(), expected);
            assert_eq!(ready, stored);
        }
        sender
            .send(StoredProposalHeader::Metadata(other.clone()), "remote")
            .await
            .unwrap();
        assert_eq!(regular.try_recv().unwrap().into_parts().0.id, other.id);
        assert!(leaders.try_recv().is_err());
    }

    #[tokio::test]
    async fn leader_ingress_backpressure_cancellation_and_close_publish_neither_half() {
        let (committee, leader, other) = examples();
        let (core, mut regular) = channel(1);
        let (side, mut leaders) = channel(1);
        side.try_send(leader.clone()).unwrap();
        let sender = CoreHeaderSender::new(core.clone(), Some((committee, side)));
        let item = || StoredProposalHeader::Stored(leader.clone(), None);
        // A full side queue must not reserve regular capacity or block another author.
        {
            let waiting = sender.send(item(), "local");
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            assert!(sender
                .send(StoredProposalHeader::Metadata(other.clone()), "remote")
                .now_or_never()
                .expect("regular-only traffic must progress")
                .is_ok());
        }
        assert_eq!(regular.try_recv().unwrap().into_parts().0.id, other.id);
        leaders.try_recv().unwrap();
        // A full regular queue must not publish a side entry, even if the operation is cancelled.
        core.try_send(StoredProposalHeader::Metadata(other))
            .ok()
            .unwrap();
        assert!(sender.send(item(), "repaired").now_or_never().is_none());
        assert!(leaders.try_recv().is_err());
        let waiting = sender.send(item(), "repaired");
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        leaders.close();
        assert!(waiting.await.is_err());
        regular.try_recv().unwrap();
        assert!(regular.try_recv().is_err());
        assert!(leaders.try_recv().is_err());
    }

    #[tokio::test]
    async fn leader_ingress_regular_close_wakes_blocked_leader_without_mirror() {
        let (committee, leader, _) = examples();
        let (core, mut regular) = channel(1);
        let (side, mut leaders) = channel(1);
        side.try_send(leader.clone()).unwrap();
        let sender = CoreHeaderSender::new(core, Some((committee, side)));
        let waiting = sender.send(StoredProposalHeader::Metadata(leader), "remote");
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        regular.close();
        assert!(waiting.await.is_err());
        leaders.try_recv().unwrap();
        assert!(leaders.try_recv().is_err());
        assert!(regular.try_recv().is_err());
    }
}
