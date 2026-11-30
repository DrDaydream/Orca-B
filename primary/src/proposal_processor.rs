//! Authenticate and relay digest proposals outside the GRBC vote processing loop.
use crate::error::{DagError, DagResult};
use crate::messages::Header;
#[cfg(test)]
use crate::messages::Proposal;
use crate::primary::{PrimaryMessage, Round};
use crate::proposal_store::{load_proposal, store_verified_proposal};
use crate::synchronizer::Synchronizer;
use bytes::Bytes;
use config::Committee;
use crypto::{Digest, PublicKey};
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

    async fn send_to_core(self, tx: &Sender<Self>, _route: &'static str) {
        #[cfg(feature = "benchmark")]
        {
            let (header, guard, stored) = self.into_parts();
            let ready_us = queue_epoch_us();
            let permit = tx.reserve().await.expect("Core stopped");
            let permit_us = queue_epoch_us();
            permit.send(Self::Queued {
                header,
                guard,
                stored,
                route: _route,
                ready_us,
                permit_us,
            });
        }
        #[cfg(not(feature = "benchmark"))]
        tx.send(self).await.expect("Core stopped");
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

    pub(super) async fn store(
        store: &mut Store,
        header: Header,
        guard: Option<ProposalGuard>,
    ) -> DagResult<Self> {
        Ok(Self::Stored(
            store_verified_proposal(store, header).await?,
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

async fn verify_and_serialize_proposal(
    header: Header,
    committee: Committee,
) -> DagResult<(Header, Bytes)> {
    tokio::task::spawn_blocking(move || {
        header.verify(&committee)?;
        let message = PrimaryMessage::Header(header);
        let bytes = Bytes::from(bincode::serialize(&message)?);
        match message {
            PrimaryMessage::Header(header) => Ok::<_, DagError>((header, bytes)),
            _ => unreachable!(),
        }
    })
    .await
    .expect("Proposal validation task failed")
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
    prepare_verified_header(header, synchronizer, store, guard, recovery_only).await
}

async fn prepare_verified_header(
    header: Header,
    synchronizer: &mut Synchronizer,
    store: &mut Store,
    guard: Option<ProposalGuard>,
    recovery_only: bool,
) -> DagResult<StoredProposalHeader> {
    if !recovery_only && synchronizer.missing_payload(&header).await? {
        return Ok(StoredProposalHeader::Metadata(header));
    }
    StoredProposalHeader::store(store, header, guard).await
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

pub(crate) async fn prepare_local_proposal(
    header: Header,
    committee: Committee,
    store: &mut Store,
    outbound: (&mut ReliableSender, Vec<SocketAddr>),
    in_flight: ProposalGuard,
    tx: &Sender<StoredProposalHeader>,
) -> DagResult<(Vec<CancelHandler>, Vec<SocketAddr>)> {
    let (header, bytes) = verify_and_serialize_proposal(header, committee).await?;
    let (network, addresses) = outbound;
    let dispatch = try_broadcast(network, addresses, bytes);
    let header = StoredProposalHeader::store(store, header, Some(in_flight)).await?;
    header.send_to_core(tx, "local").await;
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
pub(crate) fn spawn_repaired_headers(
    mut store: Store,
    mut repaired: Receiver<Header>,
    tx: Sender<StoredProposalHeader>,
) {
    tokio::spawn(async move {
        while let Some(header) = repaired.recv().await {
            let stored = StoredProposalHeader::store(&mut store, header, None)
                .await
                .expect("Failed to store repaired header");
            stored.send_to_core(&tx, "repaired").await;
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_proposal_processors(
    name: PublicKey,
    committee: Committee,
    store: Store,
    consensus_round: Arc<AtomicU64>,
    gc_depth: Round,
    mut rx_remote: Receiver<QueuedProposal>,
    synchronizer: Synchronizer,
    mut rx_local: Receiver<Header>,
    tx: Sender<StoredProposalHeader>,
    in_flight: ProposalTracker,
) {
    // A remote payload check cannot block local proposals or signed GRBC votes.
    let remote_committee = Arc::new(committee.clone());
    let remote_store = store.clone();
    let remote_round = consensus_round.clone();
    let remote_tx = tx.clone();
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
                        )
                        .await?
                    };
                    let payload_ready = matches!(stored, StoredProposalHeader::Stored(..));
                    stored.send_to_core(tx, "remote").await;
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
                    match result {
                        Ok(true) => delivered.record(id.clone(), capacity),
                        Ok(false) => (),
                        Err(error) => report(Err(error)),
                    }
                    if let Some(proposal) = retry {
                        if requested(&proposal.1.digest) {
                            active.insert(id, None);
                            preparing.push(prepare(proposal));
                        }
                    }
                }
                Some(result) = checking.next(), if !checking.is_empty() && preparing.len() < limit => {
                    match result.expect("Proposal validation task failed") {
                        Ok((header, guard)) => {
                            let requested = requested(&guard.digest);
                            if let Some(retry) = active.get_mut(&header.id) {
                                if requested {
                                    *retry = Some((header, guard));
                                }
                            } else if !(delivered.ids.contains(&header.id) || old(header.round)) || requested {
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
                            let known = active.contains_key(&header.id) || delivered.ids.contains(&header.id);
                            if !(known || old(header.round)) || requested(&guard.digest) {
                                let committee = Arc::clone(&remote_committee);
                                checking.push(tokio::task::spawn_blocking(move || {
                                    header.verify(&committee)?;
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
                        let (handlers, deferred) = prepare_local_proposal(
                            header, committee.clone(), &mut store,
                            (&mut network, addresses.clone()), guard, &tx,
                        ).await?;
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
