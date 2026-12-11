// Copyright(C) Facebook, Inc. and its affiliates.
use crate::aggregators::GrbcVotesAggregator;
use crate::error::{DagError, DagResult};
use crate::grade_ingress::ConsensusSender;
#[cfg(test)]
use crate::messages::Proposal;
use crate::messages::{
    Certificate, ConsensusCommand, ConsensusMessage, GrbcPhase, GrbcVote, Header,
};
use crate::primary::{PrimaryMessage, Round};
use crate::proposal_processor::{
    prepare_remote_header, try_broadcast, ProposalTracker, StoredProposalHeader,
};
use crate::proposer::{LeaderWaitHint, ProposerMessage};
use crate::synchronizer::Synchronizer;
use crate::verified_vote::{VerifiedGrbcVote, VotePruneFilter};
use crate::vote_sender::VoteDispatch;
use bytes::Bytes;
use config::{Committee, Stake};
use crypto::Hash as _;
use crypto::{Digest, PublicKey, SignatureService, SignatureVerifier};
use log::{debug, error, warn};
use network::{CancelHandler, ReliableSender};
use rand::seq::SliceRandom as _;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::task::JoinSet;

#[path = "echo_parents.rs"]
mod echo_parents;
use echo_parents::EchoParents;

#[cfg(test)]
#[path = "tests/core_tests.rs"]
pub mod core_tests;

const CORE_WORK_BUDGET: usize = 32;
const NETWORK_WORK_PER_TURN: usize = 8;
const VERIFIED_VOTES_PER_TURN: usize = 32;
// Unverified arrivals may defer repair only for a bounded time after the first
// authenticated vote. Repeated arrivals/votes cannot extend this deadline.
const PROPOSAL_REPAIR_GRACE: Duration = Duration::from_secs(2);
/// Max random peers queried when broadcasting a repair request (`peer == None`).
/// Preserves full 3-peer fanout on 4-node tests while preventing 19x storms on 20-node clusters.
const REPAIR_FANOUT: usize = 3;
/// Per-digest cooldown between repeated repair broadcasts.
const REPAIR_RETRY_COOLDOWN: Duration = Duration::from_secs(2);
/// Bounded historical leader index retained across `gc_depth` for late ABA leader recovery.
const LEADER_HISTORY_CAPACITY: usize = 4_096;
/// Stall duration before a node proactively asks peers for their highest quorum tip.
const SYNC_TIP_STALL_THRESHOLD: Duration = Duration::from_secs(2);
/// Minimum interval between outbound `SyncTipRequest` probes.
const SYNC_TIP_COOLDOWN: Duration = Duration::from_secs(2);
/// Number of random peers probed per `SyncTipRequest`.
const SYNC_TIP_FANOUT: usize = 2;

#[derive(Default)]
struct SavedVotes {
    votes: Vec<GrbcVote>,
    sent: usize,
}

#[derive(Default)]
struct FinishedParents {
    authors: BTreeMap<PublicKey, Digest>,
    stake: Stake,
}

struct PendingHeader {
    header: Header,
    stored: bool,
}

struct DeliveredGradeOne {
    block: Certificate,
    sequence: u64,
}

pub struct Core {
    /// The public key of this primary.
    name: PublicKey,
    /// The committee information.
    committee: Arc<Committee>,
    vote_verifier: SignatureVerifier,
    /// Fixed committee thresholds, computed once rather than for every vote.
    quorum_threshold: Stake,
    validity_threshold: Stake,
    /// The persistent storage.
    store: Store,
    /// Handles synchronization with other nodes and our workers.
    synchronizer: Synchronizer,
    /// Service to sign headers.
    signature_service: SignatureService,
    /// The current consensus round (used for cleanup).
    consensus_round: Arc<AtomicU64>,
    /// The depth of the garbage collector.
    gc_depth: Round,

    /// Receiver for dag messages (headers, votes, certificates).
    rx_primaries: Receiver<PrimaryMessage>,
    /// Compact metadata delivered after full proposal validation and storage.
    rx_proposals: Receiver<StoredProposalHeader>,
    in_flight: ProposalTracker,
    /// Pre-verified GRBC votes offloaded from network receiver tasks.
    rx_verified_votes: Option<Receiver<Vec<VerifiedGrbcVote>>>,
    verified_vote_batch: std::vec::IntoIter<VerifiedGrbcVote>,
    vote_prune: Option<Arc<VotePruneFilter>>,
    /// Unconsumed votes from one wire batch, retained across bounded bursts.
    vote_batch: std::vec::IntoIter<GrbcVote>,
    tx_votes: Sender<VoteDispatch>,
    tx_cert_requests: Sender<crate::helper::RepairRequest>,
    /// Output all certificates to the consensus layer.
    tx_consensus: ConsensusSender,
    /// Send valid a quorum of certificates' ids to the `Proposer` (along with their round).
    tx_proposer: Sender<ProposerMessage>,
    rx_consensus: Receiver<ConsensusCommand>,
    /// Forward actual commits to GC only after publishing local completion.
    tx_cleanup: tokio::sync::watch::Sender<Round>,

    /// The last garbage collected round.
    gc_round: Round,
    /// The authors of the last voted headers.
    last_voted: HashMap<Round, HashSet<PublicKey>>,
    votes_aggregators: HashMap<Digest, GrbcVotesAggregator>,
    /// Authenticated headers whose payload is available on our workers.
    proposal_headers: HashMap<Digest, Header>,
    validated: HashSet<Digest>,
    echo_parents: EchoParents,
    pending_headers: HashMap<Digest, PendingHeader>,
    metadata_waiters: HashMap<Digest, HashSet<Digest>>,
    // Only the Core publishes positions. Background reads return immutable,
    // authenticated headers and can complete in any order.
    queued_parent_reads: VecDeque<Digest>,
    // Includes queued and active reads; no repair fan-out while local lookup is pending.
    scheduled_parent_reads: HashSet<Digest>,
    parent_reads: JoinSet<(Digest, DagResult<Option<Header>>)>,
    last_ready: HashMap<Round, HashSet<PublicKey>>,
    local_votes: HashMap<Digest, SavedVotes>,
    /// Shared in-memory cache of local signed votes read by `Helper`.
    shared_local_votes: crate::helper::LocalVoteCache,
    /// Blocks whose compact completion marker has already been persisted via `process_committed`.
    committed_markers: HashMap<Digest, Round>,
    deferred_vote_blocks: usize,
    missing_proposals: HashMap<Digest, (Round, Instant)>,
    /// Per-digest timestamp of the last broadcast retry for `missing_proposals`.
    missing_retry_at: HashMap<Digest, Instant>,
    /// Per-digest timestamp of the last broadcast retry for `metadata_waiters`.
    edge_retry_at: HashMap<Digest, Instant>,
    /// Authenticated headers already handed to `HeaderWaiter` for worker batch sync.
    /// Prevents redundant `CertificatesRequest` storms and enables certified fast-forward.
    awaiting_payload: HashMap<Digest, Header>,
    /// Bounded historical index of `(round, author) -> block_digests` retained across `gc_round`
    /// so peers lagging beyond `gc_depth` can still recover historical leaders.
    leader_history: HashMap<(Round, PublicKey), Vec<Digest>>,
    leader_history_order: VecDeque<(Round, PublicKey)>,
    pending_votes: HashMap<Digest, Vec<VerifiedGrbcVote>>,
    /// Aggregates certificates to use as parents for new headers.
    accepted: BTreeMap<Round, BTreeMap<PublicKey, Digest>>,
    /// Separate from formally accepted blocks; used only to skip proposer rounds.
    finish_jump_parents: BTreeMap<Round, FinishedParents>,
    /// Whether the current parent round was published from local FINISH alone.
    refresh_finish_round: bool,
    /// Highest parent round published to the proposer.
    parent_round: Round,
    /// Highest authenticated round observed from headers or verified votes.
    highest_seen_round: Round,
    /// Last instant `parent_round` advanced (used to trigger `SyncTipRequest`).
    last_parent_advance: Instant,
    /// Last instant a `SyncTipRequest` probe was sent.
    last_sync_tip_at: Option<Instant>,
    /// Authors observed alive via authenticated headers, votes, or grade-1 records.
    observed_round_authors: HashSet<(Round, PublicKey)>,
    /// Shared hint telling `Proposer` when an observed leader is still missing from `parents`.
    leader_wait: LeaderWaitHint,
    /// Local records delivered after the ECHO quorum or READY relay threshold.
    grade_one_certificates: HashMap<Digest, DeliveredGradeOne>,
    /// Header IDs whose broadcast no longer needs local processing.
    completed: HashSet<Digest>,
    /// Accepted causal links, excluding virtual votes.
    causal_edges: HashMap<Digest, Vec<Digest>>,
    /// Sender only for small synchronization requests.
    network: ReliableSender,
    /// Keeps the cancel handlers of the messages we sent.
    cancel_handlers: HashMap<Round, Vec<CancelHandler>>,
}

impl Core {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        store: Store,
        synchronizer: Synchronizer,
        signature_service: SignatureService,
        consensus_round: Arc<AtomicU64>,
        gc_depth: Round,
        rx_primaries: Receiver<PrimaryMessage>,
        rx_verified_votes: Option<Receiver<Vec<VerifiedGrbcVote>>>,
        vote_prune: Option<Arc<VotePruneFilter>>,
        rx_proposals: Receiver<StoredProposalHeader>,
        in_flight: ProposalTracker,
        tx_votes: Sender<VoteDispatch>,
        tx_cert_requests: Sender<crate::helper::RepairRequest>,
        tx_consensus: ConsensusSender,
        tx_proposer: Sender<ProposerMessage>,
        leader_wait: LeaderWaitHint,
        shared_local_votes: crate::helper::LocalVoteCache,
        rx_consensus: Receiver<ConsensusCommand>,
        tx_cleanup: tokio::sync::watch::Sender<Round>,
    ) {
        synchronizer.edges.seed_genesis(&committee);
        tokio::spawn(async move {
            Self {
                name,
                quorum_threshold: committee.quorum_threshold(),
                validity_threshold: committee.validity_threshold(),
                vote_verifier: SignatureVerifier::new(committee.authorities.keys().copied()),
                committee: Arc::new(committee),
                store,
                synchronizer,
                signature_service,
                consensus_round,
                gc_depth,
                rx_primaries,
                rx_verified_votes,
                verified_vote_batch: Vec::new().into_iter(),
                vote_prune,
                rx_proposals,
                in_flight,
                vote_batch: Vec::new().into_iter(),
                tx_votes,
                tx_cert_requests,
                tx_consensus,
                tx_proposer,
                rx_consensus,
                tx_cleanup,
                gc_round: 0,
                last_voted: HashMap::with_capacity(2 * gc_depth as usize),
                votes_aggregators: HashMap::new(),
                proposal_headers: HashMap::new(),
                validated: HashSet::new(),
                echo_parents: EchoParents::default(),
                pending_headers: HashMap::new(),
                metadata_waiters: HashMap::new(),
                queued_parent_reads: VecDeque::new(),
                scheduled_parent_reads: HashSet::new(),
                parent_reads: JoinSet::new(),
                last_ready: HashMap::new(),
                local_votes: HashMap::new(),
                shared_local_votes,
                committed_markers: HashMap::new(),
                deferred_vote_blocks: 0,
                missing_proposals: HashMap::new(),
                missing_retry_at: HashMap::new(),
                edge_retry_at: HashMap::new(),
                awaiting_payload: HashMap::new(),
                leader_history: HashMap::new(),
                leader_history_order: VecDeque::new(),
                pending_votes: HashMap::new(),
                accepted: BTreeMap::new(),
                finish_jump_parents: BTreeMap::new(),
                refresh_finish_round: false,
                parent_round: 0,
                highest_seen_round: 0,
                last_parent_advance: Instant::now(),
                last_sync_tip_at: None,
                observed_round_authors: HashSet::new(),
                leader_wait,
                grade_one_certificates: HashMap::new(),
                completed: HashSet::new(),
                causal_edges: HashMap::new(),
                network: ReliableSender::new(),
                cancel_handlers: HashMap::with_capacity(2 * gc_depth as usize),
            }
            .run()
            .await;
        });
    }

    #[cfg(test)]
    async fn process_proposal(&mut self, proposal: Proposal) -> DagResult<()> {
        self.process_received_header(proposal.header).await
    }

    async fn process_received_header(&mut self, header: Header) -> DagResult<()> {
        let recovery = header.round < self.gc_round
            && self
                .synchronizer
                .edges
                .recovery_requested(&header.block_digest());
        if header.round < self.gc_round && !recovery {
            ensure!(
                self.synchronizer.edges.requested(&header.block_digest()),
                DagError::TooOld(header.id.clone(), header.round)
            );
            header.verify(&self.committee)?;
            return self
                .process_stored_proposal(StoredProposalHeader::Metadata(header))
                .await;
        }
        if self.grbc_finished(&header.id) || self.proposal_headers.contains_key(&header.id) {
            return Ok(());
        }
        let arrival = prepare_remote_header(
            header,
            &self.committee,
            &mut self.synchronizer,
            &mut self.store,
            None,
            recovery,
        )
        .await?;
        self.process_stored_proposal(arrival).await
    }

    async fn process_stored_proposal(&mut self, stored: StoredProposalHeader) -> DagResult<()> {
        let (header, stored, block_digest) = stored.enter_core();
        self.highest_seen_round = self.highest_seen_round.max(header.round);
        if header.round >= self.gc_round {
            self.observed_round_authors
                .insert((header.round, header.author));
        }
        self.record_leader_history(header.round, header.author, block_digest.clone(), false);
        if self.grbc_finished(&header.id) || self.proposal_headers.contains_key(&header.id) {
            self.awaiting_payload.remove(&block_digest);
            self.synchronizer.edges.finish_recovery(&block_digest);
            return Ok(());
        }
        let recovery = self.synchronizer.edges.recovery_requested(&block_digest)
            && header.round < self.gc_round;
        if header.round < self.gc_round
            && !recovery
            && !self.synchronizer.edges.requested(&block_digest)
        {
            return Ok(());
        }
        if stored {
            self.missing_proposals.remove(&block_digest);
            self.missing_retry_at.remove(&block_digest);
            self.awaiting_payload.remove(&block_digest);
        } else if header.round >= self.gc_round {
            self.awaiting_payload
                .insert(block_digest.clone(), header.clone());
            self.missing_proposals.remove(&block_digest);
            self.missing_retry_at.remove(&block_digest);
        }
        if let Some(pending) = self.pending_headers.get_mut(&block_digest) {
            pending.stored |= stored;
            return self.try_certified_fast_forward(&block_digest).await;
        }
        self.admit_header(block_digest.clone(), PendingHeader { header, stored })
            .await?;
        self.try_certified_fast_forward(&block_digest).await
    }

    // A digest authenticates the target's identity and round. Consult persisted
    // signed headers only on cache misses, including old weak-edge targets.
    async fn admit_header(&mut self, digest: Digest, candidate: PendingHeader) -> DagResult<()> {
        let header = &candidate.header;
        let recovery =
            header.round < self.gc_round && self.synchronizer.edges.recovery_requested(&digest);
        if self.proposal_headers.contains_key(&header.id)
            || (header.round < self.gc_round
                && !recovery
                && !self.synchronizer.edges.requested(&digest))
        {
            return Ok(());
        }
        let edges = self.synchronizer.edges.clone();
        let virtual_leader_targets = match edges.check_and_register(
            &digest,
            header,
            &self.committee,
            self.quorum_threshold,
        )? {
            crate::edge_metadata::EdgeCheck::Verified {
                virtual_leader_targets,
            } => virtual_leader_targets,
            crate::edge_metadata::EdgeCheck::Missing(missing) => {
                for dependency in missing {
                    if recovery {
                        edges.request_recovery(&dependency);
                    }
                    if edges.request_if_missing(&dependency)
                        && !self.pending_headers.contains_key(&dependency)
                        && self.scheduled_parent_reads.insert(dependency.clone())
                    {
                        self.queued_parent_reads.push_back(dependency.clone());
                    }
                    self.metadata_waiters
                        .entry(dependency)
                        .or_default()
                        .insert(digest.clone());
                }
                self.pending_headers.insert(digest, candidate);
                return Ok(());
            }
        };
        if !candidate.stored || (header.round < self.gc_round && !recovery) {
            return Ok(());
        }
        let header = candidate.header;
        edges.finish_recovery(&digest);
        if !recovery {
            self.echo_parents.observed(digest.clone(), header.round);
            self.proposal_headers
                .insert(header.id.clone(), header.clone());
        }
        let message = if recovery {
            ConsensusMessage::Recovered(header.clone(), virtual_leader_targets)
        } else {
            ConsensusMessage::Observed(header.clone(), virtual_leader_targets)
        };
        self.tx_consensus
            .send(message)
            .await
            .expect("Failed to send observed proposal");
        if recovery {
            return Ok(());
        }
        if let Some(votes) = self.pending_votes.remove(&header.id) {
            for vote in votes {
                // Arrival resolves this header ID, including repair requests
                // created by signed votes with inconsistent round/origin fields.
                let vote_digest = vote.block_digest();
                self.missing_proposals.remove(&vote_digest);
                self.missing_retry_at.remove(&vote_digest);
                // Invalid buffered metadata must not crash the primary or discard
                // the remaining valid votes in the same queue.
                if let Err(error) = self.record_vote(&vote) {
                    warn!("Ignoring invalid buffered GRBC vote: {}", error);
                }
            }
        }
        self.process_header(&header).await
    }

    async fn resume_metadata_waiters(&mut self) -> DagResult<()> {
        let mut children = HashSet::new();
        for digest in self.synchronizer.edges.take_arrivals() {
            if let Some(waiters) = self.metadata_waiters.remove(&digest) {
                children.extend(waiters);
            }
        }
        for id in children {
            if let Some(header) = self.pending_headers.remove(&id) {
                match self.admit_header(id, header).await {
                    Err(error @ DagError::StoreError(_)) => return Err(error),
                    Err(error) => warn!("Ignoring invalid repaired proposal: {}", error),
                    Ok(()) => {}
                }
            }
        }
        Ok(())
    }

    fn start_parent_reads(&mut self) {
        while self.parent_reads.len() < self.committee.size() {
            let digest = match self.queued_parent_reads.pop_front() {
                Some(digest) => digest,
                None => break,
            };
            if !self.synchronizer.edges.requested(&digest)
                || !self.metadata_waiters.contains_key(&digest)
                || self.pending_headers.contains_key(&digest)
            {
                self.scheduled_parent_reads.remove(&digest);
                continue;
            }
            let mut store = self.store.clone();
            let committee = Arc::clone(&self.committee);
            self.parent_reads.spawn(async move {
                let read = async {
                    let parent = crate::proposal_store::load_proposal(&mut store, &digest).await?;
                    if let Some(header) = &parent {
                        ensure!(
                            header.block_digest() == digest,
                            DagError::MalformedHeader(header.id.clone())
                        );
                        header.verify(&committee)?;
                    }
                    Ok(parent)
                }
                .await;
                (digest, read)
            });
        }
    }

    async fn finish_parent_read(
        &mut self,
        digest: Digest,
        read: DagResult<Option<Header>>,
    ) -> DagResult<()> {
        self.scheduled_parent_reads.remove(&digest);
        let parent = read?;
        if !self.synchronizer.edges.requested(&digest) {
            return Ok(());
        }
        let child = self
            .metadata_waiters
            .get(&digest)
            .and_then(|ids| ids.iter().find_map(|id| self.pending_headers.get(id)));
        let (round, peer) = match child {
            Some(child) => (
                child.header.round,
                (child.header.author != self.name).then_some(child.header.author),
            ),
            None => return Ok(()),
        };
        if let Some(parent) = parent {
            self.process_stored_proposal(StoredProposalHeader::Metadata(parent))
                .await?;
        } else if !self.pending_headers.contains_key(&digest) {
            self.request_proposals(vec![digest], round, peer);
        }
        Ok(())
    }

    /// Count a fresh authenticated vote and report only threshold crossings.
    /// Proposal arrival rechecks votes collected before the proposal was verified.
    fn record_vote(&mut self, vote: &VerifiedGrbcVote) -> DagResult<bool> {
        let header = self
            .proposal_headers
            .get(&vote.id)
            .ok_or_else(|| DagError::MalformedHeader(vote.id.clone()))?;
        let state = self
            .votes_aggregators
            .entry(header.id.clone())
            .or_insert_with(GrbcVotesAggregator::new);
        let previous = match vote.phase {
            GrbcPhase::Echo => state.echo_weight,
            GrbcPhase::Ready => state.ready_weight,
        };
        if !state.append(vote, &self.committee, header)? {
            return Ok(false);
        }
        let echo_quorum = state.echo_weight >= self.quorum_threshold
            || state.ready_weight >= self.validity_threshold;
        let crossed = match vote.phase {
            GrbcPhase::Echo => {
                previous < self.quorum_threshold && state.echo_weight >= self.quorum_threshold
            }
            GrbcPhase::Ready => {
                (previous < self.validity_threshold
                    && state.ready_weight >= self.validity_threshold)
                    || (previous < self.quorum_threshold
                        && state.ready_weight >= self.quorum_threshold)
            }
        };
        if echo_quorum {
            if let Some(prune) = &self.vote_prune {
                prune.mark_echo_done(&header.id, header.round);
            }
        }
        Ok(crossed)
    }

    async fn save_local_vote(&mut self, vote: GrbcVote) -> DagResult<()> {
        let digest = vote.block_digest();
        let saved = self.local_votes.entry(digest.clone()).or_default();
        if saved.votes.iter().any(|v| v.phase == vote.phase) {
            return Ok(());
        }
        let already_pending = saved.sent < saved.votes.len();
        saved.votes.push(vote.clone());
        self.shared_local_votes.record(digest, vote.clone());
        if !already_pending && self.deferred_vote_blocks != 0 {
            self.deferred_vote_blocks += 1;
        } else if !already_pending {
            match self.tx_votes.try_send(VoteDispatch {
                requestor: None,
                votes: vec![vote],
            }) {
                Ok(()) => saved.sent += 1,
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    self.deferred_vote_blocks += 1
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("Vote sender stopped")
                }
            }
        }
        Ok(())
    }

    // A stalled vote stays in the existing repair cache, with at most two
    // signed phases per round and author. Reserve capacity in the run loop so
    // peer work cannot hold up a later stored-header callback.
    fn dispatch_saved_votes(&mut self, permit: tokio::sync::mpsc::Permit<'_, VoteDispatch>) {
        let saved = self
            .local_votes
            .values_mut()
            .find(|saved| saved.sent < saved.votes.len())
            .expect("Missing deferred vote");
        permit.send(VoteDispatch {
            requestor: None,
            votes: saved.votes[saved.sent..].to_vec(),
        });
        saved.sent = saved.votes.len();
        self.deferred_vote_blocks -= 1;
    }

    async fn process_consensus_command(&mut self, command: ConsensusCommand) -> DagResult<()> {
        match command {
            ConsensusCommand::FetchBlocks(round, digests) => {
                let mut missing = Vec::with_capacity(digests.len());
                for digest in digests {
                    self.synchronizer.edges.request_recovery(&digest);
                    if !self.awaiting_payload.contains_key(&digest)
                        && !self.pending_headers.contains_key(&digest)
                        && !self.echo_parents.is_finished(&digest)
                    {
                        missing.push(digest);
                    }
                }
                for chunk in missing.chunks(128) {
                    self.request_proposals(chunk.to_vec(), round, None);
                }
            }
            ConsensusCommand::Accepted(blocks) => {
                let mut dirty = BTreeSet::new();
                for block in blocks {
                    let round = block.round();
                    if round >= self.gc_round && self.record_accepted(block) {
                        dirty.insert(round);
                    }
                }
                for round in dirty {
                    self.publish_parent_set(round).await;
                }
            }
            ConsensusCommand::Cleanup(block) => self.process_committed(vec![block]).await?,
            ConsensusCommand::CleanupBatch(blocks) => self.process_committed(blocks).await?,
            ConsensusCommand::AbaBroadcast(_) => {
                unreachable!("ABA broadcasts use the dedicated broadcaster")
            }
            ConsensusCommand::LeaderRequest(round, leader) => {
                let addresses = self
                    .committee
                    .others_primaries(&self.name)
                    .iter()
                    .map(|(_, x)| x.primary_to_primary)
                    .collect();
                let request = PrimaryMessage::LeaderRequest(round, leader, self.name);
                let bytes =
                    bincode::serialize(&request).expect("Failed to serialize leader request");
                // The request is retried by its originating protocol timer.
                let (handlers, _) = try_broadcast(&mut self.network, addresses, Bytes::from(bytes));
                self.cancel_handlers
                    .entry(round)
                    .or_default()
                    .extend(handlers);
            }
        }
        Ok(())
    }

    /// Publish actual commit records to readers and advance the storage cleanup watermark.
    async fn process_committed(&mut self, blocks: Vec<Certificate>) -> DagResult<()> {
        let mut notifications = Vec::new();
        let mut commit_writes = Vec::new();
        for block in &blocks {
            let header = &block.header;
            let digest = block.digest();
            self.awaiting_payload.remove(&digest);
            self.synchronizer.edges.finish_recovery(&digest);
            // Usually Core already observed this header. The store fallback
            // also covers a stored result still waiting for Core registration.
            ensure!(
                block.votes.is_empty(),
                DagError::MalformedHeader(header.id.clone())
            );
            if let Some(stored) = self.proposal_headers.get(&header.id) {
                ensure!(
                    stored == header,
                    DagError::MalformedHeader(header.id.clone())
                );
            } else {
                let bytes = self
                    .store
                    .read(crate::messages::proposal_header_key(&digest))
                    .await?
                    .ok_or_else(|| DagError::MalformedHeader(header.id.clone()))?;
                let stored: Header = bincode::deserialize(&bytes)?;
                ensure!(
                    stored == *header,
                    DagError::MalformedHeader(header.id.clone())
                );
            }
            if !self.completed.contains(&header.id)
                && !self.committed_markers.contains_key(&digest)
            {
                commit_writes.push((digest.to_vec(), vec![1]));
                if header.round >= self.gc_round {
                    self.committed_markers.insert(digest.clone(), header.round);
                }
            }
            notifications.push((digest, header.id.clone()));
        }
        if !commit_writes.is_empty() {
            self.store.write_batch(commit_writes).await;
        }
        self.synchronizer.committed(notifications).await;
        let round = blocks.iter().map(Certificate::round).max().unwrap_or(0);
        if self.consensus_round.fetch_max(round, Ordering::Relaxed) < round {
            self.tx_cleanup.send_replace(round);
        }
        Ok(())
    }

    fn record_leader_history(
        &mut self,
        round: Round,
        author: PublicKey,
        digest: Digest,
        fix_unique: bool,
    ) {
        if round == 0 {
            return;
        }
        let key = (round, author);
        if let Some(existing) = self.leader_history.get_mut(&key) {
            if fix_unique {
                existing.clear();
                existing.push(digest);
            } else if !existing.contains(&digest) && existing.len() < 4 {
                existing.push(digest);
            }
            return;
        }
        self.leader_history.insert(key, vec![digest]);
        self.leader_history_order.push_back(key);
        if self.leader_history_order.len() > LEADER_HISTORY_CAPACITY {
            if let Some(oldest) = self.leader_history_order.pop_front() {
                self.leader_history.remove(&oldest);
            }
        }
    }

    async fn process_leader_request(
        &mut self,
        round: Round,
        leader: PublicKey,
        requestor: PublicKey,
    ) -> DagResult<()> {
        if self.committee.primary(&requestor).is_err() {
            return Ok(());
        }
        let mut digests: Vec<_> = self
            .leader_headers(round, leader)
            .into_iter()
            .map(|header| {
                Certificate {
                    header,
                    votes: Vec::new(),
                }
                .digest()
            })
            .collect();
        if digests.is_empty() {
            if let Some(historical) = self.leader_history.get(&(round, leader)) {
                digests = historical.clone();
            }
        }
        if !digests.is_empty() {
            // The requestor retries leader recovery while the header is missing.
            match self
                .tx_cert_requests
                .try_send(crate::helper::RepairRequest::Proposals(digests, requestor))
            {
                Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    panic!("Repair helper stopped")
                }
            }
        }
        Ok(())
    }

    fn leader_headers(&self, round: Round, leader: PublicKey) -> Vec<Header> {
        if let Some(block) = self
            .grade_one_certificates
            .values()
            .map(|record| &record.block)
            .find(|block| block.round() == round && block.origin() == leader)
        {
            return self
                .proposal_headers
                .get(&block.header.id)
                .cloned()
                .into_iter()
                .collect();
        }
        // Before READY, return every known variant instead of an arbitrary
        // HashMap entry. Peers still have to collect their own signed votes.
        self.proposal_headers
            .values()
            .filter(|h| h.round == round && h.author == leader)
            .cloned()
            .collect()
    }

    async fn process_header(&mut self, header: &Header) -> DagResult<()> {
        debug!("Processing {:?}", header);
        if self.grbc_finished(&header.id) || !self.proposal_headers.contains_key(&header.id) {
            return Ok(());
        }
        self.validated.insert(header.id.clone());
        if !self
            .last_voted
            .get(&header.round)
            .map_or(false, |set| set.contains(&header.author))
            && self.echo_parents.can_echo(header)
        {
            self.last_voted
                .entry(header.round)
                .or_default()
                .insert(header.author);
            let vote = VerifiedGrbcVote::new(
                header,
                self.name,
                GrbcPhase::Echo,
                &mut self.signature_service,
            )
            .await;
            self.record_vote(&vote)?;
            self.save_local_vote(vote.into_vote()).await?;
        }
        self.evaluate_grbc(header).await
    }

    /// Check already-verified state to skip duplicate or post-quorum votes
    /// before paying for Ed25519 verification. Only authenticated state is
    /// consulted, so forged votes can never suppress genuine ones.
    fn is_redundant_vote(&self, vote: &GrbcVote) -> bool {
        if self.grbc_finished(&vote.id) {
            return true;
        }
        if let Some(state) = self.votes_aggregators.get(&vote.id) {
            if state.contains(vote.phase, &vote.author) {
                return true;
            }
            if vote.phase == GrbcPhase::Echo
                && (state.echo_weight >= self.quorum_threshold
                    || state.ready_weight >= self.validity_threshold)
            {
                return true;
            }
        }
        if !self.proposal_headers.contains_key(&vote.id) {
            if let Some(pending) = self.pending_votes.get(&vote.id) {
                if pending
                    .iter()
                    .any(|v| v.author == vote.author && v.phase == vote.phase)
                {
                    return true;
                }
            }
        }
        false
    }

    async fn process_grbc_vote(&mut self, vote: GrbcVote) -> DagResult<()> {
        // Terminal instances cannot gain weight or trigger repair. No untrusted
        // vote fields are applied when dropping this obsolete message.
        if self.grbc_finished(&vote.id) {
            return Ok(());
        }
        if vote.round < self.gc_round {
            return self.historical_ready(vote).await;
        }
        if self.is_redundant_vote(&vote) {
            return Ok(());
        }
        let vote = VerifiedGrbcVote::verify(vote, &self.committee, &self.vote_verifier)?;
        self.apply_verified_grbc_vote(vote).await
    }

    async fn apply_verified_grbc_vote(&mut self, vote: VerifiedGrbcVote) -> DagResult<()> {
        self.highest_seen_round = self.highest_seen_round.max(vote.round);
        if vote.round >= self.gc_round {
            self.observed_round_authors.insert((vote.round, vote.origin));
        }
        if self.is_redundant_vote(&vote) {
            return Ok(());
        }
        if !self.proposal_headers.contains_key(&vote.id) {
            let digest = vote.block_digest();
            let pending = self.pending_votes.entry(vote.id.clone()).or_default();
            if pending
                .iter()
                .any(|v| v.author == vote.author && v.phase == vote.phase)
            {
                return Ok(());
            }
            let is_ready = vote.phase == GrbcPhase::Ready;
            pending.push(vote.clone());
            if is_ready {
                self.try_certified_fast_forward(&digest).await?;
                if self.proposal_headers.contains_key(&vote.id) {
                    return Ok(());
                }
            }
            if self.awaiting_payload.contains_key(&digest)
                || self
                    .pending_headers
                    .get(&digest)
                    .map_or(false, |entry| entry.stored)
            {
                return Ok(());
            }
            let first = match self.missing_proposals.entry(digest.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert((vote.round, Instant::now()));
                    true
                }
                std::collections::hash_map::Entry::Occupied(_) => false,
            };
            if first && !self.in_flight.contains(&digest) {
                // A correct voter already has the authenticated header. Try it
                // first; the existing retry path queries a bounded peer subset.
                self.request_proposals(vec![digest], vote.round, Some(vote.author));
            }
            return Ok(());
        }
        if self.record_vote(&vote)? && self.validated.contains(&vote.id) {
            // Borrow metadata when counting; clone the full header only when
            // a validated instance crosses a threshold that can advance GRBC.
            let header = self.proposal_headers[&vote.id].clone();
            self.evaluate_grbc(&header).await?;
        }
        Ok(())
    }

    /// Protocol 1 + Protocol 2: When a lagging node holds an authenticated header at
    /// `round >= parent_round + 2` (or an active jumped round) backed by a `2f+1`
    /// verified READY quorum (`FinishCert`), bypass intermediate edge-metadata recursion
    /// and advance `finish_jump_parents` / `echo_parents` immediately without blocking
    /// on slow historical worker batches. Local Consensus delivery (`Observed`/`GradeOne`/
    /// `GradeTwo`) and local voting still strictly require `Stored(header)` from HeaderWaiter.
    async fn try_certified_fast_forward(&mut self, block_digest: &Digest) -> DagResult<()> {
        let header = match self
            .awaiting_payload
            .get(block_digest)
            .or_else(|| self.pending_headers.get(block_digest).map(|p| &p.header))
        {
            Some(header) => header.clone(),
            None => return Ok(()),
        };
        if header.round < self.gc_round
            || self.completed.contains(&header.id)
            || self.proposal_headers.contains_key(&header.id)
        {
            return Ok(());
        }
        let is_jump_round = header.round >= self.parent_round.saturating_add(2)
            || (header.round == self.parent_round && self.refresh_finish_round);
        if !is_jump_round {
            return Ok(());
        }
        let ready_weight: Stake = match self.pending_votes.get(&header.id) {
            Some(votes) => {
                let mut voters = HashSet::new();
                votes
                    .iter()
                    .filter(|v| {
                        v.phase == GrbcPhase::Ready
                            && v.round == header.round
                            && v.origin == header.author
                            && v.id == header.id
                            && voters.insert(v.author)
                    })
                    .map(|v| self.committee.stake(&v.author))
                    .sum()
            }
            None => 0,
        };
        if ready_weight < self.quorum_threshold {
            return Ok(());
        }

        // Protocol 2: Exempt certified tip blocks from recursive intermediate edge checks.
        self.synchronizer
            .edges
            .register_certified(block_digest, &header);

        let removed_pending = self.pending_headers.remove(block_digest);
        if let Some(ref pending) = removed_pending {
            for dep in pending
                .header
                .parents
                .iter()
                .chain(&pending.header.weak_edges)
                .chain(&pending.header.virtual_edges)
            {
                if let Some(waiters) = self.metadata_waiters.get_mut(dep) {
                    waiters.remove(block_digest);
                    if waiters.is_empty() {
                        self.metadata_waiters.remove(dep);
                        self.edge_retry_at.remove(dep);
                    }
                }
            }
        }

        if let Some(pending) = removed_pending {
            if pending.stored {
                return self.admit_header(block_digest.clone(), pending).await;
            }
        }

        // Protocol 1: Unlock ECHO for `header.round + 1` and feed `finish_jump_parents`
        // so the lagging node can jump straight to the live tip once a quorum is certified.
        self.echo_parents.finish(block_digest.clone(), header.round);
        let row = self.finish_jump_parents.entry(header.round).or_default();
        if let std::collections::btree_map::Entry::Vacant(slot) = row.authors.entry(header.author) {
            slot.insert(block_digest.clone());
            row.stake += self.committee.stake(&header.author);
        }
        if row.stake >= self.quorum_threshold {
            self.publish_parent_set(header.round).await;
        }
        Ok(())
    }

    async fn flush_vote_burst(&mut self, pending: &mut Vec<GrbcVote>) -> DagResult<()> {
        if pending.is_empty() {
            return Ok(());
        }
        let batch = std::mem::take(pending);
        for verified in VerifiedGrbcVote::verify_batch(batch, &self.committee, &self.vote_verifier) {
            match verified {
                Ok(vote) => match self.apply_verified_grbc_vote(vote).await {
                    Err(error @ DagError::StoreError(_)) => return Err(error),
                    Err(error) => warn!("Ignoring primary message: {}", error),
                    Ok(()) => (),
                },
                Err(error) => warn!("Ignoring primary message: {}", error),
            }
        }
        Ok(())
    }

    async fn evaluate_grbc(&mut self, header: &Header) -> DagResult<()> {
        if self.grbc_finished(&header.id) || !self.validated.contains(&header.id) {
            return Ok(());
        }
        let state = match self.votes_aggregators.get(&header.id) {
            Some(state) => state,
            None => return Ok(()),
        };
        let ready = state.echo_weight >= self.quorum_threshold
            || state.ready_weight >= self.validity_threshold;
        if ready
            && self
                .last_ready
                .entry(header.round)
                .or_default()
                .insert(header.author)
        {
            let vote = VerifiedGrbcVote::new(
                header,
                self.name,
                GrbcPhase::Ready,
                &mut self.signature_service,
            )
            .await;
            self.record_vote(&vote)?;
            // Publish local READY before enqueueing the outbound vote. The
            // independent sender needs no later Core iteration to flush it.
            self.deliver_grade_one(header).await?;
            self.save_local_vote(vote.into_vote()).await?;
        }
        let finished = self
            .votes_aggregators
            .get(&header.id)
            .map_or(false, |state| state.ready_weight >= self.quorum_threshold);
        if finished {
            let block = Certificate {
                header: header.clone(),
                votes: Vec::new(),
            };
            if !self.grbc_finished(&header.id) {
                self.process_certificate(block).await?;
            }
        }
        Ok(())
    }

    fn grbc_finished(&self, id: &Digest) -> bool {
        self.completed.contains(id)
    }

    async fn deliver_grade_one(&mut self, header: &Header) -> DagResult<u64> {
        let block = Certificate {
            header: header.clone(),
            votes: Vec::new(),
        };
        let digest = block.digest();
        if let Some(record) = self.grade_one_certificates.get(&digest) {
            return Ok(record.sequence);
        }
        let sequence = self
            .tx_consensus
            .grade_one(block.clone())
            .await
            .expect("Failed to deliver READY");
        if header.round >= self.gc_round {
            self.observed_round_authors
                .insert((header.round, header.author));
        }
        self.record_leader_history(header.round, header.author, digest.clone(), true);
        self.grade_one_certificates
            .insert(digest, DeliveredGradeOne { block, sequence });
        if header.round == self.parent_round {
            self.publish_parent_set(header.round).await;
        }
        Ok(sequence)
    }

    async fn process_certificate(&mut self, block: Certificate) -> DagResult<()> {
        // This legacy-named function accepts LOCAL completion records only.
        // Completion must satisfy our own READY count.
        // Compare the entire cached authenticated header, including its body.
        // ID-only matching would allow a mutated internal record to bypass checks.
        ensure!(
            self.proposal_headers.get(&block.header.id) == Some(&block.header),
            DagError::MalformedHeader(block.header.id.clone())
        );
        ensure!(
            block.votes.is_empty()
                && self.validated.contains(&block.header.id)
                && self
                    .votes_aggregators
                    .get(&block.header.id)
                    .map_or(false, |s| s.ready_weight >= self.quorum_threshold),
            DagError::CertificateRequiresQuorum
        );
        if self.completed.contains(&block.header.id) {
            return Ok(());
        }
        let required_one = self.deliver_grade_one(&block.header).await?;
        if self.record_completed(&block).await? {
            debug!("GRBC grade 2 delivered for {:?}", block);
            self.tx_consensus
                .grade_two(block.clone(), required_one)
                .await
                .expect("Failed to send grade-2 certificate to consensus");
            self.on_local_finish(&block).await;
        }
        Ok(())
    }

    fn request_proposals(&mut self, digests: Vec<Digest>, round: Round, peer: Option<PublicKey>) {
        self.send_repair_request(
            PrimaryMessage::CertificatesRequest(digests, self.name),
            round,
            peer,
        );
    }

    fn send_repair_request(
        &mut self,
        message: PrimaryMessage,
        round: Round,
        peer: Option<PublicKey>,
    ) {
        let mut addresses: Vec<_> = self
            .committee
            .others_primaries(&self.name)
            .iter()
            .filter(|(name, _)| peer.map_or(true, |peer| peer == *name))
            .map(|(_, authority)| authority.primary_to_primary)
            .collect();
        if peer.is_none() && addresses.len() > REPAIR_FANOUT {
            addresses.shuffle(&mut rand::thread_rng());
            addresses.truncate(REPAIR_FANOUT);
        }
        let bytes = bincode::serialize(&message).expect("Failed to serialize proposal request");
        // The request is retried by its originating protocol timer.
        let (handlers, _) = try_broadcast(&mut self.network, addresses, Bytes::from(bytes));
        self.cancel_handlers
            .entry(round)
            .or_default()
            .extend(handlers);
    }

    fn send_repair_request_to_random_peers(
        &mut self,
        message: PrimaryMessage,
        round: Round,
        fanout: usize,
    ) {
        let mut addresses: Vec<_> = self
            .committee
            .others_primaries(&self.name)
            .iter()
            .map(|(_, authority)| authority.primary_to_primary)
            .collect();
        if addresses.len() > fanout {
            addresses.shuffle(&mut rand::thread_rng());
            addresses.truncate(fanout);
        }
        if addresses.is_empty() {
            return;
        }
        let bytes = bincode::serialize(&message).expect("Failed to serialize sync request");
        let (handlers, _) = try_broadcast(&mut self.network, addresses, Bytes::from(bytes));
        self.cancel_handlers
            .entry(round)
            .or_default()
            .extend(handlers);
    }

    async fn record_completed(&mut self, block: &Certificate) -> DagResult<bool> {
        if self.completed.contains(&block.header.id) {
            return Ok(false);
        }
        let digest = block.digest();
        self.awaiting_payload.remove(&digest);
        if self.committed_markers.remove(&digest).is_none() {
            self.store.write(digest.to_vec(), vec![1]).await;
        }
        self.echo_parents.finish(digest, block.round());
        self.echo_parents.forget_child(&block.header);
        if block.round() >= self.gc_round {
            self.completed.insert(block.header.id.clone());
            if let Some(prune) = &self.vote_prune {
                prune.mark_finished(&block.header.id, block.round());
            }
        }
        Ok(true)
    }

    fn record_accepted(&mut self, block: Certificate) -> bool {
        let digest = block.digest();
        let slot = self
            .accepted
            .entry(block.round())
            .or_default()
            .entry(block.origin());
        if let std::collections::btree_map::Entry::Vacant(first) = slot {
            first.insert(digest.clone());
            self.causal_edges.insert(
                digest,
                block
                    .header
                    .parents
                    .into_iter()
                    .chain(block.header.weak_edges)
                    .collect(),
            );
            return true;
        }
        false
    }

    async fn on_local_finish(&mut self, block: &Certificate) {
        let round = block.round();
        if round < self.gc_round || round < self.parent_round {
            return;
        }
        // Once a FINISH quorum has been used for a jump, keep that round's
        // parent set usable for refreshes until formal admission catches up.
        let refresh = round == self.parent_round;
        let jumped = refresh && self.refresh_finish_round;
        if jumped || round.saturating_sub(self.parent_round) >= 2 {
            let row = self.finish_jump_parents.entry(round).or_default();
            if let std::collections::btree_map::Entry::Vacant(slot) =
                row.authors.entry(block.origin())
            {
                slot.insert(block.digest());
                row.stake += self.committee.stake(&block.origin());
            }
            if row.stake >= self.quorum_threshold {
                self.publish_parent_set(round).await;
            }
        } else if refresh {
            self.publish_parent_set(round).await;
        }
    }

    async fn publish_parent_set(&mut self, round: Round) {
        if round < self.gc_round || round < self.parent_round {
            return;
        }
        let accepted = self.accepted.get(&round);
        let quorum = self.quorum_threshold;
        let formal = accepted.filter(|row| {
            row.keys()
                .map(|name| self.committee.stake(name))
                .sum::<Stake>()
                >= quorum
        });
        let row = if let Some(row) = formal {
            row
        } else {
            let gap = round - self.parent_round;
            if gap == 1 || (gap == 0 && !self.refresh_finish_round) {
                return;
            }
            match self.finish_jump_parents.get(&round) {
                Some(finished) if finished.stake >= quorum => &finished.authors,
                _ => return,
            }
        };
        let parents: Vec<_> = row.values().cloned().collect();
        let bound = self.committee.size().saturating_sub(1) / 3;
        let mut virtual_edges: Vec<_> = self
            .grade_one_certificates
            .iter()
            .filter(|(_, record)| {
                let block = &record.block;
                block.round() == round
                    && !row.contains_key(&block.origin())
                    && !self.completed.contains(&block.header.id)
            })
            .map(|(digest, _)| digest.clone())
            .collect();
        virtual_edges.sort_unstable();
        virtual_edges.truncate(bound);
        // Only causal edges contribute to reachability. A vertex referenced
        // elsewhere in the DAG may still be unreachable from these parents.
        let weak_edges = if self.accepted.range(..round).next().is_some() {
            let mut reachable: HashSet<&Digest> = HashSet::new();
            let mut visit: Vec<&Digest> = parents.iter().collect();
            while let Some(digest) = visit.pop() {
                if reachable.insert(digest) {
                    if let Some(edges) = self.causal_edges.get(digest) {
                        visit.extend(edges.iter());
                    } else if formal.is_none() {
                        // A newly selected FINISH parent can precede its Accepted
                        // notification. Its verified header still names its causal history.
                        if let Some(record) = self.grade_one_certificates.get(digest) {
                            let block = &record.block;
                            visit.extend(
                                block
                                    .header
                                    .parents
                                    .iter()
                                    .chain(&block.header.weak_edges),
                            );
                        } else if let Some(header) = self.awaiting_payload.get(digest) {
                            visit.extend(header.parents.iter().chain(&header.weak_edges));
                        }
                    }
                }
            }
            self.accepted
                .range(..round)
                .flat_map(|(_, row)| row.values())
                .filter(|digest| !reachable.contains(*digest))
                .take(bound)
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        self.refresh_finish_round = formal.is_none();
        if round > self.parent_round {
            #[cfg(feature = "benchmark")]
            if formal.is_none() {
                let accepted_count = accepted.map_or(0, |blocks| {
                    row.iter()
                        .filter(|&(author, digest)| blocks.get(author) == Some(digest))
                        .count()
                });
                log::info!("Benchmark GradeTwo proposer jump from_parent {} parent {} strong {} accepted {}", self.parent_round, round, row.len(), accepted_count);
            }
            let from = self.parent_round + 1;
            let to = round + 1;
            let advance = if round > from {
                ConsensusMessage::ProposerJump { from, to }
            } else {
                ConsensusMessage::RoundAdvanced(to)
            };
            self.parent_round = round;
            self.last_parent_advance = Instant::now();
            self.tx_consensus
                .send(advance)
                .await
                .expect("Failed to notify consensus of round advancement");
        }
        // With 1-round piggybacked coin leader election, round `round`'s leader is
        // revealed only after 2f+1 round-(round+1) headers arrive, so never hold
        // proposals waiting for a pre-known leader.
        self.leader_wait.update(round, false);
        self.tx_proposer
            .send((parents, weak_edges, virtual_edges, round))
            .await
            .expect("Failed to send GRBC edges to proposer");
    }

    async fn process_primary_message(&mut self, message: PrimaryMessage) -> DagResult<()> {
        match message {
            PrimaryMessage::Header(header) => self.process_received_header(header).await,
            PrimaryMessage::GrbcVote(vote) => self.process_grbc_vote(vote).await,
            PrimaryMessage::Consensus(message) => {
                message.verify(&self.committee)?;
                let batch = bincode::deserialize::<Vec<Vec<u8>>>(&message.payload)
                    .map_err(DagError::SerializationError)?;
                self.tx_consensus
                    .send(ConsensusMessage::AbaBatch(message.author, batch))
                    .await
                    .expect("Failed to deliver ABA batch");
                Ok(())
            }
            PrimaryMessage::LeaderRequest(round, leader, requestor) => {
                self.process_leader_request(round, leader, requestor).await
            }
            PrimaryMessage::SyncTipRequest(peer_round, requestor) => {
                self.process_sync_tip_request(peer_round, requestor)
            }
            PrimaryMessage::SyncTipResponse(tip_round, digests, ready_votes) => {
                self.process_sync_tip_response(tip_round, digests, ready_votes)
                    .await
            }
            _ => panic!("Unexpected core message"),
        }
    }

    // Each outer wake serves these three FIFO inputs once, including wakes
    // from repair or dependency I/O. Pass through the item already consumed
    // by select so it cannot be overtaken by the next item on its channel.
    async fn service_ready_inputs(
        &mut self,
        mut first: Option<PrimaryMessage>,
        stored: Option<StoredProposalHeader>,
        command: Option<ConsensusCommand>,
    ) -> DagResult<()> {
        if self.queued_parent_reads.len() < crate::primary::CHANNEL_CAPACITY {
            if let Some(stored) = stored.or_else(|| self.rx_proposals.try_recv().ok()) {
                match self.process_stored_proposal(stored).await {
                    Err(error @ DagError::StoreError(_)) => return Err(error),
                    Err(error) => warn!("Ignoring stored proposal: {}", error),
                    Ok(()) => (),
                }
            }
        }
        if let Some(command) = command.or_else(|| self.rx_consensus.try_recv().ok()) {
            match self.process_consensus_command(command).await {
                Err(error @ DagError::StoreError(_)) => return Err(error),
                Err(error) => warn!("Ignoring consensus command: {}", error),
                Ok(()) => (),
            }
        }
        for _ in 0..VERIFIED_VOTES_PER_TURN {
            let vote = match self.verified_vote_batch.next() {
                Some(vote) => vote,
                None => match self
                    .rx_verified_votes
                    .as_mut()
                    .and_then(|rx| rx.try_recv().ok())
                {
                    Some(batch) => {
                        self.verified_vote_batch = batch.into_iter();
                        match self.verified_vote_batch.next() {
                            Some(vote) => vote,
                            None => continue,
                        }
                    }
                    None => break,
                },
            };
            match self.apply_verified_grbc_vote(vote).await {
                Err(error @ DagError::StoreError(_)) => return Err(error),
                Err(error) => warn!("Ignoring primary message: {}", error),
                Ok(()) => (),
            }
        }
        // Count both envelopes and individual votes. Drain a wire batch
        // before accepting the next frame on the same channel, batch-verifying
        // contiguous active GRBC votes together via Ed25519 batch verification.
        let mut vote_burst: Vec<GrbcVote> = Vec::with_capacity(NETWORK_WORK_PER_TURN);
        let mut drained = false;
        for _ in 0..NETWORK_WORK_PER_TURN {
            let message = match self.vote_batch.next() {
                Some(vote) => PrimaryMessage::GrbcVote(vote),
                None => match first.take().or_else(|| self.rx_primaries.try_recv().ok()) {
                    Some(message) => message,
                    None => {
                        drained = true;
                        break;
                    }
                },
            };
            match message {
                PrimaryMessage::GrbcVoteBatch(batch) => {
                    self.vote_batch = batch.into_votes().into_iter();
                }
                PrimaryMessage::GrbcVote(vote) => {
                    if self.grbc_finished(&vote.id) {
                        continue;
                    }
                    if vote.round < self.gc_round {
                        self.flush_vote_burst(&mut vote_burst).await?;
                        match self.historical_ready(vote).await {
                            Err(error @ DagError::StoreError(_)) => return Err(error),
                            Err(error @ DagError::TooOld(..)) => debug!("{}", error),
                            Err(error) => warn!("Ignoring primary message: {}", error),
                            Ok(()) => (),
                        }
                        continue;
                    }
                    if self.is_redundant_vote(&vote)
                        || vote_burst.iter().any(|v| {
                            v.id == vote.id && v.author == vote.author && v.phase == vote.phase
                        })
                    {
                        continue;
                    }
                    vote_burst.push(vote);
                }
                other => {
                    self.flush_vote_burst(&mut vote_burst).await?;
                    match self.process_primary_message(other).await {
                        Err(error @ DagError::StoreError(_)) => return Err(error),
                        Err(error) => warn!("Ignoring primary message: {}", error),
                        Ok(()) => (),
                    }
                }
            }
        }
        self.flush_vote_burst(&mut vote_burst).await?;
        if drained {
            return Ok(());
        }
        // Only a full burst needs an explicit yield; an empty input queue goes
        // straight back to select without an extra low-load context switch.
        tokio::task::yield_now().await;
        Ok(())
    }

    #[cfg(test)]
    async fn process_primary_burst(&mut self, first: Option<PrimaryMessage>) -> DagResult<()> {
        self.service_ready_inputs(first, None, None).await
    }

    fn maybe_request_sync_tip(&mut self) {
        let behind = self.highest_seen_round >= self.parent_round.saturating_add(2);
        let stalled = self.parent_round > 0
            && self.last_parent_advance.elapsed() >= SYNC_TIP_STALL_THRESHOLD;
        if !behind && !stalled {
            return;
        }
        if self
            .last_sync_tip_at
            .map_or(false, |last| last.elapsed() < SYNC_TIP_COOLDOWN)
        {
            return;
        }
        self.last_sync_tip_at = Some(Instant::now());
        self.send_repair_request_to_random_peers(
            PrimaryMessage::SyncTipRequest(self.parent_round, self.name),
            self.parent_round.saturating_add(1),
            SYNC_TIP_FANOUT,
        );
    }

    fn process_sync_tip_request(
        &mut self,
        peer_round: Round,
        requestor: PublicKey,
    ) -> DagResult<()> {
        if requestor == self.name || self.committee.primary(&requestor).is_err() {
            return Ok(());
        }
        let min_round = peer_round.saturating_add(2);
        let accepted_tip = self
            .accepted
            .iter()
            .rev()
            .find(|(&round, row)| {
                round >= min_round
                    && row
                        .keys()
                        .map(|author| self.committee.stake(author))
                        .sum::<Stake>()
                        >= self.quorum_threshold
            })
            .map(|(&round, row)| (round, row.values().cloned().collect::<Vec<_>>()));
        let jump_tip = self
            .finish_jump_parents
            .iter()
            .rev()
            .find(|(&round, row)| round >= min_round && row.stake >= self.quorum_threshold)
            .map(|(&round, row)| (round, row.authors.values().cloned().collect::<Vec<_>>()));
        let tip = match (accepted_tip, jump_tip) {
            (Some(a), Some(b)) => Some(if a.0 >= b.0 { a } else { b }),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
        let Some((tip_round, digests)) = tip else {
            return Ok(());
        };
        let mut ready_votes = Vec::with_capacity(digests.len());
        for digest in &digests {
            if let Some(votes) = self.shared_local_votes.get(digest) {
                for vote in votes {
                    if vote.phase == GrbcPhase::Ready {
                        ready_votes.push(vote);
                    }
                }
            } else if let Some(saved) = self.local_votes.get(digest) {
                for vote in &saved.votes {
                    if vote.phase == GrbcPhase::Ready {
                        ready_votes.push(vote.clone());
                    }
                }
            }
        }
        self.send_repair_request(
            PrimaryMessage::SyncTipResponse(tip_round, digests.clone(), ready_votes),
            tip_round,
            Some(requestor),
        );
        match self
            .tx_cert_requests
            .try_send(crate::helper::RepairRequest::Proposals(digests, requestor))
        {
            Ok(()) | Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                panic!("Repair helper stopped")
            }
        }
        Ok(())
    }

    async fn process_sync_tip_response(
        &mut self,
        tip_round: Round,
        mut digests: Vec<Digest>,
        ready_votes: Vec<GrbcVote>,
    ) -> DagResult<()> {
        if tip_round < self.gc_round || tip_round < self.parent_round.saturating_add(2) {
            return Ok(());
        }
        let max_items = self.committee.size();
        digests.truncate(max_items);
        let filtered_votes: Vec<GrbcVote> = ready_votes
            .into_iter()
            .filter(|v| v.phase == GrbcPhase::Ready && v.round == tip_round)
            .take(max_items)
            .collect();
        if !filtered_votes.is_empty() {
            for verified in
                VerifiedGrbcVote::verify_batch(filtered_votes, &self.committee, &self.vote_verifier)
            {
                match verified {
                    Ok(vote) => match self.apply_verified_grbc_vote(vote).await {
                        Err(error @ DagError::StoreError(_)) => return Err(error),
                        Err(error) => warn!("Ignoring SyncTip vote: {}", error),
                        Ok(()) => (),
                    },
                    Err(error) => warn!("Ignoring invalid SyncTip vote: {}", error),
                }
            }
        }
        let now = Instant::now();
        let mut need_headers = Vec::new();
        let mut need_votes = Vec::new();
        for digest in digests {
            if self.echo_parents.is_finished(&digest) {
                continue;
            }
            if self
                .missing_retry_at
                .get(&digest)
                .map_or(false, |last| last.elapsed() < REPAIR_RETRY_COOLDOWN)
            {
                continue;
            }
            self.missing_retry_at.insert(digest.clone(), now);
            if self.awaiting_payload.contains_key(&digest)
                || self.pending_headers.contains_key(&digest)
            {
                need_votes.push(digest);
            } else {
                need_headers.push(digest);
            }
        }
        if !need_headers.is_empty() {
            self.request_proposals(need_headers, tip_round, None);
        }
        if !need_votes.is_empty() {
            self.send_repair_request(
                PrimaryMessage::VotesRequest(need_votes, self.name),
                tip_round,
                None,
            );
        }
        Ok(())
    }

    fn retry_edge_metadata(&mut self) {
        let now = Instant::now();
        let mut due = HashMap::<Round, Vec<Digest>>::new();
        for (digest, waiters) in &self.metadata_waiters {
            if self.pending_headers.contains_key(digest)
                || self.awaiting_payload.contains_key(digest)
            {
                // Its signed body is already local (either waiting on its own edges or on worker payload).
                continue;
            }
            if waiters
                .iter()
                .any(|id| self.synchronizer.edges.recovery_requested(id))
            {
                self.synchronizer.edges.request_recovery(digest);
            }
            if self.scheduled_parent_reads.contains(digest) {
                // A disk miss schedules the first network request on completion.
                continue;
            }
            if self
                .edge_retry_at
                .get(digest)
                .map_or(false, |last| last.elapsed() < REPAIR_RETRY_COOLDOWN)
            {
                continue;
            }
            if let Some(round) = waiters
                .iter()
                .filter_map(|id| self.pending_headers.get(id))
                .map(|pending| pending.header.round)
                .max()
            {
                due.entry(round).or_default().push(digest.clone());
            }
        }
        for (round, mut digests) in due {
            digests.sort_unstable();
            for digest in &digests {
                self.edge_retry_at.insert(digest.clone(), now);
            }
            for chunk in digests.chunks(128) {
                self.request_proposals(chunk.to_vec(), round, None);
            }
        }
    }

    async fn retry_missing_proposals(&mut self) {
        let now = Instant::now();
        let mut by_round = HashMap::<Round, Vec<Digest>>::new();
        for (digest, (round, since)) in &self.missing_proposals {
            if since.elapsed() < PROPOSAL_REPAIR_GRACE && self.in_flight.contains(digest) {
                continue;
            }
            if self
                .missing_retry_at
                .get(digest)
                .map_or(false, |last| last.elapsed() < REPAIR_RETRY_COOLDOWN)
            {
                continue;
            }
            by_round.entry(*round).or_default().push(digest.clone());
        }
        for (round, mut digests) in by_round {
            digests.sort_unstable();
            for digest in &digests {
                self.missing_retry_at.insert(digest.clone(), now);
            }
            for chunk in digests.chunks(128) {
                self.request_proposals(chunk.to_vec(), round, None);
            }
        }
    }

    async fn recv_verified_votes(
        rx: &mut Option<Receiver<Vec<VerifiedGrbcVote>>>,
    ) -> Option<Vec<VerifiedGrbcVote>> {
        match rx.as_mut() {
            Some(rx) => rx.recv().await,
            None => std::future::pending().await,
        }
    }

    // Main loop listening to incoming messages.
    pub async fn run(&mut self) {
        let tx_votes = self.tx_votes.clone();
        let metadata_ready = self.synchronizer.edges.wake.clone();
        let mut repair = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            self.start_parent_reads();
            self.start_finish_checks();
            let mut primary = None;
            let mut stored = None;
            let mut feedback = None;
            let result = tokio::select! {
                permit = tx_votes.reserve(), if self.deferred_vote_blocks > 0 => {
                    self.dispatch_saved_votes(permit.expect("Vote sender stopped"));
                    Ok(())
                }
                Some(batch) = Self::recv_verified_votes(&mut self.rx_verified_votes), if self.verified_vote_batch.len() == 0 && self.rx_verified_votes.is_some() => {
                    self.verified_vote_batch = batch.into_iter();
                    Ok(())
                }
                _ = std::future::ready(()), if self.verified_vote_batch.len() != 0 => Ok(()),
                Some(message) = self.rx_primaries.recv(), if self.vote_batch.len() == 0 => {
                    primary = Some(message);
                    Ok(())
                }
                _ = std::future::ready(()), if self.vote_batch.len() != 0 => Ok(()),

                // Validated headers from proposals and completed worker repairs share one queue.
                Some(header) = self.rx_proposals.recv(), if self.queued_parent_reads.len() < crate::primary::CHANNEL_CAPACITY => {
                    stored = Some(header);
                    Ok(())
                }
                Some(result) = self.parent_reads.join_next(), if !self.parent_reads.is_empty() => {
                    let (digest, read) = result.expect("Parent read task stopped");
                    self.finish_parent_read(digest, read).await
                }
                Some(result) = self.echo_parents.checks.join_next(), if !self.echo_parents.checks.is_empty() => {
                    let (digest, check) = result.expect("Parent FINISH check stopped");
                    self.apply_finish_check(digest, check).await
                }
                _ = std::future::ready(()), if !self.echo_parents.ready.is_empty() =>
                    self.resume_parent_echoes().await,
                Some(command) = self.rx_consensus.recv() => {
                    feedback = Some(command);
                    Ok(())
                }
                _ = metadata_ready.notified() => self.resume_metadata_waiters().await,
                _ = repair.tick() => {
                    self.clean_edge_metadata(self.gc_round);
                    self.maybe_request_sync_tip();
                    self.retry_parent_finishes();
                    self.retry_edge_metadata();
                    self.retry_missing_proposals().await;
                    Ok(())
                },
            };
            Self::report_core_result(result);
            let result = self.service_ready_inputs(primary, stored, feedback).await;
            Self::report_core_result(result);
            self.cleanup();
        }
    }

    fn report_core_result(result: DagResult<()>) {
        match result {
            Ok(()) => (),
            Err(DagError::StoreError(e)) => {
                error!("{}", e);
                panic!("Storage failure: killing node.");
            }
            Err(e @ DagError::TooOld(..)) => debug!("{}", e),
            Err(e) => warn!("{}", e),
        }
    }

    fn clean_edge_metadata(&mut self, oldest: Round) {
        let edges = &self.synchronizer.edges;
        // A current weak edge can need a chain below the GC watermark.
        // Trace only pending roots and retain every position needed by them,
        // including siblings already checked before the next repair arrived.
        let mut frontier: Vec<_> = self
            .pending_headers
            .iter()
            .filter(|(digest, pending)| {
                pending.header.round >= oldest || edges.recovery_requested(digest)
            })
            .map(|(digest, _)| digest.clone())
            .collect();
        let mut pinned = HashSet::new();
        while let Some(digest) = frontier.pop() {
            if !pinned.insert(digest.clone()) {
                continue;
            }
            if let Some(pending) = self.pending_headers.get(&digest) {
                let header = &pending.header;
                frontier.extend(
                    header
                        .parents
                        .iter()
                        .chain(&header.weak_edges)
                        .chain(&header.virtual_edges)
                        .cloned(),
                );
            }
        }
        self.pending_headers
            .retain(|digest, _| pinned.contains(digest));
        let pending = &self.pending_headers;
        self.metadata_waiters.retain(|_, waiters| {
            waiters.retain(|id| pending.contains_key(id));
            !waiters.is_empty()
        });
        edges.clean(oldest, &pinned, &self.metadata_waiters);
        let waiters = &self.metadata_waiters;
        self.edge_retry_at.retain(|digest, _| waiters.contains_key(digest));
        let scheduled = &mut self.scheduled_parent_reads;
        self.queued_parent_reads.retain(|digest| {
            if waiters.contains_key(digest) {
                true
            } else {
                scheduled.remove(digest);
                false
            }
        });
    }

    fn cleanup(&mut self) {
        let gc_round = self
            .consensus_round
            .load(Ordering::Relaxed)
            .saturating_sub(self.gc_depth);
        if gc_round <= self.gc_round {
            return;
        }
        self.clean_edge_metadata(gc_round);
        self.last_voted.retain(|round, _| *round >= gc_round);
        self.last_ready.retain(|round, _| *round >= gc_round);
        self.proposal_headers.retain(|_, h| h.round >= gc_round);
        self.echo_parents.clean(gc_round, &self.proposal_headers);
        let headers = &self.proposal_headers;
        self.validated.retain(|id| headers.contains_key(id));
        self.completed.retain(|id| headers.contains_key(id));
        self.votes_aggregators
            .retain(|id, _| headers.contains_key(id));
        self.missing_proposals
            .retain(|_, (round, _)| *round >= gc_round);
        let missing_proposals = &self.missing_proposals;
        self.missing_retry_at.retain(|digest, last| {
            missing_proposals.contains_key(digest) || last.elapsed() < REPAIR_RETRY_COOLDOWN
        });
        self.awaiting_payload
            .retain(|_, header| header.round >= gc_round);
        self.committed_markers.retain(|_, round| *round >= gc_round);
        self.local_votes
            .retain(|_, saved| saved.votes.first().map_or(false, |v| v.round >= gc_round));
        self.deferred_vote_blocks = self
            .local_votes
            .values()
            .filter(|saved| saved.sent < saved.votes.len())
            .count();
        self.pending_votes
            .retain(|_, votes| votes.first().map_or(false, |v| v.round >= gc_round));
        let causal_edges = &mut self.causal_edges;
        self.accepted.retain(|round, row| {
            if *round < gc_round {
                for digest in row.values() {
                    causal_edges.remove(digest);
                }
                false
            } else {
                true
            }
        });
        self.grade_one_certificates
            .retain(|_, record| record.block.round() >= gc_round);
        let oldest_jump_round = gc_round.max(self.parent_round);
        self.finish_jump_parents
            .retain(|round, _| *round >= oldest_jump_round);
        self.observed_round_authors
            .retain(|(round, _)| *round >= gc_round);
        self.leader_wait.clean(gc_round);

        if let Some(prune) = &self.vote_prune {
            prune.clean(gc_round);
        }
        self.cancel_handlers.retain(|round, _| *round >= gc_round);
        self.gc_round = gc_round;
    }
}
