// Copyright(C) Facebook, Inc. and its affiliates.
use config::{Committee, Stake};
use crypto::Hash as _;
use crypto::{Digest, PublicKey};
use log::{debug, info, log_enabled, warn};
use primary::{
    elect_coin_leader, Certificate, CoinShare, ConsensusCommand, ConsensusMessage, Header, Round,
    ORCA_COIN_DOMAIN,
};
use std::cmp::max;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::time::{self, Duration, Instant};

const LEADER_RETRY_DELAY: Duration = Duration::from_millis(300);

pub mod aba;
mod admission;
mod grade_pipeline;
mod leader_prefix;
use aba::{Aba, AbaAction, AbaMessage, BinaryValue, DeterministicCoin};
use leader_prefix::{LeaderPrefix, RuleSupport, Source};
mod validated_aba;
use primary::{AbaMessageKind, AbaPhase, LockRule, LockWitness};
use validated_aba::{normalize_one, one_phase, Evidence, Needed};

#[cfg(test)]
#[path = "tests/consensus_tests.rs"]
pub mod consensus_tests;

/// The representation of the DAG in memory.
type Dag = HashMap<Round, HashMap<PublicKey, (Digest, Certificate)>>;

/// The validated DAG contains blocks delivered by GRBC at grade 1.
///
/// A block is inserted exactly once when the primary first sends its certificate
/// to consensus. A later grade-2 upgrade does not create another VDag node.
type VDag = HashMap<Round, HashMap<PublicKey, (Digest, Certificate)>>;

#[derive(Default)]
struct WeightedAuthors {
    authors: HashSet<PublicKey>,
    weight: Stake,
}
impl WeightedAuthors {
    fn add(&mut self, author: PublicKey, stake: Stake) {
        if self.authors.insert(author) {
            self.weight += stake;
        }
    }
    #[cfg(test)]
    fn contains(&self, author: &PublicKey) -> bool {
        self.authors.contains(author)
    }
}

#[derive(Default)]
struct AbaSupport {
    initialized: bool,
    strong: HashSet<PublicKey>,
    strong_or_virtual: HashSet<PublicKey>,
}

/// The state that needs to be persisted for crash-recovery.
struct State {
    /// The last committed round.
    last_committed_round: Round,
    // Keeps the last committed round for each authority. This map is used to clean up the dag and
    // ensure we don't commit twice the same certificate.
    last_committed: HashMap<PublicKey, Round>,
    /// Keeps the latest committed certificate (and its parents) for every authority. Anything older
    /// must be regularly cleaned up through the function `update`.
    dag: Dag,
    dag_by_digest: HashMap<Digest, Certificate>,
    /// Blocks locally delivered by GRBC with grade 1.
    vdag: VDag,
    /// Blocks for which a valid grade-2 proof has been delivered.
    grade_two: HashSet<Digest>,
    /// Digest index of blocks already present in the formal Dag.
    dag_digests: HashSet<Digest>,
    /// Direct digest lookup over Dag union VDag. This avoids scanning every
    /// round for each step of a reachability query.
    observed: HashMap<Digest, Certificate>,
    /// Locates an observed leader even before it reaches grade 1.
    observed_by_round: HashMap<Round, HashMap<PublicKey, Digest>>,
    /// Rule 2 and r+2 ABA input only query exactly two strong edges.
    two_hop_ancestors: HashMap<Digest, HashSet<Digest>>,
    strong_children: HashMap<Digest, HashSet<Digest>>,
    support: RuleSupport,
    admission: admission::Admission,
    /// Missing signed headers in a certified leader's causal history.
    forced_history_waiters: HashMap<Digest, HashSet<Round>>,
    /// Candidate vertices to recheck after a grade or a dependency changes.
    promotion_queue: VecDeque<Digest>,
    aba_support: HashMap<(Round, Digest), AbaSupport>,
    /// The authority designated as leader for every round.
    leaders: HashMap<Round, PublicKey>,
    /// Piggybacked 1-round coin shares indexed by target leader round.
    coin_shares: HashMap<Round, HashMap<PublicKey, CoinShare>>,
    /// Leaders revealed once >= 2f+1 valid coin shares for `round` arrived from round `round + 1`.
    revealed_coin_leaders: HashMap<Round, PublicKey>,
    /// Whether leaders require 2f+1 piggybacked 1-round coin shares (always true in production).
    use_coin_leader: bool,
    /// Cached per-round result of the dynamic adversary selection.
    adversarial_leaders: HashMap<Round, bool>,
    deferred_rule_one: HashMap<Round, bool>,
    /// Leader rounds already committed, preventing duplicate commits.
    committed_leaders: HashSet<Round>,
    /// Leader rounds explicitly skipped by commit rule 3.
    skipped_leaders: HashSet<Round>,
    /// Commit-ready leaders waiting for the previous round's leader.
    pending_leaders: BTreeMap<Round, Certificate>,
    /// Time when the leader first satisfied a commit rule. Benchmark latency
    /// ends here rather than after predecessor/output waiting.
    rule_ready_at_ms: HashMap<Round, u128>,
    /// The single terminal rule selected for each leader (1, 2, or 3/ABA fallback).
    leader_commit_rules: HashMap<Round, u8>,
    pending_order: HashMap<Round, Vec<Certificate>>,
    ready_pending: BTreeSet<Round>,
    leader_prefix: Option<LeaderPrefix>,
    commit_tx: Option<mpsc::UnboundedSender<Vec<Certificate>>>,
    aba_instances: HashMap<Round, Aba<DeterministicCoin>>,
    /// Local start time of every unfinished ABA instance. Benchmark duration
    /// ends at this node's first decision for the instance.
    aba_started_at: HashMap<Round, Instant>,
    aba_inputs: HashSet<Round>,
    lock_witnesses: HashMap<Round, LockWitness>,
    pending_locks:
        HashMap<(Round, PublicKey, Round, AbaPhase), (AbaMessage, BTreeMap<Digest, Needed>)>,
    witness_fetches: HashMap<Digest, Instant>,
    aba_decisions: HashMap<Round, BinaryValue>,
    buffered_aba: HashMap<Round, Vec<(PublicKey, AbaMessage)>>,
    /// ABA instances whose relevant leader or grade-2 support changed.
    dirty_aba_instances: HashSet<Round>,
    /// Newly delivered grade-2 support indexed by the leader it can affect.
    pending_aba_evidence: HashMap<Round, HashSet<Digest>>,
    /// ABA broadcasts accumulated during one consensus ingress batch.
    aba_outbox: Vec<AbaMessage>,
    /// Missing decided leaders and their next rate-limited retry deadline.
    missing_leader_requests: HashMap<Round, Instant>,
    /// Leaders made commit-ready directly by rules 1 or 2. ABA can help
    /// propagate input 1 but can never override this local fast-path result.
    direct_commit_ready: HashSet<Round>,
    /// Highest leader round whose r+3 deadline has been processed. This keeps
    /// zero-input handling incremental instead of rescanning round 1 onward.
    zero_input_checked_through: Round,
    highest_entered_round: Round,
    /// Earliest rule-ready time for every preordered non-leader header.
    #[cfg(feature = "benchmark")]
    rule_order_ready_at: HashMap<Digest, u128>,
}

impl State {
    fn new(genesis: Vec<Certificate>) -> Self {
        let genesis = genesis
            .into_iter()
            .map(|x| (x.origin(), (x.digest(), x)))
            .collect::<HashMap<_, _>>();

        let genesis_dag: Dag = [(0, genesis)].iter().cloned().collect();

        let dag_by_digest: HashMap<_, _> = genesis_dag
            .values()
            .flat_map(|authorities| authorities.values())
            .map(|(digest, certificate)| (digest.clone(), certificate.clone()))
            .collect();
        let dag_digests = dag_by_digest.keys().cloned().collect();
        let observed = genesis_dag
            .values()
            .flat_map(|authorities| authorities.values())
            .map(|(digest, certificate)| (digest.clone(), certificate.clone()))
            .collect();
        let observed_by_round = genesis_dag
            .iter()
            .map(|(round, authorities)| {
                (
                    *round,
                    authorities
                        .iter()
                        .map(|(authority, (digest, _))| (*authority, digest.clone()))
                        .collect(),
                )
            })
            .collect();

        let admission = admission::Admission::new(&genesis_dag);
        Self {
            last_committed_round: 0,
            last_committed: genesis_dag
                .get(&0)
                .unwrap()
                .iter()
                .map(|(x, (_, y))| (*x, y.round()))
                .collect(),
            dag: genesis_dag,
            dag_by_digest,
            // Genesis blocks already belong to the ordering DAG, so they must
            // not also appear in VDag.
            vdag: HashMap::new(),
            grade_two: HashSet::new(),
            dag_digests,
            observed,
            observed_by_round,
            two_hop_ancestors: HashMap::new(),
            strong_children: HashMap::new(),
            support: RuleSupport::default(),
            admission,
            forced_history_waiters: HashMap::new(),
            promotion_queue: VecDeque::new(),
            aba_support: HashMap::new(),
            leaders: HashMap::new(),
            coin_shares: HashMap::new(),
            revealed_coin_leaders: HashMap::new(),
            use_coin_leader: cfg!(not(test)),
            adversarial_leaders: HashMap::new(),
            deferred_rule_one: HashMap::new(),
            committed_leaders: [0].iter().cloned().collect(),
            skipped_leaders: HashSet::new(),
            pending_leaders: BTreeMap::new(),
            rule_ready_at_ms: HashMap::new(),
            leader_commit_rules: HashMap::new(),
            pending_order: HashMap::new(),
            ready_pending: BTreeSet::new(),
            leader_prefix: None,
            commit_tx: None,
            aba_instances: HashMap::new(),
            aba_started_at: HashMap::new(),
            aba_inputs: HashSet::new(),
            lock_witnesses: HashMap::new(),
            pending_locks: HashMap::new(),
            witness_fetches: HashMap::new(),
            aba_decisions: HashMap::new(),
            buffered_aba: HashMap::new(),
            dirty_aba_instances: HashSet::new(),
            pending_aba_evidence: HashMap::new(),
            aba_outbox: Vec::new(),
            missing_leader_requests: HashMap::new(),
            direct_commit_ready: HashSet::new(),
            zero_input_checked_through: 0,
            highest_entered_round: 1,
            #[cfg(feature = "benchmark")]
            rule_order_ready_at: HashMap::new(),
        }
    }

    fn record_coin_share(&mut self, header: &Header, committee: &Committee) -> Option<Round> {
        if header.round < 2 {
            return None;
        }
        let target = header.round - 1;
        if self.revealed_coin_leaders.contains_key(&target) {
            return None;
        }
        let share = header.coin_share.as_ref()?;
        if !share.verify_for_header(ORCA_COIN_DOMAIN, target, &header.author) {
            return None;
        }
        let entries = self.coin_shares.entry(target).or_default();
        if entries.insert(header.author, share.clone()).is_some() {
            return None;
        }
        let stake: Stake = entries.keys().map(|author| committee.stake(author)).sum();
        if stake >= committee.quorum_threshold() {
            let leader = elect_coin_leader(ORCA_COIN_DOMAIN, target, committee);
            self.revealed_coin_leaders.insert(target, leader);
            self.leaders.insert(target, leader);
            debug!(
                "Coin leader revealed for round {} after {} stake: {}",
                target, stake, leader
            );
            return Some(target);
        }
        None
    }

    fn mark_aba_support_dirty(&mut self, digest: Digest, support_round: Round) {
        if support_round < 3 {
            return;
        }
        let leader_round = support_round - 2;
        self.pending_aba_evidence
            .entry(leader_round)
            .or_default()
            .insert(digest);
        self.dirty_aba_instances.insert(leader_round);
    }

    fn record_rule_ready(&mut self, round: Round) -> Option<u128> {
        if self.rule_ready_at_ms.contains_key(&round) {
            return None;
        }
        let ready_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("System clock is before Unix epoch")
            .as_millis();
        self.rule_ready_at_ms.insert(round, ready_at);
        Some(ready_at)
    }

    /// Record valid data seen at any GRBC stage. If it belongs to the causal
    /// history of a certified leader, retry admission of that complete causal closure.
    fn observe(&mut self, certificate: Certificate) -> HashSet<Round> {
        let digest = certificate.digest();
        self.observed_by_round
            .entry(certificate.round())
            .or_default()
            .insert(certificate.origin(), digest.clone());
        match self.observed.entry(digest.clone()) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.insert(certificate);
                return HashSet::new();
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(certificate.clone());
            }
        }
        self.index_strong_paths(&certificate);
        self.wake_on_header(&digest, certificate.round(), certificate.origin());

        let owners = self
            .forced_history_waiters
            .remove(&digest)
            .unwrap_or_default();
        for owner_round in &owners {
            self.force_observed_history_to_dag(certificate.clone(), *owner_round);
        }
        owners
    }

    fn index_strong_paths(&mut self, certificate: &Certificate) {
        let digest = certificate.digest();
        let mut additions = HashSet::new();
        let stake = self
            .admission
            .stakes
            .get(&certificate.origin())
            .copied()
            .unwrap_or_default();
        for parent in &certificate.header.parents {
            self.support
                .observed_direct_support
                .entry((certificate.round(), parent.clone()))
                .or_default()
                .add(certificate.origin(), stake);
            self.strong_children
                .entry(parent.clone())
                .or_default()
                .insert(digest.clone());
            if let Some(parent) = self.observed.get(parent) {
                additions.extend(parent.header.parents.iter().cloned());
            }
        }
        self.index_two_hop_ancestors(digest.clone(), additions);
        // A late intermediate affects its immediate children only. More distant
        // descendants already carry the digests needed for their own two hops.
        if let Some(children) = self.strong_children.get(&digest).cloned() {
            let parents: HashSet<_> = certificate.header.parents.iter().cloned().collect();
            for child in children {
                self.index_two_hop_ancestors(child.clone(), parents.clone());
                if self.dag_digests.contains(&child) {
                    if let Some(block) = self.observed.get(&child) {
                        let origin = block.origin();
                        let stake = self
                            .admission
                            .stakes
                            .get(&origin)
                            .copied()
                            .unwrap_or_default();
                        for target in &certificate.header.virtual_edges {
                            self.support
                                .dag_union_support
                                .entry((block.round(), target.clone()))
                                .or_default()
                                .add(origin, stake);
                        }
                    }
                }
                if self.grade_two.contains(&child) {
                    self.mark_aba_support_dirty(child, certificate.round() + 1);
                }
            }
        }
        if let Some(prefix) = self.leader_prefix.as_mut() {
            let round = certificate.round();
            prefix.update_support(round, &self.support);
            if self.strong_children.contains_key(&digest) {
                prefix.update_support(round + 1, &self.support);
            }
            // Support can arrive before the leader itself is locally Observed.
            if prefix.contains(round, &digest) {
                prefix.retry_leader(round);
            }
        }
    }

    fn index_two_hop_ancestors(&mut self, digest: Digest, additions: HashSet<Digest>) {
        let ancestors = self.two_hop_ancestors.entry(digest.clone()).or_default();
        if let Some(block) = self.observed.get(&digest) {
            let origin = block.origin();
            let stake = self
                .admission
                .stakes
                .get(&origin)
                .copied()
                .unwrap_or_default();
            for ancestor in additions {
                if !ancestors.insert(ancestor.clone()) {
                    continue;
                }
                self.support
                    .observed_strong_support
                    .entry((block.round(), ancestor.clone()))
                    .or_default()
                    .add(origin, stake);
                if self.dag_digests.contains(&digest) {
                    self.support
                        .dag_union_support
                        .entry((block.round(), ancestor.clone()))
                        .or_default()
                        .add(origin, stake);
                    self.support
                        .dag_strong_support
                        .entry((block.round(), ancestor))
                        .or_default()
                        .add(origin, stake);
                }
            }
        }
    }

    /// Insert a block delivered by GRBC at grade 1 into the validated DAG.
    fn insert_grade_one(&mut self, certificate: Certificate) -> HashSet<Round> {
        let round = certificate.round();
        let origin = certificate.origin();
        let digest = certificate.digest();
        if self.dag_digests.contains(&digest) {
            return self.observe(certificate);
        }
        if self.grade_two.contains(&digest) {
            self.promotion_queue.push_back(digest.clone());
        }
        self.vdag
            .entry(round)
            .or_insert_with(HashMap::new)
            .insert(origin, (digest, certificate.clone()));
        self.observe(certificate)
    }

    /// Promote a grade-1 block into Tusk's ordering DAG. A block contained in
    /// Dag must never remain in VDag.
    fn promote_to_dag(&mut self, certificate: Certificate) {
        let round = certificate.round();
        let origin = certificate.origin();
        let digest = certificate.digest();

        if self.dag_digests.contains(&digest) {
            return;
        }
        self.admission.newly_accepted.push(certificate.clone());
        self.admission
            .positions
            .insert(digest.clone(), (round, origin));
        self.admission
            .accepted_slots
            .insert((round, origin), digest.clone());
        self.finish_virtual_admission(&digest);
        self.admission.requests.remove(&digest);
        if let Some(waiters) = self.admission.parents.remove(&digest) {
            self.promotion_queue.extend(waiters);
        }
        self.mark_aba_support_dirty(digest.clone(), round);
        self.observed_by_round
            .entry(round)
            .or_default()
            .insert(origin, digest.clone());
        self.observed
            .entry(digest.clone())
            .or_insert_with(|| certificate.clone());

        if let Some(authorities) = self.vdag.get_mut(&round) {
            let same_block = authorities
                .get(&origin)
                .map_or(false, |(vdag_digest, _)| vdag_digest == &digest);
            if same_block {
                authorities.remove(&origin);
            }
            if authorities.is_empty() {
                self.vdag.remove(&round);
            }
        }

        self.dag
            .entry(round)
            .or_insert_with(HashMap::new)
            .insert(origin, (digest.clone(), certificate.clone()));
        self.dag_by_digest.insert(digest.clone(), certificate);
        if !self.dag_digests.insert(digest.clone()) {
            return;
        }
        let stake = self
            .admission
            .stakes
            .get(&origin)
            .copied()
            .unwrap_or_default();
        if let Some(ancestors) = self.two_hop_ancestors.get(&digest) {
            for ancestor in ancestors {
                self.support
                    .dag_union_support
                    .entry((round, ancestor.clone()))
                    .or_default()
                    .add(origin, stake);
                self.support
                    .dag_strong_support
                    .entry((round, ancestor.clone()))
                    .or_default()
                    .add(origin, stake);
            }
        }
        for parent in &self
            .dag_by_digest
            .get(&digest)
            .expect("new Dag block missing from digest index")
            .header
            .parents
        {
            self.support
                .dag_direct_support
                .entry((round, parent.clone()))
                .or_default()
                .add(origin, stake);
            // Accepted children contribute one author to the combined branch,
            // even when several middles or both edge kinds reach the target.
            if let Some(middle) = self.observed.get(parent) {
                for target in &middle.header.virtual_edges {
                    self.support
                        .dag_union_support
                        .entry((round, target.clone()))
                        .or_default()
                        .add(origin, stake);
                }
            }
        }
        if let Some(prefix) = self.leader_prefix.as_mut() {
            prefix.update_support(round, &self.support);
            if prefix.contains(round, &digest) {
                prefix.retry_leader(round);
            }
        }
        self.wake_pending(round);
    }

    fn predecessor_resolved(&self, round: Round) -> bool {
        round > 0 && self.admission.finalized_prefix == round - 1
    }

    fn wake_pending(&mut self, round: Round) {
        if self.pending_leaders.contains_key(&round) && self.predecessor_resolved(round) {
            self.ready_pending.insert(round);
        }
    }

    fn mark_skipped(&mut self, round: Round) -> bool {
        let inserted = self.skipped_leaders.insert(round);
        if inserted {
            self.advance_finalized_prefix();
        }
        inserted
    }

    fn advance_finalized_prefix(&mut self) {
        while self
            .skipped_leaders
            .contains(&(self.admission.finalized_prefix + 1))
            || self
                .committed_leaders
                .contains(&(self.admission.finalized_prefix + 1))
        {
            self.admission.finalized_prefix += 1;
            if let Some(prefix) = self.leader_prefix.as_mut() {
                prefix.finish_round(self.admission.finalized_prefix);
            }
        }
        self.wake_pending(self.admission.finalized_prefix + 1);
    }

    fn mark_grade_two(&mut self, digest: Digest) -> bool {
        let inserted = self.grade_two.insert(digest.clone());
        if inserted {
            if let Some(round) = self.observed.get(&digest).map(Certificate::round) {
                self.mark_aba_support_dirty(digest.clone(), round);
            }
        }
        if inserted && self.observed.contains_key(&digest) {
            self.promotion_queue.push_back(digest);
        }
        inserted
    }

    /// Update and clean up internal state base on committed certificates.
    fn update(&mut self, certificates: &[Certificate], gc_depth: Round) {
        for certificate in certificates {
            self.last_committed
                .entry(certificate.origin())
                .and_modify(|r| *r = max(*r, certificate.round()))
                .or_insert_with(|| certificate.round());
        }

        let last_committed_round = *self.last_committed.values().max().unwrap();
        self.last_committed_round = last_committed_round;

        let last_committed = &self.last_committed;
        let delivered = &self.admission.delivered;
        self.dag.retain(|r, authorities| {
            authorities.retain(|_, (digest, _)| {
                !delivered.contains(digest) || r.saturating_add(gc_depth) >= last_committed_round
            });
            !authorities.is_empty()
        });
        self.vdag.retain(|r, authorities| {
            authorities.retain(|name, _| last_committed.get(name).map_or(true, |round| r >= round));
            !authorities.is_empty() && *r + gc_depth >= last_committed_round
        });
    }

    fn gc_protocol_state(&mut self, gc_depth: Round) {
        // Finalized owners no longer wait for history. Release them even if
        // another leader keeps the rest of protocol GC temporarily suspended.
        let committed = &self.committed_leaders;
        let skipped = &self.skipped_leaders;
        self.forced_history_waiters.retain(|_, owners| {
            owners.retain(|round| !committed.contains(round) && !skipped.contains(round));
            !owners.is_empty()
        });
        if !self.pending_leaders.is_empty() {
            return;
        }
        let gc_round = self.last_committed_round.saturating_sub(gc_depth);
        let active_aba: HashSet<_> = self.aba_instances.keys().copied().collect();
        self.pending_locks
            .retain(|(round, _, _, _), _| active_aba.contains(round));
        self.prune_witness_fetches();
        if gc_round == 0 {
            return;
        }
        let mut pinned = self.pinned_lock_headers();
        // A FINISH waiting for a parent keeps both its body and its grade.
        // The GC window can move while that parent is being recovered.
        pinned.extend(self.grade_two.difference(&self.dag_digests).cloned());
        let retained: HashSet<_> = self
            .dag
            .values()
            .chain(self.vdag.values())
            .flat_map(|authorities| authorities.values())
            .map(|(digest, _)| digest.clone())
            .collect();
        self.dag_by_digest
            .retain(|digest, _| retained.contains(digest));
        self.observed.retain(|digest, certificate| {
            pinned.contains(digest) || retained.contains(digest) || certificate.round() >= gc_round
        });
        self.prune_virtual_admission();
        let observed = &self.observed;
        self.observed_by_round.retain(|round, blocks| {
            blocks.retain(|_, digest| observed.contains_key(digest));
            *round >= gc_round && !blocks.is_empty()
        });
        let waiting_parents = &self.admission.parents;
        self.grade_two.retain(|digest| {
            pinned.contains(digest)
                || retained.contains(digest)
                || waiting_parents.contains_key(digest)
        });
        let observed = &self.observed;
        self.two_hop_ancestors
            .retain(|digest, _| observed.contains_key(digest));
        self.strong_children.retain(|digest, children| {
            children.retain(|child| observed.contains_key(child));
            observed.contains_key(digest) || !children.is_empty()
        });
        let dag_digests = &self.dag_digests;
        self.forced_history_waiters.retain(|digest, owners| {
            owners.retain(|round| *round >= gc_round);
            !owners.is_empty() && !dag_digests.contains(digest)
        });
        self.promotion_queue
            .retain(|digest| pinned.contains(digest) || retained.contains(digest));
        self.support
            .observed_strong_support
            .retain(|(round, _), _| *round >= gc_round);
        self.support
            .dag_strong_support
            .retain(|(round, _), _| *round >= gc_round);
        self.support
            .dag_union_support
            .retain(|(round, _), _| *round >= gc_round);
        self.support
            .observed_direct_support
            .retain(|(round, _), _| *round >= gc_round);
        self.support
            .dag_direct_support
            .retain(|(round, _), _| *round >= gc_round);
        let missing_leaders = &self.missing_leader_requests;
        self.lock_witnesses.retain(|round, _| {
            *round >= gc_round || active_aba.contains(round) || missing_leaders.contains_key(round)
        });
        self.aba_support.retain(|(support_round, _), _| {
            *support_round >= gc_round || active_aba.contains(&support_round.saturating_sub(2))
        });
        // `dag_digests` is intentionally monotonic: membership proves that a
        // dependency entered Dag before its full certificate was garbage
        // collected, and later promotions still rely on that proof.
        // Unfinished ABA instances are independent of DAG GC and retain all
        // BVAL/AUX/DECIDE state until they produce a certified output.
        self.aba_inputs
            .retain(|round| *round >= gc_round || active_aba.contains(round));
        self.aba_decisions.retain(|round, _| {
            *round >= gc_round || active_aba.contains(round) || missing_leaders.contains_key(round)
        });
        self.buffered_aba
            .retain(|round, _| *round >= gc_round || active_aba.contains(round));
        self.coin_shares
            .retain(|round, _| *round >= gc_round || active_aba.contains(round));
        self.revealed_coin_leaders.retain(|round, _| {
            *round >= gc_round || active_aba.contains(round) || missing_leaders.contains_key(round)
        });
        self.leaders.retain(|round, _| {
            *round >= gc_round || active_aba.contains(round) || missing_leaders.contains_key(round)
        });
        self.dirty_aba_instances
            .retain(|round| *round >= gc_round || active_aba.contains(round));
        self.pending_aba_evidence.retain(|round, digests| {
            digests.retain(|digest| observed.contains_key(digest));
            (*round >= gc_round || active_aba.contains(round)) && !digests.is_empty()
        });
        self.direct_commit_ready
            .retain(|round| *round >= gc_round || active_aba.contains(round));
        self.leaders.retain(|round, _| *round >= gc_round);
        self.adversarial_leaders
            .retain(|round, _| *round >= gc_round);
        self.deferred_rule_one.retain(|round, _| *round >= gc_round);
        self.committed_leaders
            .retain(|round| *round >= gc_round || active_aba.contains(round));
        self.skipped_leaders
            .retain(|round| *round >= gc_round || active_aba.contains(round));
        self.leader_commit_rules.retain(|round, _| {
            *round >= gc_round || active_aba.contains(round) || missing_leaders.contains_key(round)
        });
        #[cfg(feature = "benchmark")]
        self.rule_order_ready_at
            .retain(|digest, _| observed.contains_key(digest));
    }
}

pub struct Consensus {
    name: PublicKey,
    /// The committee information.
    committee: Committee,
    /// The depth of the garbage collector.
    gc_depth: Round,

    /// Receives new certificates from the primary. The primary should send us new certificates only
    /// if it already sent us its whole history.
    rx_primary: Receiver<ConsensusMessage>,
    /// Outputs the sequence of ordered certificates to the primary (for cleanup and feedback).
    tx_primary: Sender<ConsensusCommand>,
    /// Outputs the sequence of ordered certificates to the application layer.
    tx_output: OutputSender,

    /// The genesis certificates.
    genesis: Vec<Certificate>,
}

#[derive(Clone)]
enum OutputSender {
    Individual(Sender<Certificate>),
    Batch(Sender<Vec<Certificate>>),
}

impl Consensus {
    fn adversarial_leader(&self, round: Round, state: &mut State) -> bool {
        if let Some(selected) = state.adversarial_leaders.get(&round) {
            return *selected;
        }

        let faults = std::env::var("ORCA_FAULTS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let seed = std::env::var("ORCA_ADVERSARY_SEED")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let authorities: Vec<_> = self.committee.authorities.keys().cloned().collect();
        let leader = match self.revealed_leader_authority(round, state) {
            Some(leader) => leader,
            None => return false,
        };
        let selected =
            primary::adversary::selected(&leader, &authorities, round, faults, seed, None);
        state.adversarial_leaders.insert(round, selected);
        selected
    }

    fn defer_rule_one_to_rule_two(&self, round: Round, state: &mut State) -> bool {
        if let Some(deferred) = state.deferred_rule_one.get(&round) {
            return *deferred;
        }
        let faults = std::env::var("ORCA_FAULTS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let seed = std::env::var("ORCA_ADVERSARY_SEED")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0);
        let leader = match self.revealed_leader_authority(round, state) {
            Some(leader) => leader,
            None => return false,
        };
        let deferred = faults > 0 && primary::adversary::defer_to_rule_two(&leader, round, seed);
        state.deferred_rule_one.insert(round, deferred);
        deferred
    }

    fn mark_rule_skipped(&self, round: Round, rule: u8, state: &mut State) {
        if state.leader_commit_rules.contains_key(&round)
            || state.committed_leaders.contains(&round)
        {
            return;
        }
        if state.mark_skipped(round) {
            state.leader_commit_rules.insert(round, rule);
            state.missing_leader_requests.remove(&round);
            #[cfg(feature = "benchmark")]
            info!(
                "Commit rule stats leader round-{} rule {} outcome skip blocks 0",
                round, rule
            );
        }
    }

    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        rx_primary: Receiver<ConsensusMessage>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Certificate>,
    ) {
        tokio::spawn(async move {
            Self {
                name,
                committee: committee.clone(),
                gc_depth,
                rx_primary,
                tx_primary,
                tx_output: OutputSender::Individual(tx_output),
                genesis: Certificate::genesis(&committee),
            }
            .run()
            .await;
        });
    }

    #[cfg(test)]
    pub fn spawn_with_coin_leader(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        rx_primary: Receiver<ConsensusMessage>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Certificate>,
    ) {
        tokio::spawn(async move {
            let mut consensus = Self {
                name,
                committee: committee.clone(),
                gc_depth,
                rx_primary,
                tx_primary,
                tx_output: OutputSender::Individual(tx_output),
                genesis: Certificate::genesis(&committee),
            };
            let (_closed, receiver) = mpsc::channel(1);
            consensus.run_inputs_with_coin(receiver, false, None, true).await;
        });
    }

    /// Production entry point with one channel operation per ordered commit
    /// batch. The legacy `spawn` API remains for unit tests and embedders that
    /// consume certificates individually.
    pub fn spawn_batch(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        rx_primary: Receiver<ConsensusMessage>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Vec<Certificate>>,
    ) {
        let (_closed, receiver) = mpsc::channel(1);
        Self::spawn_batch_inner(
            name, committee, gc_depth, rx_primary, tx_primary, tx_output, receiver, false,
        );
    }

    /// Also receive the authenticated leader headers mirrored at Core ingress.
    pub fn spawn_batch_with_leader_ingress(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        rx_primary: Receiver<ConsensusMessage>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Vec<Certificate>>,
        leaders: Receiver<Header>,
    ) {
        Self::spawn_batch_inner(
            name, committee, gc_depth, rx_primary, tx_primary, tx_output, leaders, true,
        );
    }

    fn spawn_batch_inner(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        rx_primary: Receiver<ConsensusMessage>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Vec<Certificate>>,
        leaders: Receiver<Header>,
        enabled: bool,
    ) {
        tokio::spawn(async move {
            Self {
                name,
                committee: committee.clone(),
                gc_depth,
                rx_primary,
                tx_primary,
                tx_output: OutputSender::Batch(tx_output),
                genesis: Certificate::genesis(&committee),
            }
            .run_inputs(leaders, enabled, None)
            .await;
        });
    }

    async fn run(&mut self) {
        let (_closed, receiver) = mpsc::channel(1);
        self.run_inputs(receiver, false, None).await;
    }

    pub fn spawn_batch_with_grade_ingress(
        name: PublicKey,
        committee: Committee,
        gc_depth: Round,
        ordinary: Receiver<primary::GradeEnvelope<ConsensusMessage>>,
        tx_primary: Sender<ConsensusCommand>,
        tx_output: Sender<Vec<Certificate>>,
        leaders: Receiver<Header>,
        grade_one: Receiver<primary::GradeEnvelope<Certificate>>,
        grade_two: Receiver<primary::GradeEnvelope<Certificate>>,
    ) {
        let grades = grade_pipeline::GradeInputs::new(ordinary, grade_one, grade_two);
        tokio::spawn(async move {
            let mut consensus = Self {
                name,
                genesis: Certificate::genesis(&committee),
                committee,
                gc_depth,
                rx_primary: mpsc::channel(1).1,
                tx_primary,
                tx_output: OutputSender::Batch(tx_output),
            };
            consensus.run_inputs(leaders, true, Some(grades)).await;
        });
    }

    async fn run_inputs(
        &mut self,
        leaders: Receiver<Header>,
        enabled: bool,
        grades: Option<grade_pipeline::GradeInputs>,
    ) {
        self.run_inputs_with_coin(leaders, enabled, grades, cfg!(not(test)))
            .await;
    }

    async fn run_inputs_with_coin(
        &mut self,
        mut leaders: Receiver<Header>,
        enabled: bool,
        mut grades: Option<grade_pipeline::GradeInputs>,
        use_coin_leader: bool,
    ) {
        #[cfg(feature = "benchmark")]
        info!("Benchmark ABA lifecycle version 1");
        // The consensus state (everything else is immutable).
        let mut state = State::new(self.genesis.clone());
        state.use_coin_leader = use_coin_leader;
        let mut mirror_open = enabled;
        if enabled {
            state.leader_prefix = Some(LeaderPrefix::default());
        }
        state.admission.validity = self.committee.validity_threshold();
        state.admission.stakes = self
            .committee
            .authorities
            .iter()
            .map(|(name, authority)| (*name, authority.stake))
            .collect();

        let (commit_tx, mut commit_rx) = mpsc::unbounded_channel::<Vec<Certificate>>();
        state.commit_tx = Some(commit_tx);
        let tx_cleanup = self.tx_primary.clone();
        let tx_output = self.tx_output.clone();
        tokio::spawn(async move {
            while let Some(sequence) = commit_rx.recv().await {
                if tx_cleanup
                    .send(ConsensusCommand::CleanupBatch(sequence.clone()))
                    .await
                    .is_err()
                {
                    return;
                }
                let output_failed = match &tx_output {
                    OutputSender::Batch(sender) => sender.send(sequence).await.is_err(),
                    OutputSender::Individual(sender) => {
                        let mut failed = false;
                        for certificate in sequence {
                            if sender.send(certificate).await.is_err() {
                                failed = true;
                                break;
                            }
                        }
                        failed
                    }
                };
                if output_failed {
                    return;
                }
            }
        });

        // Listen to incoming certificates and retry decided-but-missing leaders.
        loop {
            state.promote_ready();
            self.flush_admission(&mut state).await;
            // A repair, forced admission or early leader registration may have
            // updated another row after the previous dispatch pass.
            let dirty = state
                .leader_prefix
                .as_mut()
                .map(LeaderPrefix::take_dirty)
                .unwrap_or_default();
            if !dirty.is_empty() {
                for q in dirty {
                    let one_active = q.checked_sub(1).map_or(false, |r| {
                        state.aba_instances.contains_key(&r) || state.buffered_aba.contains_key(&r)
                    });
                    let two_active = q.checked_sub(2).map_or(false, |r| {
                        state.aba_instances.contains_key(&r) || state.buffered_aba.contains_key(&r)
                    });
                    self.evaluate_commit_rule_one(q, &mut state, one_active)
                        .await;
                    self.evaluate_commit_rule_two(q, &mut state, two_active)
                        .await;
                }
                self.flush_aba_outbox(&mut state).await;
                continue;
            }
            let next_leader_retry = state
                .missing_leader_requests
                .values()
                .chain(state.witness_fetches.values())
                .chain(
                    state
                        .admission
                        .requests
                        .values()
                        .map(|(_, deadline)| deadline),
                )
                .min()
                .copied();
            let (message, _grade_before) = tokio::select! {
                message = async {
                    match &mut grades {
                        Some(grades) => grades.recv().await,
                        None => self.rx_primary.recv().await.map(|message| (message, None)),
                    }
                } => match message {
                    Some(message) => message,
                    None => break,
                },
                header = leaders.recv(), if mirror_open => {
                    if let Some(header) = header {
                        self.register_prefix_header(header, Source::Mirror, &mut state);
                        if !state.ready_pending.is_empty() {
                            self.drain_ready_leaders(&mut state).await;
                        }
                    } else {
                        mirror_open = false;
                    }
                    continue;
                }
                _ = async {
                    match next_leader_retry {
                        Some(deadline) => time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    self.retry_missing_leaders(&mut state).await;
                    self.replay_lock_messages(&mut state).await;
                    self.flush_aba_outbox(&mut state).await;
                    continue;
                }
            };
            if enabled {
                self.register_ordinary_prefix(&message, &mut leaders, &mut state);
            }
            if let ConsensusMessage::RoundAdvanced(_round) = message {
                // Closing ABA inputs requires a formally accepted DAG quorum at
                // round r+2 and is driven strictly by `flush_admission`.
                continue;
            }
            if let ConsensusMessage::ProposerJump { from, to } = message {
                self.on_proposer_jump(from, to, &mut state).await;
                continue;
            }
            if let ConsensusMessage::Recovered(header, targets) = message {
                if !targets.is_empty() {
                    state.record_virtual_leader_targets(header.block_digest(), targets);
                }
                self.process_recovered_header(header, &mut state).await;
                self.flush_aba_outbox(&mut state).await;
                continue;
            }
            let (
                observed_round,
                observed_origin,
                first_observation,
                promoted,
                history_owners,
                newly_revealed,
            ) = match message {
                ConsensusMessage::RoundAdvanced(_) | ConsensusMessage::ProposerJump { .. } => {
                    unreachable!()
                }
                ConsensusMessage::Recovered(..) => unreachable!(),
                ConsensusMessage::Observed(header, targets) => {
                    if !targets.is_empty() {
                        state.record_virtual_leader_targets(header.block_digest(), targets);
                    }
                    let newly_revealed = state.record_coin_share(&header, &self.committee);
                    let round = header.round;
                    let certificate = Certificate {
                        header,
                        votes: Vec::new(),
                    };
                    let origin = certificate.origin();
                    let first = !state.observed.contains_key(&certificate.digest());
                    let owners = state.observe(certificate);
                    (
                        round,
                        origin,
                        first,
                        state.promote_ready(),
                        owners,
                        newly_revealed,
                    )
                }
                ConsensusMessage::GradeOne(certificate) => {
                    debug!("Grade 1 delivered {:?}", certificate);
                    let newly_revealed =
                        state.record_coin_share(&certificate.header, &self.committee);
                    let round = certificate.round();
                    let origin = certificate.origin();
                    let first = !state.observed.contains_key(&certificate.digest());
                    #[cfg(feature = "benchmark")]
                    let grade_digest = certificate.digest();
                    let owners = state.insert_grade_one(certificate);
                    #[cfg(feature = "benchmark")]
                    self.log_grade_applied(1, round, &grade_digest, origin, _grade_before, &state);
                    (
                        round,
                        origin,
                        first,
                        state.promote_ready(),
                        owners,
                        newly_revealed,
                    )
                }
                ConsensusMessage::GradeTwo(certificate) => {
                    debug!("Grade 2 delivered {:?}", certificate);
                    let newly_revealed =
                        state.record_coin_share(&certificate.header, &self.committee);
                    let round = certificate.round();
                    let first = !state.observed.contains_key(&certificate.digest());
                    let owners = state.observe(certificate.clone());
                    state.mark_grade_two(certificate.digest());
                    #[cfg(feature = "benchmark")]
                    self.log_grade_applied(
                        2,
                        round,
                        &certificate.digest(),
                        certificate.origin(),
                        _grade_before,
                        &state,
                    );
                    (
                        round,
                        certificate.origin(),
                        first,
                        state.promote_ready(),
                        owners,
                        newly_revealed,
                    )
                }
                ConsensusMessage::Aba(sender, bytes) => {
                    self.process_aba_payload(sender, &bytes, &mut state).await;
                    self.replay_lock_messages(&mut state).await;
                    self.process_dirty_aba_instances(&mut state).await;
                    self.flush_aba_outbox(&mut state).await;
                    continue;
                }
                ConsensusMessage::AbaBatch(sender, batch) => {
                    for bytes in batch {
                        self.process_aba_payload(sender, &bytes, &mut state).await;
                    }
                    self.replay_lock_messages(&mut state).await;
                    self.process_dirty_aba_instances(&mut state).await;
                    self.flush_aba_outbox(&mut state).await;
                    continue;
                }
            };

            // Flush newly accepted blocks to Core immediately so the proposer can
            // advance rounds in parallel with commit ordering and GC below.
            if !state.admission.newly_accepted.is_empty() {
                self.flush_admission(&mut state).await;
            }

            // Refresh only cached orders affected by newly arrived forced
            // causal history; this avoids rescanning historical leaders.
            for owner_round in history_owners {
                if let Some(leader) = state.pending_leaders.get(&owner_round).cloned() {
                    let ordered = self.order_dag(&leader, &state);
                    state.pending_order.insert(owner_round, ordered);
                    state.wake_pending(owner_round);
                }
            }

            // Legacy deterministic designation only when coin leader is disabled (unit tests).
            if !state.use_coin_leader {
                let designated = self.leader_authority(observed_round);
                if state.leaders.insert(observed_round, designated).is_none() {
                    debug!("Round {} designated leader {}", observed_round, designated);
                }
            }
            // Incremental hot path: a block in support round r can affect only
            // the leaders at r-1 (rule 1) and r-2 (rule 2 / ABA input). Also
            // inspect rounds of blocks newly promoted from VDag, since a late
            // promotion can cross a Dag-only threshold.
            let mut affected_rounds: BTreeSet<_> =
                promoted.iter().map(Certificate::round).collect();
            if let Some(target_round) = newly_revealed {
                if let Some(leader_block) = self.observed_leader(target_round, &state) {
                    if state.leader_prefix.is_some() {
                        self.register_prefix_header(
                            leader_block.header,
                            Source::Unmirrored,
                            &mut state,
                        );
                    }
                }
                state.dirty_aba_instances.insert(target_round);
                affected_rounds.extend(
                    (target_round + 1..=target_round + 2)
                        .filter(|round| state.observed_by_round.contains_key(round)),
                );
            }
            // GoodObserved also crosses its threshold when an already observed
            // leader enters the DAG after its round-(r+1) votes arrived.
            affected_rounds.extend(promoted.iter().filter_map(|block| {
                let round = block.round();
                (Some(block.origin()) == self.revealed_leader_authority(round, &state)
                    && state.observed_by_round.contains_key(&(round + 1)))
                .then_some(round + 1)
            }));
            if first_observation {
                affected_rounds.insert(observed_round);
                let digest = &state.observed_by_round[&observed_round][&observed_origin];
                // Late intermediate data completes two-hop paths from its
                // children; a late leader also unlocks its own cached support.
                if state.strong_children.contains_key(digest) {
                    affected_rounds.insert(observed_round + 1);
                }
                if Some(observed_origin) == self.revealed_leader_authority(observed_round, &state) {
                    state.dirty_aba_instances.insert(observed_round);
                    affected_rounds.extend(
                        (observed_round + 1..=observed_round + 2)
                            .filter(|round| state.observed_by_round.contains_key(round)),
                    );
                }
            }
            if let Some(prefix) = state.leader_prefix.as_mut() {
                affected_rounds.extend(prefix.take_dirty());
            }
            for support_round in affected_rounds {
                // Lazy ABA start: fast-path Rule 1/2 commits retain their LockWitness
                // and stay silent on ABA unless a peer already started ABA for that round.
                let one_active = support_round.checked_sub(1).map_or(false, |r| {
                    state.aba_instances.contains_key(&r) || state.buffered_aba.contains_key(&r)
                });
                let two_active = support_round.checked_sub(2).map_or(false, |r| {
                    state.aba_instances.contains_key(&r) || state.buffered_aba.contains_key(&r)
                });
                self.evaluate_commit_rule_one(support_round, &mut state, one_active)
                    .await;
                self.evaluate_commit_rule_two(support_round, &mut state, two_active)
                    .await;
            }
            self.resolve_requested_leaders(&mut state).await;
            self.replay_lock_messages(&mut state).await;
            if !state.ready_pending.is_empty() {
                self.drain_ready_leaders(&mut state).await;
            }
            self.process_dirty_aba_instances(&mut state).await;
            if state.zero_input_checked_through < state.highest_entered_round.saturating_sub(3) {
                self.input_zero_at_round_end(state.highest_entered_round, &mut state)
                    .await;
            }
            self.flush_aba_outbox(&mut state).await;
        }
    }

    async fn process_recovered_header(&mut self, header: Header, state: &mut State) {
        let newly_revealed = state.record_coin_share(&header, &self.committee);
        let certificate = Certificate {
            header,
            votes: Vec::new(),
        };
        let owners = state.observe(certificate);
        for owner_round in owners {
            if let Some(leader) = state.pending_leaders.get(&owner_round).cloned() {
                let ordered = self.order_dag(&leader, state);
                state.pending_order.insert(owner_round, ordered);
                state.wake_pending(owner_round);
            }
        }
        state.promote_ready();
        if let Some(target_round) = newly_revealed {
            if let Some(leader_block) = self.observed_leader(target_round, state) {
                if state.leader_prefix.is_some() {
                    self.register_prefix_header(leader_block.header, Source::Recovered, state);
                }
            }
            let one_active = state.aba_instances.contains_key(&target_round)
                || state.buffered_aba.contains_key(&target_round);
            self.evaluate_commit_rule_one(target_round + 1, state, one_active)
                .await;
            self.evaluate_commit_rule_two(target_round + 2, state, one_active)
                .await;
        }
        self.resolve_requested_leaders(state).await;
        if !state.ready_pending.is_empty() {
            self.drain_ready_leaders(state).await;
        }
        // Recovery can update evidence for a currently running ABA instance.
        // It must not start one for the recovered historical round.
        let active_aba_instances = &state.aba_instances;
        state
            .dirty_aba_instances
            .retain(|leader_round| active_aba_instances.contains_key(leader_round));
        self.process_dirty_aba_instances(state).await;
        self.replay_lock_messages(state).await;
        if state.zero_input_checked_through < state.highest_entered_round.saturating_sub(3) {
            self.input_zero_at_round_end(state.highest_entered_round, state)
                .await;
        }
    }

    #[cfg(feature = "benchmark")]
    fn log_grade_applied(
        &self,
        grade: u8,
        round: Round,
        digest: &Digest,
        origin: PublicKey,
        stamp: Option<(primary::GradeWatermark, u64)>,
        state: &State,
    ) {
        if let Some((before, required_one)) = stamp {
            let is_leader = Some(origin) == self.revealed_leader_authority(round, state);
            info!("Benchmark grade applied grade {} round {} block {:?} leader {} ordinary_before {} one_before {} two_before {} required_one {}",
                grade, round, digest, is_leader, before.ordinary, before.one, before.two, required_one);
        }
    }

    async fn flush_aba_outbox(&mut self, state: &mut State) {
        if state.aba_outbox.is_empty() {
            return;
        }
        // Serialize one compact vector per ingress batch rather than wrapping
        // every ABA message in its own independently serialized allocation.
        let messages = std::mem::take(&mut state.aba_outbox);
        let batch = vec![bincode::serialize(&messages).expect("Failed to serialize ABA batch")];
        self.tx_primary
            .send(ConsensusCommand::AbaBroadcast(batch))
            .await
            .expect("Failed to send ABA batch to primary");
    }

    async fn ensure_aba_instance(&mut self, leader_round: Round, state: &mut State) {
        if leader_round == 0
            || state.aba_decisions.contains_key(&leader_round)
            || (leader_round <= state.admission.finalized_prefix
                && leader_round < state.last_committed_round.saturating_sub(self.gc_depth))
        {
            return;
        }
        if state.aba_instances.contains_key(&leader_round) {
            return;
        }
        state.aba_instances.insert(
            leader_round,
            Aba::new(
                self.committee.clone(),
                self.name,
                leader_round,
                DeterministicCoin::new(0x4f52_4341),
            ),
        );
        state
            .aba_started_at
            .entry(leader_round)
            .or_insert_with(Instant::now);
        #[cfg(feature = "benchmark")]
        info!("Benchmark ABA started round {}", leader_round);
        if let Some(buffered) = state.buffered_aba.remove(&leader_round) {
            for (sender, message) in buffered {
                self.process_aba_message(sender, message, state).await;
            }
        }
    }

    async fn process_aba_payload(&mut self, sender: PublicKey, bytes: &[u8], state: &mut State) {
        match bincode::deserialize::<Vec<AbaMessage>>(bytes) {
            Ok(messages) => {
                for message in messages {
                    self.process_aba_message(sender, message, state).await;
                }
            }
            Err(batch_error) => match bincode::deserialize::<AbaMessage>(bytes) {
                Ok(message) => self.process_aba_message(sender, message, state).await,
                Err(_) => warn!("Ignoring malformed ABA batch: {}", batch_error),
            },
        }
    }

    async fn process_aba_message(
        &mut self,
        sender: PublicKey,
        mut message: AbaMessage,
        state: &mut State,
    ) {
        let instance = message.instance;
        if self.committee.stake(&sender) == 0 || instance == 0 {
            return;
        }
        if !state.aba_instances.contains_key(&instance) {
            if state.aba_decisions.contains_key(&instance)
                || (instance <= state.admission.finalized_prefix
                    && instance < state.last_committed_round.saturating_sub(self.gc_depth))
            {
                return;
            }
            let can_wake = state.lock_witnesses.contains_key(&instance)
                || state.direct_commit_ready.contains(&instance)
                || state.observed_by_round.contains_key(&instance)
                || instance <= state.highest_entered_round;
            if !can_wake {
                state
                    .buffered_aba
                    .entry(instance)
                    .or_default()
                    .push((sender, message));
                return;
            }
            Box::pin(self.ensure_aba_instance(instance, state)).await;
            if !state.aba_inputs.contains(&instance) && !state.aba_decisions.contains_key(&instance)
            {
                if state.lock_witnesses.contains_key(&instance) {
                    Box::pin(self.offer_aba_input(instance, BinaryValue::One, state)).await;
                } else if instance <= state.zero_input_checked_through {
                    Box::pin(self.evaluate_aba_r_plus_two_input(instance, state)).await;
                    if !state.aba_inputs.contains(&instance)
                        && !state.aba_decisions.contains_key(&instance)
                        && self.unobserved_virtual_leader_target(instance, state).is_none()
                    {
                        Box::pin(self.offer_aba_input(instance, BinaryValue::Zero, state)).await;
                    }
                }
            }
            if !state.aba_instances.contains_key(&instance) {
                return;
            }
        }
        if let AbaMessageKind::Locked(phase, ref witness) = message.kind {
            if let Some(known) = state.lock_witnesses.get(&instance) {
                // A previously verified lock for this leader supplies the
                // external validity proof for any authenticated vote for it.
                if known.leader != witness.leader {
                    return;
                }
            } else {
                match self.validate_lock(instance, witness, state) {
                    Evidence::Invalid => return,
                    Evidence::Missing(missing) => {
                        self.fetch_lock_evidence(instance, &missing, state).await;
                        state
                            .pending_locks
                            .insert((instance, sender, message.round, phase), (message, missing));
                        return;
                    }
                    Evidence::Valid => {
                        state.lock_witnesses.insert(instance, witness.clone());
                    }
                }
            }
            message.kind = normalize_one(phase);
        } else if one_phase(&message.kind).is_some() {
            return;
        }
        let actions = state
            .aba_instances
            .get_mut(&instance)
            .unwrap()
            .handle_message(sender, message);
        self.handle_aba_actions(instance, actions, state).await;
    }

    async fn offer_aba_input(
        &mut self,
        leader_round: Round,
        value: BinaryValue,
        state: &mut State,
    ) {
        if value == BinaryValue::One && !state.lock_witnesses.contains_key(&leader_round) {
            return;
        }
        self.ensure_aba_instance(leader_round, state).await;
        // Replaying buffered messages can decide the instance and retire it.
        let aba = match state.aba_instances.get_mut(&leader_round) {
            Some(aba) if aba.decision().is_none() => aba,
            _ => return,
        };
        if !state.aba_inputs.insert(leader_round) {
            return;
        }
        debug!("ABA instance {} receives input {:?}", leader_round, value);
        #[cfg(feature = "benchmark")]
        info!(
            "Benchmark ABA local input round {} value {:?}",
            leader_round, value
        );
        let actions = aba.propose(value);
        self.handle_aba_actions(leader_round, actions, state).await;
    }

    async fn handle_aba_actions(
        &mut self,
        leader_round: Round,
        actions: Vec<AbaAction>,
        state: &mut State,
    ) {
        for action in actions {
            match action {
                AbaAction::Broadcast(mut message) => {
                    if let Some(phase) = one_phase(&message.kind) {
                        if let Some(witness) = state.lock_witnesses.get(&leader_round) {
                            message.kind = AbaMessageKind::Locked(phase, witness.clone());
                        } else {
                            continue;
                        }
                    }
                    state.aba_outbox.push(message);
                }
                AbaAction::Decide(value) => {
                    if value == BinaryValue::One
                        && !state.lock_witnesses.contains_key(&leader_round)
                    {
                        continue;
                    }
                    // ABA is the cold-path trigger for an older leader. Before
                    // applying its output, perform one final targeted scan of
                    // that leader's rule-1 and rule-2 support rounds. A direct
                    // rule result retains precedence over ABA 0.
                    Box::pin(self.evaluate_commit_rule_one(leader_round + 1, state, false)).await;
                    Box::pin(self.evaluate_commit_rule_two(leader_round + 2, state, false)).await;
                    if state.aba_decisions.insert(leader_round, value).is_none() {
                        if let Some(prefix) = state.leader_prefix.as_mut() {
                            prefix.record_aba(
                                leader_round,
                                value,
                                state.admission.finalized_prefix,
                            );
                            state.wake_pending(leader_round);
                        }
                        if let Some(started_at) = state.aba_started_at.remove(&leader_round) {
                            #[cfg(feature = "benchmark")]
                            info!(
                                "ABA duration round {} ms {}",
                                leader_round,
                                started_at.elapsed().as_millis()
                            );
                        }
                        self.apply_aba_decision(leader_round, value, state).await;
                    }
                }
            }
        }
        // A certified DECIDE contains f+1 authenticated votes, so reliable
        // dissemination no longer depends on this instance retaining all of
        // its BVAL/AUX round state.
        let certified = state
            .aba_instances
            .get(&leader_round)
            .map_or(false, Aba::decision_certified);
        if certified {
            state.aba_instances.remove(&leader_round);
            state.buffered_aba.remove(&leader_round);
            state
                .pending_locks
                .retain(|(round, _, _, _), _| *round != leader_round);
        }
    }

    async fn apply_aba_decision(
        &mut self,
        leader_round: Round,
        value: BinaryValue,
        state: &mut State,
    ) {
        let aba_rule = 3;
        match value {
            BinaryValue::Zero => {
                assert!(
                    !state.direct_commit_ready.contains(&leader_round),
                    "Safety violation: ABA decided 0 for directly commit-ready leader round {}",
                    leader_round
                );
                debug!("ABA skips leader round {}", leader_round);
                self.mark_rule_skipped(leader_round, aba_rule, state);
                self.drain_ready_leaders(state).await;
            }
            BinaryValue::One => {
                if state.direct_commit_ready.contains(&leader_round) {
                    return;
                }
                let leader_id = match state.lock_witnesses.get(&leader_round) {
                    Some(witness) => witness.leader.clone(),
                    None => return,
                };
                if let Some(leader) = state.observed.get(&leader_id).cloned() {
                    self.queue_leader_commit(leader, aba_rule, state).await;
                } else if !state.missing_leader_requests.contains_key(&leader_round) {
                    state
                        .leader_commit_rules
                        .entry(leader_round)
                        .or_insert(aba_rule);
                    self.tx_primary
                        .send(ConsensusCommand::FetchBlocks(leader_round, vec![leader_id]))
                        .await
                        .expect("Failed to fetch ABA leader");
                    state
                        .missing_leader_requests
                        .insert(leader_round, Instant::now() + LEADER_RETRY_DELAY);
                }
            }
        }
    }

    async fn resolve_requested_leaders(&mut self, state: &mut State) {
        let rounds: Vec<_> = state.missing_leader_requests.keys().cloned().collect();
        for round in rounds {
            if let Some(leader) = state
                .lock_witnesses
                .get(&round)
                .and_then(|lock| state.observed.get(&lock.leader))
                .cloned()
            {
                state.missing_leader_requests.remove(&round);
                let rule = state.leader_commit_rules.get(&round).copied().unwrap_or(3);
                self.queue_leader_commit(leader, rule, state).await;
            }
        }
    }

    async fn send_leader_request(&mut self, round: Round, state: &State) {
        let authority = match self.revealed_leader_authority(round, state) {
            Some(authority) => authority,
            None => return,
        };
        self.tx_primary
            .send(ConsensusCommand::LeaderRequest(round, authority))
            .await
            .expect("Failed to request decided leader");
    }

    async fn request_missing_leader(&mut self, round: Round, state: &mut State) {
        if state.skipped_leaders.contains(&round) || self.observed_leader(round, state).is_some() {
            state.missing_leader_requests.remove(&round);
            return;
        }
        self.send_leader_request(round, state).await;
        state
            .missing_leader_requests
            .insert(round, Instant::now() + LEADER_RETRY_DELAY);
    }

    async fn retry_missing_leaders(&mut self, state: &mut State) {
        let now = Instant::now();
        let rounds: Vec<_> = state
            .missing_leader_requests
            .iter()
            .filter_map(|(round, deadline)| (*deadline <= now).then_some(*round))
            .collect();
        for round in rounds {
            if state.skipped_leaders.contains(&round)
                || state
                    .leader_prefix
                    .as_ref()
                    .and_then(|prefix| prefix.decision(round))
                    .or_else(|| state.aba_decisions.get(&round).copied())
                    != Some(BinaryValue::One)
            {
                state.missing_leader_requests.remove(&round);
                continue;
            }
            debug!(
                "Retrying request for missing ABA-decided leader round {}",
                round
            );
            if let Some(lock) = state.lock_witnesses.get(&round) {
                self.tx_primary
                    .send(ConsensusCommand::FetchBlocks(
                        round,
                        vec![lock.leader.clone()],
                    ))
                    .await
                    .expect("Failed to fetch ABA leader");
            } else {
                self.send_leader_request(round, state).await;
            }
            state
                .missing_leader_requests
                .insert(round, Instant::now() + LEADER_RETRY_DELAY);
        }
    }

    async fn evaluate_aba_r_plus_two_input(&mut self, leader_round: Round, state: &mut State) {
        let aba_requested = state.aba_instances.contains_key(&leader_round)
            || state.buffered_aba.contains_key(&leader_round);
        if state.aba_inputs.contains(&leader_round)
            || (!aba_requested && state.direct_commit_ready.contains(&leader_round))
        {
            state.pending_aba_evidence.remove(&leader_round);
            return;
        }
        let leader = match self.observed_leader(leader_round, state) {
            Some(leader) => leader,
            None => return,
        };
        let digest = leader.digest();
        let support_round = leader_round + 2;
        let key = (support_round, digest.clone());
        let mut support = state.aba_support.remove(&key).unwrap_or_default();
        // The paper defines the input lock over the accepted DAG snapshot,
        // never over merely observed Grade-1 data.
        let pending = state
            .pending_aba_evidence
            .remove(&leader_round)
            .unwrap_or_default();
        let blocks: Vec<_> = if pending.is_empty() && !support.initialized {
            // Compatibility path for restored/test state that predates the
            // event index. Production updates normally use `pending` below.
            state
                .dag
                .get(&support_round)
                .into_iter()
                .flat_map(|x| x.values())
                .chain(
                    state
                        .vdag
                        .get(&support_round)
                        .into_iter()
                        .flat_map(|x| x.values()),
                )
                .filter(|(block_digest, _)| state.admission.positions.contains_key(block_digest))
                .map(|(block_digest, block)| (block_digest.clone(), block.clone()))
                .collect()
        } else {
            pending
                .into_iter()
                .filter(|block_digest| state.admission.positions.contains_key(block_digest))
                .filter_map(|block_digest| {
                    state
                        .observed
                        .get(&block_digest)
                        .cloned()
                        .map(|block| (block_digest, block))
                })
                .collect()
        };
        support.initialized |= !blocks.is_empty();
        // Pending evidence is already deduplicated. Re-evaluate it when a late
        // parent changes a formerly unknown strong or virtual path.
        for (_, block) in &blocks {
            let origin = block.origin();
            let strong = self.has_two_hop_strong_path(block, &digest, state);
            let strong_or_virtual = strong || self.has_two_hop_virtual_path(block, &digest, state);
            if strong {
                support.strong.insert(origin);
            }
            if strong_or_virtual {
                support.strong_or_virtual.insert(origin);
            }
        }
        let any_strong = !support.strong.is_empty();
        let stake: Stake = support
            .strong_or_virtual
            .iter()
            .map(|name| self.committee.stake(name))
            .sum();
        state.aba_support.insert(key, support);
        if !state.aba_inputs.contains(&leader_round) {
            let leader = match self.observed_leader(leader_round, state) {
                Some(leader) => leader,
                None => return,
            };
            let rule = if any_strong {
                LockRule::StrongLock
            } else if stake >= self.committee.validity_threshold() {
                LockRule::VirtualLock
            } else {
                return;
            };
            if let Some(witness) = self.build_lock(&leader, rule, state) {
                state.lock_witnesses.insert(leader_round, witness);
                self.offer_aba_input(leader_round, BinaryValue::One, state)
                    .await;
            }
        }
    }

    async fn process_dirty_aba_instances(&mut self, state: &mut State) {
        while let Some(leader_round) = state.dirty_aba_instances.iter().next().cloned() {
            state.dirty_aba_instances.remove(&leader_round);
            if !state.aba_decisions.contains_key(&leader_round) {
                self.evaluate_aba_r_plus_two_input(leader_round, state)
                    .await;
            } else {
                state.pending_aba_evidence.remove(&leader_round);
            }
        }
    }

    fn unobserved_virtual_leader_target(
        &self,
        leader_round: Round,
        state: &State,
    ) -> Option<Digest> {
        let support_round = leader_round + 2;
        let mut support: HashMap<Digest, Stake> = HashMap::new();
        for (author, (_, block)) in state.dag.get(&support_round).into_iter().flatten() {
            let weight = self.committee.stake(author);
            let mut targets_for_author = HashSet::new();
            for parent in &block.header.parents {
                if let Some(targets) = state.admission.virtual_leader_targets.get(parent) {
                    for target in targets {
                        if !state.observed.contains_key(target) {
                            targets_for_author.insert(target.clone());
                        }
                    }
                }
            }
            for target in targets_for_author {
                let entry = support.entry(target.clone()).or_default();
                *entry += weight;
                if *entry >= self.committee.validity_threshold() {
                    return Some(target);
                }
            }
        }
        None
    }

    async fn input_zero_at_round_end(&mut self, current_round: Round, state: &mut State) {
        let deadline = current_round.saturating_sub(3);
        let mut next_checked = state.zero_input_checked_through;
        for leader_round in state.zero_input_checked_through.saturating_add(1)..=deadline {
            // Closing ABA_r with 0 requires a formally accepted quorum at r+2
            // so Lemma 6 (direct-votes inheritance) holds deterministically.
            let support_stake: Stake = state
                .dag
                .get(&(leader_round + 2))
                .into_iter()
                .flat_map(|row| row.keys())
                .map(|name| self.committee.stake(name))
                .sum();
            if support_stake < self.committee.quorum_threshold() {
                break;
            }
            if self.revealed_leader_authority(leader_round, state).is_none() {
                break;
            }
            let aba_requested = state.aba_instances.contains_key(&leader_round)
                || state.buffered_aba.contains_key(&leader_round);
            if !state.aba_inputs.contains(&leader_round) {
                self.evaluate_commit_rule_one(leader_round + 1, state, aba_requested)
                    .await;
                self.evaluate_commit_rule_two(leader_round + 2, state, aba_requested)
                    .await;
            }
            if state.direct_commit_ready.contains(&leader_round) && !aba_requested {
                next_checked = leader_round;
                continue;
            }
            if !state.aba_inputs.contains(&leader_round) {
                let witness = self
                    .observed_leader(leader_round, state)
                    .and_then(|leader| {
                        [LockRule::StrongLock, LockRule::VirtualLock]
                            .iter()
                            .find_map(|rule| self.build_lock(&leader, rule.clone(), state))
                    });
                if let Some(witness) = witness {
                    state.lock_witnesses.insert(leader_round, witness);
                    self.offer_aba_input(leader_round, BinaryValue::One, state)
                        .await;
                } else if state.direct_commit_ready.contains(&leader_round)
                    && state.lock_witnesses.contains_key(&leader_round)
                {
                    self.offer_aba_input(leader_round, BinaryValue::One, state)
                        .await;
                } else if let Some(missing_target) =
                    self.unobserved_virtual_leader_target(leader_round, state)
                {
                    // f+1 accepted round-(r+2) vertices reference an unobserved
                    // round-r leader via virtual paths. Recover it before closing.
                    state
                        .admission
                        .requests
                        .entry(missing_target)
                        .or_insert_with(|| (leader_round, Instant::now()));
                    break;
                } else {
                    self.offer_aba_input(leader_round, BinaryValue::Zero, state)
                        .await;
                }
            }
            next_checked = leader_round;
        }
        state.zero_input_checked_through = state.zero_input_checked_through.max(next_checked);
    }

    /// Deterministically designates one authority as leader for every round.
    /// A round has a designated leader even before its proposal arrives.
    fn leader_authority(&self, round: Round) -> PublicKey {
        self.committee.leader_for_round(round)
    }

    /// Returns `(observed_stake, dag_stake)` for round-`round` blocks that
    /// strongly reference `leader_digest`. Observed support is the union of
    /// Dag and VDag and counts each authority at most once.
    fn strong_support_stake(
        &self,
        round: Round,
        leader_digest: &Digest,
        state: &State,
    ) -> (Stake, Stake) {
        if let Some(slot) = state
            .leader_prefix
            .as_ref()
            .and_then(|p| p.evidence(round.saturating_sub(1), leader_digest))
        {
            return slot.one;
        }
        state.support.one(round, leader_digest)
    }

    /// Evaluate commit rule 1 using round `r` as support for the leader of
    /// round `r-1`. A leader already marked commit-ready is never rechecked.
    async fn evaluate_commit_rule_one(
        &mut self,
        r: Round,
        state: &mut State,
        propagate_aba_input: bool,
    ) {
        if r < 2 {
            return;
        }
        let leader_round = r - 1;
        if self.adversarial_leader(leader_round, state)
            || self.defer_rule_one_to_rule_two(leader_round, state)
        {
            return;
        }
        if state.committed_leaders.contains(&leader_round)
            || state.leader_commit_rules.contains_key(&leader_round)
            || state.pending_leaders.contains_key(&leader_round)
        {
            return;
        }
        let leader = match self.observed_leader(leader_round, state) {
            Some(leader) => leader,
            None => return,
        };
        let leader_digest = leader.digest();

        let (observed_stake, dag_stake) = self.strong_support_stake(r, &leader_digest, state);
        if observed_stake < self.committee.quorum_threshold()
            && dag_stake < self.committee.validity_threshold()
        {
            return;
        }
        let witness = [LockRule::GoodAccepted, LockRule::GoodObserved]
            .iter()
            .find_map(|rule| self.build_lock(&leader, rule.clone(), state));
        match witness {
            Some(lock) => {
                state.lock_witnesses.insert(leader_round, lock);
            }
            None => return,
        }

        debug!(
            "Leader {:?} satisfies commit rule 1: observed {}, Dag {}",
            leader, observed_stake, dag_stake
        );
        state.direct_commit_ready.insert(leader.round());
        if propagate_aba_input {
            self.offer_aba_input(leader.round(), BinaryValue::One, state)
                .await;
        }
        self.queue_leader_commit(leader, 1, state).await;
    }

    /// Evaluate commit rule 2 for observed round `q` and leader round `q-2`.
    async fn evaluate_commit_rule_two(
        &mut self,
        q: Round,
        state: &mut State,
        propagate_aba_input: bool,
    ) {
        if q < 3 {
            return;
        }
        let leader_round = q - 2;
        if self.adversarial_leader(leader_round, state) {
            return;
        }
        if state.committed_leaders.contains(&leader_round)
            || state.leader_commit_rules.contains_key(&leader_round)
            || state.pending_leaders.contains_key(&leader_round)
        {
            return;
        }

        let leader = match self.observed_leader(leader_round, state) {
            Some(leader) => leader,
            None => return,
        };
        let leader_digest = leader.digest();
        let (observed_strong, dag_strong, dag_strong_or_virtual) =
            self.rule_two_support_stake(q, &leader_digest, state);

        let condition_one = observed_strong >= self.committee.quorum_threshold();
        let condition_two = dag_strong >= self.committee.validity_threshold();
        let condition_three = dag_strong_or_virtual >= self.committee.quorum_threshold();
        if !condition_one && !condition_two && !condition_three {
            return;
        }
        let witness = [
            LockRule::DeferredAccepted,
            LockRule::DeferredObserved,
            LockRule::DeferredVirtual,
        ]
        .iter()
        .find_map(|rule| self.build_lock(&leader, rule.clone(), state));
        match witness {
            Some(lock) => {
                #[cfg(feature = "benchmark")]
                info!(
                    "Benchmark queue witness round {} leader {:?} rule {:?} paths {:?}",
                    leader_round, lock.leader, lock.rule, lock.paths
                );
                state.lock_witnesses.insert(leader_round, lock);
            }
            None => return,
        }

        // The cached union is monotone. On this one-time state transition,
        // use the original predicate for every current formal-DAG author:
        // confirmed strong evidence survives GC, a virtual path needs its middle.
        if condition_three
            && !state.grade_two.contains(&leader_digest)
            && self.current_dag_union_stake(q, &leader_digest, state)
                >= self.committee.quorum_threshold()
        {
            debug!("Commit rule 2 forces grade 2 for {:?}", leader);
            state.mark_grade_two(leader_digest.clone());
            state.promote_ready();
        }

        // Conditions 1 and 2 normally operate on a grade-2 Leader already in
        // Dag. Condition 3 may promote it immediately above. If dependencies
        // still prevent promotion, the ordered pending queue retains it.
        debug!(
            "Leader {:?} satisfies commit rule 2: observed-strong {}, Dag-strong {}, Dag-strong-or-virtual {}",
            leader, observed_strong, dag_strong, dag_strong_or_virtual
        );
        state.direct_commit_ready.insert(leader.round());
        if propagate_aba_input {
            self.offer_aba_input(leader.round(), BinaryValue::One, state)
                .await;
        }
        self.queue_leader_commit(leader, 2, state).await;
    }

    fn current_dag_union_stake(&self, q: Round, digest: &Digest, state: &State) -> Stake {
        let strong = state.support.dag_strong_support.get(&(q, digest.clone()));
        state
            .dag
            .get(&q)
            .into_iter()
            .flat_map(|row| row.values())
            .filter(|(_, block)| {
                strong.map_or(false, |s| s.authors.contains(&block.origin()))
                    || self.has_two_hop_virtual_path(block, digest, state)
            })
            .map(|(_, block)| self.committee.stake(&block.origin()))
            .sum()
    }

    /// Counts rule-2 support in round `q`, with each authority counted once.
    fn rule_two_support_stake(
        &self,
        q: Round,
        leader_digest: &Digest,
        state: &State,
    ) -> (Stake, Stake, Stake) {
        if let Some(slot) = state
            .leader_prefix
            .as_ref()
            .and_then(|p| p.evidence(q.saturating_sub(2), leader_digest))
        {
            return slot.two;
        }
        state.support.two(q, leader_digest)
    }

    /// ABA compares round r+2 with round r; validated strong edges
    /// always go back one round, so exactly two hops cover every strong path.
    fn has_two_hop_strong_path(&self, block: &Certificate, target: &Digest, state: &State) -> bool {
        if let Some(ancestors) = state.two_hop_ancestors.get(&block.digest()) {
            return ancestors.contains(target);
        }
        block.header.parents.iter().any(|parent_digest| {
            Self::observed_certificate(parent_digest, state)
                .map_or(false, |parent| parent.header.parents.contains(target))
        })
    }

    /// Exactly two hops: one strong edge followed by one virtual edge to the
    /// target leader.
    fn has_two_hop_virtual_path(
        &self,
        block: &Certificate,
        target: &Digest,
        state: &State,
    ) -> bool {
        block.header.parents.iter().any(|parent_digest| {
            Self::observed_certificate(parent_digest, state)
                .map_or(false, |parent| parent.header.virtual_edges.contains(target))
        })
    }

    fn observed_leader(&self, round: Round, state: &State) -> Option<Certificate> {
        let authority = self.revealed_leader_authority(round, state)?;
        state
            .dag
            .get(&round)
            .and_then(|blocks| blocks.get(&authority))
            .or_else(|| {
                state
                    .vdag
                    .get(&round)
                    .and_then(|blocks| blocks.get(&authority))
            })
            .map(|(_, certificate)| certificate.clone())
            .or_else(|| {
                state
                    .observed_by_round
                    .get(&round)
                    .and_then(|blocks| blocks.get(&authority))
                    .and_then(|digest| state.observed.get(digest))
                    .cloned()
            })
    }

    fn observed_certificate<'a>(digest: &Digest, state: &'a State) -> Option<&'a Certificate> {
        state.observed.get(digest).or_else(|| {
            // Compatibility fallback for restored/test state assembled
            // without going through `insert_grade_one`.
            state
                .dag
                .values()
                .chain(state.vdag.values())
                .flat_map(|round| round.values())
                .find(|(candidate, _)| candidate == digest)
                .map(|(_, certificate)| certificate)
        })
    }

    /// Queue a leader once and commit ready leaders in consecutive round order.
    async fn queue_leader_commit(&mut self, leader: Certificate, rule: u8, state: &mut State) {
        let round = leader.round();
        if state.committed_leaders.contains(&round)
            || state.skipped_leaders.contains(&round)
            || state.pending_leaders.contains_key(&round)
        {
            return;
        }
        if let Some(existing) = state.leader_commit_rules.get(&round) {
            if *existing != rule {
                return;
            }
        } else {
            state.leader_commit_rules.insert(round, rule);
        }
        state.missing_leader_requests.remove(&round);
        state.force_observed_history_to_dag(leader.clone(), round);
        if let Some(_ready_at) = state.record_rule_ready(round) {
            #[cfg(feature = "benchmark")]
            info!(
                "Leader commit-ready round {} digest {:?} at {}",
                round,
                leader.header.digest(),
                _ready_at
            );
        }
        let ordered = if state.dag_digests.contains(&leader.digest()) {
            self.order_dag(&leader, state)
        } else {
            Vec::new()
        };
        #[cfg(feature = "benchmark")]
        {
            let ready_at = state.rule_ready_at_ms[&round];
            for certificate in &ordered {
                if Some(certificate.origin())
                    != self.revealed_leader_authority(certificate.round(), state)
                {
                    let digest = certificate.header.digest();
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        state.rule_order_ready_at.entry(digest)
                    {
                        entry.insert(ready_at);
                        info!(
                            "Header rule-ordered round {} digest {:?}",
                            certificate.round(),
                            certificate.header.digest()
                        );
                    }
                }
            }
        }
        state.pending_order.insert(round, ordered);
        state.pending_leaders.entry(round).or_insert(leader);
        state.wake_pending(round);

        self.drain_ready_leaders(state).await;
    }

    async fn drain_ready_leaders(&mut self, state: &mut State) {
        loop {
            let ready_round = match state.ready_pending.iter().next().cloned() {
                Some(round) => {
                    state.ready_pending.remove(&round);
                    round
                }
                None => break,
            };
            let leader_ready = state
                .pending_leaders
                .get(&ready_round)
                .map_or(false, |leader| {
                    state.predecessor_resolved(ready_round)
                        && state.dag_digests.contains(&leader.digest())
                });
            if !leader_ready {
                continue;
            }
            let selected = state.pending_leaders.get(&ready_round).unwrap();
            let registration = if let Some(prefix) = state.leader_prefix.as_mut() {
                // Rule 3 is eligible only after this row's formal ABA output.
                if state.leader_commit_rules.get(&ready_round) == Some(&3)
                    && prefix.decision(ready_round) != Some(BinaryValue::One)
                {
                    continue;
                }
                match prefix.select(selected) {
                    Some(entry) => Some(entry),
                    None => continue,
                }
            } else {
                None
            };
            let mut leader = state.pending_leaders.remove(&ready_round).unwrap();
            #[cfg(feature = "benchmark")]
            let source = registration.as_ref().map(|(_, source)| *source);
            if let Some((header, _source)) = registration {
                // The ordinary rules chose the exact digest and established
                // eligibility. Build the committed root from its queued header.
                leader.header = header;
            }
            if !state.committed_leaders.insert(ready_round) {
                continue;
            }
            state.advance_finalized_prefix();

            state.pending_order.remove(&ready_round);
            let sequence = self.order_dag(&leader, state);
            state
                .admission
                .delivered
                .extend(sequence.iter().map(Certificate::digest));
            let commit_rule = state.leader_commit_rules.remove(&ready_round).unwrap_or(3);
            #[cfg(feature = "benchmark")]
            info!(
                "Commit rule stats leader {:?} rule {} outcome commit blocks {}",
                leader.header.digest(),
                commit_rule,
                sequence.len()
            );
            let _rule_ready_at_ms =
                state
                    .rule_ready_at_ms
                    .remove(&ready_round)
                    .unwrap_or_else(|| {
                        SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .expect("System clock is before Unix epoch")
                            .as_millis()
                    });
            let committed_at = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("System clock is before Unix epoch");
            let _committed_at_ms = committed_at.as_millis();
            let _committed_at_us = committed_at.as_micros();
            #[cfg(feature = "benchmark")]
            if let Some(source) = source {
                info!(
                    "Benchmark leader prefix commit round {} block {:?} via {} at_us {}",
                    ready_round,
                    leader.digest(),
                    source.as_str(),
                    _committed_at_us
                );
            }
            state.update(&sequence, self.gc_depth);
            for certificate in &sequence {
                #[cfg(not(feature = "benchmark"))]
                info!("Committed {}", certificate.header);
                #[cfg(feature = "benchmark")]
                info!(
                    "Header committed round {} digest {:?} leader {}",
                    certificate.round(),
                    certificate.header.digest(),
                    Some(certificate.origin())
                        == self.revealed_leader_authority(certificate.round(), state)
                );
                #[cfg(feature = "benchmark")]
                for digest in certificate.header.payload.keys() {
                    info!(
                        "Committed {} -> {:?} @ {} commit {} commit_us {}",
                        certificate.header,
                        digest,
                        _rule_ready_at_ms,
                        _committed_at_ms,
                        _committed_at_us
                    );
                }
            }
            if let Some(commit_tx) = &state.commit_tx {
                commit_tx.send(sequence).expect("Commit writer stopped");
            } else {
                for certificate in sequence {
                    self.tx_primary
                        .send(ConsensusCommand::Cleanup(certificate.clone()))
                        .await
                        .expect("Failed to send certificate to primary");
                    match &self.tx_output {
                        OutputSender::Individual(sender) => {
                            if let Err(error) = sender.send(certificate).await {
                                warn!("Failed to output certificate: {}", error);
                            }
                        }
                        OutputSender::Batch(sender) => {
                            if let Err(error) = sender.send(vec![certificate]).await {
                                warn!("Failed to output certificate batch: {}", error);
                            }
                        }
                    }
                }
            }
        }

        if log_enabled!(log::Level::Debug) {
            for (name, round) in &state.last_committed {
                debug!("Latest commit of {}: Round {}", name, round);
            }
        }
        // Protocol metadata is collected only after the ordered waiting queue
        // has drained, so no pending leader loses the state it depends on.
        state.gc_protocol_state(self.gc_depth);
    }

    fn revealed_leader_authority(&self, round: Round, state: &State) -> Option<PublicKey> {
        if state.use_coin_leader {
            state.revealed_coin_leaders.get(&round).copied()
        } else {
            Some(self.ordering_leader_authority(round))
        }
    }

    fn ordering_leader_authority(&self, _round: Round) -> PublicKey {
        #[cfg(test)]
        {
            *self
                .committee
                .authorities
                .keys()
                .next()
                .expect("Committee is empty")
        }
        #[cfg(not(test))]
        {
            self.leader_authority(_round)
        }
    }

    /// Flatten the dag referenced by the input certificate. This is a classic depth-first search (pre-order):
    /// https://en.wikipedia.org/wiki/Tree_traversal#Pre-order
    fn order_dag(&self, leader: &Certificate, state: &State) -> Vec<Certificate> {
        debug!("Processing sub-dag of {:?}", leader);
        let mut ordered = Vec::new();
        let mut visited = HashSet::new();
        let mut pending = vec![leader];
        while let Some(block) = pending.pop() {
            let digest = block.digest();
            if state.admission.delivered.contains(&digest) || !visited.insert(digest) {
                continue;
            }
            ordered.push(block.clone());
            for parent in block.header.parents.iter().chain(&block.header.weak_edges) {
                if state.admission.delivered.contains(parent) {
                    continue;
                }
                match state.dag_by_digest.get(parent) {
                    Some(block) => pending.push(block),
                    None => return Vec::new(),
                }
            }
        }
        // Admission enforces strictly decreasing rounds on every causal edge.
        ordered.sort_unstable_by_key(|block| (block.round(), block.origin()));
        ordered
    }
}
