//! External validity for Orca-B Algorithm 4. All referenced headers arrive
//! through authenticated primary ingress. A peer's claim about its local
//! GRBC stage is never accepted as evidence of DAG admission.
use super::*;
use primary::{AbaMessageKind, AbaPhase, LockRule, LockWitness};

pub(super) enum Evidence {
    Valid,
    Invalid,
    Missing(BTreeMap<Digest, Needed>),
}

#[derive(Clone, Copy)]
pub(super) enum Needed {
    Header,
    Admission,
    CoinReveal,
}

impl State {
    pub(super) fn prune_witness_fetches(&mut self) {
        let needed: HashSet<_> = self
            .pending_locks
            .values()
            .flat_map(|(_, missing)| missing.keys())
            .collect();
        self.witness_fetches.retain(|id, _| needed.contains(id));
    }

    pub(super) fn pinned_lock_headers(&self) -> HashSet<Digest> {
        let verified = self.lock_witnesses.iter().filter_map(|(round, lock)| {
            (self.aba_instances.contains_key(round)
                || self.missing_leader_requests.contains_key(round))
            .then_some(lock)
        });
        let waiting = self
            .pending_locks
            .values()
            .filter_map(|(message, _)| match &message.kind {
                AbaMessageKind::Locked(_, lock) => Some(lock),
                _ => None,
            });
        verified
            .chain(waiting)
            .flat_map(|lock| {
                std::iter::once(&lock.leader).chain(
                    lock.paths.iter().flat_map(|(support, middle)| {
                        std::iter::once(support).chain(middle.iter())
                    }),
                )
            })
            .cloned()
            .collect()
    }
}

impl Consensus {
    pub(super) async fn on_proposer_jump(&mut self, from: Round, to: Round, state: &mut State) {
        let mut started = 0;
        let mut existing = 0;
        let mut direct = 0;
        let mut terminal = 0;
        // The proposer can trail admission. Its own range, not the consensus
        // watermark, identifies the intermediate rounds for this notification.
        for round in from.saturating_add(1)..to {
            if state.aba_decisions.contains_key(&round)
                || state.skipped_leaders.contains(&round)
                || (round <= state.admission.finalized_prefix
                    && round < state.last_committed_round.saturating_sub(self.gc_depth))
            {
                terminal += 1;
                continue;
            }
            let had_instance = state.aba_instances.contains_key(&round);
            // Fast-path evaluation must still propagate input 1 to ABA_r so
            // peers that did not observe the fast path can terminate ABA_r.
            self.evaluate_commit_rule_one(round + 1, state, true).await;
            if !state.direct_commit_ready.contains(&round) {
                if let Some(support) = round.checked_add(2) {
                    self.evaluate_commit_rule_two(support, state, true).await;
                }
            }
            if state.direct_commit_ready.contains(&round) {
                if state.lock_witnesses.contains_key(&round) && !state.aba_inputs.contains(&round) {
                    self.offer_aba_input(round, BinaryValue::One, state).await;
                }
                direct += 1;
            } else if had_instance {
                existing += 1;
            } else if !state.aba_decisions.contains_key(&round) {
                self.ensure_aba_instance(round, state).await;
                started += 1;
            } else {
                terminal += 1;
            }
        }
        #[cfg(feature = "benchmark")]
        info!("Benchmark proposer jump ABA from {} to {} skipped {} direct_aba {} new {} existing {} terminal {}",
            from, to, to.saturating_sub(from).saturating_sub(1), direct, started, existing, terminal);
        #[cfg(not(feature = "benchmark"))]
        let _ = (started, existing, direct, terminal);
        // Do NOT close ABA inputs to 0 here: closing requires a formally
        // accepted DAG quorum at r+2 and is driven strictly by `flush_admission`.
        self.flush_aba_outbox(state).await;
    }

    pub(super) async fn on_round_advanced(&mut self, round: Round, state: &mut State) {
        if round > state.highest_entered_round {
            state.highest_entered_round = round;
            self.input_zero_at_round_end(round, state).await;
            self.flush_aba_outbox(state).await;
        }
    }

    pub(super) async fn fetch_lock_evidence(
        &mut self,
        round: Round,
        missing: &BTreeMap<Digest, Needed>,
        state: &mut State,
    ) {
        let now = Instant::now();
        let mut fetch = Vec::new();
        for id in missing.keys() {
            if state
                .witness_fetches
                .get(id)
                .map_or(true, |next| *next <= now)
            {
                state
                    .witness_fetches
                    .insert(id.clone(), now + LEADER_RETRY_DELAY);
                fetch.push(id.clone());
            }
        }
        if !fetch.is_empty() {
            self.tx_primary
                .send(ConsensusCommand::FetchBlocks(round, fetch))
                .await
                .expect("Failed to fetch ABA evidence");
        }
    }

    pub(super) async fn replay_lock_messages(&mut self, state: &mut State) {
        if state.pending_locks.is_empty() {
            state.witness_fetches.clear();
            return;
        }
        // Every key is retried at most once per ingress or timer tick,
        // even when a batch takes longer than the retry interval to process.
        let now = Instant::now();
        let ready: Vec<_> = state
            .pending_locks
            .iter()
            .filter_map(|(key, (_, missing))| {
                let changed = missing.iter().any(|(id, need)| match need {
                    Needed::Header => state.observed.contains_key(id),
                    Needed::Admission => state.dag_digests.contains(id),
                    Needed::CoinReveal => self.revealed_leader_authority(key.0, state).is_some(),
                });
                let retry_due = missing.keys().any(|id| {
                    state
                        .witness_fetches
                        .get(id)
                        .map_or(true, |next| *next <= now)
                });
                (changed || retry_due || state.lock_witnesses.contains_key(&key.0)).then_some(*key)
            })
            .collect();
        // Other messages stay in the queue so their references are pinned
        // if processing this message commits a leader and runs GC.
        for key in ready {
            if let Some((message, _)) = state.pending_locks.remove(&key) {
                self.process_aba_message(key.1, message, state).await;
            }
        }
        // A later entry can supply the first valid lock for an earlier vote.
        let unlocked: Vec<_> = state
            .pending_locks
            .keys()
            .filter(|key| state.lock_witnesses.contains_key(&key.0))
            .copied()
            .collect();
        for key in unlocked {
            if let Some((message, _)) = state.pending_locks.remove(&key) {
                self.process_aba_message(key.1, message, state).await;
            }
        }
        state.prune_witness_fetches();
    }

    fn lock_threshold(&self, rule: &LockRule) -> Stake {
        match rule {
            LockRule::GoodObserved | LockRule::DeferredObserved | LockRule::DeferredVirtual => {
                self.committee.quorum_threshold()
            }
            LockRule::StrongLock => 1,
            _ => self.committee.validity_threshold(),
        }
    }

    pub(super) fn validate_lock(
        &self,
        round: Round,
        lock: &LockWitness,
        state: &State,
    ) -> Evidence {
        if lock.paths.is_empty()
            || lock.paths.len() > self.committee.size()
            || round > Round::MAX - 2
        {
            return Evidence::Invalid;
        }
        let mut missing = BTreeMap::new();
        let authority = match self.revealed_leader_authority(round, state) {
            Some(authority) => authority,
            None => {
                // Coin leader for `round` is not revealed yet (fewer than 2f+1 round-(r+1)
                // shares received locally). Buffer the lock message until the coin reveals.
                if !state.observed.contains_key(&lock.leader) {
                    missing.insert(lock.leader.clone(), Needed::Header);
                }
                for (digest, middle) in &lock.paths {
                    if !state.observed.contains_key(digest) {
                        missing.insert(digest.clone(), Needed::Header);
                    }
                    if let Some(mid) = middle {
                        if !state.observed.contains_key(mid) {
                            missing.insert(mid.clone(), Needed::Header);
                        }
                    }
                }
                if missing.is_empty() {
                    missing.insert(lock.leader.clone(), Needed::CoinReveal);
                } else {
                    missing.entry(lock.leader.clone()).or_insert(Needed::CoinReveal);
                }
                return Evidence::Missing(missing);
            }
        };
        if state
            .admission
            .accepted_slots
            .get(&(round, authority))
            .map_or(false, |id| id != &lock.leader)
        {
            return Evidence::Invalid;
        }
        if let Some(leader) = state.observed.get(&lock.leader) {
            if leader.origin() != authority || leader.round() != round {
                return Evidence::Invalid;
            }
        } else {
            missing.insert(lock.leader.clone(), Needed::Header);
        }
        if lock.rule == LockRule::GoodObserved && !state.dag_digests.contains(&lock.leader) {
            missing
                .entry(lock.leader.clone())
                .or_insert(Needed::Admission);
        }
        let good = matches!(lock.rule, LockRule::GoodObserved | LockRule::GoodAccepted);
        let require_accepted = !matches!(
            lock.rule,
            LockRule::GoodObserved | LockRule::DeferredObserved
        );
        let allow_virtual = matches!(lock.rule, LockRule::VirtualLock | LockRule::DeferredVirtual);
        let mut authors = HashSet::new();
        let mut blocks = HashSet::new();
        let mut stake = 0;
        for (digest, middle) in &lock.paths {
            if !blocks.insert(digest) || good == middle.is_some() {
                return Evidence::Invalid;
            }
            if let Some(block) = state.observed.get(digest) {
                if block.round() != round + if good { 1 } else { 2 }
                    || !authors.insert(block.origin())
                    || !block
                        .header
                        .parents
                        .contains(middle.as_ref().unwrap_or(&lock.leader))
                {
                    return Evidence::Invalid;
                }
                stake += self.committee.stake(&block.origin());
            } else {
                missing.insert(digest.clone(), Needed::Header);
            }
            if require_accepted && !state.dag_digests.contains(digest) {
                missing.entry(digest.clone()).or_insert(Needed::Admission);
            }
            if let Some(middle) = middle {
                match state.observed.get(middle) {
                    Some(block)
                        if block.round() == round + 1
                            && (block.header.parents.contains(&lock.leader)
                                || (allow_virtual
                                    && block.header.virtual_edges.contains(&lock.leader))) => {}
                    Some(_) => return Evidence::Invalid,
                    None => {
                        missing.insert(middle.clone(), Needed::Header);
                    }
                }
            }
        }
        if !missing.is_empty() {
            Evidence::Missing(missing)
        } else if stake >= self.lock_threshold(&lock.rule) {
            Evidence::Valid
        } else {
            Evidence::Invalid
        }
    }

    pub(super) fn build_lock(
        &self,
        leader: &Certificate,
        rule: LockRule,
        state: &State,
    ) -> Option<LockWitness> {
        let digest = leader.digest();
        let authority = self.revealed_leader_authority(leader.round(), state)?;
        if leader.origin() != authority
            || state
                .lock_witnesses
                .get(&leader.round())
                .map_or(false, |lock| lock.leader != digest)
            || state
                .admission
                .accepted_slots
                .get(&(leader.round(), authority))
                .map_or(false, |id| *id != digest)
        {
            return None;
        }
        if rule == LockRule::GoodObserved && !state.dag_digests.contains(&digest) {
            return None;
        }
        let good = matches!(rule, LockRule::GoodObserved | LockRule::GoodAccepted);
        let require_accepted = !matches!(rule, LockRule::GoodObserved | LockRule::DeferredObserved);
        let allow_virtual = matches!(rule, LockRule::VirtualLock | LockRule::DeferredVirtual);
        let support_round = leader.round() + if good { 1 } else { 2 };
        let mut paths = Vec::new();
        let mut stake = 0;
        for authority in self.committee.authorities.keys() {
            let block_digest = if require_accepted {
                state
                    .dag
                    .get(&support_round)
                    .and_then(|blocks| blocks.get(authority))
                    .map(|(digest, _)| digest)
            } else {
                state
                    .observed_by_round
                    .get(&support_round)
                    .and_then(|blocks| blocks.get(authority))
            };
            let (block_digest, block) =
                match block_digest.and_then(|id| state.observed.get(id).map(|block| (id, block))) {
                    Some(block) => block,
                    None => continue,
                };
            let middle = if good {
                if !block.header.parents.contains(&digest) {
                    continue;
                }
                None
            } else {
                match block.header.parents.iter().find(|id| {
                    state.observed.get(*id).map_or(false, |parent| {
                        parent.round() == leader.round() + 1
                            && (parent.header.parents.contains(&digest)
                                || (allow_virtual && parent.header.virtual_edges.contains(&digest)))
                    })
                }) {
                    Some(parent) => Some(parent.clone()),
                    None => continue,
                }
            };
            paths.push((block_digest.clone(), middle));
            stake += self.committee.stake(authority);
            if stake >= self.lock_threshold(&rule) {
                return Some(LockWitness {
                    leader: digest,
                    rule,
                    paths,
                });
            }
        }
        None
    }
}

pub(super) fn normalize_one(phase: AbaPhase) -> AbaMessageKind {
    match phase {
        AbaPhase::BVal => AbaMessageKind::BVal(BinaryValue::One),
        AbaPhase::Aux => AbaMessageKind::Aux(BinaryValue::One),
        AbaPhase::Decide => AbaMessageKind::Decide(BinaryValue::One),
    }
}

pub(super) fn one_phase(kind: &AbaMessageKind) -> Option<AbaPhase> {
    match kind {
        AbaMessageKind::BVal(BinaryValue::One) => Some(AbaPhase::BVal),
        AbaMessageKind::Aux(BinaryValue::One) => Some(AbaPhase::Aux),
        AbaMessageKind::Decide(BinaryValue::One) => Some(AbaPhase::Decide),
        _ => None,
    }
}
