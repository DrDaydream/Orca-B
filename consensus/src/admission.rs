use super::*;

pub(super) struct Admission {
    pub(super) delivered: HashSet<Digest>,
    pub(super) positions: HashMap<Digest, (Round, PublicKey)>,
    pub(super) accepted_slots: HashMap<(Round, PublicKey), Digest>,
    pub(super) finalized_prefix: Round,
    pub(super) newly_accepted: Vec<Certificate>,
    pub(super) parents: HashMap<Digest, HashSet<Digest>>,
    // Only virtual edges authenticated as pointing to the preceding round's
    // designated leader are reported by primary.
    pub(super) virtual_leader_targets: HashMap<Digest, Vec<Digest>>,
    // Preserve first observation of a leader across GC until formal admission
    // supplies the permanent record in positions.
    observed_leaders: HashSet<Digest>,
    children_by_target: HashMap<Digest, HashSet<Digest>>,
    targets_by_child: HashMap<Digest, HashSet<Digest>>,
    forced: HashSet<Digest>,
    pub(super) requests: HashMap<Digest, (Round, Instant)>,
    pub(super) authorities: Vec<PublicKey>,
    pub(super) validity: Stake,
    pub(super) stakes: HashMap<PublicKey, Stake>,
}

impl Admission {
    pub(super) fn new(genesis: &Dag) -> Self {
        let mut authorities: Vec<_> = genesis[&0].keys().copied().collect();
        authorities.sort();
        let positions: HashMap<_, _> = genesis[&0]
            .values()
            .map(|(digest, c)| (digest.clone(), (0, c.origin())))
            .collect();
        Self {
            delivered: positions.keys().cloned().collect(),
            accepted_slots: positions
                .iter()
                .map(|(digest, slot)| (*slot, digest.clone()))
                .collect(),
            positions,
            finalized_prefix: 0,
            newly_accepted: Vec::new(),
            parents: HashMap::new(),
            virtual_leader_targets: HashMap::new(),
            observed_leaders: HashSet::new(),
            children_by_target: HashMap::new(),
            targets_by_child: HashMap::new(),
            forced: HashSet::new(),
            requests: HashMap::new(),
            validity: (authorities.len() as Stake + 2) / 3,
            stakes: authorities.iter().map(|key| (*key, 1)).collect(),
            authorities,
        }
    }
    fn prune_virtual_targets(&mut self) {
        let positions = &self.positions;
        let seen = &self.observed_leaders;
        // A previously observed parent can be delivered at a higher GRBC grade
        // after body GC. Keep its small sidecar until its targets are resolved.
        self.virtual_leader_targets.retain(|_, targets| {
            targets.retain(|target| !seen.contains(target) && !positions.contains_key(target));
            !targets.is_empty()
        });
    }
}

impl State {
    pub(super) fn prune_virtual_admission(&mut self) {
        self.admission.prune_virtual_targets();
        let superseded: Vec<_> = self
            .admission
            .targets_by_child
            .keys()
            .filter(|digest| {
                self.observed.get(*digest).map_or(true, |block| {
                    self.admission
                        .accepted_slots
                        .contains_key(&(block.round(), block.origin()))
                })
            })
            .cloned()
            .collect();
        for child in superseded {
            self.cancel_virtual_wait(&child);
        }
    }

    pub(super) fn record_virtual_leader_targets(&mut self, parent: Digest, targets: Vec<Digest>) {
        self.admission
            .virtual_leader_targets
            .entry(parent)
            .or_insert(targets);
    }

    fn release_virtual_waiters(&mut self, target: &Digest) {
        if let Some(children) = self.admission.children_by_target.remove(target) {
            for child in children {
                if let Some(missing) = self.admission.targets_by_child.get_mut(&child) {
                    missing.remove(target);
                    if missing.is_empty() {
                        self.promotion_queue.push_back(child);
                    }
                }
            }
        }
    }

    pub(super) fn wake_on_header(&mut self, digest: &Digest, round: Round, origin: PublicKey) {
        let authorities = &self.admission.authorities;
        if origin == authorities[round as usize % authorities.len()]
            && !self.admission.positions.contains_key(digest)
        {
            self.admission.observed_leaders.insert(digest.clone());
        }
        self.release_virtual_waiters(digest);
        if !self.admission.parents.contains_key(digest) {
            self.admission.requests.remove(digest);
        }
    }

    pub(super) fn finish_virtual_admission(&mut self, digest: &Digest) {
        self.admission.observed_leaders.remove(digest);
        self.release_virtual_waiters(digest);
        self.cancel_virtual_wait(digest);
    }

    fn cancel_virtual_wait(&mut self, digest: &Digest) {
        // A forced promotion can admit a child while its virtual target is
        // still missing. Preserve a fetch needed by any other consumer.
        if let Some(missing) = self.admission.targets_by_child.remove(digest) {
            for target in missing {
                if let Some(children) = self.admission.children_by_target.get_mut(&target) {
                    children.remove(digest);
                    if children.is_empty() {
                        self.admission.children_by_target.remove(&target);
                        if !self.admission.parents.contains_key(&target)
                            && !self.forced_history_waiters.contains_key(&target)
                        {
                            self.admission.requests.remove(&target);
                        }
                    }
                }
            }
        }
    }

    fn request_dependency(&mut self, round: Round, digest: &Digest) {
        self.admission
            .requests
            .entry(digest.clone())
            .or_insert_with(|| (round, Instant::now()));
    }

    // The GDP certificate authenticates this exact root and its transitive signed
    // references. A recovered ancestor may bypass its own FINISH, but never its parents.
    pub(super) fn force_observed_history_to_dag(&mut self, root: Certificate, owner: Round) {
        let mut stack = vec![root];
        let mut visited = HashSet::new();
        while let Some(block) = stack.pop() {
            let digest = block.digest();
            if self.dag_digests.contains(&digest) || !visited.insert(digest.clone()) {
                continue;
            }
            self.observed
                .entry(digest.clone())
                .or_insert_with(|| block.clone());
            self.admission.forced.insert(digest.clone());
            self.promotion_queue.push_back(digest.clone());
            for dep in block.header.parents.iter().chain(&block.header.weak_edges) {
                if self.dag_digests.contains(dep) {
                    continue;
                }
                if let Some(parent) = self.observed.get(dep) {
                    if parent.round() < block.round() {
                        stack.push(parent.clone());
                    }
                } else {
                    self.forced_history_waiters
                        .entry(dep.clone())
                        .or_default()
                        .insert(owner);
                    self.request_dependency(owner, dep);
                }
            }
        }
        self.promote_ready();
    }

    // Called after strong-parent admission has verified author uniqueness.
    // The same signed target can carry the weight of several strong parents.
    fn virtual_leader_ready(&mut self, block: &Certificate, digest: &Digest) -> bool {
        if block.round() < 3 {
            return true;
        }
        if let Some(missing) = self.admission.targets_by_child.get(digest) {
            return missing.is_empty();
        }
        let mut support: HashMap<&Digest, Stake> = HashMap::new();
        for parent in &block.header.parents {
            if let Some(targets) = self.admission.virtual_leader_targets.get(parent) {
                let (_, author) = &self.admission.positions[parent];
                let weight = self.admission.stakes[author];
                for target in targets {
                    *support.entry(target).or_default() += weight;
                }
            }
        }
        let missing: HashSet<_> = support
            .into_iter()
            .filter(|(target, weight)| {
                *weight >= self.admission.validity
                    && !self.admission.observed_leaders.contains(*target)
                    && !self.admission.positions.contains_key(*target)
            })
            .map(|(target, _)| target.clone())
            .collect();
        if missing.is_empty() {
            return true;
        }
        for target in &missing {
            self.admission
                .children_by_target
                .entry(target.clone())
                .or_default()
                .insert(digest.clone());
            self.request_dependency(block.round(), target);
        }
        self.admission
            .targets_by_child
            .insert(digest.clone(), missing);
        false
    }

    pub(super) fn promote_ready(&mut self) -> Vec<Certificate> {
        let start = self.admission.newly_accepted.len();
        while let Some(digest) = self.promotion_queue.pop_front() {
            if self.dag_digests.contains(&digest) {
                continue;
            }
            let forced = self.admission.forced.contains(&digest);
            if !forced && !self.grade_two.contains(&digest) {
                continue;
            }
            let block = match self.observed.get(&digest).cloned() {
                Some(block) => block,
                None => continue,
            };
            if self
                .admission
                .accepted_slots
                .contains_key(&(block.round(), block.origin()))
            {
                self.cancel_virtual_wait(&digest);
                continue;
            }
            let mut ready = true;
            let mut authors = HashSet::new();
            for (parent, strong) in block
                .header
                .parents
                .iter()
                .map(|p| (p, true))
                .chain(block.header.weak_edges.iter().map(|p| (p, false)))
            {
                match self.admission.positions.get(parent) {
                    Some((round, origin)) => {
                        if *round >= block.round()
                            || (strong
                                && (round.checked_add(1) != Some(block.round())
                                    || !authors.insert(*origin)))
                        {
                            ready = false;
                            break;
                        }
                    }
                    None => {
                        if self.observed.get(parent).map_or(false, |p| {
                            p.round() >= block.round()
                                || (strong && p.round().checked_add(1) != Some(block.round()))
                        }) {
                            ready = false;
                            break;
                        }
                        self.admission
                            .parents
                            .entry(parent.clone())
                            .or_default()
                            .insert(digest.clone());
                        if !self.grade_two.contains(parent)
                            && !self.admission.forced.contains(parent)
                        {
                            self.request_dependency(block.round(), parent);
                        }
                        ready = false;
                    }
                }
            }
            if ready && (forced || self.virtual_leader_ready(&block, &digest)) {
                self.admission.forced.remove(&digest);
                self.promote_to_dag(block);
            }
        }
        self.admission.newly_accepted[start..].to_vec()
    }
}

impl Consensus {
    pub(super) async fn flush_admission(&mut self, state: &mut State) {
        let accepted = std::mem::take(&mut state.admission.newly_accepted);
        if !accepted.is_empty() {
            loop {
                let round = state.highest_entered_round;
                let stake: Stake = state
                    .dag
                    .get(&round)
                    .into_iter()
                    .flat_map(|row| row.keys())
                    .map(|name| self.committee.stake(name))
                    .sum();
                if stake < self.committee.quorum_threshold() {
                    break;
                }
                self.on_round_advanced(round + 1, state).await;
            }
            self.tx_primary
                .send(ConsensusCommand::Accepted(accepted))
                .await
                .expect("Primary stopped");
        }
        let now = Instant::now();
        let mut due = BTreeMap::<Round, Vec<Digest>>::new();
        for (digest, (round, deadline)) in &mut state.admission.requests {
            if *deadline <= now {
                due.entry(*round).or_default().push(digest.clone());
                *deadline = now + LEADER_RETRY_DELAY;
            }
        }
        for (round, missing) in due {
            self.tx_primary
                .send(ConsensusCommand::FetchBlocks(round, missing))
                .await
                .expect("Primary stopped");
        }
    }
}
