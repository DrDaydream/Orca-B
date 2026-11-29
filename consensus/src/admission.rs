use super::*;

pub(super) struct Admission {
    pub(super) delivered: HashSet<Digest>,
    pub(super) positions: HashMap<Digest, (Round, PublicKey)>,
    pub(super) accepted_slots: HashMap<(Round, PublicKey), Digest>,
    pub(super) finalized_prefix: Round,
    pub(super) newly_accepted: Vec<Certificate>,
    pub(super) parents: HashMap<Digest, HashSet<Digest>>,
    headers: HashMap<Digest, HashSet<Digest>>,
    virtual_leaders: HashMap<(Round, PublicKey), HashSet<Digest>>,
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
            headers: HashMap::new(),
            virtual_leaders: HashMap::new(),
            forced: HashSet::new(),
            requests: HashMap::new(),
            validity: (authorities.len() as Stake + 2) / 3,
            stakes: authorities.iter().map(|key| (*key, 1)).collect(),
            authorities,
        }
    }
}

impl State {
    pub(super) fn wake_on_header(&mut self, digest: &Digest, round: Round, origin: PublicKey) {
        if let Some(waiters) = self.admission.headers.remove(digest) {
            self.promotion_queue.extend(waiters);
        }
        if let Some(waiters) = self.admission.virtual_leaders.remove(&(round, origin)) {
            self.promotion_queue.extend(waiters);
        }
        if !self.admission.parents.contains_key(digest) {
            self.admission.requests.remove(digest);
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

    // Digest-only virtual links may arrive before their signed target. If the
    // number of distinct strong parents with unresolved links could reach f+1,
    // fetch just those targets. A valid observed leader also resolves the gate.
    fn virtual_leader_ready(&mut self, block: &Certificate, digest: &Digest) -> bool {
        if block.round() < 3 {
            return true;
        }
        let round = block.round() - 2;
        let authorities = &self.admission.authorities;
        let leader = authorities[round as usize % authorities.len()];
        if self
            .observed_by_round
            .get(&round)
            .map_or(false, |row| row.contains_key(&leader))
            || self.admission.accepted_slots.contains_key(&(round, leader))
        {
            return true;
        }
        let mut possible = 0;
        let mut unresolved = HashSet::new();
        for parent in &block.header.parents {
            let parent = match self
                .dag_by_digest
                .get(parent)
                .or_else(|| self.observed.get(parent))
            {
                Some(parent) => parent,
                None => continue, // An old ordered strong parent's round is already below this gate.
            };
            let mut unknown = false;
            for target in &parent.header.virtual_edges {
                if !self.observed.contains_key(target)
                    && !self.admission.positions.contains_key(target)
                {
                    unknown = true;
                    unresolved.insert(target.clone());
                }
            }
            if unknown {
                possible += self
                    .admission
                    .stakes
                    .get(&parent.origin())
                    .copied()
                    .unwrap_or(0);
            }
        }
        if possible < self.admission.validity {
            return true;
        }
        for target in unresolved {
            self.admission
                .headers
                .entry(target.clone())
                .or_default()
                .insert(digest.clone());
            self.request_dependency(block.round(), &target);
        }
        self.admission
            .virtual_leaders
            .entry((round, leader))
            .or_default()
            .insert(digest.clone());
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
