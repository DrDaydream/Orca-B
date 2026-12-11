use super::*;

struct MissingFinish {
    round: Round,
    children: HashSet<Digest>,
    // A signed child identifies its parent by block digest. In the GC boundary
    // round, keep only authenticated READY signers for this exact dependency.
    historical_readies: HashSet<PublicKey>,
    ready_weight: Stake,
    historical_header: Option<Header>,
}

const FINISHED_HISTORY_CAPACITY: usize = 32_768;

#[derive(Default)]
pub(super) struct EchoParents {
    finished: HashMap<Digest, Round>,
    /// Bounded in-memory history of locally finished blocks beyond `gc_round`,
    /// replacing per-block `EchoParents::marker` RocksDB writes.
    finished_history: HashSet<Digest>,
    finished_history_order: VecDeque<Digest>,
    observed: HashMap<Digest, Round>,
    waiting: HashMap<Digest, MissingFinish>,
    remaining: HashMap<Digest, usize>,
    queued: VecDeque<Digest>,
    retries: VecDeque<Digest>,
    in_flight: HashSet<Digest>,
    pub(super) checks: JoinSet<(Digest, DagResult<(bool, Option<Header>)>)>,
    pub(super) ready: VecDeque<Digest>,
}

impl EchoParents {
    pub(super) fn marker(digest: &Digest) -> Vec<u8> {
        [b"orca-local-grade-two-v1/".as_ref(), digest.as_ref()].concat()
    }

    pub(super) fn is_finished(&self, digest: &Digest) -> bool {
        self.finished.contains_key(digest) || self.finished_history.contains(digest)
    }

    pub(super) fn observed(&mut self, digest: Digest, round: Round) {
        self.observed.insert(digest, round);
    }

    pub(super) fn can_echo(&mut self, header: &Header) -> bool {
        // EdgeMetadata has already authenticated the genesis positions, quorum
        // and authors of a round-one header's parents.
        if header.round == 1 {
            return true;
        }
        if self.remaining.contains_key(&header.id) {
            return false;
        }
        let mut missing = 0;
        for parent in &header.parents {
            if self.is_finished(parent) {
                continue;
            }
            missing += 1;
            let entry = match self.waiting.entry(parent.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    self.queued.push_back(parent.clone());
                    self.retries.push_back(parent.clone());
                    entry.insert(MissingFinish {
                        round: header.round - 1,
                        children: HashSet::new(),
                        historical_readies: HashSet::new(),
                        ready_weight: 0,
                        historical_header: None,
                    })
                }
            };
            entry.children.insert(header.id.clone());
        }
        if missing > 0 {
            self.remaining.insert(header.id.clone(), missing);
        }
        missing == 0
    }

    pub(super) fn finish(&mut self, digest: Digest, round: Round) {
        self.finished.insert(digest.clone(), round);
        if self.finished_history.insert(digest.clone()) {
            self.finished_history_order.push_back(digest.clone());
            if self.finished_history_order.len() > FINISHED_HISTORY_CAPACITY {
                if let Some(oldest) = self.finished_history_order.pop_front() {
                    self.finished_history.remove(&oldest);
                }
            }
        }
        if let Some(waiting) = self.waiting.remove(&digest) {
            for child in waiting.children {
                if let Some(remaining) = self.remaining.get_mut(&child) {
                    *remaining -= 1;
                    if *remaining == 0 {
                        self.remaining.remove(&child);
                        self.ready.push_back(child);
                    }
                }
            }
        }
    }

    // A READY quorum can finish a child while it is still waiting to sign ECHO.
    pub(super) fn forget_child(&mut self, child: &Header) {
        if self.remaining.remove(&child.id).is_some() {
            for parent in &child.parents {
                if let Some(entry) = self.waiting.get_mut(parent) {
                    entry.children.remove(&child.id);
                    if entry.children.is_empty() {
                        self.waiting.remove(parent);
                    }
                }
            }
        }
    }

    fn stale_parent(&self, digest: &Digest, round: Round, gc: Round) -> bool {
        round < gc
            && self
                .waiting
                .get(digest)
                .map_or(false, |entry| entry.round == round)
    }

    pub(super) fn clean(&mut self, oldest: Round, headers: &HashMap<Digest, Header>) {
        self.finished
            .retain(|_, round| round.saturating_add(1) >= oldest);
        self.observed.retain(|_, round| *round >= oldest);
        self.remaining.retain(|id, _| headers.contains_key(id));
        self.waiting.retain(|_, entry| {
            entry.children.retain(|id| headers.contains_key(id));
            !entry.children.is_empty()
        });
        let waiting = &self.waiting;
        self.queued.retain(|digest| waiting.contains_key(digest));
        self.retries.retain(|digest| waiting.contains_key(digest));
    }
}

impl Core {
    pub(super) fn start_finish_checks(&mut self) {
        while self.echo_parents.checks.len() < self.committee.size() {
            let parent = match self.echo_parents.queued.pop_front() {
                Some(digest) => digest,
                None => break,
            };
            let round = match self.echo_parents.waiting.get(&parent) {
                Some(entry) => entry.round,
                None => continue,
            };
            if !self.echo_parents.in_flight.insert(parent.clone()) {
                continue;
            }
            let historical = round < self.gc_round;
            let mut store = self.store.clone();
            let mut sync = self.synchronizer.clone();
            let committee = Arc::clone(&self.committee);
            self.echo_parents.checks.spawn(async move {
                let check: DagResult<_> = async {
                    if store.read(EchoParents::marker(&parent)).await?.as_deref()
                        == Some(parent.as_ref())
                    {
                        return Ok((true, None));
                    }
                    if historical {
                        if let Some(header) =
                            crate::proposal_store::load_proposal(&mut store, &parent).await?
                        {
                            header.verify(&committee)?;
                            ensure!(
                                header.block_digest() == parent && header.round == round,
                                DagError::MalformedHeader(header.id.clone())
                            );
                            if !sync.missing_payload(&header).await? {
                                return Ok((false, Some(header)));
                            }
                        }
                    }
                    Ok((false, None))
                }
                .await;
                (parent, check)
            });
        }
    }

    pub(super) async fn apply_finish_check(
        &mut self,
        digest: Digest,
        result: DagResult<(bool, Option<Header>)>,
    ) -> DagResult<()> {
        self.echo_parents.in_flight.remove(&digest);
        let (finished, header) = result?;
        let entry = match self.echo_parents.waiting.get_mut(&digest) {
            Some(entry) => entry,
            None => return Ok(()),
        };
        let round = entry.round;
        if finished {
            self.echo_parents.finish(digest, round);
        } else if let Some(header) = header {
            // The authenticated child already passed full edge validation for
            // exactly this digest. Historical checks also verified local payload.
            entry.historical_header = Some(header);
            self.try_finish_historical(&digest).await?;
        }
        Ok(())
    }

    async fn try_finish_historical(&mut self, digest: &Digest) -> DagResult<()> {
        let block = match self.echo_parents.waiting.get(digest) {
            Some(entry)
                if entry.round < self.gc_round && entry.ready_weight >= self.quorum_threshold =>
            {
                entry.historical_header.as_ref().map(|header| Certificate {
                    header: header.clone(),
                    votes: Vec::new(),
                })
            }
            _ => None,
        };
        if let Some(block) = block {
            self.record_completed(&block).await?;
        }
        Ok(())
    }

    pub(super) async fn historical_ready(&mut self, vote: GrbcVote) -> DagResult<()> {
        let digest = vote.block_digest();
        ensure!(
            vote.phase == GrbcPhase::Ready
                && self
                    .echo_parents
                    .stale_parent(&digest, vote.round, self.gc_round),
            DagError::TooOld(vote.id.clone(), vote.round)
        );
        if self
            .echo_parents
            .waiting
            .get(&digest)
            .map_or(false, |entry| entry.historical_readies.contains(&vote.author))
        {
            return Ok(());
        }
        let vote = VerifiedGrbcVote::verify(vote, &self.committee, &self.vote_verifier)?;
        let entry = self
            .echo_parents
            .waiting
            .get_mut(&digest)
            .expect("Checked parent");
        if entry.historical_readies.insert(vote.author) {
            entry.ready_weight += self.committee.stake(&vote.author);
        }
        self.try_finish_historical(&digest).await
    }

    pub(super) fn retry_parent_finishes(&mut self) {
        let mut by_round = BTreeMap::<(Round, bool), Vec<Digest>>::new();
        let budget = self.committee.size().max(CORE_WORK_BUDGET);
        for _ in 0..self.echo_parents.retries.len().min(budget) {
            let digest = self.echo_parents.retries.pop_front().unwrap();
            let entry = match self.echo_parents.waiting.get(&digest) {
                Some(entry) => entry,
                None => continue,
            };
            let votes_only = self.echo_parents.observed.contains_key(&digest)
                || self.awaiting_payload.contains_key(&digest)
                || entry.historical_header.is_some();
            by_round
                .entry((entry.round, votes_only))
                .or_default()
                .push(digest.clone());
            if entry.round < self.gc_round
                && entry.historical_header.is_none()
                && !self.echo_parents.in_flight.contains(&digest)
                && !self.echo_parents.queued.contains(&digest)
            {
                self.synchronizer.edges.request_recovery(&digest);
                self.echo_parents.queued.push_back(digest.clone());
            }
            self.echo_parents.retries.push_back(digest);
        }
        for ((round, votes_only), digests) in by_round {
            for chunk in digests.chunks(128) {
                let request = if votes_only {
                    PrimaryMessage::VotesRequest(chunk.to_vec(), self.name)
                } else {
                    PrimaryMessage::CertificatesRequest(chunk.to_vec(), self.name)
                };
                self.send_repair_request(request, round.saturating_add(1), None);
            }
        }
    }

    pub(super) async fn resume_parent_echoes(&mut self) -> DagResult<()> {
        for _ in 0..CORE_WORK_BUDGET {
            let id = match self.echo_parents.ready.pop_front() {
                Some(id) => id,
                None => break,
            };
            if let Some(header) = self.proposal_headers.get(&id).cloned() {
                self.process_header(&header).await?;
            }
        }
        Ok(())
    }
}
