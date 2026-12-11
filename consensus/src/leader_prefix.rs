use super::*;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Source {
    Mirror,
    Recovered,
    Unmirrored,
    Closed,
}

#[cfg(feature = "benchmark")]
impl Source {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Mirror => "mirror",
            Self::Recovered => "recovered",
            Self::Unmirrored => "unmirrored",
            Self::Closed => "closed",
        }
    }
}

#[cfg(feature = "benchmark")]
pub(super) fn epoch_us() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("System clock precedes epoch")
        .as_micros()
}

#[derive(Default)]
pub(super) struct RuleSupport {
    pub(super) observed_strong_support: HashMap<(Round, Digest), WeightedAuthors>,
    pub(super) dag_strong_support: HashMap<(Round, Digest), WeightedAuthors>,
    pub(super) dag_union_support: HashMap<(Round, Digest), WeightedAuthors>,
    pub(super) observed_direct_support: HashMap<(Round, Digest), WeightedAuthors>,
    pub(super) dag_direct_support: HashMap<(Round, Digest), WeightedAuthors>,
}

impl RuleSupport {
    pub(super) fn one(&self, q: Round, digest: &Digest) -> (Stake, Stake) {
        let key = (q, digest.clone());
        (
            self.observed_direct_support
                .get(&key)
                .map_or(0, |s| s.weight),
            self.dag_direct_support.get(&key).map_or(0, |s| s.weight),
        )
    }

    pub(super) fn two(&self, q: Round, digest: &Digest) -> (Stake, Stake, Stake) {
        let key = (q, digest.clone());
        (
            self.observed_strong_support
                .get(&key)
                .map_or(0, |s| s.weight),
            self.dag_strong_support.get(&key).map_or(0, |s| s.weight),
            self.dag_union_support.get(&key).map_or(0, |s| s.weight),
        )
    }
}

#[derive(Copy, Clone, Default, Eq, PartialEq)]
pub(super) struct RuleEvidence {
    pub(super) one: (Stake, Stake),
    pub(super) two: (Stake, Stake, Stake),
}

struct Candidate {
    header: Header,
    source: Source,
    evidence: RuleEvidence,
}

#[derive(Default)]
pub(super) struct LeaderPrefix {
    headers: BTreeMap<Round, HashMap<Digest, Candidate>>,
    decisions: BTreeMap<Round, BinaryValue>,
    dirty_support_rounds: BTreeSet<Round>,
    #[cfg(feature = "benchmark")]
    ready: Option<(Round, Digest)>,
    #[cfg(feature = "benchmark")]
    duplicates: u64,
}

impl LeaderPrefix {
    pub(super) fn contains(&self, round: Round, digest: &Digest) -> bool {
        self.headers
            .get(&round)
            .map_or(false, |row| row.contains_key(digest))
    }

    fn register(&mut self, header: Header, source: Source, support: &RuleSupport) {
        let round = header.round;
        let digest = header.block_digest();
        let row = self.headers.entry(round).or_default();
        if let Some(previous) = row.get(&digest) {
            if previous.source == Source::Mirror || source != Source::Mirror {
                #[cfg(feature = "benchmark")]
                if source == Source::Mirror {
                    self.duplicates += 1;
                    if self.duplicates.is_power_of_two() {
                        info!(
                            "Benchmark leader prefix duplicates total {}",
                            self.duplicates
                        );
                    }
                }
                return;
            }
        }
        #[cfg(feature = "benchmark")]
        if source == Source::Mirror {
            info!(
                "Benchmark leader prefix registered round {} block {:?}",
                round, digest
            );
        }
        let evidence = row
            .get(&digest)
            .map_or_else(RuleEvidence::default, |old| old.evidence);
        row.insert(
            digest,
            Candidate {
                header,
                source,
                evidence,
            },
        );
        self.update_support(round + 1, support);
        self.update_support(round + 2, support);
    }

    pub(super) fn select(&mut self, selected: &Certificate) -> Option<(Header, Source)> {
        let round = selected.round();
        let digest = selected.digest();
        #[cfg(feature = "benchmark")]
        if self.ready.as_ref() != Some(&(round, digest.clone())) {
            self.ready = Some((round, digest.clone()));
            info!(
                "Benchmark leader prefix ready round {} block {:?} at_us {}",
                round,
                digest,
                epoch_us()
            );
        }
        let row = self.headers.get_mut(&round)?;
        row.remove(&digest).map(|c| (c.header, c.source))
    }

    pub(super) fn record_aba(&mut self, round: Round, value: BinaryValue, finalized: Round) {
        if round > finalized {
            self.decisions.insert(round, value);
        }
        #[cfg(feature = "benchmark")]
        info!(
            "Benchmark leader rule3 decision round {} value {:?} registered {}",
            round,
            value,
            self.headers.contains_key(&round)
        );
    }

    pub(super) fn decision(&self, round: Round) -> Option<BinaryValue> {
        self.decisions.get(&round).copied()
    }

    pub(super) fn evidence(&self, round: Round, digest: &Digest) -> Option<RuleEvidence> {
        self.headers.get(&round)?.get(digest).map(|c| c.evidence)
    }

    pub(super) fn retry_leader(&mut self, round: Round) {
        self.dirty_support_rounds
            .extend([round + 1, round + 2].iter().copied());
    }

    pub(super) fn take_dirty(&mut self) -> BTreeSet<Round> {
        std::mem::take(&mut self.dirty_support_rounds)
    }

    pub(super) fn update_support(&mut self, q: Round, support: &RuleSupport) {
        for distance in 1..=2 {
            let round = match q.checked_sub(distance) {
                Some(r) if r > 0 => r,
                _ => continue,
            };
            let row = match self.headers.get_mut(&round) {
                Some(row) => row,
                None => continue,
            };
            for (digest, candidate) in row {
                let previous = candidate.evidence;
                if distance == 1 {
                    candidate.evidence.one = support.one(q, digest);
                } else {
                    candidate.evidence.two = support.two(q, digest);
                }
                if previous != candidate.evidence {
                    self.dirty_support_rounds.insert(q);
                    #[cfg(feature = "benchmark")]
                    {
                        let RuleEvidence {
                            one: (a, b),
                            two: (c, d, e),
                        } = candidate.evidence;
                        info!("Benchmark leader rule evidence round {} block {:?} one_observed {} one_dag {} two_observed {} two_dag {} two_union {}",
                            round, digest, a, b, c, d, e);
                    }
                }
            }
        }
    }

    pub(super) fn finish_round(&mut self, round: Round) {
        self.headers.remove(&round);
        self.decisions.remove(&round);
        #[cfg(feature = "benchmark")]
        {
            self.ready = None;
        }
    }
}

impl Consensus {
    pub(super) fn register_prefix_header(&self, header: Header, source: Source, state: &mut State) {
        let round = header.round;
        if round <= state.admission.finalized_prefix
            || Some(header.author) != self.revealed_leader_authority(round, state)
        {
            return;
        }
        if let Some(prefix) = state.leader_prefix.as_mut() {
            prefix.register(header, source, &state.support);
            state.wake_pending(round);
        }
    }

    pub(super) fn register_ordinary_prefix(
        &self,
        message: &ConsensusMessage,
        leaders: &mut Receiver<Header>,
        state: &mut State,
    ) {
        let (header, source) = match message {
            ConsensusMessage::Observed(header, _) => (header, Source::Unmirrored),
            ConsensusMessage::Recovered(header, _) => (header, Source::Recovered),
            ConsensusMessage::GradeOne(block) | ConsensusMessage::GradeTwo(block) => {
                (&block.header, Source::Unmirrored)
            }
            _ => return,
        };
        let round = header.round;
        if round <= state.admission.finalized_prefix
            || Some(header.author) != self.revealed_leader_authority(round, state)
        {
            return;
        }
        let digest = header.block_digest();
        if state
            .leader_prefix
            .as_ref()
            .unwrap()
            .contains(round, &digest)
        {
            return;
        }
        // The producer publishes to both channels in one turn, mirror first.
        // A matching ordinary message therefore has its mirror already in
        // this bounded FIFO or registered above. New traffic cannot extend
        // this pass indefinitely. In-process history/replay can bypass it.
        for _ in 0..leaders.len() {
            let arrived = match leaders.try_recv() {
                Ok(header) => header,
                Err(_) => break,
            };
            let matched = arrived.round == round && arrived.block_digest() == digest;
            self.register_prefix_header(arrived, Source::Mirror, state);
            if matched {
                return;
            }
        }
        let source = if source != Source::Recovered && leaders.is_closed() {
            Source::Closed
        } else {
            source
        };
        self.register_prefix_header(header.clone(), source, state);
    }
}
