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
pub(super) struct LeaderPrefix {
    headers: BTreeMap<Round, HashMap<Digest, (Header, Source)>>,
    #[cfg(feature = "benchmark")]
    ready: Option<(Round, Digest)>,
    #[cfg(feature = "benchmark")]
    duplicates: u64,
}

impl LeaderPrefix {
    fn contains(&self, round: Round, digest: &Digest) -> bool {
        self.headers
            .get(&round)
            .map_or(false, |row| row.contains_key(digest))
    }

    fn register(&mut self, header: Header, source: Source) {
        let round = header.round;
        let digest = header.block_digest();
        let row = self.headers.entry(round).or_default();
        if let Some((_, previous)) = row.get(&digest) {
            if *previous == Source::Mirror || source != Source::Mirror {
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
        row.insert(digest, (header, source));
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
        row.remove(&digest)
    }

    pub(super) fn finish_round(&mut self, round: Round) {
        self.headers.remove(&round);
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
            || header.author != self.ordering_leader_authority(round)
        {
            return;
        }
        if let Some(prefix) = state.leader_prefix.as_mut() {
            prefix.register(header, source);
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
            || header.author != self.ordering_leader_authority(round)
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
