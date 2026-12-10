// Copyright(C) Facebook, Inc. and its affiliates.
use crate::error::{DagError, DagResult};
use crate::messages::{GrbcPhase, Header};
use crate::verified_vote::VerifiedGrbcVote;
use config::{Committee, Stake};
use crypto::PublicKey;
use std::collections::HashSet;

#[cfg(test)]
#[path = "tests/grbc_tests.rs"]
pub mod grbc_tests;

/// Counts distinct authenticated senders independently for ECHO and READY.
pub struct GrbcVotesAggregator {
    echoes: HashSet<PublicKey>,
    readies: HashSet<PublicKey>,
    pub echo_weight: Stake,
    pub ready_weight: Stake,
}

impl GrbcVotesAggregator {
    pub fn new() -> Self {
        Self {
            echoes: HashSet::new(),
            readies: HashSet::new(),
            echo_weight: 0,
            ready_weight: 0,
        }
    }

    pub fn contains(&self, phase: GrbcPhase, author: &PublicKey) -> bool {
        match phase {
            GrbcPhase::Echo => self.echoes.contains(author),
            GrbcPhase::Ready => self.readies.contains(author),
        }
    }

    pub fn append(
        &mut self,
        vote: &VerifiedGrbcVote,
        committee: &Committee,
        header: &Header,
    ) -> DagResult<bool> {
        ensure!(
            vote.id == header.id && vote.round == header.round && vote.origin == header.author,
            DagError::UnexpectedGradeOneVote(vote.id.clone())
        );
        let (used, weight) = match vote.phase {
            GrbcPhase::Echo => (&mut self.echoes, &mut self.echo_weight),
            GrbcPhase::Ready => (&mut self.readies, &mut self.ready_weight),
        };
        if !used.insert(vote.author) {
            return Ok(false);
        }
        *weight += committee.stake(&vote.author);
        Ok(true)
    }
}
