//! Authentication is performed once, before buffering or counting a remote vote.
use crate::error::DagResult;
use crate::messages::{GrbcPhase, GrbcVote, Header};
use config::Committee;
use crypto::{Hash, PublicKey, SignatureService, SignatureVerifier};
use std::ops::Deref;

/// Not deserializable or mutable: only verification or local signing creates it.
#[derive(Clone)]
pub(crate) struct VerifiedGrbcVote(GrbcVote);

impl VerifiedGrbcVote {
    pub(crate) fn verify(
        vote: GrbcVote,
        committee: &Committee,
        verifier: &SignatureVerifier,
    ) -> DagResult<Self> {
        vote.verify(committee, verifier)?;
        Ok(Self(vote))
    }

    pub(crate) async fn new(
        header: &Header,
        author: PublicKey,
        phase: GrbcPhase,
        signer: &mut SignatureService,
    ) -> Self {
        Self(GrbcVote::new(header, author, phase, signer).await)
    }

    /// Batch-verify multiple votes using Ed25519 batch verification, falling back
    /// to per-vote verification on any failure so one invalid vote never suppresses
    /// valid votes in the same burst.
    pub(crate) fn verify_batch(
        votes: Vec<GrbcVote>,
        committee: &Committee,
        verifier: &SignatureVerifier,
    ) -> Vec<DagResult<Self>> {
        if votes.len() <= 1 {
            return votes
                .into_iter()
                .map(|vote| Self::verify(vote, committee, verifier))
                .collect();
        }
        let all_known = votes
            .iter()
            .all(|v| committee.stake(&v.author) > 0 && committee.stake(&v.origin) > 0);
        if all_known {
            let items: Vec<_> = votes
                .iter()
                .map(|v| (&v.signature, v.digest(), v.author))
                .collect();
            if verifier.verify_batch_digests(&items).is_ok() {
                return votes.into_iter().map(|vote| Ok(Self(vote))).collect();
            }
        }
        votes
            .into_iter()
            .map(|vote| Self::verify(vote, committee, verifier))
            .collect()
    }

    pub(crate) fn into_vote(self) -> GrbcVote {
        self.0
    }
}

impl Deref for VerifiedGrbcVote {
    type Target = GrbcVote;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}


use crate::primary::Round;
use crypto::Digest;
use std::collections::HashMap;
use std::sync::RwLock;

#[derive(Default)]
struct PruneSets {
    finished: HashMap<Digest, Round>,
    echo_done: HashMap<Digest, Round>,
}

/// Shared authenticated pruning state updated exclusively by Core and read by
/// network vote receivers before paying for Ed25519 batch verification.
#[derive(Default)]
pub(crate) struct VotePruneFilter(RwLock<PruneSets>);

impl VotePruneFilter {
    pub(crate) fn is_redundant(&self, vote: &GrbcVote) -> bool {
        let guard = self.0.read().expect("VotePruneFilter lock poisoned");
        if guard.finished.contains_key(&vote.id) {
            return true;
        }
        vote.phase == GrbcPhase::Echo && guard.echo_done.contains_key(&vote.id)
    }

    pub(crate) fn mark_echo_done(&self, id: &Digest, round: Round) {
        let mut guard = self.0.write().expect("VotePruneFilter lock poisoned");
        guard.echo_done.entry(id.clone()).or_insert(round);
    }

    pub(crate) fn mark_finished(&self, id: &Digest, round: Round) {
        let mut guard = self.0.write().expect("VotePruneFilter lock poisoned");
        guard.finished.entry(id.clone()).or_insert(round);
        guard.echo_done.remove(id);
    }

    pub(crate) fn clean(&self, gc_round: Round) {
        let mut guard = self.0.write().expect("VotePruneFilter lock poisoned");
        guard.finished.retain(|_, round| *round >= gc_round);
        guard.echo_done.retain(|_, round| *round >= gc_round);
    }
}
