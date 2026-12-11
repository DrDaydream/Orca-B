// Copyright(C) Facebook, Inc. and its affiliates.
use crate::error::{DagError, DagResult};
use crate::primary::Round;
use config::{Committee, WorkerId};
use crypto::{Digest, Hash, PublicKey, Signature, SignatureService, SignatureVerifier};
use ed25519_dalek::Digest as _;
use ed25519_dalek::Sha512;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::convert::TryInto;
use std::fmt;

// Shared ABA wire schema: the broadcaster needs the instance round for scheduling.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum BinaryValue {
    Zero,
    One,
}

impl BinaryValue {
    pub fn index(self) -> usize {
        match self {
            Self::Zero => 0,
            Self::One => 1,
        }
    }
}

impl From<bool> for BinaryValue {
    fn from(value: bool) -> Self {
        if value {
            Self::One
        } else {
            Self::Zero
        }
    }
}
impl From<BinaryValue> for bool {
    fn from(value: BinaryValue) -> Self {
        value == BinaryValue::One
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum LockRule {
    GoodObserved,
    GoodAccepted,
    DeferredObserved,
    DeferredAccepted,
    DeferredVirtual,
    StrongLock,
    VirtualLock,
}

/// References to authenticated GRBC headers. A two-hop vote names the
/// intermediate strong parent as well, so missing evidence can be fetched.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LockWitness {
    pub leader: Digest,
    pub rule: LockRule,
    pub paths: Vec<(Digest, Option<Digest>)>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub enum AbaPhase {
    BVal,
    Aux,
    Decide,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum AbaMessageKind {
    BVal(BinaryValue),
    Aux(BinaryValue),
    /// Sent after local decision; receivers require f+1 authenticated votes.
    Decide(BinaryValue),
    /// Value-one traffic carries independently checkable external validity.
    Locked(AbaPhase, LockWitness),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AbaMessage {
    pub instance: u64,
    pub round: u64,
    pub kind: AbaMessageKind,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConsensusNetworkMessage {
    pub author: PublicKey,
    pub payload: Vec<u8>,
    pub signature: Signature,
}

impl ConsensusNetworkMessage {
    pub async fn new(
        payload: Vec<u8>,
        author: PublicKey,
        signature_service: &mut SignatureService,
    ) -> Self {
        let mut message = Self {
            author,
            payload,
            signature: Signature::default(),
        };
        message.signature = signature_service.request_signature(message.digest()).await;
        message
    }

    pub fn verify(&self, committee: &Committee) -> DagResult<()> {
        ensure!(
            committee.stake(&self.author) > 0,
            DagError::UnknownAuthority(self.author)
        );
        self.signature
            .verify(&self.digest(), &self.author)
            .map_err(DagError::from)
    }

    pub fn verify_with_verifier(
        &self,
        committee: &Committee,
        verifier: &SignatureVerifier,
    ) -> DagResult<()> {
        ensure!(
            committee.stake(&self.author) > 0,
            DagError::UnknownAuthority(self.author)
        );
        verifier
            .verify(&self.signature, &self.digest(), &self.author)
            .map_err(DagError::from)
    }
}

impl Hash for ConsensusNetworkMessage {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(b"orca-consensus-network-v1");
        hasher.update(&self.author);
        hasher.update((self.payload.len() as u64).to_le_bytes());
        hasher.update(&self.payload);
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

/// Domain separator for Orca-B's 1-round piggybacked threshold coin leader.
pub const ORCA_COIN_DOMAIN: &[u8] = b"orca-coin-leader-v1";
/// Placeholder threshold coin share length in bytes (models a compressed BLS12-381 G1 share).
pub const COIN_SHARE_LEN: usize = 48;

/// Simulated threshold coin share piggybacked on headers to elect a round leader
/// once a 2f+1 quorum of distinct shares for `target_round` has been collected.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct CoinShare {
    pub target_round: Round,
    pub share: Vec<u8>,
}

impl CoinShare {
    pub fn new(domain: &[u8], target_round: Round, author: &PublicKey) -> Self {
        let mut hasher = Sha512::new();
        hasher.update(b"coin-share-v1");
        hasher.update(domain);
        hasher.update(target_round.to_le_bytes());
        hasher.update(&author.0);
        let digest = hasher.finalize();
        Self {
            target_round,
            share: digest.as_slice()[..COIN_SHARE_LEN].to_vec(),
        }
    }

    pub fn verify_for_header(
        &self,
        domain: &[u8],
        expected_target: Round,
        author: &PublicKey,
    ) -> bool {
        self.target_round == expected_target
            && self.share.len() == COIN_SHARE_LEN
            && *self == Self::new(domain, expected_target, author)
    }
}

/// Deterministically elect a unique leader for `target_round` once 2f+1 valid
/// `CoinShare`s for `target_round` have been observed.
pub fn elect_coin_leader(
    domain: &[u8],
    target_round: Round,
    committee: &Committee,
) -> PublicKey {
    let mut keys: Vec<_> = committee.authorities.keys().copied().collect();
    keys.sort();
    let mut hasher = Sha512::new();
    hasher.update(b"coin-leader-v1");
    hasher.update(domain);
    hasher.update(target_round.to_le_bytes());
    let digest = hasher.finalize();
    let seed = u64::from_le_bytes(digest.as_slice()[..8].try_into().unwrap());
    keys[(seed as usize) % keys.len()]
}

#[derive(Clone, Serialize, Deserialize, Default, Eq, PartialEq)]
pub struct Header {
    pub author: PublicKey,
    pub round: Round,
    pub payload: BTreeMap<Digest, WorkerId>,
    pub parents: BTreeSet<Digest>,
    /// References to blocks promoted into Dag from rounds older than r - 1.
    pub weak_edges: BTreeSet<Digest>,
    /// References to grade-1 blocks still in VDag when the previous round ended.
    pub virtual_edges: BTreeSet<Digest>,
    /// 1-round piggybacked threshold coin share for electing round (round - 1)'s leader.
    pub coin_share: Option<CoinShare>,
    pub id: Digest,
    pub signature: Signature,
}

impl Header {
    pub fn block_digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(&self.id);
        hasher.update(self.round.to_le_bytes());
        hasher.update(&self.author);
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }

    pub async fn new(
        author: PublicKey,
        round: Round,
        payload: BTreeMap<Digest, WorkerId>,
        parents: BTreeSet<Digest>,
        weak_edges: BTreeSet<Digest>,
        virtual_edges: BTreeSet<Digest>,
        signature_service: &mut SignatureService,
    ) -> Self {
        let coin_share = (round >= 2).then(|| CoinShare::new(ORCA_COIN_DOMAIN, round - 1, &author));
        let header = Self {
            author,
            round,
            payload,
            parents,
            weak_edges,
            virtual_edges,
            coin_share,
            id: Digest::default(),
            signature: Signature::default(),
        };
        let id = header.digest();
        let signature = signature_service.request_signature(id.clone()).await;
        Self {
            id,
            signature,
            ..header
        }
    }

    fn verify_fields(&self, committee: &Committee) -> DagResult<()> {
        // Ensure the header id is well formed.
        ensure!(self.digest() == self.id, DagError::InvalidHeaderId);

        // One digest must have exactly one edge type.
        ensure!(
            self.parents.is_disjoint(&self.weak_edges)
                && self.parents.is_disjoint(&self.virtual_edges)
                && self.weak_edges.is_disjoint(&self.virtual_edges),
            DagError::MalformedHeader(self.id.clone())
        );

        // Ensure the authority has voting rights.
        let voting_rights = committee.stake(&self.author);
        ensure!(voting_rights > 0, DagError::UnknownAuthority(self.author));

        // Ensure all worker ids are correct.
        for worker_id in self.payload.values() {
            committee
                .worker(&self.author, &worker_id)
                .map_err(|_| DagError::MalformedHeader(self.id.clone()))?;
        }

        // Verify piggybacked 1-round coin share for rounds >= 2.
        if self.round >= 2 {
            let valid_share = self.coin_share.as_ref().map_or(false, |share| {
                share.verify_for_header(ORCA_COIN_DOMAIN, self.round - 1, &self.author)
            });
            ensure!(valid_share, DagError::MalformedHeader(self.id.clone()));
        } else {
            ensure!(
                self.coin_share.is_none(),
                DagError::MalformedHeader(self.id.clone())
            );
        }
        Ok(())
    }

    pub fn verify(&self, committee: &Committee) -> DagResult<()> {
        self.verify_fields(committee)?;

        // Check the signature.
        self.signature
            .verify(&self.id, &self.author)
            .map_err(DagError::from)
    }

    pub fn verify_with_verifier(
        &self,
        committee: &Committee,
        verifier: &SignatureVerifier,
    ) -> DagResult<()> {
        self.verify_fields(committee)?;

        // Check the signature using pre-decoded committee keys.
        verifier
            .verify(&self.signature, &self.id, &self.author)
            .map_err(DagError::from)
    }
}

impl Hash for Header {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(&self.author);
        hasher.update(self.round.to_le_bytes());
        for (x, y) in &self.payload {
            hasher.update(x);
            hasher.update(y.to_le_bytes());
        }
        hasher.update(b"strong-edges");
        hasher.update((self.parents.len() as u64).to_le_bytes());
        for x in &self.parents {
            hasher.update(x);
        }
        hasher.update(b"weak-edges");
        hasher.update((self.weak_edges.len() as u64).to_le_bytes());
        for x in &self.weak_edges {
            hasher.update(x);
        }
        hasher.update(b"virtual-edges");
        hasher.update((self.virtual_edges.len() as u64).to_le_bytes());
        for x in &self.virtual_edges {
            hasher.update(x);
        }
        if let Some(share) = &self.coin_share {
            hasher.update(b"coin-share");
            hasher.update(share.target_round.to_le_bytes());
            hasher.update((share.share.len() as u64).to_le_bytes());
            hasher.update(&share.share);
        }
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

impl fmt::Debug for Header {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(
            f,
            "{}: B{}({}, {})",
            self.id,
            self.round,
            self.author,
            self.payload.keys().map(|x| x.size()).sum::<usize>(),
        )
    }
}

impl fmt::Display for Header {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "B{}({})", self.round, self.author)
    }
}

#[cfg(test)]
pub fn batch_digest(bytes: &[u8]) -> Digest {
    Digest(Sha512::digest(bytes).as_slice()[..32].try_into().unwrap())
}

/// Receipts identify the actual worker that retained these bytes.
pub fn worker_batch_key(digest: &Digest, worker: WorkerId) -> Vec<u8> {
    [digest.as_ref(), &worker.to_le_bytes()].concat()
}

#[cfg(test)] // Retired storage key, used only to check compatibility in tests.
pub fn grade_one_key(digest: &Digest) -> Vec<u8> {
    [b"orca-ready-v2/".as_ref(), digest.as_ref()].concat()
}

/// An authenticated header whose batch digests were confirmed by local workers.
pub fn proposal_header_key(digest: &Digest) -> Vec<u8> {
    [b"orca-proposal-header-v4/".as_ref(), digest.as_ref()].concat()
}

pub fn local_votes_key(digest: &Digest) -> Vec<u8> {
    [b"orca-local-votes-v2/".as_ref(), digest.as_ref()].concat()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Proposal {
    pub header: Header,
}

impl Proposal {
    pub fn verify(&self, committee: &Committee) -> DagResult<()> {
        self.header.verify(committee)
    }

    pub fn block(&self) -> Certificate {
        Certificate {
            header: self.header.clone(),
            votes: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum GrbcPhase {
    Echo,
    Ready,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GrbcVote {
    pub id: Digest,
    pub round: Round,
    pub origin: PublicKey,
    pub author: PublicKey,
    pub phase: GrbcPhase,
    pub signature: Signature,
}

impl GrbcVote {
    pub async fn new(
        header: &Header,
        author: PublicKey,
        phase: GrbcPhase,
        signature_service: &mut SignatureService,
    ) -> Self {
        let mut vote = Self {
            id: header.id.clone(),
            round: header.round,
            origin: header.author,
            author,
            phase,
            signature: Signature::default(),
        };
        vote.signature = signature_service.request_signature(vote.digest()).await;
        vote
    }

    pub fn verify(&self, committee: &Committee, verifier: &SignatureVerifier) -> DagResult<()> {
        ensure!(
            committee.stake(&self.author) > 0,
            DagError::UnknownAuthority(self.author)
        );
        ensure!(
            committee.stake(&self.origin) > 0,
            DagError::UnknownAuthority(self.origin)
        );
        verifier
            .verify(&self.signature, &self.digest(), &self.author)
            .map_err(DagError::from)
    }

    pub fn block_digest(&self) -> Digest {
        Certificate {
            header: Header {
                id: self.id.clone(),
                round: self.round,
                author: self.origin,
                ..Header::default()
            },
            votes: Vec::new(),
        }
        .digest()
    }
}

impl Hash for GrbcVote {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(b"orca-grbc-v2");
        hasher.update([match self.phase {
            GrbcPhase::Echo => 0,
            GrbcPhase::Ready => 1,
        }]);
        hasher.update(&self.id);
        hasher.update(self.round.to_le_bytes());
        hasher.update(&self.origin);
        hasher.update(&self.author);
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

/// Batches contain votes by one sender, not a quorum certificate.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GrbcVoteBatch {
    pub round: Round,
    pub author: PublicKey,
    pub phase: GrbcPhase,
    pub votes: Vec<(Digest, PublicKey, Signature)>,
}

impl GrbcVoteBatch {
    pub fn from_votes(votes: Vec<GrbcVote>) -> Option<Self> {
        let first = votes.first()?;
        let (round, author, phase) = (first.round, first.author, first.phase);
        if votes
            .iter()
            .any(|v| (v.round, v.author, v.phase) != (round, author, phase))
        {
            return None;
        }
        Some(Self {
            round,
            author,
            phase,
            votes: votes
                .into_iter()
                .map(|v| (v.id, v.origin, v.signature))
                .collect(),
        })
    }

    pub fn into_votes(self) -> Vec<GrbcVote> {
        let (round, author, phase) = (self.round, self.author, self.phase);
        self.votes
            .into_iter()
            .map(|(id, origin, signature)| GrbcVote {
                id,
                origin,
                round,
                author,
                phase,
                signature,
            })
            .collect()
    }
}

#[derive(Clone, Serialize, Deserialize, Default)]
/// Legacy name for a LOCAL delivery record. Never sent as a GRBC proof.
pub struct Certificate {
    pub header: Header,
    pub votes: Vec<(PublicKey, Signature)>,
}

/// Delivery events emitted by the primary to the consensus layer.
#[derive(Clone, Debug)]
pub enum ConsensusMessage {
    /// The proposer can enter this round after a strong-parent quorum formed.
    RoundAdvanced(Round),
    /// Exact local proposer range. Intermediate rounds did not require own proposals.
    ProposerJump {
        from: Round,
        to: Round,
    },
    /// Complete author-signed data observed before DAG dependency validation or
    /// local GRBC delivery, for the experimental early commit/traversal path.
    /// The attached digests are its authenticated virtual edges to the previous round's leader.
    Observed(Header, Vec<Digest>),
    /// Signed history recovered by exact digest for ancestry or active ABA
    /// evidence. Recovery never creates a local GRBC instance or vote.
    Recovered(Header, Vec<Digest>),
    GradeOne(Certificate),
    GradeTwo(Certificate),
    Aba(PublicKey, Vec<u8>),
    AbaBatch(PublicKey, Vec<Vec<u8>>),
}

#[derive(Debug)]
pub enum ConsensusCommand {
    /// Blocks admitted with complete causal history, in parent-first order.
    Accepted(Vec<Certificate>),
    /// Request the signed headers and local GRBC votes for exact block digests.
    FetchBlocks(Round, Vec<Digest>),
    /// Actual local commit output: Core completes dependencies before GC.
    Cleanup(Certificate),
    /// A leader and the causal history committed with it, in output order.
    CleanupBatch(Vec<Certificate>),
    AbaBroadcast(Vec<Vec<u8>>),
    LeaderRequest(Round, PublicKey),
}

impl Certificate {
    pub fn genesis(committee: &Committee) -> Vec<Self> {
        committee
            .authorities
            .keys()
            .map(|name| Self {
                header: Header {
                    author: *name,
                    ..Header::default()
                },
                ..Self::default()
            })
            .collect()
    }

    pub fn round(&self) -> Round {
        self.header.round
    }

    pub fn origin(&self) -> PublicKey {
        self.header.author
    }
}

impl Hash for Certificate {
    fn digest(&self) -> Digest {
        self.header.block_digest()
    }
}

impl fmt::Debug for Certificate {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(
            f,
            "{}: C{}({}, {})",
            self.digest(),
            self.round(),
            self.origin(),
            self.header.id
        )
    }
}

impl PartialEq for Certificate {
    fn eq(&self, other: &Self) -> bool {
        let mut ret = self.header.id == other.header.id;
        ret &= self.round() == other.round();
        ret &= self.origin() == other.origin();
        ret
    }
}
