use crate::error::{DagError, DagResult};
use crate::messages::{Certificate, Header};
use crate::primary::Round;
use config::Committee;
use crypto::{Digest, Hash as _, PublicKey};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const RECOVERY_LEASE: Duration = Duration::from_secs(5);
/// Bounded history of already-verified `(round, author)` positions retained across GC.
/// Prevents weak edges referencing blocks below `gc_round` from recursively re-reading
/// and re-verifying the entire historical DAG back to round 1 on every GC cycle.
/// 65,536 entries ≈ 5 MB RAM (~3,200 rounds at 20 validators).
const POSITION_HISTORY_CAPACITY: usize = 65_536;

/// Positions whose author signature and edge constraints have been checked.
#[derive(Clone, Default)]
pub(crate) struct EdgeMetadata {
    entries: Arc<Mutex<Entries>>,
    pub wake: Arc<Notify>,
}

#[derive(Default)]
struct Entries {
    positions: HashMap<Digest, (Round, PublicKey)>,
    position_history: HashMap<Digest, (Round, PublicKey)>,
    position_history_order: VecDeque<Digest>,
    // Keep the verified target identities with the referring header, even if
    // its target round is collected before its payload becomes available.
    virtual_leader_targets: HashMap<Digest, Vec<Digest>>,
    requested: HashSet<Digest>,
    recovery: HashMap<Digest, Instant>,
    arrived: Vec<Digest>,
}

impl Entries {
    fn position(&self, digest: &Digest) -> Option<&(Round, PublicKey)> {
        self.positions
            .get(digest)
            .or_else(|| self.position_history.get(digest))
    }

    fn record_history(&mut self, digest: Digest, pos: (Round, PublicKey)) {
        if self.position_history.insert(digest.clone(), pos).is_none() {
            self.position_history_order.push_back(digest);
            if self.position_history_order.len() > POSITION_HISTORY_CAPACITY {
                if let Some(oldest) = self.position_history_order.pop_front() {
                    self.position_history.remove(&oldest);
                }
            }
        }
    }
}

pub(crate) enum EdgeCheck {
    Missing(Vec<Digest>),
    Verified { virtual_leader_targets: Vec<Digest> },
}

impl EdgeMetadata {
    pub fn seed_genesis(&self, committee: &Committee) {
        let mut entries = self.entries.lock().unwrap();
        for genesis in Certificate::genesis(committee) {
            entries
                .positions
                .insert(genesis.digest(), (0, genesis.origin()));
        }
    }

    pub fn request_if_missing(&self, digest: &Digest) -> bool {
        let mut entries = self.entries.lock().unwrap();
        if entries.position(digest).is_some() {
            return false;
        }
        entries.requested.insert(digest.clone())
    }

    pub fn requested(&self, digest: &Digest) -> bool {
        self.entries.lock().unwrap().requested.contains(digest)
    }

    pub fn request_recovery(&self, digest: &Digest) {
        self.entries
            .lock()
            .unwrap()
            .recovery
            .insert(digest.clone(), Instant::now() + RECOVERY_LEASE);
    }

    pub fn recovery_requested(&self, digest: &Digest) -> bool {
        self.entries
            .lock()
            .unwrap()
            .recovery
            .get(digest)
            .map_or(false, |deadline| *deadline > Instant::now())
    }

    pub fn finish_recovery(&self, digest: &Digest) {
        self.entries.lock().unwrap().recovery.remove(digest);
    }

    pub fn take_arrivals(&self) -> Vec<Digest> {
        std::mem::take(&mut self.entries.lock().unwrap().arrived)
    }

    /// Register a header position backed by a `2f+1` READY quorum (`FinishCert`),
    /// allowing a lagging node to fast-forward past intermediate historical rounds
    /// without recursively fetching every ancestor's edge metadata first.
    pub fn register_certified(&self, digest: &Digest, header: &Header) {
        let mut entries = self.entries.lock().unwrap();
        let pos = (header.round, header.author);
        entries.positions.insert(digest.clone(), pos);
        entries.record_history(digest.clone(), pos);
        if entries.requested.remove(digest) {
            entries.arrived.push(digest.clone());
            self.wake.notify_one();
        }
    }

    pub fn clean(
        &self,
        oldest: Round,
        pinned: &HashSet<Digest>,
        active: &HashMap<Digest, HashSet<Digest>>,
    ) {
        let mut entries = self.entries.lock().unwrap();
        let now = Instant::now();
        entries.recovery.retain(|_, deadline| *deadline > now);
        let Entries {
            positions,
            virtual_leader_targets,
            requested,
            recovery,
            ..
        } = &mut *entries;
        positions.retain(|digest, (round, _)| {
            *round == 0
                || *round >= oldest
                || recovery.contains_key(digest)
                || pinned.contains(digest)
        });
        virtual_leader_targets.retain(|digest, _| positions.contains_key(digest));
        requested.retain(|digest| active.contains_key(digest));
    }

    /// The caller authenticated the header. Publish its position and notify
    /// waiters atomically only after every referenced position is available.
    pub fn check_and_register(
        &self,
        digest: &Digest,
        header: &Header,
        committee: &Committee,
        quorum: config::Stake,
    ) -> DagResult<EdgeCheck> {
        let bound = committee.size().saturating_sub(1) / 3;
        ensure!(
            header.round > 0
                && !header.parents.is_empty()
                && header.parents.len() <= committee.size()
                && header.weak_edges.len() <= bound
                && header.virtual_edges.len() <= bound
                && (header.round > 1
                    || (header.weak_edges.is_empty() && header.virtual_edges.is_empty())),
            DagError::MalformedHeader(header.id.clone())
        );
        let previous = header.round - 1;
        let mut entries = self.entries.lock().unwrap();
        if entries.position(digest).is_some() {
            if entries.requested.remove(digest) {
                entries.arrived.push(digest.clone());
                self.wake.notify_one();
            }
            return Ok(EdgeCheck::Verified {
                virtual_leader_targets: entries
                    .virtual_leader_targets
                    .get(digest)
                    .cloned()
                    .unwrap_or_default(),
            });
        }
        let mut authors = HashSet::new();
        let mut weight = 0;
        let mut missing = Vec::new();
        for digest in &header.parents {
            match entries.position(digest) {
                Some((round, author)) => {
                    ensure!(
                        *round == previous && authors.insert(*author),
                        DagError::MalformedHeader(header.id.clone())
                    );
                    weight += committee.stake(author);
                }
                None => {
                    ensure!(previous > 0, DagError::MalformedHeader(header.id.clone()));
                    missing.push(digest.clone());
                }
            }
        }
        if missing.is_empty() {
            ensure!(
                weight >= quorum,
                DagError::HeaderRequiresQuorum(header.id.clone())
            );
        }
        let mut virtual_leader_targets = Vec::new();
        let virtual_leader =
            (!header.virtual_edges.is_empty()).then(|| committee.leader_for_round(previous));
        for digest in &header.virtual_edges {
            match entries.position(digest) {
                Some((round, author)) => {
                    ensure!(
                        *round == previous,
                        DagError::MalformedHeader(header.id.clone())
                    );
                    if Some(*author) == virtual_leader {
                        virtual_leader_targets.push(digest.clone());
                    }
                }
                None => {
                    ensure!(previous > 0, DagError::MalformedHeader(header.id.clone()));
                    missing.push(digest.clone());
                }
            }
        }
        for digest in &header.weak_edges {
            match entries.position(digest) {
                Some((round, _)) => ensure!(
                    *round < previous,
                    DagError::MalformedHeader(header.id.clone())
                ),
                None => missing.push(digest.clone()),
            }
        }
        if missing.is_empty() {
            let pos = (header.round, header.author);
            entries.positions.insert(digest.clone(), pos);
            entries.record_history(digest.clone(), pos);
            if !virtual_leader_targets.is_empty() {
                entries
                    .virtual_leader_targets
                    .insert(digest.clone(), virtual_leader_targets.clone());
            }
            if entries.requested.remove(digest) {
                entries.arrived.push(digest.clone());
                self.wake.notify_one();
            }
            return Ok(EdgeCheck::Verified {
                virtual_leader_targets,
            });
        }
        missing.sort_unstable();
        missing.dedup();
        Ok(EdgeCheck::Missing(missing))
    }
}
