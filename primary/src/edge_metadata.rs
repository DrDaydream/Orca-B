use crate::error::{DagError, DagResult};
use crate::messages::{Certificate, Header};
use crate::primary::Round;
use config::Committee;
use crypto::{Digest, Hash as _, PublicKey};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const RECOVERY_LEASE: Duration = Duration::from_secs(5);

/// Positions whose author signature and edge constraints have been checked.
#[derive(Clone, Default)]
pub(crate) struct EdgeMetadata {
    entries: Arc<Mutex<Entries>>,
    pub wake: Arc<Notify>,
}

#[derive(Default)]
struct Entries {
    positions: HashMap<Digest, (Round, PublicKey)>,
    requested: HashSet<Digest>,
    recovery: HashMap<Digest, Instant>,
    arrived: Vec<Digest>,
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
        if entries.positions.contains_key(digest) {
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
    ) -> DagResult<Vec<Digest>> {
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
        if entries.positions.contains_key(digest) {
            return Ok(Vec::new());
        }
        let mut authors = HashSet::new();
        let mut weight = 0;
        let mut missing = Vec::new();
        for digest in &header.parents {
            match entries.positions.get(digest) {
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
        for digest in &header.virtual_edges {
            match entries.positions.get(digest) {
                Some((round, _)) => ensure!(
                    *round == previous,
                    DagError::MalformedHeader(header.id.clone())
                ),
                None => {
                    ensure!(previous > 0, DagError::MalformedHeader(header.id.clone()));
                    missing.push(digest.clone());
                }
            }
        }
        for digest in &header.weak_edges {
            match entries.positions.get(digest) {
                Some((round, _)) => ensure!(
                    *round < previous,
                    DagError::MalformedHeader(header.id.clone())
                ),
                None => missing.push(digest.clone()),
            }
        }
        if missing.is_empty() {
            entries
                .positions
                .insert(digest.clone(), (header.round, header.author));
            if entries.requested.remove(digest) {
                entries.arrived.push(digest.clone());
                self.wake.notify_one();
            }
        }
        missing.sort_unstable();
        missing.dedup();
        Ok(missing)
    }
}
