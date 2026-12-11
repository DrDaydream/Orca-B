//! Storage for authenticated proposal headers. Transaction bytes live on workers.
use crate::error::DagResult;
use crate::messages::{proposal_header_key, Header};
use crypto::Digest;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use store::Store;

const STORED_HEADER_CACHE_CAPACITY: usize = 32_768;

#[derive(Default)]
struct StoredHeaderCacheState {
    entries: HashSet<Digest>,
    order: VecDeque<Digest>,
}

/// Bounded in-memory index of `block_digest`s whose signed `Header` has already
/// been enqueued to RocksDB, avoiding redundant serialization and rewrites on
/// replay or repair paths.
#[derive(Clone, Default)]
pub(crate) struct StoredHeaderCache(Arc<RwLock<StoredHeaderCacheState>>);

impl StoredHeaderCache {
    pub(crate) fn contains(&self, digest: &Digest) -> bool {
        let guard = self.0.read().expect("StoredHeaderCache lock poisoned");
        guard.entries.contains(digest)
    }

    pub(crate) fn insert(&self, digest: Digest) {
        let mut guard = self.0.write().expect("StoredHeaderCache lock poisoned");
        if guard.entries.insert(digest.clone()) {
            guard.order.push_back(digest);
            if guard.order.len() > STORED_HEADER_CACHE_CAPACITY {
                if let Some(oldest) = guard.order.pop_front() {
                    guard.entries.remove(&oldest);
                }
            }
        }
    }
}

/// Queue the verified header before handing it to Core.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn store_verified_proposal(
    store: &mut Store,
    header: Header,
) -> DagResult<Header> {
    store_verified_proposal_cached(store, header, None).await
}

/// Queue the verified header unless its `block_digest` is already recorded in `cache`.
pub(crate) async fn store_verified_proposal_cached(
    store: &mut Store,
    header: Header,
    cache: Option<&StoredHeaderCache>,
) -> DagResult<Header> {
    let digest = header.block_digest();
    if cache.map_or(false, |c| c.contains(&digest)) {
        return Ok(header);
    }
    let key = proposal_header_key(&digest);
    let bytes = bincode::serialize(&header)?;
    store.write(key, bytes).await;
    if let Some(cache) = cache {
        cache.insert(digest);
    }
    Ok(header)
}

pub(crate) async fn load_proposal(store: &mut Store, digest: &Digest) -> DagResult<Option<Header>> {
    let bytes = match store.read(proposal_header_key(digest)).await? {
        Some(bytes) => Some(bytes),
        // Old primaries also stored signed headers. They can serve a repair,
        // but the receiver still needs fresh receipts from its own workers.
        None => {
            store
                .read([b"orca-proposal-header-v3/".as_ref(), digest.as_ref()].concat())
                .await?
        }
    };
    Ok(bytes
        .map(|bytes| bincode::deserialize(&bytes))
        .transpose()?)
}

#[cfg(test)]
#[path = "tests/proposal_store_tests.rs"]
mod tests;
