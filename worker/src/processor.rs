// Copyright(C) Facebook, Inc. and its affiliates.
use crate::worker::SerializedBatchDigestMessage;
use bytes::Bytes;
use config::WorkerId;
use crypto::Digest;
use ed25519_dalek::Digest as _;
use ed25519_dalek::Sha512;
use primary::WorkerPrimaryMessage;
use std::collections::{HashMap, HashSet, VecDeque};
use std::convert::TryInto;
use std::sync::{Arc, Mutex, RwLock};
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(test)]
#[path = "tests/processor_tests.rs"]
pub mod processor_tests;

/// Bounded in-memory deduplication window for recently persisted batches.
/// Eliminates redundant 500 KB RocksDB overwrites on sync retries while keeping memory ~1 MB.
const STORED_BATCH_CACHE_CAPACITY: usize = 16_384;
/// Default hot batch cache capacity (~1,024 x 500 KB ≈ 512 MB, covering ~3-5 rounds at 350k-450k TPS).
pub const DEFAULT_HOT_BATCH_CACHE_CAPACITY: usize = 1_024;

/// Indicates a serialized `WorkerMessage::Batch` message (zero-copy `Bytes`).
pub type SerializedBatchMessage = Bytes;

#[derive(Default)]
struct HotBatchCacheState {
    entries: HashMap<Digest, Bytes>,
    order: VecDeque<Digest>,
    capacity: usize,
}

/// Bounded in-memory cache of recent serialized batches shared between `Processor`,
/// `Helper`, and `Synchronizer` so batch repair reads avoid contending with RocksDB writes.
#[derive(Clone)]
pub struct HotBatchCache {
    state: Arc<RwLock<HotBatchCacheState>>,
}

impl HotBatchCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Arc::new(RwLock::new(HotBatchCacheState {
                entries: HashMap::with_capacity(capacity.min(2_048)),
                order: VecDeque::with_capacity(capacity.min(2_048)),
                capacity,
            })),
        }
    }

    pub fn insert(&self, digest: Digest, batch: Bytes) {
        let mut guard = self.state.write().expect("HotBatchCache lock poisoned");
        if guard.capacity == 0 || guard.entries.contains_key(&digest) {
            return;
        }
        guard.entries.insert(digest.clone(), batch);
        guard.order.push_back(digest);
        while guard.order.len() > guard.capacity {
            if let Some(oldest) = guard.order.pop_front() {
                guard.entries.remove(&oldest);
            }
        }
    }

    pub fn get(&self, digest: &Digest) -> Option<Bytes> {
        let guard = self.state.read().expect("HotBatchCache lock poisoned");
        guard.entries.get(digest).cloned()
    }

    pub fn contains(&self, digest: &Digest) -> bool {
        let guard = self.state.read().expect("HotBatchCache lock poisoned");
        guard.entries.contains_key(digest)
    }
}

#[derive(Default)]
struct StoredBatchDedupState {
    digests: HashSet<Digest>,
    order: VecDeque<Digest>,
}

/// Shared bounded dedup window across parallel `Processor` hashing shards.
#[derive(Clone)]
pub struct StoredBatchDedup {
    state: Arc<Mutex<StoredBatchDedupState>>,
}

impl Default for StoredBatchDedup {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(StoredBatchDedupState {
                digests: HashSet::with_capacity(4_096),
                order: VecDeque::with_capacity(4_096),
            })),
        }
    }
}

impl StoredBatchDedup {
    /// Returns `true` if `digest` was newly inserted and should be persisted to RocksDB.
    pub fn insert(&self, digest: Digest) -> bool {
        let mut guard = self.state.lock().expect("StoredBatchDedup lock poisoned");
        if !guard.digests.insert(digest.clone()) {
            return false;
        }
        guard.order.push_back(digest);
        while guard.order.len() > STORED_BATCH_CACHE_CAPACITY {
            if let Some(oldest) = guard.order.pop_front() {
                guard.digests.remove(&oldest);
            }
        }
        true
    }
}

/// Hashes and stores batches, it then outputs the batch's digest.
pub struct Processor;

impl Processor {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn spawn(
        // Our worker's id.
        id: WorkerId,
        // The persistent storage.
        store: Store,
        // Input channel to receive batches.
        rx_batch: Receiver<SerializedBatchMessage>,
        // Output channel to send out batches' digests.
        tx_digest: Sender<SerializedBatchDigestMessage>,
        // Whether we are processing our own batches or the batches of other nodes.
        own_digest: bool,
    ) {
        Self::spawn_with_caches(
            id,
            store,
            rx_batch,
            tx_digest,
            own_digest,
            StoredBatchDedup::default(),
            None,
        );
    }

    pub fn spawn_with_caches(
        id: WorkerId,
        mut store: Store,
        mut rx_batch: Receiver<SerializedBatchMessage>,
        tx_digest: Sender<SerializedBatchDigestMessage>,
        own_digest: bool,
        dedup: StoredBatchDedup,
        hot_cache: Option<HotBatchCache>,
    ) {
        tokio::spawn(async move {
            while let Some(batch) = rx_batch.recv().await {
                // Hash the batch (500 KB SHA-512).
                let digest = Digest(
                    Sha512::digest(&batch).as_slice()[..32]
                        .try_into()
                        .unwrap(),
                );

                // Populate hot in-memory cache for zero-disk Helper/Synchronizer lookups.
                if let Some(cache) = &hot_cache {
                    cache.insert(digest.clone(), batch.clone());
                }

                // Store the batch only if it has not already been persisted recently.
                if dedup.insert(digest.clone()) {
                    store.write(digest.to_vec(), batch.to_vec()).await;
                }

                // Deliver the batch's digest.
                let message = match own_digest {
                    true => WorkerPrimaryMessage::OurBatch(digest, id),
                    false => WorkerPrimaryMessage::OthersBatch(digest, id),
                };
                let message = bincode::serialize(&message)
                    .expect("Failed to serialize our own worker-primary message");
                tx_digest
                    .send(message)
                    .await
                    .expect("Failed to send digest");
            }
        });
    }
}
