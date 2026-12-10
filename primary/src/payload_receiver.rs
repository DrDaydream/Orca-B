// Copyright(C) Facebook, Inc. and its affiliates.
use crate::messages::worker_batch_key;
use config::WorkerId;
use crypto::Digest;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use store::Store;
use tokio::sync::mpsc::Receiver;

const RECEIPT_CACHE_CAPACITY: usize = 131_072;
const MAX_RECEIPT_WRITE_BATCH: usize = 64;

#[derive(Default)]
struct ReceiptCacheState {
    entries: HashSet<(Digest, WorkerId)>,
    order: VecDeque<(Digest, WorkerId)>,
}

/// Bounded in-memory cache of local worker availability receipts persisted to `Store`.
/// Entries are recorded only after their RocksDB write is enqueued in the FIFO `Store` actor,
/// avoiding per-batch RocksDB reads on the hot path of incoming remote headers.
#[derive(Clone, Default)]
pub(crate) struct ReceiptCache(Arc<RwLock<ReceiptCacheState>>);

impl ReceiptCache {
    pub(crate) fn insert(&self, digest: Digest, worker_id: WorkerId) {
        self.insert_many(std::iter::once((digest, worker_id)));
    }

    pub(crate) fn insert_many(&self, keys: impl IntoIterator<Item = (Digest, WorkerId)>) {
        let mut guard = self.0.write().expect("ReceiptCache lock poisoned");
        for key in keys {
            if guard.entries.insert(key.clone()) {
                guard.order.push_back(key);
                if guard.order.len() > RECEIPT_CACHE_CAPACITY {
                    if let Some(oldest) = guard.order.pop_front() {
                        guard.entries.remove(&oldest);
                    }
                }
            }
        }
    }

    pub(crate) fn missing_keys(
        &self,
        payload: &BTreeMap<Digest, WorkerId>,
    ) -> Vec<(Digest, WorkerId)> {
        if payload.is_empty() {
            return Vec::new();
        }
        let guard = self.0.read().expect("ReceiptCache lock poisoned");
        let mut missing = Vec::new();
        for (digest, &worker_id) in payload {
            if !guard.entries.contains(&(digest.clone(), worker_id)) {
                missing.push((digest.clone(), worker_id));
            }
        }
        missing
    }
}

/// Receives batches' digests of other authorities. These are only needed to verify incoming
/// headers (ie. make sure we have their payload).
pub struct PayloadReceiver {
    /// The persistent storage.
    store: Store,
    /// Receives batches' digests from the network.
    rx_workers: Receiver<(Digest, WorkerId)>,
    /// Shared in-memory receipt cache consulted by `Synchronizer::missing_payload`.
    receipts: ReceiptCache,
}

impl PayloadReceiver {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn spawn(store: Store, rx_workers: Receiver<(Digest, WorkerId)>) {
        Self::spawn_with_cache(store, rx_workers, ReceiptCache::default());
    }

    pub(crate) fn spawn_with_cache(
        store: Store,
        rx_workers: Receiver<(Digest, WorkerId)>,
        receipts: ReceiptCache,
    ) {
        tokio::spawn(async move {
            Self {
                store,
                rx_workers,
                receipts,
            }
            .run()
            .await;
        });
    }

    async fn run(&mut self) {
        while let Some(first) = self.rx_workers.recv().await {
            let mut batch = Vec::with_capacity(MAX_RECEIPT_WRITE_BATCH);
            batch.push(first);
            while batch.len() < MAX_RECEIPT_WRITE_BATCH {
                match self.rx_workers.try_recv() {
                    Ok(item) => batch.push(item),
                    Err(_) => break,
                }
            }
            let entries: Vec<_> = batch
                .iter()
                .map(|(digest, worker_id)| (worker_batch_key(digest, *worker_id), Vec::default()))
                .collect();
            self.store.write_batch(entries).await;
            self.receipts.insert_many(batch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::{header, keys};
    use crate::synchronizer::Synchronizer;
    use store::StoreCommand;
    use tokio::sync::mpsc::channel;
    use tokio::time::{timeout, Duration};

    #[tokio::test]
    async fn receipt_cache_satisfies_missing_payload_without_store_reads() {
        let (tx_store, mut rx_store) = channel(8);
        let store = Store::from_channel(tx_store);
        let (tx_workers, rx_workers) = channel(8);
        let (tx_waiter, mut rx_waiter) = channel(4);
        let receipts = ReceiptCache::default();

        PayloadReceiver::spawn_with_cache(store.clone(), rx_workers, receipts.clone());

        let mut remote = header();
        let d1 = Digest([11; 32]);
        let d2 = Digest([22; 32]);
        remote.payload.insert(d1.clone(), 0);
        remote.payload.insert(d2.clone(), 0);

        tx_workers.send((d1.clone(), 0)).await.unwrap();
        tx_workers.send((d2.clone(), 0)).await.unwrap();

        // Drain the batched write command(s) produced by PayloadReceiver.
        let mut written = 0usize;
        timeout(Duration::from_secs(2), async {
            while written < 2 {
                match rx_store.recv().await.unwrap() {
                    StoreCommand::WriteBatch(entries) => written += entries.len(),
                    other => panic!("Unexpected store command: {:?}", std::mem::discriminant(&other)),
                }
            }
        })
        .await
        .expect("PayloadReceiver did not enqueue receipt writes");

        // Wait briefly for insert_many after write_batch enqueue.
        timeout(Duration::from_secs(2), async {
            while !receipts.missing_keys(&remote.payload).is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ReceiptCache was not populated");

        let mut sync = Synchronizer::with_receipts(keys()[1].0, store, tx_waiter, receipts);
        // No store actor is serving rx_store, so any StoreCommand::Read would hang.
        let missing = timeout(Duration::from_secs(2), sync.missing_payload(&remote))
            .await
            .expect("missing_payload unexpectedly blocked on store")
            .unwrap();
        assert!(!missing);
        assert!(rx_store.try_recv().is_err());
        assert!(rx_waiter.try_recv().is_err());
    }
}
