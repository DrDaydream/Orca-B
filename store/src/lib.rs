// Copyright(C) Facebook, Inc. and its affiliates.
use rocksdb::{Direction, IteratorMode};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{channel, Sender};
use tokio::sync::oneshot;

#[cfg(test)]
#[path = "tests/store_tests.rs"]
pub mod store_tests;

pub type StoreError = rocksdb::Error;
type StoreResult<T> = Result<T, StoreError>;

type Key = Vec<u8>;
type Value = Vec<u8>;
type ReadWaiters = HashMap<Key, VecDeque<oneshot::Sender<StoreResult<Value>>>>;

pub enum StoreCommand {
    Write(Key, Value),
    WriteBatch(Vec<(Key, Value)>),
    WriteBatchIfAbsent(BTreeMap<Key, Value>, oneshot::Sender<StoreResult<usize>>),
    RestoreWorkerReceipts(oneshot::Sender<StoreResult<()>>),
    Read(Key, oneshot::Sender<StoreResult<Option<Value>>>),
    ExistsMany(Vec<Key>, oneshot::Sender<StoreResult<Vec<bool>>>),
    NotifyRead(Key, oneshot::Sender<StoreResult<Value>>),
}

#[derive(Clone)]
pub struct Store {
    channel: Sender<StoreCommand>,
}

const WORKER_STORE_CHANNEL_CAPACITY: usize = 100;
const PRIMARY_STORE_CHANNEL_CAPACITY: usize = 200;
const MAX_COALESCED_WRITES: usize = 64;

impl Store {
    /// Test-only actor injection for controlling storage acknowledgements.
    #[cfg(feature = "test-utils")]
    pub fn from_channel(channel: Sender<StoreCommand>) -> Self {
        Self { channel }
    }

    /// Worker store keeps WAL and Snappy compression enabled (matching Bullshark)
    /// while configuring background compaction threads and write buffers to avoid
    /// single-threaded RocksDB 8.x L0 write-slowdown stalls.
    pub fn new(path: &str) -> StoreResult<Self> {
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        options.set_max_background_jobs(8);
        options.set_write_buffer_size(256 * 1024 * 1024);
        options.set_max_write_buffer_number(6);
        options.set_min_write_buffer_number_to_merge(2);
        options.set_level_zero_file_num_compaction_trigger(8);
        options.set_level_zero_slowdown_writes_trigger(64);
        options.set_level_zero_stop_writes_trigger(128);
        options.set_max_bytes_for_level_base(1024 * 1024 * 1024);
        options.set_target_file_size_base(256 * 1024 * 1024);
        options.set_level_compaction_dynamic_level_bytes(false);
        options.set_compression_type(rocksdb::DBCompressionType::Snappy);
        Self::spawn_blocking(
            rocksdb::DB::open(&options, path)?,
            rocksdb::WriteOptions::default(),
            WORKER_STORE_CHANNEL_CAPACITY,
            "worker-store",
        )
    }

    /// Primary store keeps WAL and Snappy compression enabled while absorbing
    /// flush bursts without stalling protocol progress or blocking Tokio threads.
    pub fn new_primary(path: &str) -> StoreResult<Self> {
        let mut options = rocksdb::Options::default();
        options.create_if_missing(true);
        options.set_max_background_jobs(4);
        options.set_write_buffer_size(128 * 1024 * 1024);
        options.set_max_write_buffer_number(4);
        options.set_level_zero_slowdown_writes_trigger(64);
        options.set_level_zero_stop_writes_trigger(128);
        options.set_level_compaction_dynamic_level_bytes(false);
        options.set_compression_type(rocksdb::DBCompressionType::Snappy);
        Self::spawn_blocking(
            rocksdb::DB::open(&options, path)?,
            rocksdb::WriteOptions::default(),
            PRIMARY_STORE_CHANNEL_CAPACITY,
            "primary-store",
        )
    }

    fn spawn_blocking(
        db: rocksdb::DB,
        write_opts: rocksdb::WriteOptions,
        channel_capacity: usize,
        thread_name: &str,
    ) -> StoreResult<Self> {
        let mut obligations = ReadWaiters::new();
        let (tx, mut rx) = channel(channel_capacity);
        std::thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                let mut next_prune = Instant::now() + Duration::from_secs(1);
                let mut pending_command: Option<StoreCommand> = None;
                loop {
                    let command = match pending_command.take() {
                        Some(cmd) => cmd,
                        None => match rx.blocking_recv() {
                            Some(cmd) => cmd,
                            None => break,
                        },
                    };
                    if !obligations.is_empty() && Instant::now() >= next_prune {
                        obligations.retain(|_, waiters| {
                            waiters.retain(|waiter| !waiter.is_closed());
                            !waiters.is_empty()
                        });
                        next_prune = Instant::now() + Duration::from_secs(1);
                    }
                    match command {
                        StoreCommand::Write(key, value) => {
                            let mut entries = vec![(key, value)];
                            while entries.len() < MAX_COALESCED_WRITES {
                                match rx.try_recv() {
                                    Ok(StoreCommand::Write(k, v)) => entries.push((k, v)),
                                    Ok(StoreCommand::WriteBatch(more)) => entries.extend(more),
                                    Ok(other) => {
                                        pending_command = Some(other);
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            Self::put_batch(&db, &mut obligations, entries, &write_opts);
                        }
                        StoreCommand::WriteBatch(mut entries) => {
                            while entries.len() < MAX_COALESCED_WRITES {
                                match rx.try_recv() {
                                    Ok(StoreCommand::Write(k, v)) => entries.push((k, v)),
                                    Ok(StoreCommand::WriteBatch(more)) => entries.extend(more),
                                    Ok(other) => {
                                        pending_command = Some(other);
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            Self::put_batch(&db, &mut obligations, entries, &write_opts);
                        }
                        other => Self::handle_non_write(&db, &mut obligations, other, &write_opts),
                    }
                }
            })
            .expect("Failed to spawn primary store thread");
        Ok(Self { channel: tx })
    }

    fn handle_non_write(
        db: &rocksdb::DB,
        obligations: &mut ReadWaiters,
        command: StoreCommand,
        write_opts: &rocksdb::WriteOptions,
    ) {
        match command {
            StoreCommand::WriteBatchIfAbsent(entries, sender) => {
                // This actor owns every write, so the existence check and
                // atomic batch cannot race with another writer.
                let result = (|| -> StoreResult<BTreeMap<Key, Value>> {
                    let mut batch = rocksdb::WriteBatch::default();
                    let mut inserted = BTreeMap::new();
                    for (key, value) in entries {
                        // A pinned read avoids copying an existing payload.
                        if db.get_pinned(&key)?.is_none() {
                            batch.put(&key, &value);
                            inserted.insert(key, value);
                        }
                    }
                    if !inserted.is_empty() {
                        db.write_opt(batch, write_opts)?;
                    }
                    Ok(inserted)
                })();
                match result {
                    Ok(inserted) => {
                        let count = inserted.len();
                        // Publish notifications only after the entire
                        // batch succeeds, including its metadata marker.
                        for (key, value) in inserted {
                            if let Some(senders) = obligations.remove(&key) {
                                for waiter in senders {
                                    let _ = waiter.send(Ok(value.clone()));
                                }
                            }
                        }
                        let _ = sender.send(Ok(count));
                    }
                    Err(error) => {
                        let _ = sender.send(Err(error));
                    }
                }
            }
            StoreCommand::RestoreWorkerReceipts(sender) => {
                let _ = sender.send(Self::restore_worker_receipts(db));
            }
            StoreCommand::Read(key, sender) => {
                let response = db.get(&key);
                let _ = sender.send(response);
            }
            StoreCommand::ExistsMany(keys, sender) => {
                let response = (|| -> StoreResult<Vec<bool>> {
                    let mut present = Vec::with_capacity(keys.len());
                    for key in keys {
                        present.push(db.get_pinned(&key)?.is_some());
                    }
                    Ok(present)
                })();
                let _ = sender.send(response);
            }
            StoreCommand::NotifyRead(key, sender) => {
                let response = db.get(&key);
                match response {
                    Ok(None) => obligations
                        .entry(key)
                        .or_insert_with(VecDeque::new)
                        .push_back(sender),
                    _ => {
                        let _ = sender.send(response.map(|x| x.unwrap()));
                    }
                }
            }
            StoreCommand::Write(..) | StoreCommand::WriteBatch(..) => {
                unreachable!("Write commands handled before non-write dispatch")
            }
        }
    }

    fn put_batch(
        db: &rocksdb::DB,
        obligations: &mut ReadWaiters,
        entries: Vec<(Key, Value)>,
        write_opts: &rocksdb::WriteOptions,
    ) {
        if entries.is_empty() {
            return;
        }
        let mut batch = rocksdb::WriteBatch::default();
        for (key, value) in &entries {
            batch.put(key, value);
        }
        if let Err(error) = db.write_opt(batch, write_opts) {
            log::error!(
                "RocksDB batch write failed in {}: {}",
                db.path().display(),
                error
            );
        }
        for (key, value) in entries {
            if let Some(mut senders) = obligations.remove(&key) {
                while let Some(sender) = senders.pop_front() {
                    let _ = sender.send(Ok(value.clone()));
                }
            }
        }
    }

    #[cfg(test)]
    fn put(db: &rocksdb::DB, obligations: &mut ReadWaiters, key: Key, value: Value) {
        Self::put_with_options(db, obligations, key, value, &rocksdb::WriteOptions::default());
    }

    #[cfg(test)]
    fn put_with_options(
        db: &rocksdb::DB,
        obligations: &mut ReadWaiters,
        key: Key,
        value: Value,
        write_opts: &rocksdb::WriteOptions,
    ) {
        if let Err(error) = db.put_opt(&key, &value, write_opts) {
            log::error!(
                "RocksDB write failed in {} for key {:?}: {}",
                db.path().display(),
                key,
                error
            );
        }
        // Like main, notify registered readers with the submitted value after each put attempt.
        if let Some(mut senders) = obligations.remove(&key) {
            while let Some(sender) = senders.pop_front() {
                let _ = sender.send(Ok(value.clone()));
            }
        }
    }

    /// Upgrade the primary's receipt keys from the first digest-proposal release.
    /// This command is enqueued before primary startup. Each chunk and the final marker
    /// can be safely replayed if the process stops partway through the scan.
    fn restore_worker_receipts(db: &rocksdb::DB) -> StoreResult<()> {
        const PREFIX: &[u8] = b"orca-worker-batch-v1/";
        const DONE: &[u8] = b"orca-narwhal-worker-receipts-migrated-v1";
        if db.get_pinned(DONE)?.is_some() {
            return Ok(());
        }
        let mut batch = rocksdb::WriteBatch::default();
        let records = db.iterator(IteratorMode::From(PREFIX, Direction::Forward));
        for item in records {
            let (key, value) = item?;
            if !key.starts_with(PREFIX) {
                break;
            }
            let receipt = &key[PREFIX.len()..];
            if receipt.len() == 36 && value.is_empty() {
                batch.put(receipt, &[]);
                if batch.len() == 4096 {
                    db.write(batch)?;
                    batch = rocksdb::WriteBatch::default();
                }
            }
        }
        batch.put(DONE, &[]);
        db.write(batch)
    }

    pub async fn migrate_worker_receipts(&mut self) -> StoreResult<()> {
        let (sender, receiver) = oneshot::channel();
        self.channel
            .send(StoreCommand::RestoreWorkerReceipts(sender))
            .await
            .expect("Failed to request worker receipt migration");
        receiver.await.expect("Worker receipt migration stopped")
    }

    pub async fn write(&mut self, key: Key, value: Value) {
        if let Err(e) = self.channel.send(StoreCommand::Write(key, value)).await {
            panic!("Failed to send Write command to store: {}", e);
        }
    }

    pub async fn write_batch(&mut self, entries: Vec<(Key, Value)>) {
        if let Err(e) = self.channel.send(StoreCommand::WriteBatch(entries)).await {
            panic!("Failed to send WriteBatch command to store: {}", e);
        }
    }

    pub async fn read(&mut self, key: Key) -> StoreResult<Option<Value>> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self.channel.send(StoreCommand::Read(key, sender)).await {
            panic!("Failed to send Read command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to Read command from store")
    }

    /// Check existence of many keys in a single FIFO store command using pinned reads
    /// (avoiding N queue round-trips and avoiding copying 500 KB batch values).
    pub async fn exists_many(&mut self, keys: Vec<Key>) -> StoreResult<Vec<bool>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self
            .channel
            .send(StoreCommand::ExistsMany(keys, sender))
            .await
        {
            panic!("Failed to send ExistsMany command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to ExistsMany command from store")
    }

    /// Atomically insert missing immutable values and return the number inserted.
    /// Existing values are neither copied out nor rewritten. Success acknowledges
    /// RocksDB's write, using its default durability options (not an fsync).
    pub async fn write_batch_if_absent(
        &mut self,
        entries: BTreeMap<Key, Value>,
    ) -> StoreResult<usize> {
        let (sender, receiver) = oneshot::channel();
        self.channel
            .send(StoreCommand::WriteBatchIfAbsent(entries, sender))
            .await
            .expect("Failed to send immutable batch to store");
        receiver
            .await
            .expect("Failed to receive immutable write result")
    }

    pub async fn notify_read(&mut self, key: Key) -> StoreResult<Value> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self
            .channel
            .send(StoreCommand::NotifyRead(key, sender))
            .await
        {
            panic!("Failed to send NotifyRead command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to NotifyRead command from store")
    }
}
