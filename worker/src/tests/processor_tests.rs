// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::batch;
use crate::worker::WorkerMessage;
use std::fs;
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn hash_and_store() {
    let (tx_batch, rx_batch) = channel(1);
    let (tx_digest, mut rx_digest) = channel(1);

    // Create a new test store.
    let path = ".db_test_hash_and_store";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();

    // Spawn a new `Processor` instance.
    let id = 0;
    Processor::spawn(
        id,
        store.clone(),
        rx_batch,
        tx_digest,
        /* own_batch */ true,
    );

    // Send a batch to the `Processor`.
    let message = WorkerMessage::Batch(batch());
    let serialized = bincode::serialize(&message).unwrap();
    tx_batch.send(Bytes::from(serialized.clone())).await.unwrap();

    // Ensure the `Processor` outputs the batch's digest.
    let output = rx_digest.recv().await.unwrap();
    let digest = Digest(
        Sha512::digest(&serialized).as_slice()[..32]
            .try_into()
            .unwrap(),
    );
    let expected = bincode::serialize(&WorkerPrimaryMessage::OurBatch(digest.clone(), id)).unwrap();
    assert_eq!(output, expected);

    // Ensure the `Processor` correctly stored the batch.
    let stored_batch = store.read(digest.to_vec()).await.unwrap();
    assert!(stored_batch.is_some(), "The batch is not in the store");
    assert_eq!(stored_batch.unwrap(), serialized);
}

#[tokio::test]
async fn duplicate_batches_skip_redundant_store_writes_but_still_notify() {
    use tokio::time::{timeout, Duration};

    let (tx_batch, rx_batch) = channel(4);
    let (tx_digest, mut rx_digest) = channel(4);

    let path = format!(".db_test_processor_dedup_{}", std::process::id());
    let _ = fs::remove_dir_all(&path);
    let mut store = Store::new(&path).unwrap();

    Processor::spawn(0, store.clone(), rx_batch, tx_digest, /* own_batch */ false);

    let serialized = bincode::serialize(&WorkerMessage::Batch(batch())).unwrap();
    let digest = Digest(
        Sha512::digest(&serialized).as_slice()[..32]
            .try_into()
            .unwrap(),
    );
    tx_batch.send(Bytes::from(serialized.clone())).await.unwrap();
    let first = timeout(Duration::from_secs(2), rx_digest.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(store.read(digest.to_vec()).await.unwrap(), Some(serialized.clone()));

    // Overwrite with a sentinel in RocksDB, then send the exact same batch again.
    let sentinel = b"sentinel-not-overwritten".to_vec();
    store.write(digest.to_vec(), sentinel.clone()).await;
    tx_batch.send(Bytes::from(serialized)).await.unwrap();
    let second = timeout(Duration::from_secs(2), rx_digest.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, second);

    // Duplicate batch skipped store.write so the sentinel value remains untouched.
    assert_eq!(store.read(digest.to_vec()).await.unwrap(), Some(sentinel));
}
