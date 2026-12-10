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
async fn concurrent_batches_hash_and_store() {
    use std::collections::HashSet;

    let (tx_batch, rx_batch) = channel(16);
    let (tx_digest, mut rx_digest) = channel(16);

    let path = format!(".db_test_concurrent_processor_{}", std::process::id());
    let _ = fs::remove_dir_all(&path);
    let mut store = Store::new(&path).unwrap();

    let id = 0;
    Processor::spawn(id, store.clone(), rx_batch, tx_digest, false);

    let mut expected = HashSet::new();
    for i in 0..12u8 {
        let message = WorkerMessage::Batch(vec![vec![i; 64]]);
        let serialized = bincode::serialize(&message).unwrap();
        let digest = Digest(
            Sha512::digest(&serialized).as_slice()[..32]
                .try_into()
                .unwrap(),
        );
        expected.insert((digest, serialized.clone()));
        tx_batch.send(Bytes::from(serialized)).await.unwrap();
    }
    drop(tx_batch);

    let mut received = HashSet::new();
    while let Some(raw) = rx_digest.recv().await {
        match bincode::deserialize(&raw).unwrap() {
            WorkerPrimaryMessage::OthersBatch(digest, worker_id) => {
                assert_eq!(worker_id, id);
                received.insert(digest);
            }
            other => panic!("Unexpected worker-primary message: {:?}", other),
        }
    }
    assert_eq!(received.len(), expected.len());
    for (digest, serialized) in expected {
        assert!(received.contains(&digest));
        assert_eq!(store.read(digest.to_vec()).await.unwrap(), Some(serialized));
    }
}
