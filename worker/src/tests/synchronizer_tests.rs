// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{batch_digest, committee_with_base_port, keys, listener};
use std::fs;
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn synchronize() {
    let (tx_message, rx_message) = channel(1);
    let (tx_primary, _rx_primary) = channel(1);

    let mut keys = keys();
    let (name, _) = keys.pop().unwrap();
    let id = 0;
    let committee = committee_with_base_port(9_000);

    // Create a new test store.
    let path = ".db_test_synchronize";
    let _ = fs::remove_dir_all(path);
    let store = Store::new(path).unwrap();

    // Spawn a `Synchronizer` instance.
    Synchronizer::spawn(
        name,
        id,
        committee.clone(),
        store.clone(),
        /* gc_depth */ 50, // Not used in this test.
        /* sync_retry_delay */ 1_000_000, // Ensure it is not triggered.
        /* sync_retry_nodes */ 3, // Not used in this test.
        rx_message,
        tx_primary,
    );

    // Spawn a listener to receive our batch requests.
    let (target, _) = keys.pop().unwrap();
    let address = committee.worker(&target, &id).unwrap().worker_to_worker;
    let missing = vec![batch_digest()];
    let message = WorkerMessage::BatchRequest(missing.clone(), name);
    let serialized = bincode::serialize(&message).unwrap();
    let handle = listener(address, Some(Bytes::from(serialized)));

    // Send a sync request.
    let message = PrimaryWorkerMessage::Synchronize(missing, target);
    tx_message.send(message).await.unwrap();

    // Ensure the target receives the sync request.
    assert!(handle.await.is_ok());
}

#[tokio::test]
async fn synchronize_redelivers_existing_batch_receipt_without_network_request() {
    let (tx_message, rx_message) = channel(1);
    let (tx_primary, mut rx_primary) = channel(1);

    let mut keys = keys();
    let (name, _) = keys.pop().unwrap();
    let id = 0;
    let committee = committee_with_base_port(9_100);

    let path = format!(".db_test_synchronize_existing_{}", std::process::id());
    let _ = fs::remove_dir_all(&path);
    let mut store = Store::new(&path).unwrap();

    let digest = batch_digest();
    store.write(digest.to_vec(), vec![1, 2, 3]).await;

    Synchronizer::spawn(
        name,
        id,
        committee.clone(),
        store.clone(),
        /* gc_depth */ 50,
        /* sync_retry_delay */ 1_000_000,
        /* sync_retry_nodes */ 3,
        rx_message,
        tx_primary,
    );

    let (target, _) = keys.pop().unwrap();
    let address = committee.worker(&target, &id).unwrap().worker_to_worker;
    let listener = tokio::net::TcpListener::bind(address).await.unwrap();

    let message = PrimaryWorkerMessage::Synchronize(vec![digest.clone()], target);
    tx_message.send(message).await.unwrap();

    let raw = tokio::time::timeout(Duration::from_secs(5), rx_primary.recv())
        .await
        .unwrap()
        .unwrap();
    match bincode::deserialize::<WorkerPrimaryMessage>(&raw).unwrap() {
        WorkerPrimaryMessage::OthersBatch(got_digest, got_id) => {
            assert_eq!(got_digest, digest);
            assert_eq!(got_id, id);
        }
        other => panic!("Expected OthersBatch receipt, got {:?}", other),
    }

    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "No network BatchRequest should be sent when batch is already stored locally"
    );
}
