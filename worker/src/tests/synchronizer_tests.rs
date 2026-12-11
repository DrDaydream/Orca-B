// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{batch_digest, committee_with_base_port, keys, listener};
use std::fs;
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn synchronize() {
    let (tx_message, rx_message) = channel(1);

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
async fn resends_others_batch_when_already_stored() {
    let (tx_message, rx_message) = channel(2);
    let (tx_primary, mut rx_primary) = channel(2);

    let mut keys = keys();
    let (name, _) = keys.pop().unwrap();
    let (target, _) = keys.pop().unwrap();
    let id = 0;
    let committee = committee_with_base_port(9_100);

    let path = ".db_test_sync_already_stored";
    let _ = fs::remove_dir_all(path);
    let mut store = Store::new(path).unwrap();
    let digest = batch_digest();
    store.write(digest.to_vec(), vec![42]).await;

    Synchronizer::spawn_with_primary(
        name,
        id,
        committee,
        store,
        50,
        1_000_000,
        3,
        rx_message,
        tx_primary,
    );

    tx_message
        .send(PrimaryWorkerMessage::Synchronize(
            vec![digest.clone()],
            target,
        ))
        .await
        .unwrap();

    let raw = tokio::time::timeout(Duration::from_secs(2), rx_primary.recv())
        .await
        .unwrap()
        .unwrap();
    match bincode::deserialize::<WorkerPrimaryMessage>(&raw).unwrap() {
        WorkerPrimaryMessage::OthersBatch(d, worker_id) => {
            assert_eq!(d, digest);
            assert_eq!(worker_id, id);
        }
        other => panic!("Expected OthersBatch re-notification, got {:?}", other),
    }
}

#[tokio::test]
async fn forwards_retry_to_new_target_while_pending() {
    let (tx_message, rx_message) = channel(4);

    let mut keys = keys();
    let (name, _) = keys.pop().unwrap();
    let (first_target, _) = keys.pop().unwrap();
    let (second_target, _) = keys.pop().unwrap();
    let id = 0;
    let committee = committee_with_base_port(9_200);

    let path = ".db_test_sync_forward_retry";
    let _ = fs::remove_dir_all(path);
    let store = Store::new(path).unwrap();

    Synchronizer::spawn(
        name,
        id,
        committee.clone(),
        store,
        50,
        1_000_000,
        3,
        rx_message,
    );

    let missing = vec![batch_digest()];
    let expected = Bytes::from(
        bincode::serialize(&WorkerMessage::BatchRequest(missing.clone(), name)).unwrap(),
    );
    let first_addr = committee
        .worker(&first_target, &id)
        .unwrap()
        .worker_to_worker;
    let second_addr = committee
        .worker(&second_target, &id)
        .unwrap()
        .worker_to_worker;
    let first_handle = listener(first_addr, Some(expected.clone()));
    let second_handle = listener(second_addr, Some(expected));

    tx_message
        .send(PrimaryWorkerMessage::Synchronize(
            missing.clone(),
            first_target,
        ))
        .await
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), first_handle)
        .await
        .unwrap()
        .is_ok());

    // Primary's HeaderWaiter retries the same pending digest via a different target.
    tx_message
        .send(PrimaryWorkerMessage::Synchronize(missing, second_target))
        .await
        .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), second_handle)
        .await
        .unwrap()
        .is_ok());
}
