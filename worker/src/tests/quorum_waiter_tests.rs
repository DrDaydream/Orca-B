// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{batch, committee_with_base_port, keys, listener};
use crate::worker::WorkerMessage;
use bytes::Bytes;
use futures::future::try_join_all;
use network::ReliableSender;
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn wait_for_quorum() {
    let (tx_message, rx_message) = channel(1);
    let (tx_batch, mut rx_batch) = channel(1);
    let (myself, _) = keys().pop().unwrap();
    let committee = committee_with_base_port(7_000);

    // Spawn a `QuorumWaiter` instance.
    QuorumWaiter::spawn(committee.clone(), /* stake */ 1, rx_message, tx_batch);

    // Make a batch.
    let message = WorkerMessage::Batch(batch());
    let serialized = bincode::serialize(&message).unwrap();
    let expected = Bytes::from(serialized.clone());

    // Spawn enough listeners to acknowledge our batches.
    let mut names = Vec::new();
    let mut addresses = Vec::new();
    let mut listener_handles = Vec::new();
    for (name, address) in committee.others_workers(&myself, /* id */ &0) {
        let address = address.worker_to_worker;
        let handle = listener(address, Some(expected.clone()));
        names.push(name);
        addresses.push(address);
        listener_handles.push(handle);
    }

    // Broadcast the batch through the network.
    let bytes = Bytes::from(serialized.clone());
    let handlers = ReliableSender::new().broadcast(addresses, bytes).await;

    // Forward the batch along with the handlers to the `QuorumWaiter`.
    let message = QuorumWaiterMessage {
        batch: Bytes::from(serialized.clone()),
        handlers: names.into_iter().zip(handlers.into_iter()).collect(),
    };
    tx_message.send(message).await.unwrap();

    // Wait for the `QuorumWaiter` to gather enough acknowledgements and output the batch.
    let output = rx_batch.recv().await.unwrap();
    assert_eq!(output.as_ref(), serialized.as_slice());

    // Ensure the other listeners correctly received the batch.
    assert!(try_join_all(listener_handles).await.is_ok());
}

#[tokio::test]
async fn pipelined_quorum_waiter_does_not_head_of_line_block() {
    use tokio::sync::oneshot;
    use tokio::time::{timeout, Duration};

    let (tx_message, rx_message) = channel(4);
    let (tx_batch, mut rx_batch) = channel(4);
    let keys = keys();
    let committee = committee_with_base_port(7_100);
    QuorumWaiter::spawn(committee, /* stake */ 1, rx_message, tx_batch);

    // Batch 1 has pending handlers that never ACK yet (simulating a stalled broadcast).
    let (tx1_a, rx1_a) = oneshot::channel();
    let (tx1_b, rx1_b) = oneshot::channel();
    let batch1 = Bytes::from_static(b"slow-batch-1");
    tx_message
        .send(QuorumWaiterMessage {
            batch: batch1.clone(),
            handlers: vec![(keys[1].0, rx1_a), (keys[2].0, rx1_b)],
        })
        .await
        .unwrap();

    // Batch 2 arrives after Batch 1 but receives 2f ACKs immediately; it must not be blocked by Batch 1.
    let (tx2_a, rx2_a) = oneshot::channel();
    let (tx2_b, rx2_b) = oneshot::channel();
    let batch2 = Bytes::from_static(b"fast-batch-2");
    tx_message
        .send(QuorumWaiterMessage {
            batch: batch2.clone(),
            handlers: vec![(keys[1].0, rx2_a), (keys[2].0, rx2_b)],
        })
        .await
        .unwrap();
    tx2_a.send(Bytes::from_static(b"Ack")).unwrap();
    tx2_b.send(Bytes::from_static(b"Ack")).unwrap();

    let delivered = timeout(Duration::from_secs(1), rx_batch.recv())
        .await
        .expect("Batch 2 was head-of-line blocked by Batch 1")
        .unwrap();
    assert_eq!(delivered, batch2);

    // Now ACK Batch 1 and verify it also completes cleanly.
    tx1_a.send(Bytes::from_static(b"Ack")).unwrap();
    tx1_b.send(Bytes::from_static(b"Ack")).unwrap();
    let delivered1 = timeout(Duration::from_secs(1), rx_batch.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivered1, batch1);
}
