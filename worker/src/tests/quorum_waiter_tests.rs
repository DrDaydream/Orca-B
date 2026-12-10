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
async fn fast_batch_bypasses_slow_in_flight_batch() {
    use tokio::sync::oneshot;
    use tokio::time::{timeout, Duration};

    let (tx_message, rx_message) = channel(4);
    let (tx_batch, mut rx_batch) = channel(4);
    let (myself, _) = keys().pop().unwrap();
    let committee = committee_with_base_port(7_100);
    let peers: Vec<_> = committee
        .others_workers(&myself, /* id */ &0)
        .into_iter()
        .map(|(name, _)| name)
        .collect();

    QuorumWaiter::spawn(committee, /* stake */ 1, rx_message, tx_batch);

    // First batch stalls waiting on peer ACKs.
    let mut slow_senders = Vec::new();
    let mut slow_handlers = Vec::new();
    for peer in &peers {
        let (tx, rx) = oneshot::channel();
        slow_senders.push(tx);
        slow_handlers.push((*peer, rx));
    }
    let slow_batch = Bytes::from(vec![1u8; 16]);
    tx_message
        .send(QuorumWaiterMessage {
            batch: slow_batch.clone(),
            handlers: slow_handlers,
        })
        .await
        .unwrap();

    // Second batch gets immediate ACKs and must not block behind the first batch.
    let mut fast_handlers = Vec::new();
    for peer in &peers {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(Bytes::from("Ack"));
        fast_handlers.push((*peer, rx));
    }
    let fast_batch = Bytes::from(vec![2u8; 16]);
    tx_message
        .send(QuorumWaiterMessage {
            batch: fast_batch.clone(),
            handlers: fast_handlers,
        })
        .await
        .unwrap();

    let first_out = timeout(Duration::from_secs(5), rx_batch.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_out, fast_batch);

    // Resolving quorum ACKs for the first batch delivers it next.
    for tx in slow_senders {
        let _ = tx.send(Bytes::from("Ack"));
    }
    let second_out = timeout(Duration::from_secs(5), rx_batch.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second_out, slow_batch);
}
