// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use crate::common::{committee, keys};
use tokio::sync::mpsc::channel;

#[tokio::test]
async fn propose_empty() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (_tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        /* header_size */ 1_000,
        /* max_header_delay */ 20,
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // Ensure the proposer makes a correct empty header.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert!(header.payload.is_empty());
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn propose_payload() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);

    let (_tx_parents, rx_parents) = channel(1);
    let (tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    // Spawn the proposer.
    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        /* header_size */ 32,
        /* max_header_delay */ 1_000_000, // Ensure it is not triggered.
        /* rx_core */ rx_parents,
        /* rx_workers */ rx_our_digests,
        /* tx_core */ tx_headers,
    );

    // Send enough digests for the header payload.
    let digest = Digest(name.0);
    let worker_id = 0;
    tx_our_digests
        .send((digest.clone(), worker_id))
        .await
        .unwrap();

    // Ensure the proposer makes a correct header from the provided payload.
    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 1);
    assert_eq!(header.payload.get(&digest), Some(&worker_id));
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn propose_grbc_edges() {
    let (name, secret) = keys().pop().unwrap();
    let signature_service = SignatureService::new(secret);
    let (tx_parents, rx_parents) = channel(1);
    let (_tx_our_digests, rx_our_digests) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);

    Proposer::spawn(
        name,
        &committee(),
        signature_service,
        1_000,
        20,
        rx_parents,
        rx_our_digests,
        tx_headers,
    );

    // Consume the genesis-based round-1 proposal.
    rx_headers.recv().await.unwrap();
    let parent = Digest([1; 32]);
    let weak = Digest([2; 32]);
    let virtual_edge = Digest([3; 32]);
    tx_parents
        .send((
            vec![parent.clone()],
            vec![weak.clone()],
            vec![virtual_edge.clone()],
            1,
        ))
        .await
        .unwrap();

    let header = rx_headers.recv().await.unwrap();
    assert_eq!(header.round, 2);
    assert!(header.parents.contains(&parent));
    assert!(header.weak_edges.contains(&weak));
    assert!(header.virtual_edges.contains(&virtual_edge));
    assert!(header.verify(&committee()).is_ok());
}

#[tokio::test]
async fn proposal_carries_seventy_eight_batch_references_as_header_metadata() {
    let (name, secret) = keys().pop().unwrap();
    let (_tx_parents, rx_parents) = channel(1);
    let (tx_batches, rx_batches) = channel(78);
    let (tx_headers, mut rx_headers) = channel(1);
    Proposer::spawn(
        name,
        &committee(),
        SignatureService::new(secret),
        78 * 32,
        1_000_000,
        rx_parents,
        rx_batches,
        tx_headers,
    );
    for n in 0..78u8 {
        tx_batches.send((Digest([n; 32]), 0)).await.unwrap();
    }
    let header = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(header.payload.len(), 78);
    header.verify(&committee()).unwrap();
    let wire = bincode::serialize(&crate::primary::PrimaryMessage::Header(header.clone())).unwrap();
    assert_eq!(&wire[4..], &bincode::serialize(&header).unwrap()[..]);
    assert!(wire.len() < 4096);
}

#[tokio::test]
async fn round_two_proposes_immediately_when_parents_and_batch_are_ready() {
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = channel(4);
    let (tx_batches, rx_batches) = channel(4);
    let (tx_headers, mut rx_headers) = channel(4);

    Proposer::spawn(
        name,
        &committee(),
        SignatureService::new(secret),
        /* header_size */ 1_000,
        /* max_header_delay */ 60_000,
        rx_parents,
        rx_batches,
        tx_headers,
    );

    // Move directly to round 2 by delivering round-1 parents before round 1 seals,
    // plus one single 32-byte digest (< header_size) and huge max_header_delay.
    let parent = Digest([11; 32]);
    let batch = Digest([22; 32]);
    tx_parents
        .send((vec![parent.clone()], Vec::new(), Vec::new(), 1))
        .await
        .unwrap();
    tx_batches.send((batch.clone(), 0)).await.unwrap();

    let header = tokio::time::timeout(Duration::from_millis(500), rx_headers.recv())
        .await
        .expect("Proposer should not idle behind max_header_delay once parents and batch are ready")
        .unwrap();
    assert_eq!(header.round, 2);
    assert!(header.parents.contains(&parent));
    assert_eq!(header.payload.get(&batch), Some(&0));
}

#[tokio::test]
async fn leader_aware_wait_holds_for_observed_leader_and_releases_on_arrival() {
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = channel(4);
    let (tx_batches, rx_batches) = channel(4);
    let (tx_headers, mut rx_headers) = channel(4);
    let leader_wait = LeaderWaitHint::default();

    Proposer::spawn_with_leader_wait(
        name,
        &committee(),
        SignatureService::new(secret),
        /* header_size */ 1_000,
        /* max_header_delay */ 60_000,
        rx_parents,
        rx_batches,
        tx_headers,
        leader_wait.clone(),
    );

    // Core signals that round-1 leader was observed alive but is not yet in parents.
    let p1 = Digest([31; 32]);
    let leader_parent = Digest([32; 32]);
    let batch = Digest([33; 32]);
    leader_wait.update(1, true);
    tx_parents
        .send((vec![p1.clone()], Vec::new(), Vec::new(), 1))
        .await
        .unwrap();
    tx_batches.send((batch.clone(), 0)).await.unwrap();

    // Must briefly wait rather than immediately proposing without the leader.
    assert!(
        tokio::time::timeout(Duration::from_millis(20), rx_headers.recv())
            .await
            .is_err(),
        "Proposer should hold briefly while observed leader is still joining parents"
    );

    // Once the leader joins parents and Core clears the wait hint, propose immediately.
    leader_wait.update(1, false);
    tx_parents
        .send((
            vec![p1.clone(), leader_parent.clone()],
            Vec::new(),
            Vec::new(),
            1,
        ))
        .await
        .unwrap();

    let header = tokio::time::timeout(Duration::from_millis(500), rx_headers.recv())
        .await
        .expect("Proposer did not release immediately when leader entered parents")
        .unwrap();
    assert_eq!(header.round, 2);
    assert!(header.parents.contains(&p1));
    assert!(header.parents.contains(&leader_parent));
    assert_eq!(header.payload.get(&batch), Some(&0));
}

#[tokio::test]
async fn proposer_caps_single_header_payload_and_carries_overflow_to_next_round() {
    let (name, secret) = keys().pop().unwrap();
    let (tx_parents, rx_parents) = channel(8);
    let (tx_batches, rx_batches) = channel(8);
    let (tx_headers, mut rx_headers) = channel(8);

    // header_size = 64 => max 2 batch digests (32 B each) per header.
    Proposer::spawn(
        name,
        &committee(),
        SignatureService::new(secret),
        /* header_size */ 64,
        /* max_header_delay */ 60_000,
        rx_parents,
        rx_batches,
        tx_headers,
    );

    // Queue 5 batches before proposing round 1.
    for i in 1u8..=5 {
        tx_batches.send((Digest([i; 32]), 0)).await.unwrap();
    }

    let h1 = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h1.round, 1);
    assert_eq!(h1.payload.len(), 2);

    // Supply round-1 parents; remaining batches should flow cleanly into rounds 2 and 3.
    tx_parents
        .send((vec![Digest([10; 32])], Vec::new(), Vec::new(), 1))
        .await
        .unwrap();
    let h2 = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h2.round, 2);
    assert_eq!(h2.payload.len(), 2);

    tx_parents
        .send((vec![Digest([11; 32])], Vec::new(), Vec::new(), 2))
        .await
        .unwrap();
    let h3 = tokio::time::timeout(Duration::from_secs(2), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(h3.round, 3);
    assert_eq!(h3.payload.len(), 1);
}
