use super::*;
use crate::proposal_processor::CoreHeaderSender;
use crate::common::{committee, keys, proposal};
use crate::error::DagError;
use crate::messages::{batch_digest, local_votes_key, worker_batch_key, GrbcPhase, Proposal};
use crate::primary::PrimaryMessage;
use crate::synchronizer::Synchronizer;
use bytes::Bytes;
use crypto::{Hash as _, Signature};
use futures::{SinkExt, StreamExt};
use std::collections::BTreeMap;
use store::StoreCommand;
use tokio::net::TcpListener;
use tokio::sync::mpsc::channel;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

fn store(label: &str) -> Store {
    Store::new(&format!(
        ".db_test_proposal_storage_{}_{}",
        label,
        std::process::id()
    ))
    .unwrap()
}

fn with_payload() -> Proposal {
    let mut p = proposal();
    for bytes in [vec![7; 1024 * 1024], vec![9; 128 * 1024]] {
        let digest = batch_digest(&bytes);
        p.header.payload.insert(digest.clone(), 0);
    }
    p.header.id = p.header.digest();
    p.header.signature = Signature::new(&p.header.id, &keys().pop().unwrap().1);
    p.verify(&committee()).unwrap();
    p
}

fn assert_header_write(command: StoreCommand, header: &Header) {
    match command {
        StoreCommand::Write(key, bytes) => {
            assert_eq!(key, proposal_header_key(&header.block_digest()));
            assert_eq!(bytes, bincode::serialize(header).unwrap());
        }
        _ => panic!("Expected a single signed header write"),
    }
}

#[tokio::test]
async fn local_proposal_broadcasts_with_a_full_store_queue_and_reaches_core_after_enqueue() {
    use crate::proposal_processor::{spawn_proposal_processors, ProposalTracker};
    use std::sync::{atomic::AtomicU64, Arc};
    use tokio::time::{timeout, Duration};

    let p = with_payload();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut c = committee();
    for authority in c.authorities.values_mut() {
        authority.primary.primary_to_primary = listener.local_addr().unwrap();
    }
    let (tx_store, mut rx_store) = channel(1);
    tx_store
        .try_send(StoreCommand::Write(Vec::new(), Vec::new()))
        .unwrap_or_else(|_| panic!("Fixture must fill the store queue"));
    let (tx_local, rx_local) = channel(1);
    let (_tx_remote, rx_remote) = channel(1);
    let (tx_stored, mut rx_stored) = channel(1);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    let tracker = ProposalTracker::default();
    let storage = Store::from_channel(tx_store);
    spawn_proposal_processors(
        p.header.author,
        c,
        storage.clone(),
        Arc::new(AtomicU64::new(0)),
        50,
        rx_remote,
        Synchronizer::new(keys()[0].0, storage.clone(), channel(1).0),
        rx_local,
        tx_stored,
        tracker.clone(),
    );
    tx_local.send(p.header.clone()).await.unwrap();

    let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("Proposal broadcast must progress while the store queue is full")
        .unwrap();
    let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
    let wire = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        wire.as_ref(),
        bincode::serialize(&PrimaryMessage::Header(p.header.clone())).unwrap()
    );
    stream.send(Bytes::from_static(b"Ack")).await.unwrap();
    assert!(
        rx_stored.try_recv().is_err(),
        "Core must wait until the header write can enter the store queue"
    );
    assert!(tracker.contains(&p.block().digest()));
    assert!(matches!(
        rx_store.try_recv(),
        Ok(StoreCommand::Write(key, value)) if key.is_empty() && value.is_empty()
    ));
    let stored = timeout(Duration::from_secs(2), rx_stored.recv())
        .await
        .unwrap()
        .unwrap();
    // The store actor has not consumed the header command when Core receives it.
    assert_header_write(rx_store.try_recv().unwrap(), &p.header);
    assert!(tracker.contains(&p.block().digest()));
    assert_eq!(stored.into_header(), p.header);
    assert!(!tracker.contains(&p.block().digest()));
}

#[tokio::test]
async fn runtime_review_two_local_rounds_progress_while_peer_enqueue_is_saturated() {
    use crate::proposal_processor::{prepare_local_proposal, ProposalTracker};
    use network::{DelayBudget, Delivery, DeliveryPolicy, ReliableSender};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    struct CountProposalDecisions {
        wire: Bytes,
        calls: AtomicUsize,
    }
    impl DeliveryPolicy for CountProposalDecisions {
        fn delivery(&self, _: std::net::SocketAddr, data: &Bytes) -> Delivery {
            if data == &self.wire {
                self.calls.fetch_add(1, Ordering::Relaxed);
                Delivery::Delay(Duration::from_secs(1), String::new())
            } else {
                Delivery::Send
            }
        }
    }
    use tokio::time::{timeout, Duration};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let p = with_payload();
    let mut replay_store = store("released_proposal_retry");
    store_verified_proposal(&mut replay_store, p.header.clone())
        .await
        .unwrap();
    let policy = Arc::new(CountProposalDecisions {
        wire: Bytes::from(bincode::serialize(&PrimaryMessage::Header(p.header.clone())).unwrap()),
        calls: AtomicUsize::new(0),
    });
    // No delay budget remains, so the policy releases the initial attempt.
    let sender = || ReliableSender::with_schedule(policy.clone(), DelayBudget::new(0, 0));
    let mut network = sender();
    // All queued messages share this allocation. A connected peer which does
    // not read blocks the transport write and then its bounded enqueue channel.
    let filler = Bytes::from(vec![0; 8 * 1024 * 1024]);
    let mut queued = vec![network.send(address, filler.clone()).await];
    let (socket, _) = timeout(Duration::from_secs(5), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let peer = Framed::new(socket, LengthDelimitedCodec::new());
    let mut saturated = false;
    for _ in 0..1100 {
        match timeout(
            Duration::from_millis(50),
            network.send(address, filler.clone()),
        )
        .await
        {
            Ok(handler) => queued.push(handler),
            Err(_) => {
                saturated = true;
                break;
            }
        }
    }
    assert!(
        saturated,
        "Fixture must saturate the real peer enqueue channel"
    );

    let round = p.header.round;
    let digest = p.block().digest();
    let tracker = ProposalTracker::default();
    let guard = tracker.track(&p.header);
    let (tx_store, mut rx_store) = channel(1);
    let mut storage = Store::from_channel(tx_store);
    let (tx_stored, mut rx_stored) = channel(1);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    let mut next = p.clone();
    next.header.round += 1;
    next.header.coin_share = (next.header.round >= 2).then(|| {
        crate::messages::CoinShare::new(
            crate::messages::ORCA_COIN_DOMAIN,
            next.header.round - 1,
            &next.header.author,
        )
    });
    next.header.id = next.header.digest();
    next.header.signature = Signature::new(&next.header.id, &keys().pop().unwrap().1);
    let first_header = p.header.clone();
    let second_header = next.header.clone();
    let next_guard = tracker.track(&next.header);
    let prepare = async {
        for (proposal, guard) in [(p, guard), (next, next_guard)] {
            let (accepted, deferred) = prepare_local_proposal(
                proposal.header,
                committee(),
                &mut storage,
                (&mut network, vec![address]),
                guard,
                &tx_stored,
            )
            .await
            .unwrap();
            assert!(accepted.is_empty());
            assert_eq!(deferred, vec![address]);
        }
    };
    let observe = async {
        for header in [first_header, second_header] {
            let delivered = rx_stored.recv().await.unwrap();
            assert_header_write(rx_store.try_recv().unwrap(), &header);
            assert_eq!(delivered.into_header(), header);
        }
    };
    timeout(Duration::from_secs(3), async {
        tokio::join!(prepare, observe)
    })
    .await
    .expect("Both local rounds must progress before the peer queue drains");
    assert!(!tracker.contains(&digest));
    assert_eq!(policy.calls.load(Ordering::Relaxed), 1);
    let retry = crate::proposal_processor::spawn_proposal_retry(
        sender(),
        address,
        replay_store,
        Arc::new(std::sync::atomic::AtomicU64::new(0)),
        50,
    );
    retry.send((round, digest)).await.unwrap();
    let received = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut frames = Framed::new(socket, LengthDelimitedCodec::new());
        assert_eq!(frames.next().await.unwrap().unwrap().freeze(), policy.wire);
        frames.send(Bytes::from_static(b"Ack")).await.unwrap();
    };
    timeout(Duration::from_secs(3), received).await.unwrap();
    assert_eq!(
        policy.calls.load(Ordering::Relaxed),
        1,
        "transport retry repeated the released scheduling decision"
    );
    drop(peer);
    drop(queued);
}

#[tokio::test]
async fn local_proposal_rejects_invalid_signature_before_storage_or_publication() {
    use crate::proposal_processor::{prepare_local_proposal, ProposalTracker};
    use network::ReliableSender;

    let mut p = with_payload();
    p.header.signature = Signature::default();
    let digest = p.block().digest();
    let tracker = ProposalTracker::default();
    let guard = tracker.track(&p.header);
    let (tx_store, mut rx_store) = channel(1);
    let mut storage = Store::from_channel(tx_store);
    let (tx_stored, mut rx_stored) = channel(1);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    let mut network = ReliableSender::new();
    assert!(prepare_local_proposal(
        p.header,
        committee(),
        &mut storage,
        (&mut network, Vec::new()),
        guard,
        &tx_stored
    )
    .await
    .is_err());
    assert!(rx_store.try_recv().is_err());
    assert!(rx_stored.try_recv().is_err());
    assert!(!tracker.contains(&digest));
}

#[tokio::test]
async fn local_proposal_closed_store_queue_prevents_delivery_and_releases_guard() {
    use crate::proposal_processor::{prepare_local_proposal, ProposalTracker};
    use futures::FutureExt;
    use network::ReliableSender;
    use std::panic::AssertUnwindSafe;

    let p = with_payload();
    let digest = p.block().digest();
    let tracker = ProposalTracker::default();
    let guard = tracker.track(&p.header);
    let (tx_store, rx_store) = channel(1);
    drop(rx_store);
    let mut storage = Store::from_channel(tx_store);
    let (tx_stored, mut rx_stored) = channel(1);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    let mut network = ReliableSender::new();
    let prepare = prepare_local_proposal(
        p.header,
        committee(),
        &mut storage,
        (&mut network, Vec::new()),
        guard,
        &tx_stored,
    );
    assert!(AssertUnwindSafe(prepare).catch_unwind().await.is_err());
    assert!(rx_stored.try_recv().is_err());
    assert!(!tracker.contains(&digest));
}

#[tokio::test]
async fn remote_proposal_receipt_read_error_prevents_header_write_and_releases_guard() {
    use crate::proposal_processor::{prepare_proposal, ProposalTracker};

    let p = with_payload();
    let digest = p.block().digest();
    let tracker = ProposalTracker::default();
    let guard = tracker.track(&p.header);
    let (tx_store, mut rx_store) = channel(1);
    let mut store = Store::from_channel(tx_store);
    let (first_digest, &worker) = p.header.payload.iter().next().unwrap();
    let receipt = worker_batch_key(first_digest, worker);
    let prepare = prepare_proposal(p, committee(), &mut store, Some(guard));
    let fail_read = async {
        match rx_store.recv().await.unwrap() {
            StoreCommand::Read(key, callback) => {
                assert_eq!(key, receipt);
                let error = Store::new("\0").err().unwrap();
                callback.send(Err(error)).unwrap();
            }
            _ => panic!("Expected a worker receipt lookup"),
        }
    };
    let (result, ()) = tokio::join!(prepare, fail_read);
    assert!(matches!(result, Err(DagError::StoreError(_))));
    assert!(rx_store.try_recv().is_err());
    assert!(!tracker.contains(&digest));
}

#[test]
fn digest_proposal_wire_matches_header_and_rejects_legacy_inline_or_truncated_frames() {
    let p = with_payload();
    let message = bincode::serialize(&PrimaryMessage::Header(p.header.clone())).unwrap();
    assert_eq!(&message[4..], &bincode::serialize(&p.header).unwrap()[..]);
    assert!(crate::primary::decode_frame::<PrimaryMessage>(&message).is_ok());
    assert!(crate::primary::decode_frame::<PrimaryMessage>(&message[..message.len() - 1]).is_err());
    let mut legacy = message;
    legacy.extend_from_slice(&bincode::serialize(&BTreeMap::<Digest, Vec<u8>>::new()).unwrap());
    assert!(crate::primary::decode_frame::<PrimaryMessage>(&legacy).is_err());
}

#[tokio::test]
async fn old_signed_metadata_can_serve_repair_but_is_not_worker_availability() {
    let mut storage = store("legacy_metadata");
    let p = with_payload();
    let digest = p.block().digest();
    let key = [b"orca-proposal-header-v3/".as_ref(), digest.as_ref()].concat();
    storage
        .write(key, bincode::serialize(&p.header).unwrap())
        .await;
    assert_eq!(
        load_proposal(&mut storage, &digest).await.unwrap().unwrap(),
        p.header
    );
    assert!(storage
        .read(proposal_header_key(&digest))
        .await
        .unwrap()
        .is_none());
    let (tx, mut pending) = channel(1);
    let mut sync = Synchronizer::new(keys()[0].0, storage, tx);
    assert!(sync.missing_payload(&p.header).await.unwrap());
    assert!(
        matches!(pending.recv().await.unwrap(), crate::header_waiter::WaiterMessage::SyncBatches(missing, ..)
        if missing == p.header.payload.into_iter().collect())
    );
}

#[tokio::test]
async fn helper_recovers_complete_proposal_before_local_ready() {
    let mut store = store("helper");
    let p = with_payload();
    let digest = p.block().digest();
    store_verified_proposal(&mut store, p.header.clone())
        .await
        .unwrap();
    let vote = crate::common::votes(&p.header, GrbcPhase::Echo).remove(0);
    store
        .write(
            local_votes_key(&digest),
            bincode::serialize(&vec![vote.clone()]).unwrap(),
        )
        .await;
    let mut c = committee();
    let requestor = keys()[1].0;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    c.authorities
        .get_mut(&requestor)
        .unwrap()
        .primary
        .primary_to_primary = listener.local_addr().unwrap();
    let receiver = tokio::spawn(async move {
        let mut frames = Vec::new();
        let mut streams = Vec::new();
        // Both responses must arrive on separate connections, in either order.
        for _ in 0..2 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
            frames.push(stream.next().await.unwrap().unwrap());
            stream.send(Bytes::from_static(b"Ack")).await.unwrap();
            // Keep it alive: ReliableSender otherwise reconnects immediately,
            // and that idle reconnect could be mistaken for the data connection.
            streams.push(stream);
        }
        frames
    });
    let (tx, rx) = channel(10);
    let (tx_votes, rx_votes) = channel(10);
    crate::vote_sender::spawn_vote_sender(
        keys()[0].0,
        c.clone(),
        std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
        50,
        rx_votes,
    );
    crate::helper::Helper::spawn(c, store, rx, tx_votes);
    tx.send(crate::helper::RepairRequest::Proposals(
        vec![digest],
        requestor,
    ))
    .await
    .unwrap();
    let frames = tokio::time::timeout(std::time::Duration::from_secs(5), receiver)
        .await
        .unwrap()
        .unwrap();
    let (mut saw_proposal, mut saw_vote) = (false, false);
    for bytes in frames {
        match bincode::deserialize::<PrimaryMessage>(&bytes).unwrap() {
            PrimaryMessage::Header(rebuilt) => {
                rebuilt.verify(&committee()).unwrap();
                assert_eq!(rebuilt, p.header);
                saw_proposal = true;
            }
            PrimaryMessage::GrbcVoteBatch(batch) => {
                let recovered = batch.into_votes();
                assert_eq!(recovered.len(), 1);
                let c = committee();
                let verifier = crypto::SignatureVerifier::new(c.authorities.keys().copied());
                recovered[0].verify(&c, &verifier).unwrap();
                assert_eq!(
                    bincode::serialize(&recovered[0]).unwrap(),
                    bincode::serialize(&vote).unwrap()
                );
                saw_vote = true;
            }
            _ => panic!("Unexpected recovery reply"),
        }
    }
    assert!(saw_proposal && saw_vote);
}

#[tokio::test]
async fn proposal_processor_rejects_a_changed_signature_even_for_a_known_header() {
    let mut store = store("processor_revalidation");
    let p = with_payload();
    let digest = p.block().digest();
    for (digest, &worker) in &p.header.payload {
        store
            .write(worker_batch_key(digest, worker), Vec::new())
            .await;
    }
    let prepare = crate::proposal_processor::prepare_proposal;
    let stored = prepare(p.clone(), committee(), &mut store, None)
        .await
        .unwrap();
    assert_eq!(stored.into_header(), p.header);
    let mut forged = p.clone();
    forged.header.signature = Signature::default();
    assert!(prepare(forged, committee(), &mut store, None)
        .await
        .is_err());
    let restored = load_proposal(&mut store, &digest).await.unwrap().unwrap();
    assert_eq!(restored, p.header);
    restored.verify(&committee()).unwrap();
}

#[tokio::test]
async fn remote_processor_delivers_known_proposals_once_and_rejects_invalid_first_copy() {
    use crate::proposal_processor::{spawn_proposal_processors, ProposalTracker};
    use std::sync::{atomic::AtomicU64, Arc};
    use tokio::time::{timeout, Duration};

    let mut storage = store("remote_duplicates");
    let tracker = ProposalTracker::default();
    let (tx_remote, rx_remote) = channel(10);
    let (tx_local, rx_local) = channel(1);
    let (tx_stored, mut rx_stored) = channel(10);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    spawn_proposal_processors(
        keys()[0].0,
        committee(),
        storage.clone(),
        Arc::new(AtomicU64::new(0)),
        50,
        rx_remote,
        Synchronizer::new(keys()[0].0, storage.clone(), channel(1).0),
        rx_local,
        tx_stored,
        tracker.clone(),
    );
    drop(tx_local);
    let p = with_payload();
    let mut invalid = p.clone();
    for (digest, &worker) in &p.header.payload {
        storage
            .write(worker_batch_key(digest, worker), Vec::new())
            .await;
    }
    invalid.header.signature = Signature::default();
    let mut next = p.clone();
    next.header.round += 1;
    next.header.coin_share = (next.header.round >= 2).then(|| {
        crate::messages::CoinShare::new(
            crate::messages::ORCA_COIN_DOMAIN,
            next.header.round - 1,
            &next.header.author,
        )
    });
    next.header.id = next.header.digest();
    next.header.signature = Signature::new(&next.header.id, &keys().pop().unwrap().1);
    for proposal in [invalid.clone(), p.clone(), p.clone(), invalid, next.clone()] {
        let guard = tracker.track(&proposal.header);
        tx_remote.send((proposal.header, guard)).await.unwrap();
    }
    drop(tx_remote);
    let mut delivered = Vec::new();
    while let Some(stored) = timeout(Duration::from_secs(5), rx_stored.recv())
        .await
        .unwrap()
    {
        delivered.push(stored.into_header().id);
    }
    delivered.sort();
    let mut expected = vec![p.header.id.clone(), next.header.id.clone()];
    expected.sort();
    assert_eq!(delivered, expected);
    for expected in [p, next] {
        let digest = expected.block().digest();
        assert!(!tracker.contains(&digest));
        let recovered = load_proposal(&mut storage, &digest).await.unwrap().unwrap();
        assert_eq!(recovered, expected.header);
    }
}

#[tokio::test]
async fn independent_remote_headers_pass_a_blocked_receipt_in_same_and_later_rounds() {
    use crate::proposal_processor::{spawn_proposal_processors, ProposalTracker};
    use std::sync::{atomic::AtomicU64, Arc};
    use tokio::time::{timeout, Duration};

    let keys = keys();
    let make = |author: usize, round, tag| {
        let mut h = crate::common::header();
        h.author = keys[author].0;
        h.round = round;
        h.coin_share = (round >= 2).then(|| {
            crate::messages::CoinShare::new(
                crate::messages::ORCA_COIN_DOMAIN,
                round - 1,
                &h.author,
            )
        });
        h.payload.insert(batch_digest(&[tag]), 0);
        h.id = h.digest();
        h.signature = Signature::new(&h.id, &keys[author].1);
        h
    };
    let blocked = make(1, 1, 1);
    let independent = [make(2, 1, 2), make(3, 1, 3), make(1, 2, 4)];
    assert_eq!(1 + independent.len(), committee().size());
    let (db_tx, mut db_rx) = channel(16);
    let db = Store::from_channel(db_tx);
    let (input, remote) = channel(8);
    let (local, local_rx) = channel(1);
    let (out, mut core) = channel(8);
    let out = CoreHeaderSender::new(out, None);
    let tracker = ProposalTracker::default();
    spawn_proposal_processors(
        keys[0].0,
        committee(),
        db.clone(),
        Arc::new(AtomicU64::new(0)),
        50,
        remote,
        Synchronizer::new(keys[0].0, db, channel(1).0),
        local_rx,
        out,
        tracker.clone(),
    );
    drop(local);
    input
        .send((blocked.clone(), tracker.track(&blocked)))
        .await
        .unwrap();
    let wait = Duration::from_secs(5);
    let receipt = match timeout(wait, db_rx.recv()).await.unwrap().unwrap() {
        StoreCommand::Read(key, reply) => {
            assert_eq!(
                key,
                worker_batch_key(blocked.payload.keys().next().unwrap(), 0)
            );
            reply
        }
        _ => panic!("Expected the first header's worker receipt read"),
    };
    // Enqueue enough copies of the blocked header to fill a per-copy worker pool.
    // All independent receipt reads must reach storage before any reply is released.
    for _ in 0..committee().size() {
        input
            .send((blocked.clone(), tracker.track(&blocked)))
            .await
            .unwrap();
    }
    for h in &independent {
        input.send((h.clone(), tracker.track(h))).await.unwrap();
    }
    let mut reads = BTreeMap::new();
    for _ in &independent {
        match timeout(wait, db_rx.recv())
            .await
            .expect("Independent receipt read stalled")
            .unwrap()
        {
            StoreCommand::Read(key, reply) => {
                assert!(independent
                    .iter()
                    .any(|h| key == worker_batch_key(h.payload.keys().next().unwrap(), 0)));
                assert!(reads.insert(key, reply).is_none());
            }
            _ => panic!("Header was stored before its worker receipt arrived"),
        }
    }
    for (_, reply) in reads {
        reply.send(Ok(Some(Vec::new()))).unwrap();
    }
    let mut writes = std::collections::BTreeSet::new();
    while writes.len() < independent.len() {
        match timeout(wait, db_rx.recv())
            .await
            .expect("Independent receipt or write stalled")
            .unwrap()
        {
            StoreCommand::Write(key, bytes) => {
                let h: Header = bincode::deserialize(&bytes).unwrap();
                assert!(independent.contains(&h));
                assert_eq!(key, proposal_header_key(&h.block_digest()));
                assert!(writes.insert(h.id));
            }
            _ => panic!("Unexpected store command"),
        }
    }
    for _ in &independent {
        let h = timeout(wait, core.recv())
            .await
            .unwrap()
            .unwrap()
            .into_header();
        assert!(writes.remove(&h.id));
    }
    assert!(tracker.contains(&blocked.block_digest()));
    receipt.send(Ok(Some(Vec::new()))).unwrap();
    assert_header_write(
        timeout(wait, db_rx.recv()).await.unwrap().unwrap(),
        &blocked,
    );
    assert_eq!(
        timeout(wait, core.recv())
            .await
            .unwrap()
            .unwrap()
            .into_header(),
        blocked
    );
    assert!(!tracker.contains(&blocked.block_digest()));
    drop(input);
    assert!(timeout(wait, core.recv()).await.unwrap().is_none());
}

#[tokio::test]
async fn remote_duplicate_cache_eviction_and_restart_do_not_prevent_recovery() {
    use crate::proposal_processor::{spawn_proposal_processors, ProposalTracker};
    use std::sync::{atomic::AtomicU64, Arc};
    use tokio::time::{timeout, Duration};

    let storage = store("remote_cache_eviction");
    let tracker = ProposalTracker::default();
    let p = proposal();
    // One round of cache capacity; more distinct proposals must evict old IDs.
    // Recreating the processors against the same store must redeliver metadata.
    for _ in 0..2 {
        let (tx_remote, rx_remote) = channel(1);
        let (tx_local, rx_local) = channel(1);
        let (tx_stored, mut rx_stored) = channel(1);
        let tx_stored = CoreHeaderSender::new(tx_stored, None);
        spawn_proposal_processors(
            keys()[0].0,
            committee(),
            storage.clone(),
            Arc::new(AtomicU64::new(0)),
            1,
            rx_remote,
            Synchronizer::new(keys()[0].0, storage.clone(), channel(1).0),
            rx_local,
            tx_stored,
            tracker.clone(),
        );
        drop(tx_local);
        let rounds = (1..=committee().size() as u64 + 1).chain(std::iter::once(1));
        for round in rounds {
            let mut expected = p.clone();
            expected.header.round = round;
            expected.header.coin_share = (round >= 2).then(|| {
                crate::messages::CoinShare::new(
                    crate::messages::ORCA_COIN_DOMAIN,
                    round - 1,
                    &expected.header.author,
                )
            });
            expected.header.id = expected.header.digest();
            expected.header.signature =
                Signature::new(&expected.header.id, &keys().pop().unwrap().1);
            let guard = tracker.track(&expected.header);
            tx_remote
                .send((expected.header.clone(), guard))
                .await
                .unwrap();
            let stored = timeout(Duration::from_secs(5), rx_stored.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.into_header(), expected.header);
            assert!(!tracker.contains(&expected.block().digest()));
        }
        drop(tx_remote);
        assert!(timeout(Duration::from_secs(5), rx_stored.recv())
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn stored_header_cache_skips_duplicate_writes() {
    let p = proposal();
    let (tx_store, mut rx_store) = channel(4);
    let mut storage = Store::from_channel(tx_store);
    let cache = StoredHeaderCache::default();

    store_verified_proposal_cached(&mut storage, p.header.clone(), Some(&cache))
        .await
        .unwrap();
    assert_header_write(rx_store.try_recv().unwrap(), &p.header);

    // Second store for the same block_digest hits the in-memory cache and skips RocksDB.
    store_verified_proposal_cached(&mut storage, p.header.clone(), Some(&cache))
        .await
        .unwrap();
    assert!(
        rx_store.try_recv().is_err(),
        "Cached header must not be rewritten to RocksDB"
    );
}
