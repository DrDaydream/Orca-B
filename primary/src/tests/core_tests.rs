use super::*;
use crate::proposal_processor::CoreHeaderSender;
use crate::common::{committee, keys, proposal, votes};
use crate::messages::{proposal_header_key, worker_batch_key, GrbcVoteBatch};
use crypto::Signature;
use std::collections::BTreeMap;
use tokio::sync::mpsc::channel;

struct Harness {
    core: Core,
    events: Receiver<ConsensusMessage>,
    outgoing: Receiver<VoteDispatch>,
    _repairs: Receiver<crate::helper::RepairRequest>,
    _parents: Receiver<ProposerMessage>,
    _headers: Receiver<crate::header_waiter::WaiterMessage>,
    cleanup: tokio::sync::watch::Receiver<Round>,
}

fn round_notifications(h: &mut Harness) -> Vec<(Option<Round>, Round)> {
    std::iter::from_fn(|| h.events.try_recv().ok())
        .filter_map(|event| match event {
            ConsensusMessage::RoundAdvanced(round) => Some((None, round)),
            ConsensusMessage::ProposerJump { from, to } => Some((Some(from), to)),
            _ => None,
        })
        .collect()
}

impl Harness {
    fn new(label: &str, node: usize) -> Self {
        Self::with_committee(label, node, committee())
    }

    fn with_committee(label: &str, node: usize, c: Committee) -> Self {
        let (name, secret) = keys().remove(node);
        let path = format!(".db_test_grbc_{}_{}_{}", label, node, std::process::id());
        let store = Store::new(&path).unwrap();
        let (tx_headers, headers) = channel(100);
        let sync = Synchronizer::new(name, store.clone(), tx_headers);
        sync.edges.seed_genesis(&c);
        let (tx_events, events) = channel(100);
        let (tx_parents, parents) = channel(100);
        let (tx_votes, outgoing) = channel(100);
        let (tx_repairs, repairs) = channel(100);
        let (tx_cleanup, cleanup) = tokio::sync::watch::channel(0);
        Self {
            core: Core {
                name,
                quorum_threshold: c.quorum_threshold(),
                validity_threshold: c.validity_threshold(),
                vote_verifier: SignatureVerifier::new(c.authorities.keys().copied()),
                committee: Arc::new(c),
                store,
                synchronizer: sync,
                signature_service: SignatureService::new(secret),
                consensus_round: Arc::new(AtomicU64::new(0)),
                gc_depth: 50,
                rx_primaries: channel(1).1,
                rx_proposals: channel(1).1,
                in_flight: ProposalTracker::default(),
                rx_verified_votes: None,
                verified_vote_batch: Vec::new().into_iter(),
                vote_prune: None,
                vote_batch: Vec::new().into_iter(),
                tx_votes,
                tx_cert_requests: tx_repairs,
                tx_consensus: ConsensusSender::Ordinary(tx_events),
                tx_proposer: tx_parents,
                rx_consensus: channel(1).1,
                tx_cleanup,
                gc_round: 0,
                last_voted: HashMap::new(),
                votes_aggregators: HashMap::new(),
                proposal_headers: HashMap::new(),
                validated: HashSet::new(),
                echo_parents: EchoParents::default(),
                last_ready: HashMap::new(),
                local_votes: HashMap::new(),
                shared_local_votes: crate::helper::LocalVoteCache::default(),
                committed_markers: HashMap::new(),
                deferred_vote_blocks: 0,
                missing_proposals: HashMap::new(),
                missing_retry_at: HashMap::new(),
                edge_retry_at: HashMap::new(),
                awaiting_payload: HashMap::new(),
                leader_history: HashMap::new(),
                leader_history_order: VecDeque::new(),
                pending_votes: HashMap::new(),
                accepted: BTreeMap::new(),
                finish_jump_parents: BTreeMap::new(),
                refresh_finish_round: false,
                parent_round: 0,
                highest_seen_round: 0,
                last_parent_advance: Instant::now(),
                last_sync_tip_at: None,
                observed_round_authors: HashSet::new(),
                leader_wait: LeaderWaitHint::default(),
                grade_one_certificates: HashMap::new(),
                completed: HashSet::new(),
                pending_headers: HashMap::new(),
                metadata_waiters: HashMap::new(),
                queued_parent_reads: VecDeque::new(),
                scheduled_parent_reads: HashSet::new(),
                parent_reads: JoinSet::new(),
                causal_edges: HashMap::new(),
                network: ReliableSender::new(),
                cancel_handlers: HashMap::new(),
            },
            events,
            outgoing,
            _repairs: repairs,
            _parents: parents,
            _headers: headers,
            cleanup,
        }
    }

    fn outgoing(&mut self) -> Vec<GrbcVote> {
        let mut votes = Vec::new();
        while let Ok(dispatch) = self.outgoing.try_recv() {
            votes.extend(dispatch.votes);
        }
        votes
    }

    async fn supply_metadata(&mut self, header: &Header) {
        header.verify(&self.core.committee).unwrap();
        self.core
            .process_stored_proposal(StoredProposalHeader::Metadata(header.clone()))
            .await
            .unwrap();
    }

    fn grades(&mut self) -> Vec<u8> {
        let mut grades = Vec::new();
        while let Ok(event) = self.events.try_recv() {
            match event {
                ConsensusMessage::GradeOne(c) => {
                    assert!(c.votes.is_empty());
                    grades.push(1);
                }
                ConsensusMessage::GradeTwo(c) => {
                    assert!(c.votes.is_empty());
                    grades.push(2);
                }
                _ => (),
            }
        }
        grades
    }
}

#[tokio::test]
async fn echo_quorum_delivers_ready_but_never_finish() {
    let mut h = Harness::new("thresholds", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.grades().is_empty()); // A local ECHO is not grade 1.
    let echoes = votes(&p.header, GrbcPhase::Echo);
    h.core.process_grbc_vote(echoes[1].clone()).await.unwrap();
    h.core.process_grbc_vote(echoes[1].clone()).await.unwrap();
    assert!(h.grades().is_empty());
    h.core.process_grbc_vote(echoes[2].clone()).await.unwrap();
    assert_eq!(h.grades(), vec![1]);
    assert!(h.core.completed.is_empty());
    assert!(h
        .core
        .store
        .read(p.header.id.to_vec())
        .await
        .unwrap()
        .is_none());
    assert!(h
        .core
        .store
        .read(crate::messages::grade_one_key(&p.block().digest()))
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        h.outgoing()
            .iter()
            .filter(|v| v.phase == GrbcPhase::Ready)
            .count(),
        1
    );
    let ready = votes(&p.header, GrbcPhase::Ready);
    h.core.process_grbc_vote(ready[1].clone()).await.unwrap();
    assert!(h.grades().is_empty());
    h.core.process_grbc_vote(ready[2].clone()).await.unwrap();
    assert_eq!(h.grades(), vec![2]);
    h.core.process_grbc_vote(ready[2].clone()).await.unwrap();
    assert!(h.grades().is_empty());
    // FINISH is terminal: late votes and dependency loopbacks do no more work.
    h.core.process_grbc_vote(echoes[3].clone()).await.unwrap();
    h.core.process_grbc_vote(ready[3].clone()).await.unwrap();
    h.core.process_header(&p.header).await.unwrap();
    assert_eq!(h.core.votes_aggregators[&p.header.id].echo_weight, 3);
    assert_eq!(h.core.votes_aggregators[&p.header.id].ready_weight, 3);
    assert!(h.grades().is_empty());
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn own_proposal_waits_for_the_same_ready_quorum_as_remote_proposals() {
    let mut h = Harness::new("self_deliver", 3);
    let p = proposal(); // Fixture proposer is node 3.
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.grades().is_empty());
    assert!(!h.core.completed.contains(&p.header.id));
    assert_eq!(h.core.votes_aggregators[&p.header.id].echo_weight, 1);
    assert_eq!(h.core.votes_aggregators[&p.header.id].ready_weight, 0);
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 1);
    assert_eq!(outgoing[0].phase, GrbcPhase::Echo);
    let echoes = votes(&p.header, GrbcPhase::Echo);
    h.core.process_grbc_vote(echoes[0].clone()).await.unwrap();
    h.core.process_grbc_vote(echoes[0].clone()).await.unwrap();
    assert!(h.outgoing().is_empty());
    h.core.process_grbc_vote(echoes[1].clone()).await.unwrap();
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 1);
    assert_eq!(outgoing[0].phase, GrbcPhase::Ready);
    assert_eq!(h.grades(), vec![1]);
    let ready = votes(&p.header, GrbcPhase::Ready);
    h.core.process_grbc_vote(ready[0].clone()).await.unwrap();
    h.core.process_grbc_vote(ready[1].clone()).await.unwrap();
    h.core.process_grbc_vote(ready[2].clone()).await.unwrap();
    assert_eq!(h.core.votes_aggregators[&p.header.id].ready_weight, 3);
    assert_eq!(h.grades(), vec![2]);
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn runtime_review_stored_self_progresses_while_a_remote_vote_is_waiting() {
    let h = Harness::new("self_behind_remote", 3);
    let mut core = h.core;
    let mut events = h.events;
    let mut storage = core.store.clone();
    let local_votes = core.shared_local_votes.clone();
    let remote = Proposal {
        header: crate::common::headers().remove(0),
    };
    let own = proposal();
    let (tx, mut outgoing) = channel(1);
    tx.send(VoteDispatch {
        requestor: None,
        votes: Vec::new(),
    })
    .await
    .unwrap();
    core.tx_votes = tx;
    let (tx_stored, rx_stored) = channel(2);
    core.rx_proposals = rx_stored;
    let run = tokio::spawn(async move { core.run().await });
    let check = async {
        for p in [&remote, &own] {
            let stored = crate::proposal_processor::prepare_proposal(
                p.clone(),
                committee(),
                &mut storage,
                None,
            )
            .await
            .unwrap();
            tx_stored.send(stored).await.ok().unwrap();
            if p.header.id == remote.header.id {
                local_votes.wait_for(&remote.block().digest()).await;
            }
        }
        local_votes.wait_for(&own.block().digest()).await;
        let mut observed = HashSet::new();
        for _ in 0..2 {
            match events.recv().await.unwrap() {
                ConsensusMessage::Observed(header, _) => {
                    observed.insert(header.id);
                }
                _ => panic!("Unqualified header emitted a grade"),
            }
        }
        assert!(observed.contains(&remote.header.id) && observed.contains(&own.header.id));
        assert!(outgoing.recv().await.unwrap().votes.is_empty());
        let mut seen = HashSet::new();
        while seen.len() < 2 {
            for vote in outgoing.recv().await.unwrap().votes {
                assert_eq!(vote.phase, GrbcPhase::Echo);
                seen.insert(vote.id);
            }
        }
        assert!(seen.contains(&remote.header.id) && seen.contains(&own.header.id));
    };
    let result = tokio::time::timeout(Duration::from_secs(3), check).await;
    run.abort();
    let _ = run.await;
    result.expect("Core must persist the local ECHO even while an earlier vote is queued");
}

#[tokio::test]
async fn queue_invariant_qualified_remote_finishes_behind_an_unrelated_vote() {
    let mut h = Harness::new("remote_behind_remote_vote", 3);
    let (tx_votes, mut outgoing) = channel(1);
    tx_votes
        .try_send(VoteDispatch {
            requestor: None,
            votes: Vec::new(),
        })
        .unwrap();
    h.core.tx_votes = tx_votes;
    let mut remote = crate::common::headers();
    let first = remote.remove(0);
    let next = remote.remove(0);
    for header in [&first, &next] {
        h.core
            .process_proposal(Proposal {
                header: header.clone(),
            })
            .await
            .unwrap();
    }
    for vote in votes(&next, GrbcPhase::Ready).into_iter().take(2) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert_eq!(h.grades(), vec![1, 2]);
    assert!(h.core.completed.contains(&next.id));
    assert!(outgoing.recv().await.unwrap().votes.is_empty());
    let run = tokio::spawn(async move { h.core.run().await });
    let phases = tokio::time::timeout(Duration::from_secs(2), async {
        let mut phases = Vec::new();
        let mut saw_first = false;
        while phases.len() < 2 || !saw_first {
            for vote in outgoing.recv().await.unwrap().votes {
                if vote.id == first.id {
                    assert_eq!(vote.phase, GrbcPhase::Echo);
                    saw_first = true;
                } else {
                    assert_eq!(vote.id, next.id);
                    phases.push(vote.phase);
                }
            }
        }
        phases
    })
    .await
    .unwrap();
    assert_eq!(phases, vec![GrbcPhase::Echo, GrbcPhase::Ready]);
    run.abort();
    let _ = run.await;
}

#[tokio::test]
async fn queue_invariant_paused_worker_cleanup_preserves_latest_round_without_blocking_core() {
    let mut h = Harness::new("paused_worker_cleanup", 0);
    let mut p = proposal();
    let feedback = async {
        for round in 1..=105 {
            p.header.round = round;
            resign(&mut p);
            // Isolate the downstream cleanup consumer using the persisted header
            // that accompanies this trusted commit callback.
            crate::proposal_store::store_verified_proposal(&mut h.core.store, p.header.clone())
                .await
                .unwrap();
            h.core.process_committed(vec![p.block()]).await.unwrap();
            assert!(h._headers.try_recv().is_ok());
        }
    };
    tokio::time::timeout(Duration::from_secs(4), feedback)
        .await
        .expect("committed feedback blocked behind the paused worker cleanup consumer");
    assert_eq!(*h.cleanup.borrow_and_update(), 105);
    assert_eq!(h.core.consensus_round.load(Ordering::Relaxed), 105);
}

#[tokio::test]
async fn own_local_delivery_bypasses_a_full_vote_queue() {
    let mut h = Harness::new("self_delivery_full_votes", 3);
    let (tx_votes, mut rx_votes) = channel(1);
    tx_votes
        .send(VoteDispatch {
            requestor: None,
            votes: vec![],
        })
        .await
        .unwrap();
    h.core.tx_votes = tx_votes;
    let p = proposal();
    tokio::time::timeout(Duration::from_secs(2), h.core.process_proposal(p.clone()))
        .await
        .unwrap()
        .unwrap();
    assert!(h.grades().is_empty());
    assert_eq!(h.core.deferred_vote_blocks, 1);
    assert!(rx_votes.recv().await.unwrap().votes.is_empty());
    let run = tokio::spawn(async move { h.core.run().await });
    let dispatch = tokio::time::timeout(Duration::from_secs(2), rx_votes.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dispatch.votes[0].id, p.header.id);
    assert_eq!(dispatch.votes[0].phase, GrbcPhase::Echo);
    run.abort();
    let _ = run.await;
}

#[tokio::test]
async fn own_local_delivery_is_idempotent_and_rejects_a_second_round_variant() {
    let mut h = Harness::new("self_delivery_duplicate", 3);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.grades().is_empty());
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.grades().is_empty());
    let mut conflict = p.clone();
    conflict.header.parents = conflict.header.parents.iter().take(3).cloned().collect();
    resign(&mut conflict);
    h.core.process_proposal(conflict.clone()).await.unwrap();
    assert!(h.grades().is_empty());
    assert!(!h.core.completed.contains(&conflict.header.id));
}

#[tokio::test]
async fn own_commit_before_core_registration_still_votes_and_does_not_duplicate_delivery() {
    let mut h = Harness::new("self_commit_before_callback", 3);
    let p = proposal();
    let stored = crate::proposal_processor::prepare_proposal(
        p.clone(),
        h.core.committee.as_ref().clone(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    for vote in votes(&p.header, GrbcPhase::Echo).iter().take(2) {
        h.core.process_grbc_vote(vote.clone()).await.unwrap();
    }
    h.core.process_committed(vec![p.block()]).await.unwrap();
    assert!(h.grades().is_empty());
    h.core.process_stored_proposal(stored).await.unwrap();
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 2);
    assert_eq!(outgoing[0].phase, GrbcPhase::Echo);
    assert_eq!(outgoing[1].phase, GrbcPhase::Ready);
    assert_eq!(h.grades(), vec![1]);
}

#[tokio::test]
async fn early_commit_does_not_consume_the_local_grbc_slots() {
    let mut h = Harness::new("self_selected_votes", 3);
    let selected = proposal();
    let stored = crate::proposal_processor::prepare_proposal(
        selected.clone(),
        committee(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    h.core
        .process_committed(vec![selected.block()])
        .await
        .unwrap();
    assert!(h.grades().is_empty());
    assert!(h.outgoing().is_empty());
    h.core.process_stored_proposal(stored).await.unwrap();
    for vote in votes(&selected.header, GrbcPhase::Echo).into_iter().take(2) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 2);
    assert!(outgoing.iter().all(|v| v.id == selected.header.id));
    assert_eq!(outgoing[0].phase, GrbcPhase::Echo);
    assert_eq!(outgoing[1].phase, GrbcPhase::Ready);
}

#[tokio::test]
async fn a_modified_own_header_is_rejected_before_local_delivery() {
    let mut h = Harness::new("self_invalid_payload", 3);
    let mut p = proposal();
    p.header.payload.insert(Digest([77; 32]), 0);
    assert!(h.core.process_proposal(p).await.is_err());
    assert!(h.grades().is_empty());
    assert!(h.core.completed.is_empty());
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn weighted_votes_can_cross_multiple_thresholds_without_another_message() {
    for phase in [GrbcPhase::Echo, GrbcPhase::Ready] {
        let mut c = committee();
        c.authorities.get_mut(&keys()[3].0).unwrap().stake = 7;
        // Total stake 10: quorum 7, relay 4. One remote vote can cross both.
        let mut h = Harness::with_committee(&format!("weighted_{:?}", phase), 0, c);
        let p = proposal();
        h.core.process_proposal(p.clone()).await.unwrap();
        assert!(h.grades().is_empty());
        h.core
            .process_grbc_vote(votes(&p.header, phase).remove(3))
            .await
            .unwrap();
        if phase == GrbcPhase::Echo {
            assert_eq!(h.grades(), vec![1]);
            h.core
                .process_grbc_vote(votes(&p.header, GrbcPhase::Ready).remove(3))
                .await
                .unwrap();
            assert_eq!(h.grades(), vec![2]);
        } else {
            assert_eq!(h.grades(), vec![1, 2]);
        }
        assert_eq!(h.core.votes_aggregators[&p.header.id].ready_weight, 8);
        let outgoing = h.outgoing();
        assert_eq!(outgoing.len(), 2);
        assert_eq!(outgoing[0].phase, GrbcPhase::Echo);
        assert_eq!(outgoing[1].phase, GrbcPhase::Ready);
    }
}

#[tokio::test]
async fn local_votes_finish_a_single_authority_committee() {
    let name = keys()[0].0;
    let mut c = committee();
    c.authorities.retain(|key, _| *key == name);
    let mut p = Proposal {
        header: Header {
            author: name,
            round: 1,
            parents: Certificate::genesis(&c)
                .iter()
                .map(Certificate::digest)
                .collect(),
            ..Header::default()
        },
    };
    resign(&mut p);
    let mut h = Harness::with_committee("single_authority", 0, c);
    h.core.process_proposal(p.clone()).await.unwrap();
    assert_eq!(h.grades(), vec![1, 2]);
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 2);
    assert_eq!(outgoing[0].phase, GrbcPhase::Echo);
    assert_eq!(outgoing[1].phase, GrbcPhase::Ready);
}

#[tokio::test]
async fn ready_relay_finishes_without_an_echo_quorum() {
    let mut h = Harness::new("relay", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    let ready = votes(&p.header, GrbcPhase::Ready);
    h.core.process_grbc_vote(ready[1].clone()).await.unwrap();
    assert!(h.grades().is_empty());
    h.core.process_grbc_vote(ready[2].clone()).await.unwrap();
    assert_eq!(h.grades(), vec![1, 2]); // f+1 remote READY + our relay reaches 2f+1.
    assert_eq!(h.core.votes_aggregators[&p.header.id].echo_weight, 1);
}

#[tokio::test]
async fn votes_before_proposal_wait_for_data_and_do_not_crash_on_bad_metadata() {
    let mut h = Harness::new("reordering", 0);
    let p = proposal();
    let mut bad = votes(&p.header, GrbcPhase::Echo)[3].clone();
    bad.round += 1;
    bad.signature = Signature::new(&bad.digest(), &keys()[3].1);
    h.core.process_grbc_vote(bad.clone()).await.unwrap();
    for round in 3..8 {
        bad.round = round;
        bad.signature = Signature::new(&bad.digest(), &keys()[3].1);
        h.core.process_grbc_vote(bad.clone()).await.unwrap();
    }
    assert_eq!(h.core.missing_proposals.len(), 1);
    for vote in votes(&p.header, GrbcPhase::Ready).into_iter().take(3) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert!(h.grades().is_empty());
    h.core.process_proposal(p.clone()).await.unwrap();
    assert_eq!(h.grades(), vec![1, 2]);
    assert!(h.core.missing_proposals.is_empty());
}

#[tokio::test]
async fn leader_repair_prefers_the_ready_proposal_over_an_equivocation() {
    let mut h = Harness::new("leader_repair", 0);
    let p = proposal();
    let mut other = p.clone();
    other.header.parents = other.header.parents.iter().take(3).cloned().collect();
    resign(&mut other);
    h.core.process_proposal(other.clone()).await.unwrap();
    h.core.process_proposal(p.clone()).await.unwrap();
    assert_eq!(
        h.core.leader_headers(p.header.round, p.header.author).len(),
        2
    );
    for vote in votes(&p.header, GrbcPhase::Ready)
        .into_iter()
        .skip(1)
        .take(2)
    {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    let replies = h.core.leader_headers(p.header.round, p.header.author);
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].id, p.header.id);
    assert_ne!(replies[0].id, other.header.id);
    assert_eq!(h.grades(), vec![1, 2]);
}

#[tokio::test]
async fn equivocation_does_not_produce_two_honest_echoes() {
    let mut h = Harness::new("equivocation", 0);
    let p = proposal();
    let mut other = p.clone();
    let first = other.header.parents.iter().next().unwrap().clone();
    other.header.parents.remove(&first); // Three distinct genesis parents remain.
    other.header.id = other.header.digest();
    other.header.signature = Signature::new(&other.header.id, &keys().pop().unwrap().1);
    h.core.process_proposal(p.clone()).await.unwrap();
    h.core.process_proposal(other).await.unwrap();
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 1);
    assert_eq!(outgoing[0].id, p.header.id);
    assert!(h.grades().is_empty());
}

#[tokio::test]
async fn malformed_or_missing_data_cannot_trigger_echo() {
    let mut h = Harness::new("invalid", 0);
    let mut p = proposal();
    p.header.payload.insert(Digest([7; 32]), 0);
    p.header.id = p.header.digest();
    p.header.signature = Signature::new(&p.header.id, &keys().pop().unwrap().1);
    h.core.process_proposal(p).await.unwrap();
    assert!(matches!(
        h._headers.try_recv(),
        Ok(crate::header_waiter::WaiterMessage::SyncBatches(..))
    ));
    assert!(h.outgoing().is_empty());
    assert!(h.grades().is_empty());
}

#[tokio::test]
async fn local_delivery_record_cannot_bypass_ready_quorum() {
    let mut h = Harness::new("no_certificate_shortcut", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.core.process_certificate(p.block()).await.is_err());
    assert!(h.grades().is_empty());
}

#[tokio::test]
async fn honest_nodes_finish_when_proposer_stops_after_propose() {
    let p = proposal(); // Node 3 proposes, then contributes no ECHO or READY.
    let mut nodes: Vec<_> = (0..3).map(|i| Harness::new("silent_proposer", i)).collect();
    for node in &mut nodes {
        node.core.process_proposal(p.clone()).await.unwrap();
    }
    // Move the actual production outboxes with duplicates and reverse order.
    for _ in 0..3 {
        let mut messages = Vec::new();
        for node in &mut nodes {
            messages.extend(node.outgoing());
        }
        for vote in messages.into_iter().rev() {
            for node in &mut nodes {
                node.core.process_grbc_vote(vote.clone()).await.unwrap();
                node.core.process_grbc_vote(vote.clone()).await.unwrap();
            }
        }
    }
    for node in &mut nodes {
        assert_eq!(node.grades(), vec![1, 2]);
    }
}

#[tokio::test]
async fn complete_payloads_progress_across_rounds_using_local_finish_parents() {
    let mut nodes: Vec<_> = (0..4).map(|i| Harness::new("multi_round", i)).collect();
    let mut parents: Vec<_> = Certificate::genesis(&committee())
        .iter()
        .map(|c| c.digest())
        .collect();
    for round in 1..=3 {
        let mut proposals = Vec::new();
        for (author, secret) in keys() {
            let data = bincode::serialize(&(0u32, vec![vec![round as u8; 256]])).unwrap();
            let digest = crate::messages::batch_digest(&data);
            let mut header = Header {
                author,
                round,
                payload: [(digest.clone(), 0)].iter().cloned().collect(),
                parents: parents.iter().cloned().collect(),
                coin_share: (round >= 2)
                    .then(|| crate::messages::CoinShare::new(crate::messages::ORCA_COIN_DOMAIN, round - 1, &author)),
                ..Header::default()
            };
            header.id = header.digest();
            header.signature = Signature::new(&header.id, &secret);
            for node in &mut nodes {
                node.core
                    .store
                    .write(worker_batch_key(&digest, 0), Vec::new())
                    .await;
            }
            proposals.push(Proposal { header });
        }
        for proposal in &proposals {
            for node in &mut nodes {
                // Exercise the exact network enum and serialization, including the signed batch references.
                let wire =
                    bincode::serialize(&PrimaryMessage::Header(proposal.header.clone())).unwrap();
                node.core
                    .process_primary_burst(Some(bincode::deserialize(&wire).unwrap()))
                    .await
                    .unwrap();
            }
        }
        for _ in 0..3 {
            let mut messages = Vec::new();
            for node in &mut nodes {
                let mut grouped = BTreeMap::<GrbcPhase, Vec<GrbcVote>>::new();
                for vote in node.outgoing() {
                    grouped.entry(vote.phase).or_default().push(vote);
                }
                for votes in grouped.into_values() {
                    messages.push(
                        bincode::serialize(&PrimaryMessage::GrbcVoteBatch(
                            GrbcVoteBatch::from_votes(votes).unwrap(),
                        ))
                        .unwrap(),
                    );
                }
            }
            for wire in messages.into_iter().rev() {
                for node in &mut nodes {
                    node.core
                        .process_primary_burst(Some(bincode::deserialize(&wire).unwrap()))
                        .await
                        .unwrap();
                }
            }
        }
        for node in &mut nodes {
            let grades = node.grades();
            assert_eq!(grades.iter().filter(|&&g| g == 1).count(), 4);
            assert_eq!(grades.iter().filter(|&&g| g == 2).count(), 4);
            node.core
                .process_consensus_command(ConsensusCommand::Accepted(
                    proposals.iter().take(3).map(Proposal::block).collect(),
                ))
                .await
                .unwrap();
            let (strong, _, _, finished_round) = node._parents.try_recv().unwrap();
            assert_eq!(finished_round, round);
            assert_eq!(strong.len(), 3);
            for proposal in &proposals {
                assert!(node
                    .core
                    .store
                    .read(proposal.block().digest().to_vec())
                    .await
                    .unwrap()
                    .is_some());
                for (digest, &worker) in &proposal.header.payload {
                    assert!(node
                        .core
                        .store
                        .read(worker_batch_key(digest, worker))
                        .await
                        .unwrap()
                        .is_some());
                }
            }
        }
        parents = proposals
            .iter()
            .take(3)
            .map(|p| p.block().digest())
            .collect();
    }
}

fn resign(proposal: &mut Proposal) {
    proposal.header.coin_share = (proposal.header.round >= 2).then(|| {
        crate::messages::CoinShare::new(
            crate::messages::ORCA_COIN_DOMAIN,
            proposal.header.round - 1,
            &proposal.header.author,
        )
    });
    proposal.header.id = proposal.header.digest();
    let secret = keys()
        .into_iter()
        .find(|(key, _)| *key == proposal.header.author)
        .unwrap()
        .1;
    proposal.header.signature = Signature::new(&proposal.header.id, &secret);
}

async fn finish_locally(h: &mut Harness, header: &Header) {
    h.core
        .process_received_header(header.clone())
        .await
        .unwrap();
    let local = h.core.name;
    for vote in votes(header, GrbcPhase::Ready)
        .into_iter()
        .filter(|v| v.author != local)
        .take(2)
    {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert!(h.core.completed.contains(&header.id));
}

#[tokio::test]
async fn deduplicated_proposal_echoes_once_after_parent_finishes() {
    use crate::proposal_processor::spawn_proposal_processors;
    use tokio::time::{timeout, Duration};

    let mut h = Harness::new("dedup_waiter", 0);
    let (tx_remote, rx_remote) = channel(2);
    let (tx_local, rx_local) = channel(1);
    let (tx_stored, mut rx_stored) = channel(2);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    spawn_proposal_processors(
        h.core.name,
        committee(),
        h.core.store.clone(),
        h.core.consensus_round.clone(),
        50,
        rx_remote,
        h.core.synchronizer.clone(),
        rx_local,
        tx_stored,
        h.core.in_flight.clone(),
    );
    drop(tx_local);
    let parents: Vec<_> = crate::common::headers()
        .into_iter()
        .take(3)
        .map(|header| Proposal { header })
        .collect();
    let mut child = proposal();
    child.header.round = 2;
    child.header.parents = parents.iter().map(|p| p.block().digest()).collect();
    for parent in &parents {
        h.supply_metadata(&parent.header).await;
    }
    resign(&mut child);
    for _ in 0..2 {
        let guard = h.core.in_flight.track(&child.header);
        tx_remote.send((child.header.clone(), guard)).await.unwrap();
    }
    drop(tx_remote);
    let stored = timeout(Duration::from_secs(5), rx_stored.recv())
        .await
        .unwrap()
        .unwrap();
    h.core.process_stored_proposal(stored).await.unwrap();
    assert!(timeout(Duration::from_secs(5), rx_stored.recv())
        .await
        .unwrap()
        .is_none());
    assert!(h.core.validated.contains(&child.header.id));
    assert!(h.outgoing().is_empty());
    for parent in &parents {
        finish_locally(&mut h, &parent.header).await;
    }
    h.core.resume_parent_echoes().await.unwrap();
    let emitted: Vec<_> = h
        .outgoing()
        .into_iter()
        .filter(|v| v.id == child.header.id)
        .collect();
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].id, child.header.id);
    assert_eq!(emitted[0].phase, GrbcPhase::Echo);
}

#[tokio::test]
async fn invalid_parent_quorum_does_not_emit_observation_or_echo() {
    let mut h = Harness::new("invalid_observation", 0);
    let mut p = proposal();
    p.header.parents = p.header.parents.iter().take(2).cloned().collect();
    resign(&mut p);
    assert!(matches!(
        h.core.process_proposal(p).await,
        Err(DagError::HeaderRequiresQuorum(_))
    ));
    assert!(h.events.try_recv().is_err());
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn wrong_round_edge_does_not_emit_observation_or_echo() {
    let mut h = Harness::new("genesis_weak", 0);
    let mut p = proposal();
    let genesis = p.header.parents.iter().next().unwrap().clone();
    p.header.parents.remove(&genesis);
    p.header.weak_edges.insert(genesis);
    resign(&mut p);
    assert!(h.core.process_proposal(p).await.is_err());
    assert!(h.events.try_recv().is_err());
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn local_completion_cannot_replace_a_validated_header_body() {
    let mut h = Harness::new("mutated_completion", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    for vote in votes(&p.header, GrbcPhase::Ready) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert_eq!(h.grades(), vec![1, 2]);
    let mut forged = p.block();
    forged.header.round += 1;
    assert!(h.core.process_certificate(forged).await.is_err());
    assert!(h.events.try_recv().is_err());
}

#[tokio::test]
async fn forged_vote_cannot_poison_the_authenticated_vote_buffer() {
    let mut h = Harness::new("forged_buffer", 0);
    let p = proposal();
    let vote = votes(&p.header, GrbcPhase::Ready).remove(1);
    let mut forged = vote.clone();
    forged.signature = Signature::default();
    assert!(h.core.process_grbc_vote(forged).await.is_err());
    assert!(h.core.pending_votes.is_empty());
    assert!(h.core.missing_proposals.is_empty());
    h.core.process_grbc_vote(vote.clone()).await.unwrap();
    h.core.process_grbc_vote(vote).await.unwrap();
    assert_eq!(h.core.pending_votes[&p.header.id].len(), 1);
    h.core.process_proposal(p.clone()).await.unwrap();
    assert_eq!(h.core.votes_aggregators[&p.header.id].ready_weight, 1);
    assert!(h.grades().is_empty());
}

#[tokio::test]
async fn actual_commit_keeps_grbc_participation_for_a_stored_unregistered_proposal() {
    let mut h = Harness::new("commit_stored", 0);
    let p = proposal();
    let guard = h.core.in_flight.track(&p.header);
    let stored = crate::proposal_processor::prepare_proposal(
        p.clone(),
        committee(),
        &mut h.core.store,
        Some(guard),
    )
    .await
    .unwrap();
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Ready).remove(1))
        .await
        .unwrap();
    assert_eq!(h.core.pending_votes[&p.header.id].len(), 1);
    h.core
        .process_consensus_command(ConsensusCommand::Cleanup(p.block()))
        .await
        .unwrap();
    assert!(!h.core.completed.contains(&p.header.id));
    assert!(!h.core.validated.contains(&p.header.id));
    assert!(h.core.grade_one_certificates.is_empty());
    assert_eq!(h.core.pending_votes[&p.header.id].len(), 1);
    assert!(h.outgoing().is_empty());
    assert!(h
        .core
        .store
        .read(p.block().digest().to_vec())
        .await
        .unwrap()
        .is_some());
    assert_eq!(*h.cleanup.borrow_and_update(), p.header.round);
    assert!(matches!(h._headers.try_recv().unwrap(),
        crate::header_waiter::WaiterMessage::Committed(ref blocks)
        if blocks == &vec![(p.block().digest(),p.header.id.clone())]));
    h.core.process_stored_proposal(stored).await.unwrap();
    h.core.process_header(&p.header).await.unwrap();
    for phase in [GrbcPhase::Echo, GrbcPhase::Ready] {
        for vote in votes(&p.header, phase) {
            h.core.process_grbc_vote(vote).await.unwrap();
        }
    }
    h.core.retry_missing_proposals().await;
    assert_eq!(h.grades(), vec![1, 2]);
    let phases: Vec<_> = h.outgoing().into_iter().map(|v| v.phase).collect();
    assert_eq!(phases, vec![GrbcPhase::Echo, GrbcPhase::Ready]);
    assert!(h.core.pending_votes.is_empty());
    assert!(h.core.missing_proposals.is_empty());
    assert!(h.core.cancel_handlers.is_empty());
    assert!(!h.core.in_flight.contains(&p.block().digest()));
    // The completed GRBC instance closes its voting slot.
    let mut conflicting = p.clone();
    let bytes = vec![7, 8, 9];
    let digest = crate::messages::batch_digest(&bytes);
    conflicting.header.payload.insert(digest.clone(), 0);
    h.core
        .store
        .write(worker_batch_key(&digest, 0), Vec::new())
        .await;
    resign(&mut conflicting);
    h.core.process_proposal(conflicting).await.unwrap();
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn commit_requires_the_exact_complete_local_proposal() {
    let mut h = Harness::new("commit_requires_data", 0);
    let p = proposal();
    assert!(h
        .core
        .process_consensus_command(ConsensusCommand::Cleanup(p.block()))
        .await
        .is_err());
    assert!(h.core.completed.is_empty());
    assert!(!h.cleanup.has_changed().unwrap());
    h.core.process_proposal(p.clone()).await.unwrap();
    let mut changed = p.block();
    changed.header.signature = Signature::default();
    assert!(h
        .core
        .process_consensus_command(ConsensusCommand::Cleanup(changed))
        .await
        .is_err());
    assert!(h.core.completed.is_empty());
    assert!(h
        .core
        .store
        .read(p.block().digest().to_vec())
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn committed_and_accepted_parents_count_once_but_only_local_finish_releases_echo() {
    let mut h = Harness::new("commit_parent_batch", 0);
    let parents: Vec<_> = crate::common::headers()
        .into_iter()
        .take(3)
        .map(|header| Proposal { header })
        .collect();
    // One parent completes normally; two only have complete stored data.
    h.core.process_proposal(parents[0].clone()).await.unwrap();
    for vote in votes(&parents[0].header, GrbcPhase::Ready)
        .into_iter()
        .skip(1)
        .take(2)
    {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert_eq!(h.grades(), vec![1, 2]);
    h.outgoing();
    for p in &parents[1..] {
        crate::proposal_processor::prepare_proposal(
            p.clone(),
            committee(),
            &mut h.core.store,
            None,
        )
        .await
        .unwrap();
    }
    let mut child = proposal();
    child.header.round = 2;
    child.header.parents = parents.iter().map(|p| p.block().digest()).collect();
    resign(&mut child);
    for parent in &parents[1..] {
        h.supply_metadata(&parent.header).await;
    }
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(h.core.validated.contains(&child.header.id));
    assert!(h.outgoing().is_empty());
    let committed: Vec<_> = parents.iter().map(Proposal::block).collect();
    h.core
        .process_consensus_command(ConsensusCommand::CleanupBatch(committed.clone()))
        .await
        .unwrap();
    assert!(
        h._parents.try_recv().is_err(),
        "Commit feedback does not create DAG acceptance"
    );
    assert!(h.grades().is_empty());
    let proposals: Vec<_> = parents.iter().map(Proposal::block).collect();
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(proposals.clone()))
        .await
        .unwrap();
    let (strong, _, _, round) = h._parents.try_recv().unwrap();
    assert_eq!(round, 1);
    assert_eq!(strong.len(), 3);
    assert!(h.grades().is_empty());
    h.core.resume_parent_echoes().await.unwrap();
    assert!(
        h.outgoing().is_empty(),
        "Consensus feedback cannot release the child's ECHO"
    );
    assert_eq!(
        *h.cleanup.borrow_and_update(),
        committed.iter().map(Certificate::round).max().unwrap()
    );
    for p in &parents {
        assert!(h
            .core
            .store
            .read(p.block().digest().to_vec())
            .await
            .unwrap()
            .is_some());
    }
    for (i, parent) in parents.iter().enumerate() {
        let digest = parent.block().digest();
        assert_eq!(h.core.echo_parents.is_finished(&digest), i == 0);
        assert!(h
            .core
            .store
            .read(EchoParents::marker(&digest))
            .await
            .unwrap()
            .is_none());
    }
    h.core.process_header(&child.header).await.unwrap();
    assert!(h.core.validated.contains(&child.header.id));
    assert!(
        h.outgoing().is_empty(),
        "Durable commit data alone cannot authorize ECHO"
    );
    h.core
        .process_consensus_command(ConsensusCommand::CleanupBatch(committed))
        .await
        .unwrap();
    assert!(
        h._parents.try_recv().is_err(),
        "Repeated acceptance must not count parents twice"
    );
    assert!(h.outgoing().is_empty());
    for parent in &parents[1..] {
        finish_locally(&mut h, &parent.header).await;
    }
    h.core.resume_parent_echoes().await.unwrap();
    let child_votes: Vec<_> = h
        .outgoing()
        .into_iter()
        .filter(|v| v.id == child.header.id)
        .collect();
    assert_eq!(child_votes.len(), 1);
    assert_eq!(child_votes[0].phase, GrbcPhase::Echo);
}

async fn completed_parent_fixture(label: &str) -> (Harness, Proposal) {
    let mut h = Harness::new(label, 0);
    let mut child = proposal();
    child.header.round = 2;
    child.header.parents.clear();
    for header in crate::common::headers().into_iter().take(3) {
        let parent = Proposal { header };
        h.core.process_proposal(parent.clone()).await.unwrap();
        for vote in votes(&parent.header, GrbcPhase::Ready)
            .into_iter()
            .skip(1)
            .take(2)
        {
            h.core.process_grbc_vote(vote).await.unwrap();
        }
        assert!(h.core.completed.contains(&parent.header.id));
        child.header.parents.insert(parent.block().digest());
    }
    resign(&mut child);
    h.grades();
    h.outgoing();
    (h, child)
}

#[tokio::test]
async fn child_echo_waits_for_all_strong_parent_finishes_and_wakes_once() {
    let (mut h, mut child) = completed_parent_fixture("cached_ready_only").await;
    let parent = Proposal {
        header: crate::common::headers().pop().unwrap(),
    };
    h.core.process_proposal(parent.clone()).await.unwrap();
    for vote in votes(&parent.header, GrbcPhase::Echo)
        .into_iter()
        .skip(1)
        .take(2)
    {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert_eq!(h.grades(), vec![1]);
    h.outgoing();
    child.header.parents.insert(parent.block().digest());
    resign(&mut child);
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(h.core.validated.contains(&child.header.id));
    assert!(
        h.outgoing().is_empty(),
        "Three FINISH parents form a quorum, but the signed child lists four"
    );
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(h.outgoing().is_empty());
    for vote in votes(&parent.header, GrbcPhase::Ready)
        .into_iter()
        .skip(1)
        .take(2)
    {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert!(h.core.completed.contains(&parent.header.id));
    h.core.resume_parent_echoes().await.unwrap();
    let outgoing = h.outgoing();
    assert_eq!(
        outgoing
            .iter()
            .filter(|v| v.id == child.header.id && v.phase == GrbcPhase::Echo)
            .count(),
        1
    );
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn late_commit_after_gc_releases_dependencies_without_reviving_old_state() {
    let mut h = Harness::new("late_commit_gc", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    h.grades();
    h.outgoing();
    h.core
        .consensus_round
        .store(h.core.gc_depth + p.header.round + 1, Ordering::Relaxed);
    h.core.cleanup();
    assert!(h.core.proposal_headers.is_empty());
    assert!(h.core.votes_aggregators.is_empty());
    // A late commit can still publish the completion record for older history.
    // No newer cleanup event will arrive to remove accidentally revived state.
    h.core.process_committed(vec![p.block()]).await.unwrap();
    assert!(h
        .core
        .store
        .read(p.block().digest().to_vec())
        .await
        .unwrap()
        .is_some());
    assert!(h.core.proposal_headers.is_empty());
    assert!(h.core.completed.is_empty());
    assert!(h.core.last_voted.is_empty());
    assert!(h.core.last_ready.is_empty());
    assert!(h.core.accepted.is_empty());
    assert!(h._parents.try_recv().is_err());
    assert!(h._headers.try_recv().is_ok());
    // Repeated data and votes below that boundary cannot restart broadcasting.
    assert!(h.core.process_proposal(p.clone()).await.is_err());
    assert!(h
        .core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Ready).remove(1))
        .await
        .is_err());
    h.core.cleanup();
    assert!(h.outgoing().is_empty());
    assert!(h.events.try_recv().is_err());
}

#[tokio::test]
async fn fair_core_bounds_network_work_between_fifo_headers() {
    let mut h = Harness::new("fair_core_budget", 0);
    let headers = crate::common::headers();
    let (stored, proposals) = channel(headers.len());
    h.core.rx_proposals = proposals;
    for header in headers.iter().take(2) {
        let record = StoredProposalHeader::store(&mut h.core.store, header.clone(), None)
            .await
            .unwrap();
        stored.send(record).await.ok().unwrap();
    }
    let echo = votes(&headers[0], GrbcPhase::Echo).remove(1);
    h.core.vote_batch = vec![echo; 64].into_iter();
    let (feedback, commands) = channel(2);
    h.core.rx_consensus = commands;
    for _ in 0..2 {
        feedback
            .send(ConsensusCommand::Accepted(Vec::new()))
            .await
            .unwrap();
    }
    for (index, expected) in headers.iter().take(2).enumerate() {
        let before = h.core.vote_batch.len();
        h.core.process_primary_burst(None).await.unwrap();
        let votes_serviced = before - h.core.vote_batch.len();
        assert!(
            (1..=8).contains(&votes_serviced),
            "{} votes before the next FIFO header service point",
            votes_serviced
        );
        assert_eq!(h.core.rx_consensus.len(), 1 - index);
        assert!(
            matches!(h.events.try_recv().unwrap(), ConsensusMessage::Observed(header, _) if header == *expected)
        );
        assert!(h.events.try_recv().is_err());
    }
}

#[tokio::test]
async fn fair_core_registers_oldest_before_a_ready_network_burst_at_runtime() {
    let mut h = Harness::new("fair_core_runtime", 0);
    let headers = crate::common::headers();
    let (stored, proposals) = channel(headers.len());
    h.core.rx_proposals = proposals;
    for header in &headers {
        let record = StoredProposalHeader::store(&mut h.core.store, header.clone(), None)
            .await
            .unwrap();
        stored.send(record).await.ok().unwrap();
    }
    let (peer, network) = channel(40);
    h.core.rx_primaries = network;
    let envelope = crate::messages::ConsensusNetworkMessage::new(
        bincode::serialize(&vec![vec![7u8]]).unwrap(),
        h.core.name,
        &mut h.core.signature_service,
    )
    .await;
    for _ in 0..40 {
        peer.send(PrimaryMessage::Consensus(envelope.clone()))
            .await
            .unwrap();
    }
    let mut core = h.core;
    let mut events = h.events;
    let run = tokio::spawn(async move { core.run().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut network_since_header = 0;
        for (index, header) in headers.iter().enumerate() {
            loop {
                match events.recv().await.unwrap() {
                    ConsensusMessage::Observed(actual, _) => {
                        assert_eq!(actual.id, header.id);
                        if index > 0 {
                            assert!((1..=8).contains(&network_since_header));
                        }
                        network_since_header = 0;
                        break;
                    }
                    ConsensusMessage::AbaBatch(_, _) => {
                        network_since_header += 1;
                        assert!(network_since_header <= 8);
                    }
                    _ => panic!("Unexpected event for isolated first-round headers"),
                }
            }
        }
    })
    .await
    .unwrap();
    run.abort();
    let _ = run.await;
}

#[tokio::test]
async fn fair_core_respects_parent_read_backpressure_gc_and_closed_inputs() {
    let mut h = Harness::new("fair_core_backpressure", 0);
    let header = proposal().header;
    let (stored, proposals) = channel(1);
    h.core.rx_proposals = proposals;
    let record = StoredProposalHeader::store(&mut h.core.store, header.clone(), None)
        .await
        .unwrap();
    stored.send(record).await.ok().unwrap();
    drop(stored);
    h.core
        .queued_parent_reads
        .resize(crate::primary::CHANNEL_CAPACITY, Digest([11; 32]));
    h.core.process_primary_burst(None).await.unwrap();
    assert_eq!(h.core.rx_proposals.len(), 1);
    h.core.queued_parent_reads.clear();
    h.core
        .consensus_round
        .store(h.core.gc_depth + header.round + 1, Ordering::Relaxed);
    h.core.cleanup();
    h.core.process_primary_burst(None).await.unwrap();
    assert!(h.core.rx_proposals.is_empty());
    assert!(h.core.proposal_headers.is_empty());
    assert!(h.events.try_recv().is_err());
    // All three receivers have lost their producers. There is no vote
    // remainder and a closed inbox must not manufacture more work.
    h.core.process_primary_burst(None).await.unwrap();
    assert_eq!(h.core.vote_batch.len(), 0);
    assert!(h.events.try_recv().is_err());
}

#[tokio::test]
async fn commit_feedback_is_serviced_inside_a_hot_vote_burst() {
    let mut h = Harness::new("commit_burst", 0);
    let p = proposal();
    let stored = crate::proposal_processor::prepare_proposal(
        p.clone(),
        committee(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    let (tx, rx) = channel(1);
    h.core.rx_consensus = rx;
    tx.send(ConsensusCommand::Cleanup(p.block())).await.unwrap();
    let batch = GrbcVoteBatch::from_votes(vec![
        votes(&p.header, GrbcPhase::Echo).remove(1);
        2 * NETWORK_WORK_PER_TURN
    ])
    .unwrap();
    h.core
        .process_primary_burst(Some(PrimaryMessage::GrbcVoteBatch(batch)))
        .await
        .unwrap();
    assert!(!h.core.completed.contains(&p.header.id));
    assert!(!h.core.validated.contains(&p.header.id));
    assert_eq!(h.core.pending_votes[&p.header.id].len(), 1);
    assert_eq!(*h.cleanup.borrow_and_update(), p.header.round);
    assert!(h.core.vote_batch.len() > 0);
    h.core.process_stored_proposal(stored).await.unwrap();
    assert_eq!(h.outgoing()[0].phase, GrbcPhase::Echo);
    assert!(h.core.pending_votes.is_empty());
}

#[tokio::test]
async fn in_flight_proposal_suppresses_repair_through_core_registration() {
    let mut h = Harness::new("in_flight_registration", 0);
    let p = proposal();
    let digest = p.block().digest();
    let guard = h.core.in_flight.track(&p.header);
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Echo).remove(1))
        .await
        .unwrap();
    h.core.retry_missing_proposals().await;
    assert!(h.core.cancel_handlers.is_empty());
    let stored = crate::proposal_processor::prepare_proposal(
        p.clone(),
        committee(),
        &mut h.core.store,
        Some(guard),
    )
    .await
    .unwrap();
    let (tx, rx) = channel(1);
    h.core.rx_proposals = rx;
    tx.send(stored).await.ok().unwrap();
    assert!(h.core.in_flight.contains(&digest));
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Echo).remove(2))
        .await
        .unwrap();
    h.core.retry_missing_proposals().await;
    assert!(
        h.core.cancel_handlers.is_empty(),
        "Stored but unregistered data must not be re-requested"
    );
    h.core.process_primary_burst(None).await.unwrap();
    assert!(!h.core.in_flight.contains(&digest));
    assert!(h.core.missing_proposals.is_empty());
    assert!(h.core.pending_votes.is_empty());
    assert_eq!(h.grades(), vec![1]);
}

#[tokio::test]
async fn failed_duplicate_and_cancelled_proposals_release_repair_suppression() {
    let mut h = Harness::new("in_flight_failure", 0);
    let p = proposal();
    let digest = p.block().digest();
    let guard = h.core.in_flight.track(&p.header);
    let duplicate = h.core.in_flight.track(&p.header);
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Echo).remove(1))
        .await
        .unwrap();
    let mut invalid = p.clone();
    invalid.header.signature = Signature::default();
    assert!(crate::proposal_processor::prepare_proposal(
        invalid,
        committee(),
        &mut h.core.store,
        Some(guard)
    )
    .await
    .is_err());
    assert!(
        h.core.in_flight.contains(&digest),
        "One failure must not clear another live arrival"
    );
    h.core.retry_missing_proposals().await;
    assert!(h.core.cancel_handlers.is_empty());
    let (tx, rx) = channel(1);
    tx.send((p.clone(), duplicate)).await.unwrap();
    drop(rx);
    assert!(!h.core.in_flight.contains(&digest));
    h.core.retry_missing_proposals().await;
    assert_eq!(
        h.core.cancel_handlers[&p.header.round].len(),
        committee().size() - 1
    );
}

#[tokio::test]
async fn missing_proposal_request_targets_voter_then_falls_back_until_data_arrives() {
    use futures::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio::time::{timeout, Duration};
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    let p = proposal();
    let vote = votes(&p.header, GrbcPhase::Echo).remove(1);
    assert_ne!(vote.author, vote.origin);
    let preferred = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fallback = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut c = committee();
    c.authorities
        .get_mut(&vote.author)
        .unwrap()
        .primary
        .primary_to_primary = preferred.local_addr().unwrap();
    c.authorities
        .get_mut(&keys()[2].0)
        .unwrap()
        .primary
        .primary_to_primary = fallback.local_addr().unwrap();
    let mut h = Harness::with_committee("preferred_repair", 0, c);
    h.core.process_grbc_vote(vote).await.unwrap();
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), 1);
    let digest = p.block().digest();
    let first_seen = h.core.missing_proposals[&digest].1;
    let (socket, _) = timeout(Duration::from_secs(2), preferred.accept())
        .await
        .unwrap()
        .unwrap();
    let mut transport = Framed::new(socket, LengthDelimitedCodec::new());
    let wire = timeout(Duration::from_secs(2), transport.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match bincode::deserialize::<PrimaryMessage>(&wire).unwrap() {
        PrimaryMessage::CertificatesRequest(digests, requestor) => {
            assert_eq!(digests, vec![digest.clone()]);
            assert_eq!(requestor, h.core.name);
        }
        _ => panic!("Expected a proposal repair request"),
    }
    // A peer can acknowledge the request yet withhold the actual proposal.
    transport.send(Bytes::from("Ack")).await.unwrap();
    h.core.retry_missing_proposals().await;
    assert_eq!(
        h.core.cancel_handlers[&p.header.round].len(),
        committee().size()
    );
    assert_eq!(h.core.missing_proposals[&digest].1, first_seen);
    let (socket, _) = timeout(Duration::from_secs(2), fallback.accept())
        .await
        .unwrap()
        .unwrap();
    let mut transport = Framed::new(socket, LengthDelimitedCodec::new());
    let wire = timeout(Duration::from_secs(2), transport.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(bincode::deserialize::<PrimaryMessage>(&wire).unwrap(),
        PrimaryMessage::CertificatesRequest(digests, _) if digests == vec![digest])
    );

    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(h.core.missing_proposals.is_empty());
    let requests = h.core.cancel_handlers[&p.header.round].len();
    h.core.retry_missing_proposals().await;
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), requests);
}

#[tokio::test]
async fn missing_proposals_request_immediately_and_stuck_work_cannot_suppress_forever() {
    let mut h = Harness::new("repair_deadline", 0);
    let p = proposal();
    let digest = p.block().digest();
    let vote = votes(&p.header, GrbcPhase::Echo).remove(1);
    h.core.process_grbc_vote(vote.clone()).await.unwrap();
    let peers = committee().size() - 1;
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), 1);
    let first_seen = h.core.missing_proposals[&digest].1;
    h.core.process_grbc_vote(vote).await.unwrap();
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Ready).remove(1))
        .await
        .unwrap();
    assert_eq!(h.core.missing_proposals[&digest].1, first_seen);
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), 1);
    let guard = h.core.in_flight.track(&p.header);
    h.core.retry_missing_proposals().await;
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), 1);
    h.core.missing_proposals.get_mut(&digest).unwrap().1 = Instant::now() - PROPOSAL_REPAIR_GRACE;
    drop(guard);
    let _new_arrival = h.core.in_flight.track(&p.header);
    h.core.retry_missing_proposals().await;
    assert_eq!(h.core.cancel_handlers[&p.header.round].len(), 1 + peers);
}

#[tokio::test]
async fn large_vote_vector_yields_to_stored_headers_and_preserves_remaining_work() {
    let mut h = Harness::new("large_vector_fairness", 0);
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    let mut later = p.clone();
    later.header = crate::common::headers().remove(1);
    let guard = h.core.in_flight.track(&later.header);
    let stored = crate::proposal_processor::prepare_proposal(
        later.clone(),
        committee(),
        &mut h.core.store,
        Some(guard),
    )
    .await
    .unwrap();
    let (tx_stored, rx_stored) = channel(1);
    h.core.rx_proposals = rx_stored;
    let echo = votes(&p.header, GrbcPhase::Echo).remove(1);
    let mut vector = vec![echo; 2 * NETWORK_WORK_PER_TURN];
    vector.push(votes(&later.header, GrbcPhase::Echo).remove(1));
    h.core
        .process_primary_burst(Some(PrimaryMessage::GrbcVoteBatch(
            GrbcVoteBatch::from_votes(vector).unwrap(),
        )))
        .await
        .unwrap();
    assert_eq!(h.core.vote_batch.len(), NETWORK_WORK_PER_TURN + 2);
    tx_stored.send(stored).await.ok().unwrap();
    let (tx_net, rx_net) = channel(1);
    h.core.rx_primaries = rx_net;
    tx_net
        .send(PrimaryMessage::GrbcVote(
            votes(&later.header, GrbcPhase::Ready).remove(1),
        ))
        .await
        .unwrap();
    h.core.process_primary_burst(None).await.unwrap();
    assert!(h.core.proposal_headers.contains_key(&later.header.id));
    assert_eq!(h.core.vote_batch.len(), 2);
    assert_eq!(
        h.core.rx_primaries.len(),
        1,
        "A later frame must not overtake the vector remainder"
    );
    h.core.process_primary_burst(None).await.unwrap();
    assert_eq!(h.core.vote_batch.len(), 0);
    assert_eq!(h.core.rx_primaries.len(), 0);
    assert_eq!(h.core.votes_aggregators[&p.header.id].echo_weight, 2);
    assert_eq!(h.core.votes_aggregators[&later.header.id].echo_weight, 2);
    assert_eq!(h.core.votes_aggregators[&later.header.id].ready_weight, 1);
    assert!(h.core.cancel_handlers.is_empty());
}

#[tokio::test]
async fn proposal_completed_during_a_vote_burst_is_serviced_by_the_next_burst() {
    let mut h = Harness::new("mid_burst_registration", 0);
    let (tx_votes, mut outgoing) = channel(1);
    h.core.tx_votes = tx_votes;
    let p = proposal();
    h.core.process_proposal(p.clone()).await.unwrap();
    h.core
        .process_grbc_vote(votes(&p.header, GrbcPhase::Echo).remove(1))
        .await
        .unwrap();
    let later = Proposal {
        header: crate::common::headers().remove(1),
    };
    let stored = crate::proposal_processor::prepare_proposal(
        later.clone(),
        committee(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    let (tx_stored, rx_stored) = channel(1);
    h.core.rx_proposals = rx_stored;
    let mut events = h.events;
    let producer = tokio::spawn(async move {
        while let Some(event) = events.recv().await {
            if matches!(event, ConsensusMessage::GradeOne(_)) {
                tx_stored.send(stored).await.ok().unwrap();
                break;
            }
        }
        // The first local ECHO fills this queue. Release it only after the
        // stored header arrives, so the READY send orders this race exactly.
        while outgoing.recv().await.is_some() {}
    });
    let vector = vec![votes(&p.header, GrbcPhase::Echo).remove(2); 2 * NETWORK_WORK_PER_TURN];
    tokio::time::timeout(
        Duration::from_secs(5),
        h.core
            .process_primary_burst(Some(PrimaryMessage::GrbcVoteBatch(
                GrbcVoteBatch::from_votes(vector).unwrap(),
            ))),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!h.core.proposal_headers.contains_key(&later.header.id));
    assert_eq!(h.core.vote_batch.len(), NETWORK_WORK_PER_TURN + 1);
    // A proposal arriving after this burst's service point is registered at
    // the next boundary, before processing the remaining votes.
    h.core.process_primary_burst(None).await.unwrap();
    assert!(h.core.proposal_headers.contains_key(&later.header.id));
    assert_eq!(h.core.vote_batch.len(), 1);
    producer.abort();
}

#[tokio::test]
async fn signed_edge_metadata_allows_observation_and_ready_before_strong_parents_finish() {
    let mut h = Harness::new("metadata_before_ready", 0);
    let parents = crate::common::headers();
    let mut p = proposal();
    p.header.round = 2;
    p.header.parents = parents.iter().take(3).map(Header::block_digest).collect();
    for parent in &parents[..3] {
        h.supply_metadata(parent).await;
    }
    resign(&mut p);
    h.core.process_proposal(p.clone()).await.unwrap();
    assert!(
        matches!(h.events.try_recv().unwrap(), ConsensusMessage::Observed(header, _) if header == p.header)
    );
    assert!(h.outgoing().is_empty());
    let echoes = votes(&p.header, GrbcPhase::Echo);
    for i in [1, 1, 2] {
        h.core.process_grbc_vote(echoes[i].clone()).await.unwrap();
    }
    assert!(
        h.grades().is_empty(),
        "Duplicate signer cannot supply quorum"
    );
    h.core.process_grbc_vote(echoes[3].clone()).await.unwrap();
    assert_eq!(h.grades(), vec![1]);
    let outgoing = h.outgoing();
    assert_eq!(outgoing.len(), 1);
    assert_eq!(outgoing[0].phase, GrbcPhase::Ready);
    let ready = votes(&p.header, GrbcPhase::Ready);
    for i in [1, 1] {
        h.core.process_grbc_vote(ready[i].clone()).await.unwrap();
    }
    assert!(!h.core.completed.contains(&p.header.id));
    h.core.process_grbc_vote(ready[2].clone()).await.unwrap();
    assert_eq!(h.grades(), vec![2]);
    assert!(h.core.completed.contains(&p.header.id));
    assert!(parents
        .iter()
        .all(|parent| !h.core.completed.contains(&parent.id)));
    assert!(h.outgoing().is_empty());
    assert!(h._headers.try_recv().is_err());
}

#[tokio::test]
async fn virtual_leader_identity_survives_metadata_only_admission_and_cleanup() {
    let mut h = Harness::new("virtual_leader_metadata", 0);
    let genesis_children = crate::common::headers();
    let leader = *h.core.committee.authorities.keys().nth(1).unwrap();
    let target = genesis_children
        .iter()
        .find(|b| b.author == leader)
        .unwrap();
    for block in &genesis_children {
        h.supply_metadata(block).await;
    }
    let mut parent = proposal();
    parent.header.round = 2;
    parent.header.parents = genesis_children
        .iter()
        .filter(|b| b.author != leader)
        .map(Header::block_digest)
        .collect();
    parent.header.virtual_edges.insert(target.block_digest());
    resign(&mut parent);
    h.supply_metadata(&parent.header).await;
    assert!(h.events.try_recv().is_err());
    // The parent remains cached after the previous round's metadata expires.
    h.core
        .synchronizer
        .edges
        .clean(2, &HashSet::new(), &HashMap::new());
    h.core.process_proposal(parent.clone()).await.unwrap();
    assert!(matches!(h.events.try_recv().unwrap(),
        ConsensusMessage::Observed(header, targets)
            if header == parent.header && targets == vec![target.block_digest()]));
}

#[tokio::test]
async fn unfinished_weak_and_virtual_edges_do_not_delay_child_echo() {
    let (mut h, template) = completed_parent_fixture("nongating_edge_types").await;
    let older = crate::common::headers().pop().unwrap();
    h.supply_metadata(&older).await;
    let mut second = Vec::new();
    for header in crate::common::headers() {
        let mut p = Proposal { header };
        p.header.round = 2;
        p.header.parents = template.header.parents.clone();
        resign(&mut p);
        if second.len() < 3 {
            finish_locally(&mut h, &p.header).await;
        } else {
            h.supply_metadata(&p.header).await;
        }
        second.push(p.header);
    }
    h.outgoing();
    h.grades();
    let mut child = proposal();
    child.header.round = 3;
    child.header.parents = second.iter().take(3).map(Header::block_digest).collect();
    child.header.weak_edges.insert(older.block_digest());
    child.header.virtual_edges.insert(second[3].block_digest());
    resign(&mut child);
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(
        matches!(h.events.try_recv().unwrap(), ConsensusMessage::Observed(header, _) if header == child.header)
    );
    let emitted = h.outgoing();
    assert_eq!(emitted.len(), 1);
    assert_eq!(emitted[0].id, child.header.id);
    assert_eq!(emitted[0].phase, GrbcPhase::Echo);
    assert!(!h.core.completed.contains(&older.id));
    assert!(!h.core.completed.contains(&second[3].id));
}

#[tokio::test]
async fn consensus_requested_old_header_is_observed_without_reopening_grbc() {
    let mut h = Harness::new("old_header_recovery", 0);
    let proposal = proposal();
    let stored = crate::proposal_processor::prepare_proposal(
        proposal.clone(),
        committee(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    h.core.gc_round = proposal.header.round + 1;
    h.core
        .synchronizer
        .edges
        .request_recovery(&proposal.block().digest());
    h.core.process_stored_proposal(stored).await.unwrap();

    assert!(matches!(
        h.events.try_recv().unwrap(),
        ConsensusMessage::Recovered(header, _) if header == proposal.header
    ));
    assert!(h.events.try_recv().is_err());
    assert!(!h.core.proposal_headers.contains_key(&proposal.header.id));
    assert!(!h.core.validated.contains(&proposal.header.id));
    assert!(!h.core.completed.contains(&proposal.header.id));
    assert!(h.core.last_voted.is_empty());
    assert!(h.core.last_ready.is_empty());
    assert!(h.outgoing().is_empty());
    assert!(!h
        .core
        .synchronizer
        .edges
        .recovery_requested(&proposal.block().digest()));
}

#[tokio::test]
async fn old_recovery_requests_missing_signed_ancestors_recursively() {
    let mut h = Harness::new("old_recovery_ancestors", 0);
    let ancestors = crate::common::headers();
    let mut root = proposal();
    root.header.round = 2;
    root.header.parents = ancestors
        .iter()
        .take(3)
        .map(|header| {
            Proposal {
                header: header.clone(),
            }
            .block()
            .digest()
        })
        .collect();
    resign(&mut root);

    let stored = crate::proposal_processor::prepare_proposal(
        root.clone(),
        committee(),
        &mut h.core.store,
        None,
    )
    .await
    .unwrap();
    let root_digest = root.block().digest();
    let ancestor_digests: Vec<_> = root.header.parents.iter().cloned().collect();
    h.core.gc_round = 3;
    h.core.synchronizer.edges.request_recovery(&root_digest);
    h.core.process_stored_proposal(stored).await.unwrap();

    assert!(h.core.pending_headers.contains_key(&root_digest));
    assert!(h.core.synchronizer.edges.recovery_requested(&root_digest));
    for digest in ancestor_digests {
        assert!(
            h.core.synchronizer.edges.recovery_requested(&digest),
            "a missing signed ancestor must be eligible for exact-digest recovery"
        );
    }
    assert!(h.events.try_recv().is_err());
    assert!(h.outgoing().is_empty());
}

#[tokio::test]
async fn core_reads_all_twenty_missing_parents_before_the_first_reply() {
    use rand::{rngs::StdRng, SeedableRng};
    use store::StoreCommand;
    use tokio::time::timeout;

    let mut c = committee();
    let authority = c.authorities.values().next().unwrap().clone();
    let mut rng = StdRng::from_seed([1; 32]);
    while c.size() < 20 {
        c.authorities
            .insert(crypto::generate_keypair(&mut rng).0, authority.clone());
    }
    let mut h = Harness::with_committee("twenty_parent_reads", 0, c);
    let mut child = proposal();
    child.header.round = 2;
    child.header.parents = (0..20).map(|i| Digest([i; 32])).collect();
    resign(&mut child);
    let expected: HashSet<_> = child
        .header
        .parents
        .iter()
        .map(proposal_header_key)
        .collect();
    let (db, mut commands) = channel(32);
    h.core.store = Store::from_channel(db);
    let (tx, rx) = channel(1);
    h.core.rx_proposals = rx;
    let mut core = h.core;
    let task = tokio::spawn(async move { core.run().await });
    tx.send(StoredProposalHeader::Stored(child.header, None))
        .await
        .ok()
        .unwrap();
    let mut held = HashMap::new();
    timeout(Duration::from_secs(3), async {
        while held.len() < expected.len() {
            match commands.recv().await.unwrap() {
                StoreCommand::Read(key, reply) => {
                    assert!(expected.contains(&key));
                    assert!(held.insert(key, reply).is_none());
                }
                _ => panic!("Unexpected command before disk replies"),
            }
        }
    })
    .await
    .expect("did not dispatch one read per missing parent");
    assert!(h.events.try_recv().is_err());
    task.abort();
    let _ = task.await;
}

#[tokio::test]
async fn delayed_disk_parent_allows_same_and_other_round_headers_to_progress() {
    use store::StoreCommand;
    use tokio::time::timeout;

    let mut h = Harness::new("overlapping_disk_parents", 0);
    let parents = crate::common::headers();
    for p in &parents[..2] {
        h.supply_metadata(p).await;
    }
    let child = |author: usize, third: usize| {
        let mut proposal = Proposal {
            header: parents[author].clone(),
        };
        proposal.header.round = 2;
        proposal.header.parents = [0, 1, third]
            .iter()
            .map(|i| parents[*i].block_digest())
            .collect();
        resign(&mut proposal);
        proposal.header
    };
    let slow = child(0, 2);
    let sibling = child(1, 2);
    let fast = child(2, 3);
    let other_round = parents[0].clone();
    let (tx_db, mut rx_db) = channel(100);
    h.core.store = Store::from_channel(tx_db);
    let (tx, rx) = channel(10);
    h.core.rx_proposals = rx;
    let mut core = h.core;
    let task = tokio::spawn(async move { core.run().await });

    tx.send(StoredProposalHeader::Stored(slow.clone(), None))
        .await
        .ok()
        .unwrap();
    let delayed = match timeout(Duration::from_secs(3), rx_db.recv())
        .await
        .unwrap()
        .unwrap()
    {
        StoreCommand::Read(key, reply) => {
            assert_eq!(key, proposal_header_key(&parents[2].block_digest()));
            reply
        }
        _ => panic!("Expected the first child's missing parent"),
    };
    for header in [&sibling, &fast, &other_round] {
        tx.send(StoredProposalHeader::Stored(header.clone(), None))
            .await
            .ok()
            .unwrap();
    }
    // Keep the first read unresolved while serving the independent disk hit.
    // Genesis-parent ECHO persistence can enqueue writes while this lookup runs.
    timeout(Duration::from_secs(3), async {
        loop {
            match rx_db.recv().await.unwrap() {
                StoreCommand::Read(key, reply) => {
                    assert_eq!(key, proposal_header_key(&parents[3].block_digest()));
                    reply
                        .send(Ok(Some(bincode::serialize(&parents[3]).unwrap())))
                        .unwrap();
                    break;
                }
                StoreCommand::Write(..) => {}
                _ => panic!("Unexpected store command"),
            }
        }
    })
    .await
    .expect("the independent disk read was blocked");
    let mut observed = HashSet::new();
    for _ in 0..2 {
        match timeout(Duration::from_secs(3), h.events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ConsensusMessage::Observed(header, _) => {
                assert!(observed.insert(header.id));
            }
            _ => panic!("Expected independent headers"),
        }
    }
    assert!(observed.contains(&fast.id) && observed.contains(&other_round.id));
    delayed
        .send(Ok(Some(bincode::serialize(&parents[2]).unwrap())))
        .unwrap();
    for _ in 0..2 {
        match timeout(Duration::from_secs(3), h.events.recv())
            .await
            .unwrap()
            .unwrap()
        {
            ConsensusMessage::Observed(header, _) => {
                assert!(observed.insert(header.id));
            }
            _ => panic!("Expected both children of the shared parent"),
        }
    }
    assert!(observed.contains(&slow.id) && observed.contains(&sibling.id));
    task.abort();
    let _ = task.await;
    while let Ok(cmd) = rx_db.try_recv() {
        match cmd {
            StoreCommand::Write(..) => {}
            StoreCommand::Read(key, _) => assert!(
                parents
                    .iter()
                    .any(|p| key == EchoParents::marker(&p.block_digest())),
                "only local FINISH-marker lookups may follow the two header reads"
            ),
            _ => panic!("Unexpected store command"),
        }
    }
}

#[tokio::test]
async fn old_disk_metadata_recovers_across_rounds_and_gc() {
    let mut h = Harness::new("disk_metadata_gc", 0);
    let mut row = crate::common::headers();
    row.truncate(3);
    for round in 1..=2 {
        for header in &row {
            crate::proposal_store::store_verified_proposal(&mut h.core.store, header.clone())
                .await
                .unwrap();
        }
        let parents: BTreeSet<_> = row.iter().map(Header::block_digest).collect();
        for header in &mut row {
            let mut next = Proposal {
                header: header.clone(),
            };
            next.header.round = round + 1;
            next.header.parents = parents.clone();
            resign(&mut next);
            *header = next.header;
        }
    }

    let root = row.remove(0);
    let digest = root.block_digest();
    h.core.gc_round = 4;
    h.core.synchronizer.edges.request_recovery(&digest);
    h.core.process_received_header(root.clone()).await.unwrap();
    assert!(h.core.pending_headers.contains_key(&digest));
    assert_eq!(h.core.queued_parent_reads.len(), 3);
    let wake = h.core.synchronizer.edges.wake.clone();
    tokio::time::timeout(Duration::from_secs(3), async {
        while h.core.pending_headers.contains_key(&digest) {
            h.core.start_parent_reads();
            tokio::select! {
                Some(result) = h.core.parent_reads.join_next(), if !h.core.parent_reads.is_empty() => {
                    let (parent, read) = result.unwrap();
                    // The root's ongoing structural check must pin ancestors whose
                    // individual recovery leases have already been released.
                    h.core.synchronizer.edges.finish_recovery(&parent);
                    h.core.finish_parent_read(parent, read).await.unwrap();
                }
                _ = wake.notified() => h.core.resume_metadata_waiters().await.unwrap(),
            }
            h.core.clean_edge_metadata(4);
        }
    }).await.expect("root recovery stalled after disk reads and metadata notifications");
    assert!(
        matches!(h.events.try_recv().unwrap(), ConsensusMessage::Recovered(header, _) if header == root)
    );
    assert!(h.events.try_recv().is_err());
    assert!(h.outgoing().is_empty());
    assert!(h.core.pending_headers.is_empty());
}

#[tokio::test]
async fn missing_signed_parent_metadata_defers_only_that_header_until_repair() {
    let mut h = Harness::new("metadata_repair", 0);
    let parents = crate::common::headers();
    let mut child = proposal();
    child.header.round = 2;
    child.header.parents = parents
        .iter()
        .take(3)
        .map(|parent| {
            Proposal {
                header: parent.clone(),
            }
            .block()
            .digest()
        })
        .collect();
    resign(&mut child);
    let child_digest = child.block().digest();
    assert!(h.core.synchronizer.edges.request_if_missing(&child_digest));
    h.core.process_proposal(child.clone()).await.unwrap();
    assert!(h.core.synchronizer.edges.requested(&child_digest));
    assert!(h.core.synchronizer.edges.take_arrivals().is_empty());
    assert!(!h.core.proposal_headers.contains_key(&child.header.id));
    assert!(h.outgoing().is_empty());
    assert!(h.events.try_recv().is_err());

    for parent in parents.iter().take(2) {
        h.supply_metadata(parent).await;
    }
    h.core.resume_metadata_waiters().await.unwrap();
    assert!(h.outgoing().is_empty());

    h.supply_metadata(&parents[2]).await;
    h.core.resume_metadata_waiters().await.unwrap();
    assert!(h.core.proposal_headers.contains_key(&child.header.id));
    assert_eq!(
        h.core.synchronizer.edges.take_arrivals(),
        vec![child_digest]
    );
    assert!(
        h.outgoing().is_empty(),
        "Signed metadata resolves Observed while ECHO waits for local FINISH"
    );
    assert!(
        matches!(h.events.try_recv().unwrap(), ConsensusMessage::Observed(header, _) if header == child.header)
    );
}

#[tokio::test]
async fn accepted_parent_quorum_advances_without_commit_feedback() {
    let mut h = Harness::new("accepted_advance", 0);
    let mut blocks = Vec::new();
    for (author, _) in keys().into_iter().take(3) {
        let mut p = proposal();
        p.header.author = author;
        resign(&mut p);
        crate::proposal_store::store_verified_proposal(&mut h.core.store, p.header.clone())
            .await
            .unwrap();
        blocks.push(p.block());
    }
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(blocks[..2].to_vec()))
        .await
        .unwrap();
    assert!(
        h._parents.try_recv().is_err(),
        "Two accepted authors are below quorum"
    );
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(vec![blocks[0].clone()]))
        .await
        .unwrap();
    assert!(
        h._parents.try_recv().is_err(),
        "Duplicate accepted block cannot supply quorum"
    );
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(vec![blocks[2].clone()]))
        .await
        .unwrap();
    let (parents, weak, virtual_edges, round) = h._parents.try_recv().unwrap();
    assert_eq!(round, 1);
    assert_eq!(parents.len(), 3);
    assert!(weak.is_empty());
    assert!(virtual_edges.is_empty());
    assert_eq!(round_notifications(&mut h), vec![(None, 2)]);
}

#[tokio::test]
async fn grade_two_jump_forwards_only_a_same_round_finish_quorum() {
    let mut h = Harness::new("grade_two_jump", 0);
    let authors = keys();
    let round_one: Vec<_> = crate::common::headers()
        .into_iter()
        .map(|header| Proposal { header })
        .collect();
    for block in &round_one[..3] {
        finish_locally(&mut h, &block.header).await;
    }
    assert!(
        h._parents.try_recv().is_err(),
        "Ordinary round advancement still requires formal admission"
    );
    assert!(round_notifications(&mut h).is_empty());
    let mut round_two = Vec::new();
    for (author, _) in &authors {
        let mut p = proposal();
        p.header.author = *author;
        p.header.round = 2;
        p.header.parents = round_one[..3].iter().map(|b| b.block().digest()).collect();
        resign(&mut p);
        round_two.push(p);
    }
    // A single accepted round-2 author is not part of the three distinct
    // FINISH authors below. Combining formal admission with two FINISHes
    // would incorrectly produce a jump one author early.
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(vec![round_two[0].block()]))
        .await
        .unwrap();
    for block in &round_two[1..3] {
        finish_locally(&mut h, &block.header).await;
    }
    h.core
        .process_certificate(round_two[1].block())
        .await
        .unwrap();
    assert!(
        h._parents.try_recv().is_err(),
        "An accepted-only author or duplicate FINISH cannot complete a FINISH quorum"
    );
    finish_locally(&mut h, &round_two[3].header).await;
    let (strong, weak, virtual_edges, parent_round) = h
        ._parents
        .try_recv()
        .expect("Round 2 FINISH quorum must jump directly to proposal round 3");
    let expected: std::collections::BTreeSet<_> =
        round_two[1..].iter().map(|b| b.block().digest()).collect();
    assert_eq!(parent_round, 2);
    assert_eq!(strong.len(), expected.len());
    assert_eq!(
        strong
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>(),
        expected
    );
    assert!(weak
        .iter()
        .chain(&virtual_edges)
        .all(|d| !expected.contains(d)));
    assert!(!strong.contains(&round_two[0].block().digest()));
    assert_eq!(round_notifications(&mut h), vec![(Some(1), 3)]);

    // A delayed older formal quorum cannot make the proposer go backwards.
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(
            round_one[..3].iter().map(Proposal::block).collect(),
        ))
        .await
        .unwrap();
    assert!(h._parents.try_recv().is_err());
    assert_eq!(h.core.parent_round, 2);

    h.core
        .process_consensus_command(ConsensusCommand::Accepted(
            round_two[1..3].iter().map(Proposal::block).collect(),
        ))
        .await
        .unwrap();
    let (_, _, _, refreshed_round) = h._parents.try_recv().unwrap();
    assert_eq!(refreshed_round, 2);
    assert!(
        round_notifications(&mut h).is_empty(),
        "A same-round refresh cannot advance ABA twice"
    );

    // Feed Core's actual jump message into a proposer that has only signed round 1.
    let (name, secret) = keys().remove(0);
    let (tx_parents, rx_parents) = channel(1);
    let (_tx_batches, rx_batches) = channel(1);
    let (tx_headers, mut rx_headers) = channel(1);
    crate::proposer::Proposer::spawn(
        name,
        &committee(),
        SignatureService::new(secret),
        1_000,
        20,
        rx_parents,
        rx_batches,
        tx_headers,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), rx_headers.recv())
            .await
            .unwrap()
            .unwrap()
            .round,
        1
    );
    tx_parents
        .send((strong, weak, virtual_edges, parent_round))
        .await
        .unwrap();
    let next = tokio::time::timeout(Duration::from_secs(5), rx_headers.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(next.round, 3, "No local round-2 proposal is needed");
    assert_eq!(next.parents, expected);
    assert_eq!(next.author, name);
    next.verify(&committee()).unwrap();
}

#[tokio::test]
async fn missing_worker_batches_are_repaired_before_echo_without_blocking_other_proposals() {
    use crate::payload_receiver::PayloadReceiver;
    use crate::primary::PrimaryWorkerMessage;
    use futures::StreamExt;
    use tokio::net::TcpListener;
    use tokio::time::{timeout, Duration};
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    use crate::header_waiter::HeaderWaiter;
    use crate::proposal_processor::spawn_proposal_processors;

    let h = Harness::new("worker_receipts", 0);
    let mut core = h.core;
    let mut storage = core.store.clone();
    let mut c = core.committee.as_ref().clone();
    let worker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    c.authorities
        .get_mut(&core.name)
        .unwrap()
        .workers
        .get_mut(&0)
        .unwrap()
        .primary_to_worker = worker.local_addr().unwrap();

    let (tx_remote, remote) = channel(8);
    let (tx_receipts, receipts) = channel(8);
    let (tx_stored, stored) = channel(8);
    let tx_stored = CoreHeaderSender::new(tx_stored, None);
    let (tx_loopback, loopback) = channel(8);
    let tracker = core.in_flight.clone();
    PayloadReceiver::spawn(storage.clone(), receipts);
    crate::proposal_processor::spawn_repaired_headers(storage.clone(), loopback, tx_stored.clone());
    spawn_proposal_processors(
        core.name,
        c.clone(),
        storage.clone(),
        core.consensus_round.clone(),
        50,
        remote,
        core.synchronizer.clone(),
        channel(1).1,
        tx_stored,
        tracker.clone(),
    );
    HeaderWaiter::spawn(
        core.name,
        c,
        storage.clone(),
        core.consensus_round.clone(),
        50,
        10_000,
        3,
        h._headers,
        tx_loopback,
    );
    core.rx_proposals = stored;
    let run = tokio::spawn(async move { core.run().await });
    let mut outgoing = h.outgoing;

    let mut delayed = proposal();
    let first = Digest([41; 32]);
    let second = Digest([42; 32]);
    delayed.header.payload.insert(first.clone(), 0);
    delayed.header.payload.insert(second.clone(), 0);
    resign(&mut delayed);
    let ready = crate::common::headers().remove(1);
    for header in [&delayed.header, &delayed.header, &ready] {
        tx_remote
            .send((header.clone(), tracker.track(header)))
            .await
            .unwrap();
    }

    timeout(Duration::from_secs(5), async {
        let (socket, _) = worker.accept().await.unwrap();
        let mut frames = Framed::new(socket, LengthDelimitedCodec::new());
        let request = frames.next().await.unwrap().unwrap();
        match bincode::deserialize(&request).unwrap() {
            PrimaryWorkerMessage::Synchronize(mut missing, author) => {
                missing.sort();
                assert_eq!(missing, vec![first.clone(), second.clone()]);
                assert_eq!(author, delayed.header.author);
            }
            _ => panic!("Expected a request at the local worker"),
        }

        let votes = outgoing.recv().await.unwrap().votes;
        assert_eq!(votes.len(), 1);
        assert_eq!((votes[0].phase, &votes[0].id), (GrbcPhase::Echo, &ready.id));

        tx_receipts.send((first, 0)).await.unwrap();
        tx_receipts.send((second.clone(), 1)).await.unwrap();
        storage
            .notify_read(worker_batch_key(&second, 1))
            .await
            .unwrap();
        assert!(timeout(Duration::from_millis(40), outgoing.recv())
            .await
            .is_err());
        let marker = proposal_header_key(&delayed.block().digest());
        assert!(storage.read(marker.clone()).await.unwrap().is_none());

        tx_receipts.send((second.clone(), 0)).await.unwrap();
        tx_receipts.send((second, 0)).await.unwrap();
        let votes = outgoing.recv().await.unwrap().votes;
        assert_eq!(votes.len(), 1);
        assert_eq!(
            (votes[0].phase, &votes[0].id),
            (GrbcPhase::Echo, &delayed.header.id)
        );
        assert_eq!(
            storage.read(marker).await.unwrap().unwrap(),
            bincode::serialize(&delayed.header).unwrap()
        );
        assert!(timeout(Duration::from_millis(40), outgoing.recv())
            .await
            .is_err());
    })
    .await
    .unwrap();
    run.abort();
}

#[tokio::test]
async fn metadata_arrival_suppresses_redundant_proposal_repair_while_awaiting_payload() {
    let mut h = Harness::new("awaiting_payload_suppresses_repair", 0);
    let p = proposal();
    let digest = p.block().digest();
    let echoes = votes(&p.header, GrbcPhase::Echo);
    let readies = votes(&p.header, GrbcPhase::Ready);

    // First vote arrives before the header: Core records it as missing and requests repair.
    h.core.process_grbc_vote(echoes[1].clone()).await.unwrap();
    assert!(h.core.missing_proposals.contains_key(&digest));
    let initial_requests = h.core.cancel_handlers.get(&p.header.round).map_or(0, Vec::len);
    assert_eq!(initial_requests, 1);

    // Authenticated metadata arrives (header is now in HeaderWaiter awaiting local worker batches).
    h.supply_metadata(&p.header).await;
    assert!(!h.core.missing_proposals.contains_key(&digest));
    assert_eq!(
        h.core.awaiting_payload.get(&digest).map(|hdr| hdr.round),
        Some(p.header.round)
    );

    // Additional votes and repair retries must buffer votes without re-requesting the header.
    h.core.process_grbc_vote(echoes[2].clone()).await.unwrap();
    h.core.process_grbc_vote(readies[1].clone()).await.unwrap();
    h.core.process_grbc_vote(readies[2].clone()).await.unwrap();
    h.core.retry_missing_proposals().await;
    assert!(h.core.missing_proposals.is_empty());
    assert_eq!(
        h.core.cancel_handlers.get(&p.header.round).map_or(0, Vec::len),
        initial_requests
    );

    // Once worker receipts arrive and Stored(header) enters Core, buffered votes advance GRBC.
    h.core
        .process_stored_proposal(StoredProposalHeader::Stored(p.header.clone(), None))
        .await
        .unwrap();
    assert!(!h.core.awaiting_payload.contains_key(&digest));
    assert_eq!(h.grades(), vec![1, 2]);
}

#[tokio::test]
async fn local_votes_stay_in_memory_and_completion_writes_compact_marker() {
    use crate::messages::local_votes_key;

    let mut h = Harness::new("compact_primary_writes", 0);
    let p = proposal();
    let digest = p.block().digest();
    h.core.process_proposal(p.clone()).await.unwrap();
    for vote in votes(&p.header, GrbcPhase::Ready).into_iter().skip(1).take(2) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }
    assert_eq!(h.grades(), vec![1, 2]);

    // Local votes are served from shared memory without writing local_votes_key to RocksDB.
    let cached = h.core.shared_local_votes.get(&digest).unwrap();
    assert_eq!(cached.len(), 2);
    assert!(h
        .core
        .store
        .read(local_votes_key(&digest))
        .await
        .unwrap()
        .is_none());

    // Completion writes only the 1-byte completion marker to RocksDB; EchoParents finish
    // tracking stays in memory without writing EchoParents::marker to RocksDB.
    assert_eq!(
        h.core.store.read(digest.to_vec()).await.unwrap(),
        Some(vec![1])
    );
    assert!(h.core.echo_parents.is_finished(&digest));
    assert!(h
        .core
        .store
        .read(EchoParents::marker(&digest))
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn historical_weak_edge_hits_position_history_without_recursive_disk_reads() {
    let mut h = Harness::new("weak_edge_position_history", 0);
    let r1: Vec<_> = crate::common::headers()
        .into_iter()
        .take(3)
        .map(|header| Proposal { header })
        .collect();
    for p in &r1 {
        h.core.process_proposal(p.clone()).await.unwrap();
    }
    let old_weak_target = r1[0].block().digest();
    let r1_digests: BTreeSet<_> = r1.iter().map(|p| p.block().digest()).collect();
    let mut r2 = Vec::new();
    for (author, _) in keys().into_iter().take(3) {
        let mut p = proposal();
        p.header.author = author;
        p.header.round = 2;
        p.header.parents = r1_digests.clone();
        resign(&mut p);
        h.core.process_proposal(p.clone()).await.unwrap();
        r2.push(p);
    }

    // GC round 1 out of active `positions` (gc_round = 2), leaving only bounded position_history.
    h.core
        .consensus_round
        .store(h.core.gc_depth + 2, Ordering::Relaxed);
    h.core.cleanup();
    assert_eq!(h.core.gc_round, 2);

    // Round-3 header has a weak edge pointing to the GC'd round-1 block.
    let mut r3 = proposal();
    r3.header.round = 3;
    r3.header.parents = r2.iter().map(|p| p.block().digest()).collect();
    r3.header.weak_edges = std::iter::once(old_weak_target).collect();
    resign(&mut r3);

    h.core.process_proposal(r3.clone()).await.unwrap();
    assert!(
        h.core.queued_parent_reads.is_empty(),
        "Verified round-1 weak edge must hit position_history without disk reads"
    );
    assert!(h.core.pending_headers.is_empty());
    assert!(h.core.proposal_headers.contains_key(&r3.header.id));
}

#[tokio::test]
async fn retry_edge_metadata_skips_awaiting_payload_and_respects_cooldown() {
    let mut h = Harness::new("edge_retry_skip_awaiting", 0);
    let r1: Vec<_> = crate::common::headers()
        .into_iter()
        .take(3)
        .map(|header| Proposal { header })
        .collect();
    // Put r1[0] into awaiting_payload (authenticated header already local, waiting on worker batch),
    // and leave r1[1] completely missing so r2 must wait on r1[1].
    let mut r2 = proposal();
    r2.header.round = 2;
    r2.header.parents = r1.iter().map(|p| p.block().digest()).collect();
    resign(&mut r2);

    h.core.process_proposal(r2.clone()).await.unwrap();
    // Simulate parent disk reads finishing with miss for r1[0] and r1[1], while r1[0] is in awaiting_payload.
    h.core.scheduled_parent_reads.clear();
    h.core
        .awaiting_payload
        .insert(r1[0].block().digest(), r1[0].header.clone());
    h.core.cancel_handlers.clear();

    h.core.retry_edge_metadata();
    let first_burst = h.core.cancel_handlers.get(&2).map_or(0, Vec::len);
    assert!(first_burst > 0, "Missing non-awaiting parent must be requested");
    assert!(
        !h.core.edge_retry_at.contains_key(&r1[0].block().digest()),
        "Digest already in awaiting_payload must not be retried via edge metadata repair"
    );
    assert!(h.core.edge_retry_at.contains_key(&r1[1].block().digest()));

    // Immediate second tick within cooldown must not send duplicate requests.
    h.core.retry_edge_metadata();
    assert_eq!(
        h.core.cancel_handlers.get(&2).map_or(0, Vec::len),
        first_burst
    );
}

#[tokio::test]
async fn leader_request_falls_back_to_leader_history_after_gc() {
    let mut h = Harness::new("leader_history_after_gc", 0);
    let p = proposal();
    let digest = p.block().digest();
    let author = p.header.author;
    let round = p.header.round;
    h.core.process_proposal(p.clone()).await.unwrap();
    for vote in votes(&p.header, GrbcPhase::Ready).into_iter().skip(1).take(2) {
        h.core.process_grbc_vote(vote).await.unwrap();
    }

    // Advance GC well past round 1 so proposal_headers and grade_one_certificates are purged.
    h.core
        .consensus_round
        .store(h.core.gc_depth + 10, Ordering::Relaxed);
    h.core.cleanup();
    assert!(h.core.proposal_headers.is_empty());
    assert!(h.core.grade_one_certificates.is_empty());

    let requestor = keys()[1].0;
    h.core
        .process_leader_request(round, author, requestor)
        .await
        .unwrap();
    match h._repairs.try_recv().unwrap() {
        crate::helper::RepairRequest::Proposals(digests, to) => {
            assert_eq!(digests, vec![digest]);
            assert_eq!(to, requestor);
        }
        _ => panic!("Expected historical leader RepairRequest::Proposals"),
    }
}

#[tokio::test]
async fn certified_ready_quorum_fast_forwards_straggler_via_proposer_jump() {
    let mut h = Harness::new("certified_fast_forward", 0);
    // Construct 3 round-3 headers referencing fake missing round-2 parents (never delivered to straggler).
    let missing_r2: BTreeSet<Digest> = [Digest([21; 32]), Digest([22; 32]), Digest([23; 32])]
        .iter()
        .cloned()
        .collect();
    let mut r3_proposals = Vec::new();
    for (author, _) in keys().into_iter().take(3) {
        let mut p = proposal();
        p.header.author = author;
        p.header.round = 3;
        p.header.parents = missing_r2.clone();
        resign(&mut p);
        r3_proposals.push(p);
    }

    // Straggler at parent_round = 0 receives Metadata (payload still syncing in worker) + 2f+1 READY votes.
    for p in &r3_proposals {
        h.supply_metadata(&p.header).await;
        for vote in votes(&p.header, GrbcPhase::Ready).into_iter().take(3) {
            h.core.process_grbc_vote(vote).await.unwrap();
        }
    }

    // Without round-2 parents or local worker batches, straggler must immediately jump to round 4!
    assert_eq!(h.core.parent_round, 3);
    let mut saw_jump = false;
    while let Ok(event) = h.events.try_recv() {
        if let ConsensusMessage::ProposerJump { from, to } = event {
            assert_eq!(from, 1);
            assert_eq!(to, 4);
            saw_jump = true;
        }
    }
    assert!(saw_jump, "Expected ProposerJump from round 1 to round 4");
    assert!(
        h.core.pending_headers.is_empty(),
        "Certified tip headers must be removed from pending_headers so round-2 ancestors are not chased"
    );
    // And local Consensus GradeOne/GradeTwo must NOT be emitted until Stored(header) arrives.
    assert!(h.core.proposal_headers.is_empty());

    // Once Stored(header) arrives in the background, it admits immediately using certified edge metadata.
    let first = &r3_proposals[0];
    h.core
        .process_stored_proposal(StoredProposalHeader::Stored(first.header.clone(), None))
        .await
        .unwrap();
    assert!(h.core.proposal_headers.contains_key(&first.header.id));
    assert_eq!(h.grades(), vec![1, 2]);
}

#[tokio::test]
async fn sync_tip_request_returns_highest_quorum_round_and_ready_votes() {
    use futures::StreamExt as _;
    use tokio::net::TcpListener;
    use tokio::time::timeout;
    use tokio_util::codec::{Framed, LengthDelimitedCodec};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let requestor_addr = listener.local_addr().unwrap();
    let requestor = keys()[1].0;
    let mut c = committee();
    c.authorities
        .get_mut(&requestor)
        .unwrap()
        .primary
        .primary_to_primary = requestor_addr;

    let mut h = Harness::with_committee("sync_tip_response", 0, c);
    let r1: Vec<_> = crate::common::headers()
        .into_iter()
        .take(3)
        .map(|header| Proposal { header })
        .collect();
    for p in &r1 {
        h.core.process_proposal(p.clone()).await.unwrap();
        for vote in votes(&p.header, GrbcPhase::Ready).into_iter().skip(1).take(2) {
            h.core.process_grbc_vote(vote).await.unwrap();
        }
    }
    let r1_digests: BTreeSet<_> = r1.iter().map(|p| p.block().digest()).collect();
    let mut r2_blocks = Vec::new();
    for (author, _) in keys().into_iter().take(3) {
        let mut p = proposal();
        p.header.author = author;
        p.header.round = 2;
        p.header.parents = r1_digests.clone();
        resign(&mut p);
        h.core.process_proposal(p.clone()).await.unwrap();
        for vote in votes(&p.header, GrbcPhase::Ready).into_iter().skip(1).take(2) {
            h.core.process_grbc_vote(vote).await.unwrap();
        }
        r2_blocks.push(p.block());
    }
    h.core
        .process_consensus_command(ConsensusCommand::Accepted(r2_blocks.clone()))
        .await
        .unwrap();

    // Straggler at round 0 asks for tip -> peer replies with round 2 digests + its local READY votes.
    h.core
        .process_primary_message(PrimaryMessage::SyncTipRequest(0, requestor))
        .await
        .unwrap();
    let (socket, _) = timeout(Duration::from_secs(2), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut stream = Framed::new(socket, LengthDelimitedCodec::new());
    let wire = timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match bincode::deserialize::<PrimaryMessage>(&wire).unwrap() {
        PrimaryMessage::SyncTipResponse(tip_round, digests, ready_votes) => {
            assert_eq!(tip_round, 2);
            assert_eq!(digests.len(), 3);
            assert_eq!(ready_votes.len(), 3);
            assert!(ready_votes.iter().all(|v| v.phase == GrbcPhase::Ready));
        }
        other => panic!("Expected SyncTipResponse, got {:?}", other),
    }
}

#[tokio::test]
async fn fetch_blocks_and_parent_finish_retries_skip_awaiting_payload_headers() {
    let mut h = Harness::new("fetch_blocks_skip_awaiting", 0);
    let p = proposal();
    let digest = p.block().digest();
    h.supply_metadata(&p.header).await;
    assert!(h.core.awaiting_payload.contains_key(&digest));
    h.core.cancel_handlers.clear();

    // Consensus FetchBlocks for a block already in awaiting_payload must NOT send CertificatesRequest.
    h.core
        .process_consensus_command(ConsensusCommand::FetchBlocks(
            p.header.round,
            vec![digest.clone()],
        ))
        .await
        .unwrap();
    assert!(
        h.core.cancel_handlers.is_empty(),
        "FetchBlocks must not re-request headers already awaiting worker payload"
    );
    assert!(h.core.synchronizer.edges.recovery_requested(&digest));
}
