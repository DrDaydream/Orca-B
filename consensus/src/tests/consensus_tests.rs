// Copyright(C) Facebook, Inc. and its affiliates.
use super::*;
use config::{Authority, PrimaryAddresses};
use crypto::{generate_keypair, SecretKey};
use primary::Header;
use rand::rngs::StdRng;
use rand::SeedableRng as _;
use std::collections::{BTreeSet, HashSet, VecDeque};
use tokio::sync::mpsc::{channel, Sender};

async fn deliver(tx: &Sender<ConsensusMessage>, certificate: Certificate) {
    let entered_round = certificate.round() + 1;
    tx.send(ConsensusMessage::GradeOne(certificate.clone()))
        .await
        .unwrap();
    tx.send(ConsensusMessage::GradeTwo(certificate))
        .await
        .unwrap();
    tx.send(ConsensusMessage::RoundAdvanced(entered_round))
        .await
        .unwrap();
}

fn spawn_aba_network(
    mut rx: tokio::sync::mpsc::Receiver<ConsensusCommand>,
    tx: Sender<ConsensusMessage>,
    authorities: Vec<PublicKey>,
) {
    tokio::spawn(async move {
        while let Some(command) = rx.recv().await {
            if let ConsensusCommand::AbaBroadcast(batch) = command {
                for bytes in batch {
                    for authority in &authorities {
                        tx.send(ConsensusMessage::Aba(*authority, bytes.clone()))
                            .await
                            .unwrap();
                    }
                }
            }
        }
    });
}

// Fixture
fn keys() -> Vec<(PublicKey, SecretKey)> {
    let mut rng = StdRng::from_seed([0; 32]);
    (0..4).map(|_| generate_keypair(&mut rng)).collect()
}

// Fixture
pub fn mock_committee() -> Committee {
    Committee {
        authorities: keys()
            .iter()
            .map(|(id, _)| {
                (
                    *id,
                    Authority {
                        stake: 1,
                        primary: PrimaryAddresses {
                            primary_to_primary: "0.0.0.0:0".parse().unwrap(),
                            aba_to_aba: "0.0.0.0:0".parse().unwrap(),
                            worker_to_primary: "0.0.0.0:0".parse().unwrap(),
                        },
                        workers: HashMap::default(),
                    },
                )
            })
            .collect(),
    }
}

// Fixture
fn mock_certificate(
    origin: PublicKey,
    round: Round,
    parents: BTreeSet<Digest>,
) -> (Digest, Certificate) {
    let certificate = Certificate {
        header: Header {
            author: origin,
            round,
            parents,
            ..Header::default()
        },
        ..Certificate::default()
    };
    (certificate.digest(), certificate)
}

// Creates one certificate per authority starting and finishing at the specified rounds (inclusive).
// Outputs a VecDeque of certificates (the certificate with higher round is on the front) and a set
// of digests to be used as parents for the certificates of the next round.
fn make_certificates(
    start: Round,
    stop: Round,
    initial_parents: &BTreeSet<Digest>,
    keys: &[PublicKey],
) -> (VecDeque<Certificate>, BTreeSet<Digest>) {
    let mut certificates = VecDeque::new();
    let mut parents = initial_parents.iter().cloned().collect::<BTreeSet<_>>();
    let mut next_parents = BTreeSet::new();

    for round in start..=stop {
        next_parents.clear();
        for name in keys {
            let (digest, certificate) = mock_certificate(*name, round, parents.clone());
            certificates.push_back(certificate);
            next_parents.insert(digest);
        }
        parents = next_parents.clone();
    }
    (certificates, next_parents)
}

#[test]
fn vdag_stores_grade_one_deliveries() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let origin = keys()[0].0;
    let (digest, certificate) = mock_certificate(origin, 1, BTreeSet::new());

    state.insert_grade_one(certificate.clone());

    let (stored_digest, stored) = state.vdag.get(&1).unwrap().get(&origin).unwrap();
    assert_eq!(stored_digest, &digest);
    assert_eq!(stored, &certificate);
    assert!(state.dag.get(&1).is_none());

    state.promote_to_dag(certificate.clone());

    assert!(state.vdag.get(&1).is_none());
    let (stored_digest, stored) = state.dag.get(&1).unwrap().get(&origin).unwrap();
    assert_eq!(stored_digest, &digest);
    assert_eq!(stored, &certificate);
}

#[test]
fn finalized_history_owner_is_removed_without_losing_pending_owner() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let missing = Digest([55; 32]);
    let (_, first) = mock_certificate(keys()[0].0, 2, [missing.clone()].iter().cloned().collect());
    let (_, second) = mock_certificate(keys()[0].0, 3, [missing.clone()].iter().cloned().collect());
    state.force_observed_history_to_dag(first.clone(), 2);
    state.force_observed_history_to_dag(second.clone(), 3);
    state.pending_leaders.insert(3, second);
    state.committed_leaders.insert(2);
    state.update(&[first], 50);
    state.gc_protocol_state(50);
    assert_eq!(
        state.forced_history_waiters[&missing],
        [3].iter().copied().collect()
    );
}

#[test]
fn grade_two_waits_for_late_weak_dependency() {
    let committee = mock_committee();
    let genesis = Certificate::genesis(&committee);
    let genesis_parents = genesis.iter().map(|x| x.digest()).collect();
    let mut state = State::new(genesis);
    let authority = keys()[0].0;

    let (dependency_digest, dependency) = mock_certificate(authority, 1, genesis_parents);
    let (_, mut block) = mock_certificate(authority, 3, BTreeSet::new());
    block.header.weak_edges.insert(dependency_digest.clone());
    let block_digest = block.digest();

    state.insert_grade_one(block);
    state.mark_grade_two(block_digest.clone());
    assert!(state.promote_ready().is_empty());
    assert!(!state.dag_digests.contains(&block_digest));

    state.insert_grade_one(dependency);
    state.mark_grade_two(dependency_digest);
    let promoted = state.promote_ready();
    assert_eq!(promoted.len(), 2);
    assert_eq!(promoted[1].digest(), block_digest);
    assert!(state.vdag.get(&3).is_none());
}

#[test]
fn buffered_finish_survives_gc_until_parent_becomes_accepted() {
    let committee = mock_committee();
    let genesis = Certificate::genesis(&committee);
    let genesis_parents = genesis.iter().map(Certificate::digest).collect();
    let mut state = State::new(genesis);
    let (parent_id, parent) = mock_certificate(keys()[0].0, 1, genesis_parents);
    let (child_id, child) = mock_certificate(
        keys()[1].0,
        2,
        [parent_id.clone()].iter().cloned().collect(),
    );

    state.observe(child.clone());
    state.mark_grade_two(child_id.clone());
    assert!(state.promote_ready().is_empty());
    state.last_committed_round = 12;
    state.vdag.clear(); // The ordinary VDag retention window has elapsed.
    state.gc_protocol_state(5);

    state.observe(parent);
    state.insert_grade_one(state.observed[&parent_id].clone());
    state.mark_grade_two(parent_id);
    state.promote_ready();
    assert!(state.dag_digests.contains(&child_id));
}

#[test]
fn finds_paths_over_strong_and_weak_edges() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(1).0,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();

    let (target_digest, target) = mock_certificate(authorities[0], 1, BTreeSet::new());
    let (middle_digest, middle) = mock_certificate(
        authorities[1],
        3,
        [target_digest.clone()].iter().cloned().collect(),
    );
    let (_, mut leader) = mock_certificate(authorities[2], 5, BTreeSet::new());
    leader.header.weak_edges.insert(middle_digest.clone());
    let leader_digest = leader.digest();

    let dag: Dag = [
        (
            1,
            [(target.origin(), (target_digest, target.clone()))]
                .iter()
                .cloned()
                .collect(),
        ),
        (
            3,
            [(middle.origin(), (middle_digest, middle))]
                .iter()
                .cloned()
                .collect(),
        ),
        (
            5,
            [(leader.origin(), (leader_digest, leader.clone()))]
                .iter()
                .cloned()
                .collect(),
        ),
    ]
    .iter()
    .cloned()
    .collect();

    let mut state = State::new(Certificate::genesis(&consensus.committee));
    for (_, block) in dag.values().flat_map(|round| round.values()) {
        state.promote_to_dag(block.clone());
    }
    let ordered = consensus.order_dag(&leader, &state);
    assert!(ordered
        .iter()
        .any(|block| block.digest() == target.digest()));

    let (_, unreachable) = mock_certificate(authorities[3], 2, BTreeSet::new());
    assert!(!ordered
        .iter()
        .any(|block| block.digest() == unreachable.digest()));
}

#[test]
fn order_dag_includes_parents_and_weak_but_excludes_virtual_history() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(1).0,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();

    let (weak_digest, weak_parent) = mock_certificate(authorities[1], 1, BTreeSet::new());
    let (virtual_digest, virtual_parent) = mock_certificate(authorities[2], 2, BTreeSet::new());
    let (parent_digest, parent) = mock_certificate(authorities[3], 2, BTreeSet::new());
    let (_, mut leader) = mock_certificate(authorities[0], 3, BTreeSet::new());
    leader.header.parents.insert(parent_digest.clone());
    leader.header.weak_edges.insert(weak_digest.clone());
    leader.header.virtual_edges.insert(virtual_digest.clone());
    leader.header.id = leader.header.digest();

    state.promote_to_dag(weak_parent);
    state.promote_to_dag(virtual_parent);
    state.promote_to_dag(parent);
    state.promote_to_dag(leader.clone());
    let ordered = consensus.order_dag(&leader, &state);

    assert!(ordered.iter().any(|block| block.digest() == parent_digest));
    assert!(ordered.iter().any(|block| block.digest() == weak_digest));
    assert!(!ordered.iter().any(|block| block.digest() == virtual_digest));
    assert_eq!(ordered.last().unwrap().digest(), leader.digest());
}

#[test]
fn designates_one_leader_every_round() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(1).0,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut expected: Vec<_> = committee.authorities.keys().cloned().collect();
    expected.sort();

    for round in 0..8 {
        assert_eq!(
            consensus.leader_authority(round),
            expected[round as usize % expected.len()]
        );
    }
}

#[tokio::test]
async fn grade_pipeline_unrelated_grade_one_progresses_while_a_same_block_and_ordinary_fence_hold()
{
    use primary::{GradeEnvelope, GradeWatermark};
    let (otx, ordinary) = channel(5);
    let (gtx, one) = channel(5);
    let (ftx, two) = channel(5);
    let mut pipeline = grade_pipeline::GradeInputs::new(ordinary, one, two);
    let authors = keys();
    let (_, first) = mock_certificate(authors[0].0, 1, BTreeSet::new());
    let (_, other) = mock_certificate(authors[1].0, 1, BTreeSet::new());
    gtx.send(GradeEnvelope {
        value: first.clone(),
        before: GradeWatermark::default(),
        required_one: 0,
    })
    .await
    .unwrap();
    ftx.send(GradeEnvelope {
        value: first.clone(),
        before: GradeWatermark {
            ordinary: 0,
            one: 1,
            two: 0,
        },
        required_one: 1,
    })
    .await
    .unwrap();
    gtx.send(GradeEnvelope {
        value: other.clone(),
        before: GradeWatermark {
            ordinary: 0,
            one: 1,
            two: 1,
        },
        required_one: 0,
    })
    .await
    .unwrap();
    otx.send(GradeEnvelope {
        value: ConsensusMessage::RoundAdvanced(4),
        before: GradeWatermark {
            ordinary: 0,
            one: 2,
            two: 1,
        },
        required_one: 0,
    })
    .await
    .unwrap();
    drop((otx, gtx, ftx));
    let m = pipeline.recv().await.unwrap().0;
    assert!(matches!(m, ConsensusMessage::GradeOne(c) if c == first));
    let m = pipeline.recv().await.unwrap().0;
    assert!(matches!(m, ConsensusMessage::GradeOne(c) if c == other));
    let m = pipeline.recv().await.unwrap().0;
    assert!(matches!(m, ConsensusMessage::GradeTwo(c) if c == first));
    assert!(matches!(
        pipeline.recv().await.unwrap().0,
        ConsensusMessage::RoundAdvanced(4)
    ));
    assert!(pipeline.recv().await.is_none());
}

#[tokio::test]
async fn grade_pipeline_alternates_ready_lanes_and_drains_a_closed_lane_while_another_is_idle() {
    use primary::{GradeEnvelope, GradeWatermark};
    let (_ordinary_tx, ordinary) = channel(4);
    let (one_tx, one) = channel(4);
    let (two_tx, two) = channel(4);
    let mut pipeline = grade_pipeline::GradeInputs::new(ordinary, one, two);
    let authors = keys();
    let mut certificates = Vec::new();
    for (i, (author, _)) in authors.iter().take(3).enumerate() {
        let c = mock_certificate(*author, 1, BTreeSet::new()).1;
        one_tx
            .send(GradeEnvelope {
                value: c.clone(),
                before: GradeWatermark {
                    one: i as u64,
                    ..Default::default()
                },
                required_one: 0,
            })
            .await
            .unwrap();
        certificates.push(c);
    }
    for (i, c) in certificates.iter().enumerate() {
        two_tx
            .send(GradeEnvelope {
                value: c.clone(),
                before: GradeWatermark {
                    one: 3,
                    two: i as u64,
                    ..Default::default()
                },
                required_one: i as u64 + 1,
            })
            .await
            .unwrap();
    }
    drop((one_tx, two_tx));
    // The first G2 is ineligible until G1(a). Both lanes then have runnable heads.
    for (grade, index) in [(1, 0usize), (1, 1), (2, 0), (1, 2), (2, 1), (2, 2)]
        .iter()
        .copied()
    {
        let (message, stamp) = time::timeout(Duration::from_secs(2), pipeline.recv())
            .await
            .unwrap()
            .unwrap();
        let (_, required) = stamp.unwrap();
        let id = match (grade, message) {
            (1, ConsensusMessage::GradeOne(c)) => {
                assert_eq!(required, 0);
                c.digest()
            }
            (2, ConsensusMessage::GradeTwo(c)) => {
                assert_eq!(required, index as u64 + 1);
                c.digest()
            }
            _ => panic!("unexpected grade order"),
        };
        assert_eq!(id, certificates[index].digest());
    }
}

#[test]
fn grade_pipeline_prefix_refreshes_weighted_support_for_each_exact_registered_digest() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let consensus = Consensus {
        name: authors[0],
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(10).0,
        tx_output: OutputSender::Individual(channel(10).0),
    };
    let mut state = State::new(consensus.genesis.clone());
    state.leader_prefix = Some(LeaderPrefix::default());
    state.admission.stakes.insert(authors[1], 5);
    state.admission.stakes.insert(authors[2], 3);
    let (id, leader) = mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    let mut other = leader.clone();
    other.header.id = Digest([22; 32]);
    let middle = mock_certificate(authors[1], 2, [id.clone()].iter().cloned().collect()).1;
    let source = mock_certificate(authors[2], 3, [middle.digest()].iter().cloned().collect()).1;
    state.observe(source.clone());
    state.promote_to_dag(source);
    state.observe(middle.clone()); // repair the earlier accepted child's two-hop support
    consensus.register_prefix_header(leader.header.clone(), Source::Mirror, &mut state);
    consensus.register_prefix_header(other.header.clone(), Source::Mirror, &mut state);
    assert!(!state.observed.contains_key(&id));
    let cached = |state: &State, digest: &Digest| {
        let e = state
            .leader_prefix
            .as_ref()
            .unwrap()
            .evidence(1, digest)
            .unwrap();
        (e.one, e.two)
    };
    assert_eq!(cached(&state, &id), ((5, 0), (3, 3, 3)));
    assert_eq!(cached(&state, &other.digest()), ((0, 0), (0, 0, 0)));
    state.observe(middle.clone());
    state.promote_to_dag(middle.clone());
    state.promote_to_dag(middle);
    assert_eq!(cached(&state, &id), ((5, 5), (3, 3, 3)));
    assert_eq!(cached(&state, &other.digest()), ((0, 0), (0, 0, 0)));
    assert!(state.committed_leaders.iter().all(|r| *r == 0));
    assert!(!state.grade_two.contains(&id));
    let prefix = state.leader_prefix.as_mut().unwrap();
    assert_eq!(prefix.take_dirty(), [2, 3].iter().copied().collect());
    prefix.record_aba(1, BinaryValue::One, 0);
    assert_eq!(prefix.decision(1), Some(BinaryValue::One));
    prefix.finish_round(1);
    prefix.record_aba(1, BinaryValue::One, 1);
    assert!(prefix.evidence(1, &id).is_none() && prefix.decision(1).is_none());
}

#[tokio::test]
async fn grade_pipeline_only_forces_grade_two_for_the_original_dag_union_after_middle_gc() {
    for lost_path_is_strong in [false, true].iter().copied() {
        let committee = mock_committee();
        let authors: Vec<_> = committee.authorities.keys().copied().collect();
        let (tx_primary, _commands) = channel(30);
        let (tx_output, _output) = channel(30);
        let mut consensus = Consensus {
            name: authors[0],
            genesis: Certificate::genesis(&committee),
            committee,
            gc_depth: 50,
            rx_primary: channel(1).1,
            tx_primary,
            tx_output: OutputSender::Individual(tx_output),
        };
        let mut state = State::new(consensus.genesis.clone());
        let (id, leader) =
            mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
        state.observe(leader.clone());
        let parents: BTreeSet<_> = [id.clone()].iter().cloned().collect();
        let (a, middle_a) = mock_certificate(authors[0], 2, parents.clone());
        let (b, mut lost) = mock_certificate(authors[1], 2, BTreeSet::new());
        if lost_path_is_strong {
            lost.header.parents = parents;
        } else {
            lost.header.virtual_edges.insert(id.clone());
        }
        state.observe(middle_a);
        state.observe(lost);
        for (i, author) in authors.iter().take(3).enumerate() {
            let parent = if i == 2 { b.clone() } else { a.clone() };
            let tip = mock_certificate(*author, 3, [parent].iter().cloned().collect()).1;
            state.observe(tip.clone());
            state.promote_to_dag(tip);
        }
        state.observed.remove(&b);
        assert_eq!(consensus.rule_two_support_stake(3, &id, &state).2, 3);
        assert!(consensus
            .build_lock(&leader, LockRule::DeferredAccepted, &state)
            .is_some());
        assert!(consensus
            .build_lock(&leader, LockRule::DeferredVirtual, &state)
            .is_none());
        assert_eq!(
            consensus.current_dag_union_stake(3, &id, &state),
            if lost_path_is_strong { 3 } else { 2 }
        );
        consensus
            .evaluate_commit_rule_two(3, &mut state, false)
            .await;
        assert_eq!(state.grade_two.contains(&id), lost_path_is_strong);
        assert!(state.committed_leaders.contains(&1));
    }
}

#[test]
fn grade_pipeline_counts_confirmed_virtual_union_without_rescanning_middle_bodies() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let consensus = Consensus {
        name: authors[0],
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(10).0,
        tx_output: OutputSender::Individual(channel(10).0),
    };
    let mut state = State::new(consensus.genesis.clone());
    let (target, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    state.observe(leader);
    let (_, mut middle) = mock_certificate(authors[1], 2, BTreeSet::new());
    middle.header.virtual_edges.insert(target.clone());
    let (source_id, source) =
        mock_certificate(authors[2], 3, [middle.digest()].iter().cloned().collect());
    state.observe(source.clone());
    state.promote_to_dag(source.clone());
    assert_eq!(
        consensus.rule_two_support_stake(3, &target, &state),
        (0, 0, 0)
    );
    state.observe(middle.clone());
    state.observe(middle.clone());
    state.promote_to_dag(source);
    assert_eq!(
        consensus.rule_two_support_stake(3, &target, &state),
        (0, 0, 1)
    );
    // A count already recorded from authenticated bodies is independent of
    // the body cache; constructing a new signed witness still needs its evidence.
    state.observed.remove(&middle.digest());
    assert!(state.dag_digests.contains(&source_id));
    assert_eq!(
        consensus.rule_two_support_stake(3, &target, &state),
        (0, 0, 1)
    );
}

#[test]
fn commit_rule_counts_observed_and_dag_strong_support_separately() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(1).0,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let (leader_digest, leader) = mock_certificate(authorities[0], 1, BTreeSet::new());
    state.promote_to_dag(leader);

    let parents: BTreeSet<_> = [leader_digest.clone()].iter().cloned().collect();
    let support: Vec<_> = authorities
        .iter()
        .take(3)
        .map(|authority| mock_certificate(*authority, 2, parents.clone()).1)
        .collect();
    for certificate in &support {
        state.insert_grade_one(certificate.clone());
    }

    // Three out of four authorities are observed in Dag union VDag, while no
    // supporter has entered the formal Dag yet.
    assert_eq!(
        consensus.strong_support_stake(2, &leader_digest, &mut state),
        (3, 0)
    );

    state.promote_to_dag(support[0].clone());
    state.promote_to_dag(support[1].clone());
    assert_eq!(
        consensus.strong_support_stake(2, &leader_digest, &mut state),
        (3, 2)
    );
}

#[test]
fn commit_rule_two_counts_strong_and_two_hop_virtual_paths() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(10).0,
        tx_output: OutputSender::Individual(channel(10).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let (leader_digest, leader) = mock_certificate(authorities[0], 1, BTreeSet::new());
    state.promote_to_dag(leader);

    // The middle block virtually references the leader.
    let (_, mut middle) = mock_certificate(authorities[1], 2, BTreeSet::new());
    middle.header.virtual_edges.insert(leader_digest.clone());
    let middle_digest = middle.digest();
    state.promote_to_dag(middle);

    // Three formal-Dag blocks use one strong edge to the middle block, making
    // an exact strong+virtual two-hop path to the leader.
    let parents: BTreeSet<_> = [middle_digest].iter().cloned().collect();
    for authority in authorities.iter().take(3) {
        let block = mock_certificate(*authority, 3, parents.clone()).1;
        state.promote_to_dag(block);
    }

    assert_eq!(
        consensus.rule_two_support_stake(3, &leader_digest, &mut state),
        (0, 0, 3)
    );
    // A fourth authority supports the same leader through both kinds of path.
    // Its weight must contribute only once to the combined condition.
    let (strong_digest, strong) = mock_certificate(
        authorities[2],
        2,
        [leader_digest.clone()].iter().cloned().collect(),
    );
    state.observe(strong.clone());
    state.promote_to_dag(strong);
    let mut both_parents = parents;
    both_parents.insert(strong_digest);
    let both = mock_certificate(authorities[3], 3, both_parents).1;
    state.observe(both.clone());
    state.promote_to_dag(both);
    assert_eq!(
        consensus.rule_two_support_stake(3, &leader_digest, &state),
        (1, 1, 4)
    );
}

#[test]
fn virtual_path_checks_the_reference_without_loading_its_target() {
    let committee = mock_committee();
    let consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(10).0,
        tx_output: OutputSender::Individual(channel(10).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let missing_target = Digest::default();

    let (_, mut middle) = mock_certificate(authorities[1], 2, BTreeSet::new());
    middle.header.virtual_edges.insert(missing_target.clone());
    let middle_digest = middle.digest();
    state.observe(middle);

    let block = mock_certificate(authorities[2], 3, [middle_digest].iter().cloned().collect()).1;
    assert!(consensus.has_two_hop_virtual_path(&block, &missing_target, &state));
    assert!(!state.observed.contains_key(&missing_target));
}

#[test]
fn strong_support_index_is_bounded_by_two_rounds() {
    let committee = mock_committee();
    let genesis = Certificate::genesis(&committee);
    let parents = genesis.iter().map(|block| block.digest()).collect();
    let authorities: Vec<_> = committee.authorities.keys().copied().collect();
    let (blocks, _) = make_certificates(1, 20, &parents, &authorities);
    let mut state = State::new(genesis);
    for block in blocks {
        state.observe(block);
    }
    // A rule-2 or r+2 ABA query never needs support for more distant rounds.
    // Retained support entries must grow linearly with the observed window.
    assert!(state.support.observed_strong_support.len() <= 20 * authorities.len());
}

#[test]
fn two_hop_support_matches_reference_with_late_parents() {
    let committee = mock_committee();
    let genesis = Certificate::genesis(&committee);
    let parents = genesis.iter().map(|block| block.digest()).collect();
    let authorities: Vec<_> = committee.authorities.keys().copied().collect();
    let (blocks, _) = make_certificates(1, 6, &parents, &authorities);
    // Reverse delivery makes intermediates arrive after their children have
    // already entered Dag, exercising both observed and Dag index repair.
    let mut state = State::new(genesis);
    for block in blocks.into_iter().rev() {
        state.observe(block.clone());
        state.promote_to_dag(block);
        for source in state.observed.values().filter(|block| block.round() >= 2) {
            for target in state
                .observed
                .values()
                .filter(|target| target.round() + 2 == source.round())
            {
                let target_digest = target.digest();
                let expected = source.header.parents.iter().any(|parent| {
                    state.observed.get(parent).map_or(false, |middle| {
                        middle.header.parents.contains(&target_digest)
                    })
                });
                let key = (source.round(), target_digest);
                for index in [
                    &state.support.observed_strong_support,
                    &state.support.dag_strong_support,
                ] {
                    assert_eq!(
                        index
                            .get(&key)
                            .map_or(false, |support| support.contains(&source.origin())),
                        expected
                    );
                }
            }
        }
    }
}

#[test]
#[ignore = "manual CPU and index-size measurement"]
fn measure_strong_support_index() {
    let mut rng = StdRng::from_seed([19; 32]);
    let authorities: Vec<_> = (0..10).map(|_| generate_keypair(&mut rng).0).collect();
    let (blocks, _) = make_certificates(1, 80, &BTreeSet::new(), &authorities);
    let mut state = State::new(Vec::new());
    let started = Instant::now();
    for block in blocks {
        state.observe(block.clone());
        state.promote_to_dag(block);
    }
    eprintln!(
        "10 nodes x 80 rounds: {:?}, observed support keys {}, Dag support keys {}",
        started.elapsed(),
        state.support.observed_strong_support.len(),
        state.support.dag_strong_support.len()
    );
}

#[tokio::test]
async fn recovered_header_updates_history_without_reopening_old_round() {
    let committee = mock_committee();
    let name = keys()[0].0;
    let genesis = Certificate::genesis(&committee);
    let (tx_primary, mut rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    let mut consensus = Consensus {
        name,
        genesis: genesis.clone(),
        committee: committee.clone(),
        gc_depth: 2,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
    };
    let mut state = State::new(genesis);
    state.last_committed_round = 20;
    state.admission.finalized_prefix = 20;
    let (digest, recovered) = mock_certificate(name, 1, BTreeSet::new());

    consensus
        .process_recovered_header(recovered.header, &mut state)
        .await;

    assert!(state.observed.contains_key(&digest));
    assert!(!state.leaders.contains_key(&1));
    assert!(!state.aba_instances.contains_key(&1));
    assert!(!state.pending_leaders.contains_key(&1));
    assert!(rx_primary.try_recv().is_err());
    assert!(rx_output.try_recv().is_err());
}

#[test]
fn unfinished_aba_instance_survives_dag_gc() {
    let committee = mock_committee();
    let name = keys()[0].0;
    let mut state = State::new(Certificate::genesis(&committee));
    state.last_committed_round = 100;
    state.aba_instances.insert(
        1,
        Aba::new(committee, name, 1, DeterministicCoin::new(0x4f52_4341)),
    );
    state.aba_inputs.insert(1);

    state.gc_protocol_state(0);

    assert!(state.aba_instances.contains_key(&1));
    assert!(state.aba_inputs.contains(&1));
}

#[tokio::test]
async fn proposer_jump_preserves_old_aba_and_classifies_only_skipped_leaders() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (tx_primary, _primary) = channel(100);
    let (tx_output, _output) = channel(100);
    let mut consensus = Consensus {
        name: authors[0],
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
    };
    let mut state = State::new(consensus.genesis.clone());
    // Local formal-DAG progress can precede the proposer's explicit jump.
    state.highest_entered_round = 7;
    state.zero_input_checked_through = 1;
    consensus.ensure_aba_instance(1, &mut state).await;
    let old_start = state.aba_started_at[&1];
    consensus.ensure_aba_instance(4, &mut state).await;
    let skipped_active_start = state.aba_started_at[&4];

    // Candidate 2 has rule-1 support, candidate 3 has only two-hop rule-2
    // support through the round-4 middle. Neither has started local ABA.
    let (one_id, one) =
        mock_certificate(consensus.ordering_leader_authority(2), 2, BTreeSet::new());
    state.observe(one.clone());
    state.promote_to_dag(one);
    let two = mock_certificate(consensus.ordering_leader_authority(3), 3, BTreeSet::new()).1;
    let two_id = two.digest();
    state.observe(two);
    for author in &authors[1..] {
        let vote = mock_certificate(*author, 3, [one_id.clone()].iter().cloned().collect()).1;
        state.observe(vote);
    }
    let (middle_id, middle) = mock_certificate(authors[1], 4, [two_id].iter().cloned().collect());
    state.observe(middle);
    for author in &authors[1..] {
        let support = mock_certificate(*author, 5, [middle_id.clone()].iter().cloned().collect()).1;
        state.observe(support);
    }
    let before = AbaMessage {
        instance: 2,
        round: 0,
        kind: AbaMessageKind::BVal(BinaryValue::Zero),
    };
    consensus
        .process_aba_message(authors[1], before.clone(), &mut state)
        .await;
    consensus.on_proposer_jump(1, 7, &mut state).await;
    assert_eq!(state.leader_commit_rules.get(&2), Some(&1));
    assert_eq!(state.leader_commit_rules.get(&3), Some(&2));
    // Fast-committed rounds must still participate in ABA with input 1 and
    // their LockWitness so slower peers can terminate ABA.
    for direct in [2, 3] {
        assert!(state.aba_instances.contains_key(&direct));
        assert!(state.aba_started_at.contains_key(&direct));
        assert!(state.aba_inputs.contains(&direct));
        assert!(state.lock_witnesses.contains_key(&direct));
        assert!(!state.buffered_aba.contains_key(&direct));
    }
    for missing in [4, 5, 6] {
        assert!(
            state.aba_instances.contains_key(&missing),
            "Start the skipped instance even with no known leader header"
        );
        assert!(
            !state.aba_inputs.contains(&missing),
            "ProposerJump must not close ABA inputs without a formal DAG quorum at r+2"
        );
    }
    assert_eq!(state.aba_started_at[&1], old_start);
    assert_eq!(state.aba_started_at[&4], skipped_active_start);
    assert!(
        !state.aba_instances.contains_key(&7),
        "The destination is outside the skipped interval"
    );
    let started = state.aba_started_at.clone();
    consensus.on_proposer_jump(1, 7, &mut state).await;
    consensus.on_proposer_jump(1, 4, &mut state).await;
    consensus
        .process_aba_message(authors[1], before, &mut state)
        .await;
    consensus.ensure_aba_instance(2, &mut state).await;
    consensus.input_zero_at_round_end(8, &mut state).await;
    assert_eq!(state.aba_started_at, started);
    assert!(!state.buffered_aba.contains_key(&2));
    assert!(state.aba_inputs.contains(&2) && state.aba_inputs.contains(&3));
    assert!(!state.aba_inputs.contains(&4));
}

#[test]
fn forced_admission_accepts_observed_leader_and_late_history() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let (late_digest, late_parent) = mock_certificate(authorities[1], 1, BTreeSet::new());
    let (_, leader) = mock_certificate(
        authorities[0],
        2,
        [late_digest.clone()].iter().cloned().collect(),
    );
    let leader_digest = leader.digest();

    state.observe(leader.clone());
    state.force_observed_history_to_dag(leader, 2);
    assert!(!state.dag_digests.contains(&leader_digest));
    assert!(!state.dag_digests.contains(&late_digest));

    state.observe(late_parent);
    assert!(state.dag_digests.contains(&late_digest));
    assert!(state.dag_digests.contains(&leader_digest));
}

#[test]
fn forced_admission_does_not_follow_virtual_edges() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let (virtual_digest, virtual_block) = mock_certificate(authorities[1], 1, BTreeSet::new());
    state.observe(virtual_block);
    let (_, mut leader) = mock_certificate(authorities[0], 2, BTreeSet::new());
    leader.header.virtual_edges.insert(virtual_digest.clone());
    leader.header.id = leader.header.digest();

    state.force_observed_history_to_dag(leader, 2);

    assert!(!state.dag_digests.contains(&virtual_digest));
}

fn virtual_parent(state: &mut State, author: PublicKey, targets: &[Digest]) -> Digest {
    let (_, mut block) = mock_certificate(author, 2, BTreeSet::new());
    block.header.virtual_edges.extend(targets.iter().cloned());
    block.header.id = block.header.digest();
    let digest = block.digest();
    state.observe(block.clone());
    state.promote_to_dag(block);
    digest
}

fn finished_child(state: &mut State, author: PublicKey, parents: &[Digest]) -> Certificate {
    let (_, block) = mock_certificate(author, 3, parents.iter().cloned().collect());
    state.observe(block.clone());
    state.mark_grade_two(block.digest());
    state.promote_ready();
    block
}

#[test]
fn virtual_admission_ignores_nonleader_targets() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    // Round 1's designated leader is authors[1]. These two other signed
    // targets have no leader identity in the handoff from primary.
    let (target_a, _) = mock_certificate(authors[0], 1, BTreeSet::new());
    let (target_b, _) = mock_certificate(authors[2], 1, BTreeSet::new());
    let parents = vec![
        virtual_parent(&mut state, authors[0], &[target_a]),
        virtual_parent(&mut state, authors[1], &[target_b]),
        virtual_parent(&mut state, authors[2], &[]),
    ];
    let child = finished_child(&mut state, authors[3], &parents);
    assert!(state.dag_digests.contains(&child.digest()));
    assert!(state.admission.requests.is_empty());
}

#[test]
fn virtual_admission_shares_an_exact_leader_wait_across_children() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (target, leader) = mock_certificate(authors[1], 1, BTreeSet::new());
    let mut parents = Vec::new();
    for &author in &authors[..2] {
        let middle = virtual_parent(&mut state, author, std::slice::from_ref(&target));
        state.record_virtual_leader_targets(middle.clone(), vec![target.clone()]);
        parents.push(middle);
    }
    parents.push(virtual_parent(&mut state, authors[2], &[]));
    let first = finished_child(&mut state, authors[2], &parents);
    let second = finished_child(&mut state, authors[3], &parents);
    let mut same_slot = second.clone();
    same_slot.header.id = Digest([24; 32]);
    state.observe(same_slot.clone());
    state.mark_grade_two(same_slot.digest());
    assert!(state.promote_ready().is_empty());
    assert!(!state.dag_digests.contains(&first.digest()));
    assert!(!state.dag_digests.contains(&second.digest()));
    assert_eq!(state.admission.requests.len(), 1);
    assert!(state.admission.requests.contains_key(&target));

    let mut other = leader.clone();
    other.header.id = Digest([42; 32]);
    state.observe(other);
    assert!(
        state.promotion_queue.is_empty(),
        "Only the referenced digest can wake these children"
    );
    state.force_observed_history_to_dag(first.clone(), 3);
    assert!(state.dag_digests.contains(&first.digest()));
    assert!(state.admission.requests.contains_key(&target));
    state.observe(leader.clone());
    assert_eq!(state.promotion_queue.len(), 2);
    state.observe(leader);
    let admitted = state.promote_ready();
    assert_eq!(
        admitted.len(),
        1,
        "Only one child can occupy an author/round slot"
    );
    assert_eq!(admitted[0].origin(), second.origin());
    assert!(state.admission.requests.is_empty());
    assert!(!state.dag_digests.contains(&target));
}

#[test]
fn virtual_admission_counts_weight_per_leader_digest_across_gc() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (target, leader) = mock_certificate(authors[1], 1, BTreeSet::new());
    let mut other = leader.clone();
    other.header.id = Digest([42; 32]);
    let parents = vec![
        virtual_parent(&mut state, authors[0], std::slice::from_ref(&target)),
        virtual_parent(&mut state, authors[1], &[other.digest()]),
        virtual_parent(&mut state, authors[2], &[]),
    ];
    state.record_virtual_leader_targets(parents[0].clone(), vec![target.clone()]);
    state.record_virtual_leader_targets(parents[1].clone(), vec![other.digest()]);
    let child = finished_child(&mut state, authors[0], &parents);
    assert!(state.dag_digests.contains(&child.digest()));
    assert!(state.admission.requests.is_empty());

    // One strong parent can carry the threshold in a weighted committee. The
    // exact-target metadata must survive pruning the strong parent's body.
    state
        .admission
        .stakes
        .insert(authors[0], state.admission.validity);
    state.admission.delivered.insert(parents[0].clone());
    state.last_committed.insert(authors[0], 100);
    state.update(&[], 0);
    state.gc_protocol_state(0);
    assert!(!state.observed.contains_key(&parents[0]));
    let late = finished_child(&mut state, authors[1], &parents);
    assert!(!state.dag_digests.contains(&late.digest()));
    assert_eq!(state.admission.requests.len(), 1);
    assert!(state.admission.requests.contains_key(&target));
    state.observe(leader);
    assert_eq!(state.promote_ready(), vec![late]);
    state.gc_protocol_state(0);
    assert!(!state.observed.contains_key(&target));
    let after_gc = finished_child(&mut state, authors[2], &parents);
    assert!(state.dag_digests.contains(&after_gc.digest()));
    assert!(state.admission.requests.is_empty());
}

#[tokio::test]
async fn commit_waits_for_missing_transitive_history() {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let (late_digest, late) = mock_certificate(keys()[1].0, 1, BTreeSet::new());
    let (middle_digest, middle) = mock_certificate(
        keys()[2].0,
        2,
        [late_digest.clone()].iter().cloned().collect(),
    );
    state.observe(middle.clone());
    state.force_observed_history_to_dag(middle, 2);
    assert!(!state.dag_digests.contains(&middle_digest));
    let (_, leader) = mock_certificate(keys()[0].0, 3, [middle_digest].iter().cloned().collect());
    state.mark_skipped(1);
    state.mark_skipped(2);
    consensus.queue_leader_commit(leader, 1, &mut state).await;
    assert!(!state.committed_leaders.contains(&3));
    assert!(rx_output.try_recv().is_err());

    let owners = state.observe(late);
    for owner in owners {
        if let Some(leader) = state.pending_leaders.get(&owner) {
            let ordered = consensus.order_dag(leader, &state);
            state.pending_order.insert(owner, ordered);
            state.wake_pending(owner);
        }
    }
    consensus.drain_ready_leaders(&mut state).await;
    assert!(state.committed_leaders.contains(&3));
    let mut rounds = Vec::new();
    while let Ok(block) = rx_output.try_recv() {
        rounds.push(block.round());
    }
    assert_eq!(rounds, vec![1, 2, 3]);
}

#[test]
fn grade_two_dirties_only_its_r_plus_two_aba_instance() {
    let committee = mock_committee();
    let mut state = State::new(Certificate::genesis(&committee));
    let (digest, block) = mock_certificate(keys()[0].0, 7, BTreeSet::new());
    state.observe(block);

    state.mark_grade_two(digest.clone());

    let dirty: HashSet<_> = [5].iter().cloned().collect();
    let evidence: HashSet<_> = [digest].iter().cloned().collect();
    assert_eq!(state.dirty_aba_instances, dirty);
    assert_eq!(state.pending_aba_evidence.get(&5), Some(&evidence));
}

#[tokio::test]
async fn aba_inputs_one_from_f_plus_one_accepted_virtual_paths() {
    let committee = mock_committee();
    let authorities: Vec<_> = committee.authorities.keys().copied().collect();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, _rx_output) = channel(100);
    let mut consensus = Consensus {
        name: authorities[0],
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let (leader_digest, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    state.observe(leader);

    for (middle_authority, support_authority) in authorities.iter().take(2).enumerate() {
        let mut middle = mock_certificate(authorities[middle_authority], 2, BTreeSet::new()).1;
        middle.header.virtual_edges.insert(leader_digest.clone());
        let middle_digest = middle.digest();
        state.observe(middle.clone());
        state.promote_to_dag(middle);

        let support = mock_certificate(
            *support_authority,
            3,
            [middle_digest].iter().cloned().collect(),
        )
        .1;
        let support_digest = support.digest();
        state.observe(support.clone());
        state.mark_grade_two(support_digest);
        consensus.process_dirty_aba_instances(&mut state).await;
        assert!(!state.aba_inputs.contains(&1));
        state.promote_to_dag(support.clone());
        state.promote_to_dag(support);
        if middle_authority == 0 {
            consensus.process_dirty_aba_instances(&mut state).await;
            assert!(!state.aba_inputs.contains(&1));
        }
    }

    consensus.evaluate_aba_r_plus_two_input(1, &mut state).await;

    assert!(state.aba_inputs.contains(&1));
    assert_eq!(state.lock_witnesses[&1].rule, LockRule::VirtualLock);
    let witness = &state.lock_witnesses[&1];
    assert_eq!(witness.leader, leader_digest);
    assert!(matches!(
        consensus.validate_lock(1, witness, &state),
        Evidence::Valid
    ));
    assert_eq!(
        state.aba_outbox[0].kind,
        AbaMessageKind::Locked(AbaPhase::BVal, witness.clone())
    );
}

#[tokio::test]
async fn aba_close_uses_the_r_plus_three_snapshot_once() {
    for accepted_before_close in [false, true] {
        let committee = mock_committee();
        let (tx_primary, _rx_primary) = channel(20);
        let mut consensus = Consensus {
            name: keys()[0].0,
            genesis: Certificate::genesis(&committee),
            committee,
            gc_depth: 50,
            rx_primary: channel(1).1,
            tx_primary,
            tx_output: OutputSender::Individual(channel(1).0),
        };
        let mut state = State::new(consensus.genesis.clone());
        let (leader_id, leader) =
            mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
        let (_, mut middle) = mock_certificate(
            keys()[1].0,
            2,
            [leader_id.clone()].iter().cloned().collect(),
        );
        middle.header.parents.clear();
        middle.header.virtual_edges.insert(leader_id.clone());
        let middle_id = middle.digest();
        let (_, second_supporter) = mock_certificate(
            keys()[3].0,
            3,
            [middle_id.clone()].iter().cloned().collect(),
        );
        let (_, supporter) =
            mock_certificate(keys()[2].0, 3, [middle_id].iter().cloned().collect());
        let (_, neutral_a) = mock_certificate(keys()[0].0, 3, BTreeSet::new());
        let (_, neutral_b) = mock_certificate(keys()[1].0, 3, BTreeSet::new());
        let (_, neutral_c) = mock_certificate(keys()[2].0, 3, BTreeSet::new());
        state.observe(leader);
        state.promote_to_dag(middle.clone());
        state.observe(middle);
        state.observe(supporter.clone());
        state.observe(second_supporter.clone());
        if accepted_before_close {
            state.promote_to_dag(neutral_a.clone());
            state.promote_to_dag(supporter.clone());
            state.promote_to_dag(second_supporter.clone());
        } else {
            // A formal 2f+1 quorum in round 3 without f+1 virtual paths closes to 0.
            state.promote_to_dag(neutral_a.clone());
            state.promote_to_dag(neutral_b.clone());
            state.promote_to_dag(neutral_c.clone());
        }
        consensus.input_zero_at_round_end(3, &mut state).await;
        assert!(state.aba_outbox.is_empty());
        consensus.input_zero_at_round_end(4, &mut state).await;
        if accepted_before_close {
            state.promote_to_dag(supporter);
            state.promote_to_dag(second_supporter);
        }
        consensus.process_dirty_aba_instances(&mut state).await;
        consensus.input_zero_at_round_end(4, &mut state).await;
        assert_eq!(state.aba_outbox.len(), 1);
        match &state.aba_outbox[0].kind {
            AbaMessageKind::Locked(AbaPhase::BVal, lock) if accepted_before_close => {
                assert_eq!(lock.leader, leader_id);
                assert_eq!(lock.rule, LockRule::VirtualLock);
            }
            AbaMessageKind::BVal(BinaryValue::Zero) if !accepted_before_close => {}
            other => panic!("Unexpected snapshot input {:?}", other),
        }
    }
}

#[tokio::test]
async fn pending_aba_witness_is_retried_during_idle_ingress() {
    let committee = mock_committee();
    let (tx_primary, mut rx_primary) = channel(100);
    let (tx_consensus, rx_consensus) = channel(100);
    let name = *committee.authorities.keys().next().unwrap();
    let sender = *committee.authorities.keys().nth(1).unwrap();
    let (leader_id, leader) = mock_certificate(name, 1, BTreeSet::new());
    let witness = LockWitness {
        leader: leader_id,
        rule: LockRule::StrongLock,
        paths: vec![(Digest([70; 32]), Some(Digest([71; 32])))],
    };
    let payload = bincode::serialize(&vec![AbaMessage {
        instance: 1,
        round: 0,
        kind: AbaMessageKind::Locked(AbaPhase::BVal, witness),
    }])
    .unwrap();
    Consensus::spawn(name, committee, 50, rx_consensus, tx_primary, channel(1).0);
    tx_consensus
        .send(ConsensusMessage::Observed(leader.header, Vec::new()))
        .await
        .unwrap();
    tx_consensus
        .send(ConsensusMessage::Aba(sender, payload.clone()))
        .await
        .unwrap();
    tx_consensus
        .send(ConsensusMessage::Aba(sender, payload))
        .await
        .unwrap();
    let expected = vec![Digest([70; 32]), Digest([71; 32])];
    assert!(
        matches!(rx_primary.recv().await, Some(ConsensusCommand::FetchBlocks(1, ids)) if ids == expected)
    );
    assert!(time::timeout(LEADER_RETRY_DELAY / 3, rx_primary.recv())
        .await
        .is_err());
    assert!(
        matches!(time::timeout(LEADER_RETRY_DELAY * 4, rx_primary.recv()).await,
        Ok(Some(ConsensusCommand::FetchBlocks(1, ids))) if ids == expected)
    );
}

#[tokio::test]
async fn pending_aba_witness_retains_references_until_validation() {
    let committee = mock_committee();
    let (tx_primary, mut rx_primary) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 0,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(channel(1).0),
    };
    let mut state = State::new(consensus.genesis.clone());
    let (leader_id, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    let (middle_id, middle) = mock_certificate(
        keys()[1].0,
        2,
        [leader_id.clone()].iter().cloned().collect(),
    );
    let (support_id, support) = mock_certificate(
        keys()[2].0,
        3,
        [middle_id.clone()].iter().cloned().collect(),
    );
    let witness = LockWitness {
        leader: leader_id.clone(),
        rule: LockRule::StrongLock,
        paths: vec![(support_id.clone(), Some(middle_id.clone()))],
    };
    state.observe(leader);
    state.observe(middle);
    consensus.ensure_aba_instance(1, &mut state).await;
    let vote = AbaMessage {
        instance: 1,
        round: 0,
        kind: AbaMessageKind::Locked(AbaPhase::BVal, witness.clone()),
    };
    consensus
        .process_aba_message(keys()[1].0, vote, &mut state)
        .await;
    assert!(
        matches!(rx_primary.try_recv(), Ok(ConsensusCommand::FetchBlocks(1, ids)) if ids == vec![support_id.clone()])
    );
    state.last_committed_round = 20;
    state.gc_protocol_state(0);
    assert!(state.observed.contains_key(&leader_id) && state.observed.contains_key(&middle_id));
    state.observe(support.clone());
    consensus.replay_lock_messages(&mut state).await;
    assert!(!state.lock_witnesses.contains_key(&1));
    state.promote_to_dag(support);
    consensus.replay_lock_messages(&mut state).await;
    assert_eq!(state.lock_witnesses.get(&1), Some(&witness));
    assert!(state.witness_fetches.is_empty() && state.pending_locks.is_empty());
    let wrong_proposer = mock_certificate(
        keys()
            .into_iter()
            .map(|(key, _)| key)
            .find(|key| *key != consensus.ordering_leader_authority(1))
            .unwrap(),
        1,
        BTreeSet::new(),
    )
    .1;
    let wrong_lock = LockWitness {
        leader: wrong_proposer.digest(),
        ..witness
    };
    state.observe(wrong_proposer);
    assert!(matches!(
        consensus.validate_lock(1, &wrong_lock, &state),
        Evidence::Invalid
    ));
    state.aba_instances.remove(&1);
    state.gc_protocol_state(0);
    assert!(!state.lock_witnesses.contains_key(&1));
    assert!(!state.observed.contains_key(&leader_id));
}

#[tokio::test]
async fn aba_offers_input_once_to_active_instances_and_leaves_archived_decisions_closed() {
    let committee = mock_committee();
    let genesis = Certificate::genesis(&committee);
    let (tx_output, mut rx_output) = channel(1);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary: channel(1).0,
        tx_output: OutputSender::Individual(tx_output),
        genesis: genesis.clone(),
    };
    let mut state = State::new(genesis);

    let archived = 1;
    state.aba_decisions.insert(archived, BinaryValue::Zero);
    state.mark_skipped(archived);
    consensus
        .offer_aba_input(archived, BinaryValue::One, &mut state)
        .await;
    assert_eq!(state.aba_decisions[&archived], BinaryValue::Zero);
    assert!(!state.aba_instances.contains_key(&archived));
    assert!(!state.aba_inputs.contains(&archived));
    assert!(state.aba_outbox.is_empty());
    assert!(rx_output.try_recv().is_err());

    let active = 2;
    consensus.ensure_aba_instance(active, &mut state).await;
    assert!(state.aba_instances[&active].decision().is_none());
    consensus
        .offer_aba_input(active, BinaryValue::Zero, &mut state)
        .await;
    consensus
        .offer_aba_input(active, BinaryValue::Zero, &mut state)
        .await;
    assert!(state.aba_inputs.contains(&active));
    assert_eq!(state.aba_inputs.len(), 1);
    assert_eq!(
        state.aba_outbox,
        vec![AbaMessage {
            instance: active,
            round: 0,
            kind: AbaMessageKind::BVal(BinaryValue::Zero),
        }]
    );
}

#[tokio::test]
async fn missing_aba_leader_request_is_retried() {
    let committee = mock_committee();
    let (tx_primary, mut rx_primary) = channel(10);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    state.aba_decisions.insert(1, BinaryValue::One);
    state.missing_leader_requests.insert(1, Instant::now());

    consensus.retry_missing_leaders(&mut state).await;

    assert!(matches!(
        rx_primary.try_recv(),
        Ok(ConsensusCommand::LeaderRequest(1, _))
    ));
    assert!(state.missing_leader_requests[&1] > Instant::now());
}

#[tokio::test]
async fn aba_one_requires_a_lock_certificate_before_committing_an_observed_leader() {
    let committee = mock_committee();
    let (tx_primary, mut rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let (_, leader) = mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    state.observe(leader.clone());
    assert!(!state.vdag.contains_key(&1));
    assert!(!state.grade_two.contains(&leader.digest()));
    state.aba_decisions.insert(1, BinaryValue::One);
    consensus
        .apply_aba_decision(1, BinaryValue::One, &mut state)
        .await;
    assert!(rx_output.try_recv().is_err());
    while let Ok(command) = rx_primary.try_recv() {
        assert!(!matches!(command, ConsensusCommand::LeaderRequest(_, _)));
    }
    assert!(!state.committed_leaders.contains(&1));
}

#[tokio::test]
async fn aba_one_recovers_the_certified_leader_and_commits_after_recovering_history() {
    let committee = mock_committee();
    let (tx_primary, mut rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    state.mark_skipped(1);
    let (parent_digest, parent) = mock_certificate(keys()[1].0, 1, BTreeSet::new());
    let (leader_id, leader) = mock_certificate(
        consensus.ordering_leader_authority(2),
        2,
        [parent_digest.clone()].iter().cloned().collect(),
    );
    // A validated certificate survives recovery of the leader payload.
    let (middle_id, middle) = mock_certificate(
        keys()[1].0,
        3,
        [leader_id.clone()].iter().cloned().collect(),
    );
    let (_, support) = mock_certificate(keys()[2].0, 4, [middle_id].iter().cloned().collect());
    state.observe(leader.clone());
    state.observe(middle);
    state.promote_to_dag(support);
    let witness = consensus
        .build_lock(&leader, LockRule::StrongLock, &state)
        .unwrap();
    state.lock_witnesses.insert(2, witness);
    state.observed.remove(&leader_id);
    state.aba_decisions.insert(2, BinaryValue::One);
    consensus
        .apply_aba_decision(2, BinaryValue::One, &mut state)
        .await;
    assert!(
        matches!(rx_primary.try_recv(), Ok(ConsensusCommand::FetchBlocks(2, ids)) if ids == vec![leader_id])
    );
    consensus
        .process_recovered_header(leader.header.clone(), &mut state)
        .await;
    assert!(!state.vdag.contains_key(&2));
    assert!(!state.missing_leader_requests.contains_key(&2));
    assert!(rx_output.try_recv().is_err());
    consensus
        .process_recovered_header(parent.header.clone(), &mut state)
        .await;
    assert!(state.committed_leaders.contains(&2));
    assert_eq!(rx_output.try_recv().unwrap().digest(), parent_digest);
    assert_eq!(rx_output.try_recv().unwrap().digest(), leader.digest());
    assert!(rx_output.try_recv().is_err());
}

#[tokio::test]
async fn commit_rule_two_condition_three_forces_leader_grade_two() {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, _rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let mut authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    authorities.sort();

    let (leader_digest, leader) = mock_certificate(authorities[0], 1, BTreeSet::new());
    state.insert_grade_one(leader);
    let (_, mut middle) = mock_certificate(authorities[1], 2, BTreeSet::new());
    middle.header.virtual_edges.insert(leader_digest.clone());
    let middle_digest = middle.digest();
    state.promote_to_dag(middle);
    let parents: BTreeSet<_> = [middle_digest].iter().cloned().collect();
    for authority in authorities.iter().take(3) {
        state.promote_to_dag(mock_certificate(*authority, 3, parents.clone()).1);
    }

    assert!(!state.grade_two.contains(&leader_digest));
    consensus
        .evaluate_commit_rule_two(3, &mut state, true)
        .await;
    assert!(state.grade_two.contains(&leader_digest));
    assert!(state.dag_digests.contains(&leader_digest));
    assert!(state.aba_inputs.contains(&1));
    assert!(state.direct_commit_ready.contains(&1));
    assert!(state.committed_leaders.contains(&1));
}

#[tokio::test]
#[should_panic(expected = "Safety violation: ABA decided 0 for directly commit-ready leader round 1")]
async fn aba_zero_after_direct_commit_panics_on_safety_violation() {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, _rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    state.direct_commit_ready.insert(1);
    consensus
        .apply_aba_decision(1, BinaryValue::Zero, &mut state)
        .await;
}

#[tokio::test]
async fn proposer_jump_does_not_input_zero_before_dag_admission() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (tx_primary, _rx_primary) = channel(100);
    let mut consensus = Consensus {
        name: authors[0],
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(channel(1).0),
    };
    let mut state = State::new(consensus.genesis.clone());
    let (leader_id, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    let (middle_id, middle) =
        mock_certificate(authors[1], 2, [leader_id.clone()].iter().cloned().collect());
    let (_, support_a) = mock_certificate(authors[0], 3, [middle_id.clone()].iter().cloned().collect());
    let (_, support_b) = mock_certificate(authors[1], 3, BTreeSet::new());
    let (_, support_c) = mock_certificate(authors[2], 3, BTreeSet::new());

    state.observe(leader.clone());
    state.observe(middle.clone());
    state.observe(support_a.clone());

    // Jump to round 4 before round-3 blocks enter formal state.dag[3].
    consensus.on_proposer_jump(1, 4, &mut state).await;
    assert!(!state.aba_inputs.contains(&1));

    // Once a formal 2f+1 quorum enters state.dag[3] (including strong path to leader),
    // closing ABA_1 inputs 1 with StrongLock rather than 0.
    state.promote_to_dag(leader);
    state.promote_to_dag(middle);
    state.promote_to_dag(support_a);
    state.promote_to_dag(support_b);
    state.promote_to_dag(support_c);
    consensus.input_zero_at_round_end(4, &mut state).await;
    assert!(state.aba_inputs.contains(&1));
    assert!(state.aba_outbox.iter().any(|m| {
        m.instance == 1
            && matches!(
                m.kind,
                AbaMessageKind::Locked(AbaPhase::BVal, ref lock)
                    if lock.leader == leader_id
            )
    }));
}

#[tokio::test]
async fn aba_close_defers_zero_when_virtual_leader_target_is_unobserved() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (tx_primary, _rx_primary) = channel(100);
    let mut consensus = Consensus {
        name: authors[0],
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(channel(1).0),
    };
    let mut state = State::new(consensus.genesis.clone());
    let (leader_id, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    let (_, mut middle) = mock_certificate(authors[1], 2, BTreeSet::new());
    middle.header.virtual_edges.insert(leader_id.clone());
    let middle_id = middle.digest();
    let (_, support_a) = mock_certificate(authors[0], 3, [middle_id.clone()].iter().cloned().collect());
    let (_, support_b) = mock_certificate(authors[2], 3, [middle_id.clone()].iter().cloned().collect());
    let (_, neutral_c) = mock_certificate(authors[3], 3, BTreeSet::new());

    // Leader header has NOT been sent as Observed to Consensus yet, while
    // primary recorded middle's virtual_leader_targets and round 3 entered DAG.
    state.record_virtual_leader_targets(middle_id.clone(), vec![leader_id.clone()]);
    state.promote_to_dag(middle);
    state.promote_to_dag(support_a);
    state.promote_to_dag(support_b);
    state.promote_to_dag(neutral_c);

    consensus.input_zero_at_round_end(4, &mut state).await;
    assert!(
        !state.aba_inputs.contains(&1),
        "Must not input 0 while f+1 accepted round-(r+2) vertices have virtual paths to an unobserved leader"
    );
    assert!(state.admission.requests.contains_key(&leader_id));

    // Once the missing leader header arrives, closing inputs 1 with VirtualLock.
    state.observe(leader);
    consensus.input_zero_at_round_end(4, &mut state).await;
    assert!(state.aba_inputs.contains(&1));
    assert!(state.aba_outbox.iter().any(|m| {
        m.instance == 1
            && matches!(
                m.kind,
                AbaMessageKind::Locked(AbaPhase::BVal, ref lock)
                    if lock.leader == leader_id && lock.rule == LockRule::VirtualLock
            )
    }));
}

#[tokio::test]
async fn leader_prefix_holds_a_ready_digest_for_its_registered_header() {
    let committee = mock_committee();
    let (tx_primary, mut cleanup) = channel(20);
    let (tx_output, mut output) = channel(20);
    let mut consensus = Consensus {
        name: keys()[0].0,
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
    };
    let mut state = State::new(consensus.genesis.clone());
    let (_, leader) = mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    state.observe(leader.clone());
    state.promote_to_dag(leader.clone());
    // Production activates the independent header source. A mock ingress may
    // deliver its matching registration after the ordinary commit callback.
    state.leader_prefix = Some(LeaderPrefix::default());
    consensus
        .queue_leader_commit(leader.clone(), 1, &mut state)
        .await;
    assert!(
        output.try_recv().is_err(),
        "ordinary leader storage delivered before independent header selection"
    );
    assert!(cleanup.try_recv().is_err());
    let mut conflict = leader.header.clone();
    conflict.id = Digest([31; 32]);
    consensus.register_prefix_header(conflict, Source::Mirror, &mut state);
    consensus.drain_ready_leaders(&mut state).await;
    assert!(output.try_recv().is_err());
    consensus.register_prefix_header(leader.header.clone(), Source::Mirror, &mut state);
    consensus.drain_ready_leaders(&mut state).await;
    assert_eq!(output.try_recv().unwrap(), leader);
    assert!(
        matches!(cleanup.try_recv().unwrap(), ConsensusCommand::Cleanup(block) if block == leader)
    );
}

#[tokio::test]
async fn leader_prefix_mirror_cannot_observe_or_skip_and_releases_matching_prefix_once() {
    let committee = mock_committee();
    let authors = committee.authorities.keys().copied().collect::<Vec<_>>();
    let (ingress, rx_primary) = channel(20);
    let (mirror, rx_mirror) = channel(20);
    let (tx_primary, mut commands) = channel(100);
    let (tx_output, mut output) = channel(20);
    let genesis = Certificate::genesis(&committee)
        .iter()
        .map(Certificate::digest)
        .collect();
    let (mut first_round, parents) = make_certificates(1, 1, &genesis, &authors);
    let leader = first_round.pop_front().unwrap();
    let (supporters, _) = make_certificates(2, 2, &parents, &authors[..3]);
    Consensus::spawn_batch_with_leader_ingress(
        authors[0], committee, 50, rx_primary, tx_primary, tx_output, rx_mirror,
    );
    let mut conflict = leader.header.clone();
    conflict.id = Digest([9; 32]);
    mirror.send(conflict).await.unwrap();
    mirror.send(leader.header.clone()).await.unwrap();
    mirror.send(leader.header.clone()).await.unwrap();
    for block in supporters {
        ingress
            .send(ConsensusMessage::Observed(block.header, Vec::new()))
            .await
            .unwrap();
    }
    // Wait briefly to confirm mirror-only registration plus unaccepted round-2
    // observations neither commit the leader nor emit premature ABA output.
    assert!(time::timeout(Duration::from_millis(50), output.recv())
        .await
        .is_err());
    ingress
        .send(ConsensusMessage::GradeTwo(leader.clone()))
        .await
        .unwrap();
    drop(ingress);
    let committed = output.recv().await.unwrap();
    assert_eq!(committed, vec![leader.clone()]);
    assert!(output.recv().await.is_none());
    let mut cleanup = Vec::new();
    while let Some(command) = commands.recv().await {
        if let ConsensusCommand::CleanupBatch(batch) = command {
            cleanup.extend(batch);
        }
    }
    assert_eq!(cleanup, vec![leader]);
}

#[tokio::test]
async fn leader_prefix_holes_skip_recovery_and_closed_side_keep_the_selected_digest() {
    let committee = mock_committee();
    let (tx_primary, _commands) = channel(30);
    let (tx_output, mut output) = channel(30);
    let mut consensus = Consensus {
        name: keys()[0].0,
        genesis: Certificate::genesis(&committee),
        committee,
        gc_depth: 0,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
    };
    let mut state = State::new(consensus.genesis.clone());
    state.leader_prefix = Some(LeaderPrefix::default());
    let (side, mut receiver) = channel(4);
    let authority = consensus.ordering_leader_authority(2);
    let (_, parent) = mock_certificate(keys()[1].0, 1, BTreeSet::new());
    let (_, leader) = mock_certificate(authority, 2, [parent.digest()].iter().cloned().collect());
    let mut conflicting = leader.header.clone();
    conflicting.id = Digest([22; 32]);
    side.send(conflicting).await.unwrap();
    // The recovered root bypassed ordinary producer mirroring. The unrelated
    // same-slot mirror must not consume its registration or block its output.
    let msg = ConsensusMessage::Recovered(leader.header.clone(), Vec::new());
    consensus.register_ordinary_prefix(&msg, &mut receiver, &mut state);
    state.observe(leader.clone());
    state
        .leader_prefix
        .as_mut()
        .unwrap()
        .record_aba(2, BinaryValue::One, 0);
    consensus
        .queue_leader_commit(leader.clone(), 3, &mut state)
        .await;
    assert!(output.try_recv().is_err());
    consensus
        .apply_aba_decision(1, BinaryValue::Zero, &mut state)
        .await;
    assert_eq!(state.admission.finalized_prefix, 1);
    assert!(output.try_recv().is_err());
    consensus
        .process_recovered_header(parent.header.clone(), &mut state)
        .await;
    assert_eq!(output.try_recv().unwrap(), parent);
    assert_eq!(output.try_recv().unwrap(), leader);
    consensus.register_prefix_header(leader.header.clone(), Source::Mirror, &mut state);
    let (_, next) = mock_certificate(authority, 3, BTreeSet::new());
    drop(side);
    consensus.register_ordinary_prefix(
        &ConsensusMessage::GradeTwo(next.clone()),
        &mut receiver,
        &mut state,
    );
    state.observe(next.clone());
    consensus
        .queue_leader_commit(next.clone(), 1, &mut state)
        .await;
    assert_eq!(output.try_recv().unwrap(), next);
    assert_eq!(state.admission.finalized_prefix, 3);
    assert!(output.try_recv().is_err());
}

#[tokio::test]
async fn leader_commits_wait_for_the_previous_leader() {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, _rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let authorities: Vec<_> = keys().into_iter().map(|(key, _)| key).collect();
    let (_, leader_one) = mock_certificate(authorities[0], 1, BTreeSet::new());
    let (_, leader_two) = mock_certificate(authorities[0], 2, BTreeSet::new());
    state.promote_to_dag(leader_one.clone());
    state.promote_to_dag(leader_two.clone());

    consensus
        .queue_leader_commit(leader_two, 1, &mut state)
        .await;
    assert!(!state.committed_leaders.contains(&2));
    assert!(state.pending_leaders.contains_key(&2));

    consensus
        .queue_leader_commit(leader_one, 1, &mut state)
        .await;
    assert!(state.committed_leaders.contains(&1));
    assert!(state.committed_leaders.contains(&2));
    assert!(state.pending_leaders.is_empty());
}

async fn commit_observed_in_order(blocks: Vec<Certificate>) -> Vec<Certificate> {
    commit_ingress_in_order(
        blocks
            .into_iter()
            .map(|block| ConsensusMessage::Observed(block.header, Vec::new()))
            .collect(),
    )
    .await
}

async fn commit_ingress_in_order(messages: Vec<ConsensusMessage>) -> Vec<Certificate> {
    let committee = mock_committee();
    let (tx_ingress, rx_primary) = channel(messages.len() + 1);
    let (tx_primary, _rx_commands) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    for message in messages {
        tx_ingress.send(message).await.unwrap();
    }
    drop(tx_ingress);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    consensus.run().await;
    drop(consensus);
    let mut committed = Vec::new();
    while let Some(block) = rx_output.recv().await {
        committed.push(block);
    }
    committed
}

#[tokio::test]
async fn late_leader_rechecks_existing_rule_one_support() {
    let committee = mock_committee();
    let authorities: Vec<_> = committee.authorities.keys().copied().collect();
    let genesis = Certificate::genesis(&committee)
        .iter()
        .map(Certificate::digest)
        .collect();
    let (mut first_round, parents) = make_certificates(1, 1, &genesis, &authorities);
    let leader = first_round.pop_front().unwrap();
    let (mut support, _) = make_certificates(2, 2, &parents, &authorities[..3]);
    let last_support = support.pop_back().unwrap();
    let mut arrivals: Vec<_> = first_round
        .into_iter()
        .chain(support)
        .map(|block| ConsensusMessage::Observed(block.header, Vec::new()))
        .collect();
    let mut below_threshold = arrivals.clone();
    below_threshold.push(ConsensusMessage::GradeTwo(leader.clone()));
    assert!(commit_ingress_in_order(below_threshold).await.is_empty());
    arrivals.push(ConsensusMessage::Observed(last_support.header, Vec::new()));

    // Three observed supporters suffice once the leader enters the DAG.
    assert!(commit_ingress_in_order(arrivals.clone()).await.is_empty());
    arrivals.push(ConsensusMessage::Observed(
        leader.header.clone(),
        Vec::new(),
    ));
    assert!(commit_ingress_in_order(arrivals.clone()).await.is_empty());
    arrivals.push(ConsensusMessage::GradeTwo(leader.clone()));
    assert_eq!(commit_ingress_in_order(arrivals).await, vec![leader]);
}

async fn check_late_rule_two_support(late_leader: bool) {
    let committee = mock_committee();
    let authorities: Vec<_> = committee.authorities.keys().copied().collect();
    let genesis = Certificate::genesis(&committee)
        .iter()
        .map(Certificate::digest)
        .collect();
    let (mut first_round, parents) = make_certificates(1, 1, &genesis, &authorities);
    let leader = first_round.pop_front().unwrap();
    let nonleader_parents = parents
        .iter()
        .filter(|digest| **digest != leader.digest())
        .cloned()
        .collect();
    let (middle_digest, middle) = mock_certificate(authorities[3], 2, parents);
    let (second_round, mut child_parents) =
        make_certificates(2, 2, &nonleader_parents, &authorities[1..3]);
    child_parents.insert(middle_digest);
    let (mut support, _) = make_certificates(3, 3, &child_parents, &authorities[..3]);
    let last_support = support.pop_back().unwrap();

    // Only one round-2 block references the leader, below the rule-1 threshold.
    // Three round-3 proposals provide rule-2 support through that block.
    let mut arrivals: Vec<_> = first_round.into_iter().collect();
    arrivals.push(if late_leader {
        middle.clone()
    } else {
        leader.clone()
    });
    arrivals.extend(second_round);
    arrivals.extend(support);
    let late = if late_leader { leader.clone() } else { middle };
    let mut below_threshold = arrivals.clone();
    below_threshold.push(late.clone());
    assert!(commit_observed_in_order(below_threshold).await.is_empty());
    arrivals.push(last_support);
    assert!(commit_observed_in_order(arrivals.clone()).await.is_empty());
    arrivals.push(late);
    assert_eq!(commit_observed_in_order(arrivals).await, vec![leader]);
}

#[tokio::test]
async fn late_leader_rechecks_existing_rule_two_support() {
    check_late_rule_two_support(true).await;
}

#[tokio::test]
async fn late_parent_rechecks_existing_rule_two_support() {
    check_late_rule_two_support(false).await;
}

async fn check_late_aba_support(virtual_path: bool) {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(channel(1).0),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    let (leader_digest, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    let (_, mut middle) =
        mock_certificate(keys()[1].0, 2, [leader_digest].iter().cloned().collect());
    if virtual_path {
        middle.header.virtual_edges = std::mem::take(&mut middle.header.parents);
    }
    let middle_digest = middle.digest();
    let (support_digest, support) = mock_certificate(
        keys()[2].0,
        3,
        [middle_digest.clone()].iter().cloned().collect(),
    );
    state.promote_to_dag(leader);
    state.observe(support);
    state.mark_grade_two(support_digest);
    state.promote_ready();
    consensus.process_dirty_aba_instances(&mut state).await;
    assert!(!state.aba_inputs.contains(&1));

    state.observe(middle.clone());
    state.mark_grade_two(middle.digest());
    state.promote_ready();
    consensus.process_dirty_aba_instances(&mut state).await;
    if virtual_path {
        // One virtual supporter is still below f+1. Duplicate arrivals cannot
        // increase its stake; a second authority must finish its broadcast.
        assert!(!state.aba_inputs.contains(&1));
        state.observe(middle);
        consensus.process_dirty_aba_instances(&mut state).await;
        assert!(!state.aba_inputs.contains(&1));
        let (digest, second) =
            mock_certificate(keys()[3].0, 3, [middle_digest].iter().cloned().collect());
        state.observe(second);
        state.mark_grade_two(digest);
        state.promote_ready();
        consensus.process_dirty_aba_instances(&mut state).await;
    }
    assert!(state.aba_inputs.contains(&1));
    assert!(state.aba_outbox.iter().any(|message| message.instance == 1
        && matches!(message.kind, AbaMessageKind::Locked(AbaPhase::BVal, _))));
}

#[tokio::test]
async fn late_parent_refreshes_grade_two_aba_evidence() {
    check_late_aba_support(false).await;
}

#[tokio::test]
async fn late_virtual_parent_refreshes_grade_two_aba_evidence() {
    check_late_aba_support(true).await;
}

// Run for 4 dag rounds in ideal conditions (all nodes reference all other nodes). We should commit
// the leader of round 2.
#[tokio::test]
async fn commit_one() {
    // Make certificates for rounds 1 to 4.
    let keys: Vec<_> = keys().into_iter().map(|(x, _)| x).collect();
    let genesis = Certificate::genesis(&mock_committee())
        .iter()
        .map(|x| x.digest())
        .collect::<BTreeSet<_>>();
    let (mut certificates, next_parents) = make_certificates(1, 4, &genesis, &keys);

    // Make one certificate with round 5 to trigger the commits.
    let (_, certificate) = mock_certificate(keys[0], 5, next_parents);
    certificates.push_back(certificate);

    // Spawn the consensus engine and sink the primary channel.
    let (tx_waiter, rx_waiter) = channel(100);
    let (tx_primary, rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    Consensus::spawn(
        keys[0],
        mock_committee(),
        /* gc_depth */ 50,
        rx_waiter,
        tx_primary,
        tx_output,
    );
    spawn_aba_network(rx_primary, tx_waiter.clone(), keys.clone());

    // Feed all certificates to the consensus. Only the last certificate should trigger
    // commits, so the task should not block.
    tokio::spawn(async move {
        while let Some(certificate) = certificates.pop_front() {
            deliver(&tx_waiter, certificate).await;
        }
    });

    // Ensure the first 4 ordered certificates are from round 1 (they are the parents of the committed
    // leader); then the leader's certificate should be committed.
    for _ in 1..=4 {
        let certificate = rx_output.recv().await.unwrap();
        assert_eq!(certificate.round(), 1);
    }
    let certificate = rx_output.recv().await.unwrap();
    assert_eq!(certificate.round(), 2);
}

// Run for 8 dag rounds with one dead node node (that is not a leader). We should commit the leaders of
// rounds 2, 4, and 6.
#[tokio::test]
async fn dead_node() {
    // Make the certificates.
    let mut keys: Vec<_> = keys().into_iter().map(|(x, _)| x).collect();
    keys.sort(); // Ensure we don't remove one of the leaders.
    let _ = keys.pop().unwrap();

    let genesis = Certificate::genesis(&mock_committee())
        .iter()
        .map(|x| x.digest())
        .collect::<BTreeSet<_>>();

    let (mut certificates, _) = make_certificates(1, 9, &genesis, &keys);

    // Spawn the consensus engine and sink the primary channel.
    let (tx_waiter, rx_waiter) = channel(100);
    let (tx_primary, rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    Consensus::spawn(
        keys[0],
        mock_committee(),
        /* gc_depth */ 50,
        rx_waiter,
        tx_primary,
        tx_output,
    );
    spawn_aba_network(rx_primary, tx_waiter.clone(), keys.clone());

    // Feed all certificates to the consensus.
    tokio::spawn(async move {
        while let Some(certificate) = certificates.pop_front() {
            deliver(&tx_waiter, certificate).await;
        }
    });

    // We should commit 3 leaders (rounds 2, 4, and 6).
    for i in 1..=15 {
        let certificate = rx_output.recv().await.unwrap();
        let expected = ((i - 1) / keys.len() as u64) + 1;
        assert_eq!(certificate.round(), expected);
    }
    let certificate = rx_output.recv().await.unwrap();
    assert_eq!(certificate.round(), 6);
}

// Run for 6 dag rounds. The leaders of round 2 does not have enough support, but the leader of
// round 4 does. The leader of rounds 2 and 4 should thus be committed upon entering round 6.
#[tokio::test]
async fn not_enough_support() {
    let mut keys: Vec<_> = keys().into_iter().map(|(x, _)| x).collect();
    keys.sort();

    let genesis = Certificate::genesis(&mock_committee())
        .iter()
        .map(|x| x.digest())
        .collect::<BTreeSet<_>>();

    let mut certificates = VecDeque::new();

    // Round 1: Fully connected graph.
    let nodes: Vec<_> = keys.iter().cloned().take(3).collect();
    let (out, parents) = make_certificates(1, 1, &genesis, &nodes);
    certificates.extend(out);

    // Round 2: Fully connect graph. But remember the digest of the leader. Note that this
    // round is the only one with 4 certificates.
    let (leader_2_digest, certificate) = mock_certificate(keys[0], 2, parents.clone());
    certificates.push_back(certificate);

    let nodes: Vec<_> = keys.iter().cloned().skip(1).collect();
    let (out, mut parents) = make_certificates(2, 2, &parents, &nodes);
    certificates.extend(out);

    // Round 3: Only node 0 links to the leader of round 2.
    let mut next_parents = BTreeSet::new();

    let name = &keys[1];
    let (digest, certificate) = mock_certificate(*name, 3, parents.clone());
    certificates.push_back(certificate);
    next_parents.insert(digest);

    let name = &keys[2];
    let (digest, certificate) = mock_certificate(*name, 3, parents.clone());
    certificates.push_back(certificate);
    next_parents.insert(digest);

    let name = &keys[0];
    parents.insert(leader_2_digest);
    let (digest, certificate) = mock_certificate(*name, 3, parents.clone());
    certificates.push_back(certificate);
    next_parents.insert(digest);

    parents = next_parents.clone();

    // Rounds 4, 5, and 6: Fully connected graph.
    let nodes: Vec<_> = keys.iter().cloned().take(3).collect();
    let (out, parents) = make_certificates(4, 6, &parents, &nodes);
    certificates.extend(out);

    // Round 7: Send a single certificate to trigger the commits.
    let (_, certificate) = mock_certificate(keys[0], 7, parents);
    certificates.push_back(certificate);

    // Spawn the consensus engine and sink the primary channel.
    let (tx_waiter, rx_waiter) = channel(100);
    let (tx_primary, rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    Consensus::spawn(
        keys[0],
        mock_committee(),
        /* gc_depth */ 50,
        rx_waiter,
        tx_primary,
        tx_output,
    );
    spawn_aba_network(rx_primary, tx_waiter.clone(), keys.clone());

    // Feed all certificates to the consensus. Only the last certificate should trigger
    // commits, so the task should not block.
    tokio::spawn(async move {
        while let Some(certificate) = certificates.pop_front() {
            deliver(&tx_waiter, certificate).await;
        }
    });

    // We should commit 2 leaders (rounds 2 and 4).
    for _ in 1..=3 {
        let certificate = rx_output.recv().await.unwrap();
        assert_eq!(certificate.round(), 1);
    }
    for _ in 1..=4 {
        let certificate = rx_output.recv().await.unwrap();
        assert_eq!(certificate.round(), 2);
    }
    for _ in 1..=3 {
        let certificate = rx_output.recv().await.unwrap();
        assert_eq!(certificate.round(), 3);
    }
    let certificate = rx_output.recv().await.unwrap();
    assert_eq!(certificate.round(), 4);
}

// Rule 3 skips missing early leaders and releases later commit-ready leaders.
#[tokio::test]
async fn missing_leader() {
    let mut keys: Vec<_> = keys().into_iter().map(|(x, _)| x).collect();
    keys.sort();

    let genesis = Certificate::genesis(&mock_committee())
        .iter()
        .map(|x| x.digest())
        .collect::<BTreeSet<_>>();

    let mut certificates = VecDeque::new();

    // Remove the leader for rounds 1 and 2.
    let nodes: Vec<_> = keys.iter().cloned().skip(1).collect();
    let (out, parents) = make_certificates(1, 2, &genesis, &nodes);
    certificates.extend(out);

    // Add back the leader for rounds 3, 4, 5 and 6.
    let (out, parents) = make_certificates(3, 6, &parents, &keys);
    certificates.extend(out);

    // Add a certificate of round 7 to commit the leader of round 4.
    let (_, certificate) = mock_certificate(keys[0], 7, parents.clone());
    certificates.push_back(certificate);

    // Spawn the consensus engine and sink the primary channel.
    let (tx_waiter, rx_waiter) = channel(100);
    let (tx_primary, rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    Consensus::spawn(
        keys[0],
        mock_committee(),
        /* gc_depth */ 50,
        rx_waiter,
        tx_primary,
        tx_output,
    );
    spawn_aba_network(rx_primary, tx_waiter.clone(), keys.clone());

    // Feed all certificates to the consensus. We should only commit upon receiving the last
    // certificate, so calls below should not block the task.
    tokio::spawn(async move {
        while let Some(certificate) = certificates.pop_front() {
            deliver(&tx_waiter, certificate).await;
        }
    });

    let certificate = tokio::time::timeout(std::time::Duration::from_secs(1), rx_output.recv())
        .await
        .expect("rule 3 did not release a later leader")
        .expect("consensus output closed");
    assert!(certificate.round() > 0);
}

#[test]
fn early_finish_waits_for_strong_and_weak_dependencies() {
    for finish_first in [false, true] {
        let committee = mock_committee();
        let mut state = State::new(Certificate::genesis(&committee));
        let (_, mut block) =
            mock_certificate(keys()[0].0, 3, [Digest([40; 32])].iter().cloned().collect());
        block.header.weak_edges.insert(Digest([41; 32]));
        block.header.virtual_edges.insert(Digest([42; 32]));
        let digest = block.digest();
        if finish_first {
            state.mark_grade_two(digest.clone());
        }
        state.insert_grade_one(block);
        if !finish_first {
            assert!(
                state.promote_ready().is_empty(),
                "Grade one alone cannot promote"
            );
            state.mark_grade_two(digest.clone());
        }
        assert!(state.promote_ready().is_empty());
        assert!(!state.dag_digests.contains(&digest));
        assert!(state.promote_ready().is_empty());
    }
}

#[tokio::test]
async fn final_output_waits_for_unavailable_history() {
    let committee = mock_committee();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, mut rx_output) = channel(100);
    let mut consensus = Consensus {
        name: keys()[0].0,
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));
    state.mark_skipped(1);
    let (_, mut leader) = mock_certificate(
        consensus.ordering_leader_authority(2),
        2,
        [Digest([40; 32])].iter().cloned().collect(),
    );
    leader.header.weak_edges.insert(Digest([41; 32]));
    leader.header.virtual_edges.insert(Digest([42; 32]));
    consensus
        .queue_leader_commit(leader.clone(), 3, &mut state)
        .await;
    assert!(!state.committed_leaders.contains(&2));
    assert!(state.pending_leaders.contains_key(&2));
    assert!(rx_output.try_recv().is_err());
    assert_eq!(state.forced_history_waiters.len(), 2);
}

#[tokio::test]
async fn lazy_aba_skips_fast_path_broadcast_until_peer_wakes_instance() {
    let committee = mock_committee();
    let authors: Vec<_> = committee.authorities.keys().copied().collect();
    let (tx_primary, _rx_primary) = channel(100);
    let (tx_output, _rx_output) = channel(100);
    let mut consensus = Consensus {
        name: authors[0],
        committee: committee.clone(),
        gc_depth: 50,
        rx_primary: channel(1).1,
        tx_primary,
        tx_output: OutputSender::Individual(tx_output),
        genesis: Certificate::genesis(&committee),
    };
    let mut state = State::new(Certificate::genesis(&committee));

    let (leader_id, leader) =
        mock_certificate(consensus.ordering_leader_authority(1), 1, BTreeSet::new());
    state.promote_to_dag(leader);

    let r1_parents: BTreeSet<_> = [leader_id.clone()].iter().cloned().collect();
    let mut r2_ids = BTreeSet::new();
    for author in &authors[..3] {
        let (id, cert) = mock_certificate(*author, 2, r1_parents.clone());
        state.promote_to_dag(cert);
        r2_ids.insert(id);
    }

    // Rule 1 commits round 1 lazily without starting ABA or broadcasting BVal(1).
    consensus.evaluate_commit_rule_one(2, &mut state, false).await;
    assert!(state.committed_leaders.contains(&1));
    assert!(state.direct_commit_ready.contains(&1));
    assert!(state.lock_witnesses.contains_key(&1));
    assert!(!state.aba_instances.contains_key(&1));
    assert!(!state.aba_inputs.contains(&1));
    assert!(state.aba_outbox.is_empty());

    // Round-3 acceptance and round-4 deadline still keep ABA_1 inactive on the fast path.
    for author in &authors[..3] {
        let (_, cert) = mock_certificate(*author, 3, r2_ids.clone());
        state.promote_to_dag(cert);
    }
    consensus.process_dirty_aba_instances(&mut state).await;
    consensus.input_zero_at_round_end(4, &mut state).await;
    assert!(!state.aba_instances.contains_key(&1));
    assert!(state.aba_outbox.is_empty());

    // A lagging peer initiating ABA_1 reactively wakes it and supplies Locked BVal(1).
    let peer_zero = AbaMessage {
        instance: 1,
        round: 0,
        kind: AbaMessageKind::BVal(BinaryValue::Zero),
    };
    consensus
        .process_aba_message(authors[1], peer_zero, &mut state)
        .await;
    assert!(state.aba_instances.contains_key(&1));
    assert!(state.aba_inputs.contains(&1));
    assert!(state.aba_outbox.iter().any(|message| {
        message.instance == 1
            && matches!(
                message.kind,
                AbaMessageKind::Locked(AbaPhase::BVal, ref witness) if witness.leader == leader_id
            )
    }));
}

#[tokio::test]
async fn coin_leader_requires_quorum_of_next_round_shares_before_rule_one_commit() {
    let committee = mock_committee();
    let mut authors: Vec<_> = committee.authorities.keys().copied().collect();
    authors.sort();
    let genesis: BTreeSet<_> = Certificate::genesis(&committee)
        .iter()
        .map(Certificate::digest)
        .collect();

    let expected_leader = elect_coin_leader(ORCA_COIN_DOMAIN, 1, &committee);

    let (tx_primary, rx_primary) = channel(32);
    let (tx_cmd, mut rx_cmd) = channel(32);
    let (tx_output, mut rx_output) = channel(32);
    Consensus::spawn_with_coin_leader(
        authors[0],
        committee.clone(),
        50,
        rx_primary,
        tx_cmd,
        tx_output,
    );
    tokio::spawn(async move { while rx_cmd.recv().await.is_some() {} });

    // Deliver all 4 round-1 certificates (grade 2 so they enter Dag immediately).
    let mut r1_ids = BTreeSet::new();
    for &author in &authors {
        let (digest, cert) = mock_certificate(author, 1, genesis.clone());
        r1_ids.insert(digest);
        tx_primary
            .send(ConsensusMessage::GradeTwo(cert))
            .await
            .unwrap();
    }

    // Deliver only 2 (< 2f+1 = 3) round-2 certificates carrying valid coin shares for round 1.
    // Even though f+1=2 Dag votes would normally trigger Rule 1, the coin leader is NOT revealed yet.
    for &author in &authors[..2] {
        let mut cert = mock_certificate(author, 2, r1_ids.clone()).1;
        cert.header.coin_share = Some(CoinShare::new(ORCA_COIN_DOMAIN, 1, &author));
        tx_primary
            .send(ConsensusMessage::GradeTwo(cert))
            .await
            .unwrap();
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(120), rx_output.recv())
            .await
            .is_err(),
        "Round-1 coin leader must not commit before 2f+1 round-2 coin shares arrive"
    );

    // Deliver the 3rd (2f+1) round-2 certificate with a valid coin share for round 1.
    // This reveals `expected_leader` and immediately triggers the Rule 1 commit!
    let third = authors[2];
    let mut cert = mock_certificate(third, 2, r1_ids).1;
    cert.header.coin_share = Some(CoinShare::new(ORCA_COIN_DOMAIN, 1, &third));
    tx_primary
        .send(ConsensusMessage::GradeTwo(cert))
        .await
        .unwrap();

    let committed = tokio::time::timeout(Duration::from_secs(2), rx_output.recv())
        .await
        .expect("Round-1 coin leader did not commit after 2f+1 shares arrived")
        .unwrap();
    assert_eq!(committed.round(), 1);
    assert_eq!(committed.origin(), expected_leader);
}
