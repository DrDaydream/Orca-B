use super::*;
use crate::common::committee;
use serde_json::json;

fn policy(mode: &str) -> Policy {
    let committee = committee();
    let keys: Vec<_> = committee.authorities.keys().copied().collect();
    Policy::parse(
        &json!({"mode": mode, "byzantine_authorities": if mode == "none" { Vec::<String>::new() } else { vec![keys[0].encode_base64()] }}).to_string(),
        keys[0],
        &committee,
    )
    .unwrap()
}

#[test]
fn fixed_membership_never_rotates_and_silence_is_round_bounded() {
    let mut policy = policy("silent");
    policy.config.start_round = 2;
    policy.config.rounds = 3;
    for round in 0..20 {
        assert_eq!(policy.silent(policy.name, round), (2..5).contains(&round));
        assert!(!policy.silent(policy.leaders[1], round));
    }
}

#[test]
fn strict_configuration_rejects_unknown_keys_modes_members_and_unsafe_limits() {
    let committee = committee();
    let name = *committee.authorities.keys().next().unwrap();
    let keys: Vec<_> = committee
        .authorities
        .keys()
        .map(PublicKey::encode_base64)
        .collect();
    for value in [
        json!({"mode":"A3"}),
        json!({"mode":"silent", "typo":1}),
        json!({"mode":"silent", "byzantine_authorities":["AA=="]}),
        json!({"mode":"silent", "byzantine_authorities":[PublicKey([77;32]).encode_base64()]}),
        json!({"mode":"network", "delay_ms":0}),
        json!({"mode":"network", "max_pending_messages":0}),
        json!({"mode":"network", "max_pending_bytes":0}),
        json!({"mode":"network", "start_round":0}),
        json!({"mode":"network", "start_round":u64::MAX, "rounds":2}),
        json!({"mode":"network", "delay_ms":u64::MAX}),
        json!({"mode":"silent"}),
        json!({"mode":"targeted"}),
        json!({"mode":"none", "byzantine_authorities":[keys[0]]}),
        json!({"mode":"targeted", "byzantine_authorities":[keys[0], keys[1]]}),
        json!({"mode":"targeted", "byzantine_authorities":[keys[0], keys[0]]}),
    ] {
        assert!(
            Policy::parse(&value.to_string(), name, &committee).is_err(),
            "accepted {}",
            value
        );
    }
}

#[test]
fn a3_delays_only_byzantine_proposers_and_a5_delays_all_proposers_uniformly() {
    let targeted = policy("targeted");
    let byz = targeted.leaders[0];
    let honest = targeted.leaders[1];
    let byz_delays: Vec<_> = (1..=32)
        .map(|r| targeted.proposal_delay_ms(byz, r))
        .collect();
    assert!(byz_delays.iter().any(|d| d.is_some()));
    assert!(byz_delays
        .iter()
        .flatten()
        .all(|&ms| (1..=targeted.config.delay_ms).contains(&ms)));
    for r in 1..=32 {
        assert_eq!(targeted.proposal_delay_ms(honest, r), None);
    }

    let mut network = policy("network");
    network.config.start_round = 3;
    network.config.rounds = 10;
    for &peer in &network.leaders {
        assert_eq!(network.proposal_delay_ms(peer, 2), None);
        assert_eq!(network.proposal_delay_ms(peer, 13), None);
        let in_window: Vec<_> = (3..13)
            .map(|r| network.proposal_delay_ms(peer, r))
            .collect();
        assert!(in_window.iter().any(|d| d.is_some()));
        assert!(in_window
            .iter()
            .flatten()
            .all(|&ms| (1..=network.config.delay_ms).contains(&ms)));
    }
}

#[test]
fn proposal_delay_is_deterministic_and_sensitive_to_seed_and_authority() {
    let mut p = policy("network");
    let a = p.leaders[0];
    let b = p.leaders[1];
    let s1: Vec<_> = (1..=32).map(|r| p.proposal_delay_ms(a, r)).collect();
    let s2: Vec<_> = (1..=32).map(|r| p.proposal_delay_ms(a, r)).collect();
    let sb: Vec<_> = (1..=32).map(|r| p.proposal_delay_ms(b, r)).collect();
    assert_eq!(s1, s2);
    assert_ne!(s1, sb);
    p.config.seed += 1;
    let s3: Vec<_> = (1..=32).map(|r| p.proposal_delay_ms(a, r)).collect();
    assert_ne!(s1, s3);
}

#[test]
fn network_delivery_does_not_apply_obsolete_round_robin_packet_delay_in_a3_or_a5() {
    let mut p = policy("targeted");
    let peer = p.leaders[1];
    let addr = committee().primary(&peer).unwrap().primary_to_primary;
    let wire = Bytes::from_static(b"packet");
    assert!(!p.schedules_local_sender());
    assert!(matches!(p.delivery(addr, &wire), Delivery::Send));
    p.config.mode = Mode::Network;
    assert!(!p.schedules_local_sender());
    assert!(matches!(p.delivery(addr, &wire), Delivery::Send));
}

#[test]
fn default_configuration_is_a_direct_noop_and_round_zero_is_outside_window() {
    let committee = committee();
    let name = *committee.authorities.keys().next().unwrap();
    let policy = Policy::parse("{}", name, &committee).unwrap();
    let address = committee.primary(&name).unwrap().primary_to_primary;
    assert!(matches!(
        policy.delivery(address, &Bytes::new()),
        Delivery::Send
    ));
    assert!(!policy.active(0));
    assert!(policy.active(u64::MAX));
    assert_eq!(policy.config.delay_ms, 200);
    assert_eq!(policy.config.max_pending_messages, 4096);
}

#[test]
fn aba_batches_split_by_instance_without_changing_messages() {
    use crate::messages::{AbaMessage, AbaMessageKind, BinaryValue};
    let one = AbaMessage {
        instance: 7,
        round: 2,
        kind: AbaMessageKind::BVal(BinaryValue::One),
    };
    let two = AbaMessage {
        instance: 8,
        round: 4,
        kind: AbaMessageKind::Aux(BinaryValue::Zero),
    };
    let input = vec![bincode::serialize(&vec![one.clone(), two.clone()]).unwrap()];
    let groups = group_aba_messages(input);
    assert_eq!(groups.len(), 2);
    assert_eq!(
        bincode::deserialize::<Vec<AbaMessage>>(&groups[0][0]).unwrap(),
        vec![one]
    );
    assert_eq!(
        bincode::deserialize::<Vec<AbaMessage>>(&groups[1][0]).unwrap(),
        vec![two]
    );
}
