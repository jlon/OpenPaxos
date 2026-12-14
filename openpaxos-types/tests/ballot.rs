//! `Ballot` 的全序与 `Eq` 一致性。

use openpaxos_types::Ballot;

#[test]
fn zero_ballot_is_the_smallest() {
    let zero: Ballot<u64> = Ballot::default();
    let real = Ballot::new(0, 1, 0, 0);
    assert!(zero < real);
    assert!(zero.is_zero());
    assert!(!real.is_zero());
    // 零轮次可以与任意 node_id 组合而仍然最小
    assert!(zero < Ballot::new(0, 1, u32::MAX, u64::MAX));
}

#[test]
#[should_panic(expected = "ballot round 0 is reserved")]
fn round_zero_is_rejected_by_new() {
    let _ = Ballot::new(0, 0, 0, 1);
}

#[test]
fn round_dominates_priority() {
    // round 是主键：round 大的一方赢，哪怕 priority 更低
    let low_priority_high_round = Ballot::new(0, 5, 0, 9);
    let high_priority_low_round = Ballot::new(0, 4, u32::MAX, 1);
    assert!(low_priority_high_round > high_priority_low_round);
}

#[test]
fn priority_breaks_round_ties_then_node_id() {
    assert!(Ballot::new(0, 1, 2, 1) > Ballot::new(0, 1, 1, 9));
    assert!(Ballot::new(0, 1, 1, 9) > Ballot::new(0, 1, 1, 8));
}

#[test]
fn eq_ignores_config_id_consistently_with_ord() {
    // Eq 必须与 Ord 一致：config_id 不参与排序，因此也不参与相等。
    let a = Ballot::new(1, 3, 0, 7);
    let b = Ballot::new(2, 3, 0, 7);
    assert_eq!(a, b);
    assert_eq!(a.cmp(&b), std::cmp::Ordering::Equal);

    // 这使 BTreeMap/BTreeSet/sort+binary_search 的行为与比较结果一致。
    let mut set = std::collections::BTreeSet::new();
    set.insert(a);
    set.insert(b);
    assert_eq!(
        set.len(),
        1,
        "两个只在 config_id 上不同的 ballot 是同一个键"
    );
}

#[test]
fn ordering_is_a_total_order() {
    // 只放真正互不相同的值：`config_id` 不参与排序，因此不参与相等
    // （`Ballot::new(0,2,0,1)` 与 `Ballot::new(5,2,0,1)` 是同一个键）。
    let ballots = [
        Ballot::new(0, 1, 0, 1),
        Ballot::new(0, 1, 0, 2),
        Ballot::new(0, 1, 1, 1),
        Ballot::new(0, 2, 0, 1),
        Ballot::new(0, 3, 0, 1),
    ];
    for (i, a) in ballots.iter().enumerate() {
        for (j, b) in ballots.iter().enumerate() {
            assert_eq!(a.cmp(b) == std::cmp::Ordering::Equal, i == j, "{a} vs {b}");
            assert_eq!(a.cmp(b), b.cmp(a).reverse(), "{a} vs {b}");
        }
    }
}

#[test]
fn with_round_keeps_identity_but_bumps_round() {
    let b = Ballot::new(3, 7, 9, 42u64);
    let next = b.with_round(8);
    assert_eq!(next.round, 8);
    assert_eq!(next.config_id, 3);
    assert_eq!(next.priority, 9);
    assert_eq!(next.node_id, 42);
    assert!(next > b);
}

#[test]
fn display_is_stable() {
    assert_eq!(Ballot::new(1, 2, 3, 4u64).to_string(), "1.2.3.4");
    assert_eq!(
        Ballot::new(0, 1, 0, String::from("a")).to_string(),
        "0.1.0.a"
    );
}
