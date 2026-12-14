use skel::*;
use std::collections::{BTreeMap, BTreeSet};

// —— 测试用的最小 TypeConfig（骨架只有 trait，没有具体实现） ——
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Kv;
// 骨架里的约束 trait 全部带 blanket impl（见 `type_skeleton.rs` 顶部注释），
// 因此这里**不需要**（也不能）手写 `impl NodeId for u64`。
// `BasicNode` 自动满足 `Node` 的 supertrait（Eq + Clone + Debug + Send + Sync）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BasicNode(pub u64);
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cmd0;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Res0;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, PartialOrd, Ord)]
pub struct Inst(pub u64);
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoErr;
impl PaxosTypeConfig for Kv {
    type Cmd = Cmd0;
    type CmdResult = Res0;
    type NodeId = u64;
    type Node = BasicNode;
    type Instant = Inst;
    type ErrorSource = NoErr;
}

#[test]
fn ballot_eq_ignores_config_id_but_order_too() {
    let a = Ballot { config_id: 1, round: 5, priority: 0, node_id: 7u64 };
    let b = Ballot { config_id: 9, round: 5, priority: 0, node_id: 7u64 };
    assert_eq!(a, b, "Eq 必须忽略 config_id");
    assert_eq!(a.cmp(&b), std::cmp::Ordering::Equal, "Ord 也必须忽略它");
    // 但过滤必须读字段，不能靠 Eq
    assert_ne!(a.config_id, b.config_id, "字段本身仍可区分代次");
}

#[test]
fn zero_ballot_is_smallest() {
    let zero: Ballot<u64> = Ballot::default();
    let real = Ballot { config_id: 0, round: 1, priority: 0, node_id: 0 };
    assert!(zero < real);
}

#[test]
fn round_dominates_priority() {
    let high_round_low_pri = Ballot { config_id: 0, round: 2, priority: 0, node_id: 1u64 };
    let low_round_high_pri = Ballot { config_id: 0, round: 1, priority: 999, node_id: 9u64 };
    assert!(high_round_low_pri > low_round_high_pri, "round 是主键，priority 只破平局");
}

fn single(read: QuorumRule<u64>, write: QuorumRule<u64>) -> BothQuorums<u64> {
    BothQuorums::Single { read, write }
}

#[test]
fn joint_requires_both_sides() {
    let old = single(
        QuorumRule::Explicit(Explicit { ids: [1, 2].into_iter().collect(), quorum_size: 2 }),
        QuorumRule::Explicit(Explicit { ids: [1, 2].into_iter().collect(), quorum_size: 2 }),
    );
    let new = single(
        QuorumRule::Explicit(Explicit { ids: [3, 4].into_iter().collect(), quorum_size: 2 }),
        QuorumRule::Explicit(Explicit { ids: [3, 4].into_iter().collect(), quorum_size: 2 }),
    );
    let j = BothQuorums::Joint { old: Box::new(old), new: Box::new(new) };
    assert!(!j.is_read_quorum([&1u64, &2]), "只满足 old 不算 joint quorum");
    assert!(!j.is_write_quorum([&3u64, &4]), "只满足 new 不算 joint quorum");
    assert!(!j.is_read_quorum([&1u64, &3]), "各取一半不算");
    assert!(!j.is_read_quorum(BTreeSet::<u64>::new().iter()), "空集不算");
}

#[test]
fn explicit_intersection_is_iff() {
    let ids: BTreeSet<u64> = [1, 2, 3, 4, 5].into_iter().collect();
    let r = Explicit { ids: ids.clone(), quorum_size: 2 };
    let w = Explicit { ids: ids.clone(), quorum_size: 4 };
    assert_eq!(r.intersects_with(&w), Some(true), "2+4>5");

    let w2 = Explicit { ids: ids.clone(), quorum_size: 3 };
    let r2 = Explicit { ids: ids.clone(), quorum_size: 2 };
    assert_eq!(r2.intersects_with(&w2), Some(false), "2+3>5 为假 → 可选出不相交的 1,2 与 3,4,5");

    // 不同 ids 集合：判据是 |R ∪ W|，不是 |R| 或 |W|
    let narrow: BTreeSet<u64> = [1, 2].into_iter().collect();
    let wide: BTreeSet<u64> = [1, 2, 3, 4, 5].into_iter().collect();
    // 读只看 {1,2} 取 2 个，写取 4 个（必须来自 5 个）：2+4 > |{1..5}|=5 → 相交
    assert_eq!(
        Explicit { ids: narrow.clone(), quorum_size: 2 }
            .intersects_with(&Explicit { ids: wide.clone(), quorum_size: 4 }),
        Some(true),
        "2+4>5，即便读的 ids 只有 2 个"
    );
    // 读取 1 个（{1} 或 {2}），写取 4 个 → 1+4 <= 5，可选出 R={1}、W={2,3,4,5} 不相交
    assert_eq!(
        Explicit { ids: narrow, quorum_size: 1 }
            .intersects_with(&Explicit { ids: wide, quorum_size: 4 }),
        Some(false),
        "1+4<=5 可不相交"
    );
}

#[test]
fn majority_always_intersects() {
    let ids: BTreeSet<u64> = (0..7).collect();
    let m = Majority { voters: ids.clone() };
    assert_eq!(m.intersects_with(&m), Some(true));
    // 4 个与 4 个必有交集（n=7，|R|=|W|=4 > 7/2）
    assert!(m.is_quorum([&0u64, &1, &2, &3]));
    assert!(!m.is_quorum([&0u64, &1, &2]));
}

#[test]
fn cross_kind_is_fail_closed() {
    let ids: BTreeSet<u64> = [1, 2, 3].into_iter().collect();
    let m = QuorumRule::Majority(Majority { voters: ids.clone() });
    let e = QuorumRule::Explicit(Explicit { ids, quorum_size: 2 });
    assert_eq!(m.intersects_with(&e), None, "跨种类必须 fail-closed");
}

// —— DESIGN §8.8-2：ClusterConfig::validate 的交叉校验（原缺口，骨架发现的） ——
fn cfg(voters: &[u64], quorum: BothQuorums<u64>) -> ClusterConfig<Kv> {
    ClusterConfig {
        voters: voters.iter().map(|&i| (i, BasicNode(i))).collect(),
        learners: BTreeMap::new(),
        quorum,
    }
}

#[test]
fn majority_voters_must_match_config_voters() {
    let m = Majority { voters: [1, 2, 3].into_iter().collect() };
    // 配置有 5 个 voter，但 Majority 只认 3 个 → 多数派门槛被悄悄降到 2
    let c = cfg(&[1, 2, 3, 4, 5], BothQuorums::Single {
        read: QuorumRule::Majority(m.clone()),
        write: QuorumRule::Majority(m),
    });
    assert_eq!(c.validate(), Err(QuorumError::IdsMismatch));

    // 对齐后通过
    let m2 = Majority { voters: [1, 2, 3, 4, 5].into_iter().collect() };
    let ok = cfg(&[1, 2, 3, 4, 5], BothQuorums::Single {
        read: QuorumRule::Majority(m2.clone()),
        write: QuorumRule::Majority(m2),
    });
    assert_eq!(ok.validate(), Ok(()));
}

#[test]
fn explicit_ids_may_be_a_subset_but_not_a_superset() {
    // 只让 2 个节点参与读，合法
    let sub = cfg(&[1, 2, 3, 4, 5], BothQuorums::Single {
        read: QuorumRule::Explicit(Explicit { ids: [1, 2].into_iter().collect(), quorum_size: 2 }),
        write: QuorumRule::Explicit(Explicit { ids: [1, 2, 3].into_iter().collect(), quorum_size: 2 }),
    });
    assert_eq!(sub.validate(), Ok(()));

    // 引用了不在 voters 里的节点，非法
    let bad = cfg(&[1, 2, 3], BothQuorums::Single {
        read: QuorumRule::Explicit(Explicit { ids: [1, 9].into_iter().collect(), quorum_size: 1 }),
        write: QuorumRule::Explicit(Explicit { ids: [1, 2, 3].into_iter().collect(), quorum_size: 2 }),
    });
    assert_eq!(bad.validate(), Err(QuorumError::IdsMismatch));
}

#[test]
fn learner_overlapping_voter_is_rejected() {
    let m = Majority { voters: [1u64, 2, 3].into_iter().collect() };
    let mut c = cfg(&[1, 2, 3], BothQuorums::Single {
        read: QuorumRule::Majority(m.clone()),
        write: QuorumRule::Majority(m),
    });
    c.learners.insert(3, BasicNode(3));
    assert_eq!(c.validate(), Err(QuorumError::IdsMismatch));
}
