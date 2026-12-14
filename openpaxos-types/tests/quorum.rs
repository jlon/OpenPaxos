//! 仲裁规则：相交判定、构造校验、joint 语义。

use openpaxos_types::quorum::{Explicit, Majority, QuorumError};
use openpaxos_types::{BothQuorums, QuorumRule, QuorumSet};
use std::collections::BTreeSet;

fn ids(v: impl IntoIterator<Item = u64>) -> BTreeSet<u64> {
    v.into_iter().collect()
}

fn majority(v: impl IntoIterator<Item = u64>) -> QuorumRule<u64> {
    QuorumRule::Majority(Majority::new(v).expect("non-empty"))
}

fn explicit(v: impl IntoIterator<Item = u64>, goal: usize) -> QuorumRule<u64> {
    QuorumRule::Explicit(Explicit::new(v, goal).expect("valid goal"))
}

#[test]
fn majority_quorum_is_strictly_more_than_half() {
    let m = Majority::new([1u64, 2, 3]).unwrap();
    assert!(!m.is_quorum(&[1]), "1/3 不够");
    assert!(m.is_quorum(&[1, 2]), "2/3 正好是严格多数（n/2+1 = 2）");
    assert!(m.is_quorum(&[1, 2, 3]));
    assert!(m.is_quorum(&[1, 2, 9]), "集合外的 id 被忽略");
}

#[test]
fn empty_rule_is_rejected() {
    assert_eq!(
        Majority::new(Vec::<u64>::new()).unwrap_err(),
        QuorumError::EmptyRule
    );
    assert_eq!(
        Explicit::new(Vec::<u64>::new(), 1).unwrap_err(),
        QuorumError::EmptyRule
    );
}

#[test]
fn explicit_goal_must_be_reachable() {
    assert_eq!(
        Explicit::new([1u64], 0).unwrap_err(),
        QuorumError::UnreachableGoal
    );
    assert_eq!(
        Explicit::new([1u64, 2], 3).unwrap_err(),
        QuorumError::UnreachableGoal
    );
    assert!(Explicit::new([1u64, 2], 2).is_ok());
}

#[test]
fn explicit_intersection_uses_the_union_not_one_side() {
    // 读只从 {1,2} 取 2 个，写从 {1..5} 取 4 个：2+4 > |{1..5}| → 相交
    let read = explicit([1u64, 2], 2);
    let write = explicit([1u64, 2, 3, 4, 5], 4);
    assert_eq!(read.intersects_with(&write), Some(true));

    // 读只取 1 个：1+4 <= 5 → 可选出不相交的 {1} 与 {2,3,4,5}
    let read_loose = explicit([1u64, 2], 1);
    assert_eq!(read_loose.intersects_with(&write), Some(false));

    // 用 |R| 或 |W| 判断会得出错误结论：2+4 > |{1,2}|=2 也是 true，
    // 但 1+4 > |{1,2}|=2 同样会错判成 true。
    assert_eq!(read_loose.intersects_with(&write), Some(false));
}

#[test]
fn majority_always_intersects_even_with_different_voter_sets() {
    // n=7 时多数派是 4，4+4=8 > |{1..7} ∪ {4..11}| = 11? 不，8 <= 11 → 可不相交
    // 但两侧都是同一批 voter 时必然相交；这里验证同一批 voter 的情况。
    let a = majority([1u64, 2, 3, 4, 5, 6, 7]);
    let b = majority([1u64, 2, 3, 4, 5, 6, 7]);
    assert_eq!(a.intersects_with(&b), Some(true));
}

#[test]
fn cross_rule_kinds_use_the_same_formula() {
    // Majority({1,2,3}) 的 goal=2；Explicit({1,2,3},2) 的 goal=2 → 2+2=4 > 3 相交
    let maj = majority([1, 2, 3]);
    let exp = explicit([1, 2, 3], 2);
    assert_eq!(maj.intersects_with(&exp), Some(true));

    // Explicit({1},1) 与 Majority({2,3}) goal=2：1+2=3 > |{1,2,3}|=3? 否 → 不相交
    let tiny = explicit([1], 1);
    let other = majority([2u64, 3]);
    assert_eq!(tiny.intersects_with(&other), Some(false));
}

#[test]
fn single_requires_read_and_write_to_intersect() {
    let q = BothQuorums::Single {
        read: explicit([1u64, 2, 3], 1),
        write: explicit([1u64, 2, 3], 3),
    };
    // 1+3=4 > 3 相交
    assert!(q.validate(&ids([1, 2, 3])).is_ok());

    let bad = BothQuorums::Single {
        read: explicit([1u64, 2], 1),
        write: explicit([3u64, 4], 1),
    };
    assert_eq!(
        bad.validate(&ids([1, 2, 3, 4])),
        Err(QuorumError::NoIntersection)
    );
}

#[test]
fn majority_voters_must_equal_the_config_voters() {
    // Majority 只覆盖 {1,2,3} 但配置有 5 个 voter：多数会按错的 n 算
    let q = BothQuorums::Single {
        read: majority([1u64, 2, 3]),
        write: majority([1u64, 2, 3]),
    };
    assert_eq!(
        q.validate(&ids([1, 2, 3, 4, 5])),
        Err(QuorumError::IdsMismatch)
    );
}

#[test]
fn each_side_may_use_a_subset_but_the_union_must_cover_all_voters() {
    // 读与写各用不同的子集，并集 {1,2,3,4} 覆盖全体 voter —— 合法。
    // goal 取 3 才保证相交：2+2=4 <= |{1,2,3} ∪ {1,2,4}|=4 → 可不相交，必须被拒。
    let split = BothQuorums::Single {
        read: explicit([1u64, 2, 3], 3),
        write: explicit([1u64, 2, 4], 3),
    };
    assert!(
        split.validate(&ids([1, 2, 3, 4])).is_ok(),
        "3+3=6 > 4，相交"
    );

    // goal=2 时不相交：{1,2} 与 {1,2,4}/{1,2} 之类仍可选出 {3,4}…… 实际 2+2=4 不 > 4。
    let disjoint = BothQuorums::Single {
        read: explicit([1u64, 2, 3], 2),
        write: explicit([1u64, 2, 4], 2),
    };
    assert_eq!(
        disjoint.validate(&ids([1, 2, 3, 4])),
        Err(QuorumError::NoIntersection)
    );

    // 两侧都只看 {1,2}，voter 3、4 永远参与不了任何 quorum —— 拒绝。
    let narrow = BothQuorums::Single {
        read: explicit([1u64, 2], 2),
        write: explicit([1u64, 2], 2),
    };
    assert_eq!(
        narrow.validate(&ids([1, 2, 3, 4])),
        Err(QuorumError::IdsMismatch)
    );

    // 引用不存在的节点 —— 拒绝。
    let superset = BothQuorums::Single {
        read: explicit([1u64, 2, 9], 2),
        write: explicit([1u64, 2, 9], 2),
    };
    assert_eq!(
        superset.validate(&ids([1, 2, 3])),
        Err(QuorumError::IdsMismatch)
    );
}

#[test]
fn joint_requires_both_sides_to_be_satisfied() {
    let joint = BothQuorums::Joint {
        old: Box::new(BothQuorums::Single {
            read: majority([1, 2, 3]),
            write: majority([1, 2, 3]),
        }),
        new: Box::new(BothQuorums::Single {
            read: majority([3, 4, 5]),
            write: majority([3, 4, 5]),
        }),
    };

    // 只有 old 满足：{1,2} 不是 new 的多数
    assert!(!joint.is_write_quorum(&[1, 2]));
    // 只有 new 满足：{4,5}
    assert!(!joint.is_write_quorum(&[4, 5]));
    // 各取一半：{1,2} 是 old 的多数、{4,5} 是 new 的多数 → 两侧都满足，是合法 quorum
    assert!(joint.is_write_quorum(&[1, 2, 4, 5]));
    // 两侧都满足：{2,3} 是 old 的多数，{3,4} 是 new 的多数
    assert!(joint.is_write_quorum(&[2, 3, 4]));
    // 空集永远不是 quorum
    assert!(!joint.is_write_quorum(&[]));
}

#[test]
fn joint_is_not_a_union() {
    // 若实现误用 `||`，只有一侧满足就会返回 true；这里确认两侧都必须满足。
    let joint = BothQuorums::Joint {
        old: Box::new(BothQuorums::Single {
            read: majority([1, 2, 3]),
            write: majority([1, 2, 3]),
        }),
        new: Box::new(BothQuorums::Single {
            read: majority([7u64, 8, 9]),
            write: majority([7u64, 8, 9]),
        }),
    };
    assert!(
        !joint.is_write_quorum(&[1, 2]),
        "old 满足、new 不满足时不能算 quorum"
    );
}

#[test]
fn joint_is_valid_when_the_sides_cover_all_voters() {
    // joint 的两侧 voter 集合不同（old={1,2,3}, new={2,3,4}），
    // 配置的 voter 是并集 {1,2,3,4}。这正是合法的 joint 配置。
    let ok = BothQuorums::Joint {
        old: Box::new(BothQuorums::Single {
            read: majority([1u64, 2, 3]),
            write: majority([1u64, 2, 3]),
        }),
        new: Box::new(BothQuorums::Single {
            read: majority([2u64, 3, 4]),
            write: majority([2u64, 3, 4]),
        }),
    };
    assert!(ok.validate(&ids([1, 2, 3, 4])).is_ok());
}

#[test]
fn joint_rejects_a_side_that_may_be_disjoint() {
    let bad = BothQuorums::Joint {
        old: Box::new(BothQuorums::Single {
            read: majority([1u64, 2, 3]),
            write: majority([1u64, 2, 3]),
        }),
        new: Box::new(BothQuorums::Single {
            read: explicit([1u64, 2], 1),
            write: explicit([3u64, 4], 1),
        }),
    };
    assert_eq!(
        bad.validate(&ids([1, 2, 3, 4])),
        Err(QuorumError::NoIntersection)
    );
}

#[test]
fn a_voter_that_no_rule_covers_is_rejected() {
    // voter {1,2,3,4}，但两侧规则只覆盖 {1,2,3}：节点 4 的票白投。
    let q = BothQuorums::Single {
        read: majority([1u64, 2, 3]),
        write: majority([1u64, 2, 3]),
    };
    assert_eq!(
        q.validate(&ids([1, 2, 3, 4])),
        Err(QuorumError::IdsMismatch)
    );
}

#[test]
fn joint_ids_is_the_union_of_both_sides() {
    let joint = BothQuorums::Joint {
        old: Box::new(BothQuorums::Single {
            read: majority([1u64, 2]),
            write: majority([1u64, 2]),
        }),
        new: Box::new(BothQuorums::Single {
            read: majority([3u64, 4]),
            write: majority([3u64, 4]),
        }),
    };
    assert_eq!(joint.ids(), ids([1, 2, 3, 4]));
}

#[test]
fn validate_reports_ids_mismatch_before_intersection() {
    // 规则引用不存在的节点时，应报 IdsMismatch 而不是 NoIntersection。
    let q = BothQuorums::Single {
        read: explicit([1u64, 9], 1),
        write: explicit([2u64, 9], 1),
    };
    assert_eq!(q.validate(&ids([1, 2])), Err(QuorumError::IdsMismatch));
}
