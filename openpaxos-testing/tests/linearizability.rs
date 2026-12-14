//! 线性一致性历史检验器自测（验证合法并发历史通过 + 过期读/违例历史被精确捕获）。

use openpaxos_testing::linearizability::{HistoryEntry, KvOp, KvResult, check_linearizable};

#[test]
fn valid_concurrent_overlapping_history_is_linearizable() {
    let history = vec![
        HistoryEntry {
            invoke: 0,
            finish: 20,
            op: KvOp::Put {
                key: "x".to_owned(),
                value: 1,
            },
            result: KvResult::PutOk,
        },
        // 并发重叠读：既可以读到旧值 None 也可以读到新值 1，此处读到 1 合法。
        HistoryEntry {
            invoke: 5,
            finish: 25,
            op: KvOp::Get {
                key: "x".to_owned(),
            },
            result: KvResult::Get(Some(1)),
        },
        // 严格晚于 Put(1) 完成之后的读必须看到 1。
        HistoryEntry {
            invoke: 30,
            finish: 40,
            op: KvOp::Get {
                key: "x".to_owned(),
            },
            result: KvResult::Get(Some(1)),
        },
    ];
    check_linearizable(&history).expect("valid concurrent history must be linearizable");
}

#[test]
fn stale_read_after_completed_write_is_caught_as_violation() {
    let history = vec![
        HistoryEntry {
            invoke: 0,
            finish: 10,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: 1,
            },
            result: KvResult::PutOk,
        },
        HistoryEntry {
            invoke: 15,
            finish: 25,
            op: KvOp::Put {
                key: "k".to_owned(),
                value: 2,
            },
            result: KvResult::PutOk,
        },
        // 严格晚于 Put(2) 完成后却读回旧值 1：典型脑裂/过期租约读违例！
        HistoryEntry {
            invoke: 30,
            finish: 40,
            op: KvOp::Get {
                key: "k".to_owned(),
            },
            result: KvResult::Get(Some(1)),
        },
    ];
    let err = check_linearizable(&history).expect_err("stale read must be flagged");
    assert_eq!(err.key, "k");
}
