//! `Config` 的参数约束与 `Backoff`。

use openpaxos_types::{Backoff, Config, SnapshotPolicy};
use std::time::Duration;

#[test]
fn default_config_is_valid() {
    assert_eq!(Config::default().validate(), Ok(()));
}

#[test]
fn election_timeout_must_be_a_range() {
    let mut c = Config::default();
    c.election_timeout_max = c.election_timeout_min;
    assert_eq!(
        c.validate(),
        Err("election_timeout_min must be < election_timeout_max")
    );
}

#[test]
fn heartbeat_must_be_far_below_election_timeout() {
    let c = Config {
        election_timeout_min: Duration::from_millis(200),
        heartbeat_interval: Duration::from_millis(100),
        ..Config::default()
    };
    assert!(
        c.validate().is_err(),
        "心跳间隔超过 election_timeout/3 会误触发选主"
    );

    // 关闭心跳时该约束不适用
    assert_eq!(
        Config {
            enable_heartbeat: false,
            ..c
        }
        .validate(),
        Ok(())
    );
}

#[test]
fn zero_sized_limits_are_rejected() {
    assert!(
        Config {
            max_payload_entries: 0,
            ..Config::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        Config {
            max_pending_requests: 0,
            ..Config::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        Config {
            api_channel_size: 0,
            ..Config::default()
        }
        .validate()
        .is_err()
    );
}

#[test]
fn backoff_grows_and_caps() {
    let b = Backoff {
        base: Duration::from_millis(10),
        max: Duration::from_millis(100),
    };
    assert_eq!(b.delay(0), Duration::from_millis(10));
    assert_eq!(b.delay(1), Duration::from_millis(20));
    assert_eq!(b.delay(3), Duration::from_millis(80));
    assert_eq!(b.delay(4), Duration::from_millis(100), "封顶");
    assert_eq!(
        b.delay(u32::MAX),
        Duration::from_millis(100),
        "极大值不溢出"
    );
}

#[test]
fn snapshot_policy_default_is_count_based() {
    assert_eq!(
        Config::default().snapshot_policy,
        SnapshotPolicy::LogsSinceLast(10_000)
    );
}

// ─── declare_paxos_types! 的转发能力 ───

// 使用者会在自己的 crate 里给类型写文档注释与 derive。宏若不把 `#[..]` 原样转发，
// 这些写法会在**使用者的 crate 里**报 `error: no rules expected #`——库自己的测试
// 永远看不到这个错误，因为库内没有一处这么写。
/// 测试用的节点类型：只验证宏能把 `Node = <自定义类型>` 转发过去。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MyNode;

// 文档注释 + 额外 derive 必须都能落在生成的类型上。
openpaxos_types::declare_paxos_types! {
    /// 使用者写的文档注释。
    ///
    /// 多行也要能过。
    #[allow(dead_code)]
    DocConfig {
        Cmd = String,
        CmdResult = usize,
        NodeId = u64,
        Node = MyNode,
    }
}

#[test]
fn doc_comments_and_attributes_are_forwarded_to_the_generated_type() {
    // 能编译就说明转发成功；这里再确认类型名与关联类型都对。
    let _: openpaxos_types::CmdOf<DocConfig> = String::new();
    let _: openpaxos_types::NodeIdOf<DocConfig> = 7u64;
    let node: openpaxos_types::NodeOf<DocConfig> = MyNode;
    assert_eq!(node, MyNode);
}

// ─── `build_snapshot` 必须能返回不借用 `self` 的 future ───

// 引擎要让「建快照」与「apply」并发跑，所以 `build_snapshot` 的返回类型带
// `+ 'static`。实现方若照 `async fn` 写会得到 `error[E0477]`——这个错误只有在
// **外部实现者**照文档抄一遍才会出现，库里 `memstore` 是手写的，测不出来。
// 下面这个最小实现按正确写法写，编译通过本身即是断言。
mod snapshot_static {
    use openpaxos_types::{
        AppliedState, Ballot, IoError, Snapshot, SnapshotMeta, StateMachine, StoredEntry,
    };
    use std::future::Future;
    use std::marker::PhantomData;

    openpaxos_types::declare_paxos_types! {
        Cfg { Cmd = u8, CmdResult = () }
    }

    struct Sm(PhantomData<Cfg>);

    impl StateMachine<Cfg> for Sm {
        type SnapshotData = u8;

        fn applied_state(
            &mut self,
        ) -> impl Future<Output = Result<AppliedState<Cfg>, IoError>> + Send {
            std::future::ready(Ok(AppliedState {
                last_applied: 0,
                last_snapshot: None,
            }))
        }

        fn apply(
            &mut self,
            _entries: Vec<StoredEntry<Cfg>>,
        ) -> impl Future<Output = Result<Vec<(openpaxos_types::LogIndex, ())>, IoError>> + Send
        {
            std::future::ready(Ok(Vec::new()))
        }

        // 关键：显式 `+ 'static`，先取数据再 ready。
        fn build_snapshot(
            &mut self,
        ) -> impl Future<Output = Result<Snapshot<Cfg, u8>, IoError>> + Send + 'static {
            let data = 0u8;
            std::future::ready(Ok(Snapshot {
                meta: SnapshotMeta {
                    last_index: 0,
                    last_ballot: Ballot::zero(),
                    snapshot_id: "s0".to_owned(),
                    config: None,
                },
                data,
            }))
        }

        fn install_snapshot(
            &mut self,
            _snap: Snapshot<Cfg, u8>,
        ) -> impl Future<Output = Result<(), IoError>> + Send {
            std::future::ready(Ok(()))
        }

        fn current_snapshot(
            &mut self,
        ) -> impl Future<Output = Result<Option<Snapshot<Cfg, u8>>, IoError>> + Send {
            std::future::ready(Ok(None))
        }
    }

    #[test]
    fn build_snapshot_future_is_static() {
        // 编译期断言：返回的 future 不借用 `self`，所以能脱离实现体被持有。
        let mut sm = Sm(PhantomData);
        let fut: std::pin::Pin<Box<dyn Future<Output = _> + Send>> = Box::pin(sm.build_snapshot());
        // 若 future 借用了 `sm`，这次 move 编译不过——`+ 'static` 就是这个意思。
        let mut taken = std::mem::ManuallyDrop::new(sm);
        let _ = &mut taken;
        drop(fut);
    }

    #[test]
    fn message_partial_eq_never_equates_distinct_variants() {
        let b = Ballot::new(0, 1, 0, 1);
        assert_ne!(
            openpaxos_types::Message::<Cfg>::Accepted { ballot: b, upto: 5 },
            openpaxos_types::Message::<Cfg>::Decide { ballot: b, upto: 5 },
            "Accepted 与 Decide 是不同变体，绝不能判等"
        );
        assert_ne!(
            openpaxos_types::Message::<Cfg>::LogSuffix {
                ballot: b,
                from: 1,
                entries: Vec::new(),
            },
            openpaxos_types::Message::<Cfg>::AcceptDecide {
                ballot: b,
                from: 1,
                entries: Vec::new(),
            },
            "LogSuffix 与 AcceptDecide 是不同变体，绝不能判等"
        );
    }

    #[test]
    fn config_validate_rejects_zero_purge_batch_and_write_timeout() {
        let c = openpaxos_types::Config {
            purge_batch_size: 0,
            ..openpaxos_types::Config::default()
        };
        assert!(c.validate().is_err());
        let c = openpaxos_types::Config {
            max_uncommitted_suffix: 0,
            ..openpaxos_types::Config::default()
        };
        assert!(c.validate().is_err());
        let c = openpaxos_types::Config {
            write_timeout: std::time::Duration::ZERO,
            ..openpaxos_types::Config::default()
        };
        assert!(c.validate().is_err());
    }
}
