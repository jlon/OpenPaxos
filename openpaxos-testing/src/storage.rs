//! `StorageSuite`：对 `LogStore` 与 `StateMachine` 的契约测试。
//!
//! # 为什么要有它
//!
//! 存储是**唯一**能让共识算法出错的底层：引擎的所有不变式（I1–I13）最终都归结为
//! 「`write` 之后读得到、读不到就报错、不产生中间态」。这些性质**无法从类型上表达**，
//! 只能在运行时逐条验证。openraft 有一份同形状的 `testing/log/Suite`，说明这套契约
//! 能被独立 crate 复用（`docs/DESIGN.md` §9.2）。
//!
//! # 用法
//!
//! ```ignore
//! #[tokio::test]
//! async fn my_log_store_obeys_the_contract() {
//!     openpaxos_testing::storage::StorageSuite::new(|| MyLog::new(), || MySm::new())
//!         .test_all()
//!         .await;
//! }
//! ```
//!
//! 每个用例都会新建一份存储，互不影响。失败时 panic 的消息就是契约条文。

use openpaxos_types::{
    AppliedState, CmdOf, Entry, IoError, LogBatch, LogIndex, LogReader, LogStore, PaxosTypeConfig,
    SnapshotMeta, StoredEntry,
};
use std::fmt::Debug;
use std::future::Future;

/// 一份待测存储的构造器。
///
/// 用 `Fn` 而不是 `FnOnce`：每个用例都要一份干净的存储，
/// 用例之间不能共享状态（否则一个用例的失败会污染下一个）。
pub struct StorageSuite<C, L, S, MakeLog, MakeSm>
where
    C: PaxosTypeConfig,
    L: LogStore<C>,
    S: openpaxos_types::StateMachine<C>,
{
    make_log: MakeLog,
    make_sm: MakeSm,
    _marker: std::marker::PhantomData<(C, L, S)>,
}

impl<C, L, S, MakeLog, MakeSm> StorageSuite<C, L, S, MakeLog, MakeSm>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Clone + PartialEq + Debug,
    L: LogStore<C>,
    S: openpaxos_types::StateMachine<C>,
    MakeLog: Fn() -> L,
    MakeSm: Fn() -> S,
{
    /// 构造套件。
    pub fn new(make_log: MakeLog, make_sm: MakeSm) -> Self {
        Self {
            make_log,
            make_sm,
            _marker: std::marker::PhantomData,
        }
    }

    /// 跑全部用例。
    ///
    /// 任意一条失败即 panic（消息里带契约条文）。全通过不返回任何东西——
    /// 「跑完没 panic」就是通过信号。
    pub async fn test_all(&self) {
        self.empty_log_is_empty().await;
        self.append_is_readable().await;
        self.append_rejects_a_gap().await;
        self.truncate_above_decided_is_allowed().await;
        self.truncate_at_or_below_decided_is_rejected().await;
        self.purge_hides_the_prefix().await;
        self.decided_is_monotonic().await;
        self.write_is_atomic().await;
        self.reading_below_first_index_is_an_error().await;
        self.state_round_trips_after_reopen().await;
        self.sm_apply_is_idempotent().await;
        self.sm_busy_can_be_retried().await;
        self.sm_snapshot_round_trips().await;
    }

    fn empty_log_is_empty(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            let state = log.state().await.expect("state() failed on an empty store");
            assert_eq!(
                state.accepted_idx, 0,
                "a fresh store must have accepted_idx = 0"
            );
            assert_eq!(
                state.decided_idx, 0,
                "a fresh store must have decided_idx = 0"
            );
            assert_eq!(state.first_index, 1, "a fresh store starts at index 1");
        }
    }

    fn append_is_readable(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            let batch = LogBatch {
                entries: entries(1..=3),
                ..LogBatch::default()
            };
            let state = log.write(batch).await.expect("append failed");
            assert_eq!(
                state.last_index, 3,
                "last_index must follow the appended entries"
            );
            assert_eq!(
                state.accepted_idx, 3,
                "accepted_idx must follow the appended entries"
            );
            let got = log.reader().entries(1..4).await.expect("read failed");
            assert_eq!(got.len(), 3, "all three appended entries must be readable");
            assert_eq!(got[0].index, 1);
            assert_eq!(got[2].index, 3);
        }
    }

    fn append_rejects_a_gap(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            // 从空库直接写 2..=3：索引 1 不存在。日志必须连续，这是 `LogReader` 能
            // 「读到缺口就停」的前提，也是 `apply` 不会静默跳条目的保证。
            let batch = LogBatch {
                entries: entries(2..=3),
                ..LogBatch::default()
            };
            let result = log.write(batch).await;
            assert!(
                result.is_err(),
                "an append with a hole must be rejected, got {result:?}"
            );
        }
    }

    fn truncate_above_decided_is_allowed(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=5),
                decided_idx: Some(2),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            // `truncate_from == decided_idx + 1` 必须被接受（`DESIGN.md` §16.3 的边界）。
            let state = log
                .write(LogBatch {
                    truncate_from: Some(3),
                    ..LogBatch::default()
                })
                .await
                .expect("truncate_from == decided + 1 must be accepted");
            assert_eq!(
                state.last_index, 2,
                "truncate must drop everything after decided_idx"
            );
        }
    }

    fn truncate_at_or_below_decided_is_rejected(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=5),
                decided_idx: Some(3),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            for bad in [1, 3] {
                let result = log
                    .write(LogBatch {
                        truncate_from: Some(bad),
                        ..LogBatch::default()
                    })
                    .await;
                assert!(
                    result.is_err(),
                    "truncate_from = {bad} <= decided_idx = 3 must be rejected (I5), got {result:?}"
                );
            }
        }
    }

    fn purge_hides_the_prefix(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            // 压缩只能到已 decide 的位置：把未决定的条目抹掉等于丢掉「已被接受但还没决定」
            // 的值，重启后无法解释（`DESIGN.md` §6）。
            log.write(LogBatch {
                entries: entries(1..=5),
                decided_idx: Some(5),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            let state = log
                .write(LogBatch {
                    purge_upto: Some(3),
                    ..LogBatch::default()
                })
                .await
                .expect("purge failed");
            assert!(
                state.first_index >= 4,
                "purge_upto = 3 must move first_index past 3"
            );
            let rest = log
                .reader()
                .entries(4..6)
                .await
                .expect("read after purge failed");
            assert_eq!(rest.len(), 2, "entries above the purge point must survive");
        }
    }

    fn decided_is_monotonic(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=5),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            log.write(LogBatch {
                decided_idx: Some(4),
                ..LogBatch::default()
            })
            .await
            .expect("first decide failed");
            // 下调已决定的索引会让已决定的值凭空消失（违 I1/T2）。
            let result = log
                .write(LogBatch {
                    decided_idx: Some(2),
                    ..LogBatch::default()
                })
                .await;
            assert!(
                result.is_err(),
                "decided_idx must never move backwards, got {result:?}"
            );
        }
    }

    fn write_is_atomic(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=2),
                decided_idx: Some(2),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            // 一个必然失败的批：条目本身合法（3..=4 连续），但 `truncate_from = 2`
            // 落在已决定区间里（I5）。整批必须都不生效——包括那两条合法条目。
            let bad = LogBatch {
                entries: entries(3..=4),
                truncate_from: Some(2),
                ..LogBatch::default()
            };
            assert!(log.write(bad).await.is_err(), "the batch must fail");
            let state = log.state().await.expect("state failed");
            assert_eq!(
                state.last_index, 2,
                "a failed atomic batch must not leave its entries behind"
            );
            assert_eq!(
                state.decided_idx, 2,
                "a failed batch must not roll back decision either"
            );
            let got = log.reader().entries(1..3).await.expect("read failed");
            assert_eq!(got.len(), 2);
        }
    }

    fn reading_below_first_index_is_an_error(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=5),
                decided_idx: Some(5),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            log.write(LogBatch {
                purge_upto: Some(3),
                ..LogBatch::default()
            })
            .await
            .expect("purge failed");
            // **必须是错误，不能是「返回空」**：空结果会被引擎当成「这段没有条目」，
            // 而它其实只是被压缩了——两者引出完全不同的恢复动作（快照 vs 继续）。
            let result = log.reader().entries(1..3).await;
            assert!(
                result.is_err(),
                "reading a purged range must fail loudly, got {result:?}"
            );
        }
    }

    fn state_round_trips_after_reopen(&self) -> impl Future<Output = ()> + Send {
        let mut log = (self.make_log)();
        async move {
            log.write(LogBatch {
                entries: entries(1..=4),
                decided_idx: Some(2),
                ..LogBatch::default()
            })
            .await
            .expect("setup failed");
            // 同一份存储再次查询状态：模拟「重启后 `LogStore::state()`」。
            // 不是真的重建对象——构造器只暴露了 `Fn() -> L`，再造一份会是空库。
            let state = log.state().await.expect("state failed");
            assert_eq!(state.last_index, 4);
            assert_eq!(state.decided_idx, 2);
            assert_eq!(state.first_index, 1);
        }
    }

    fn sm_apply_is_idempotent(&self) -> impl Future<Output = ()> + Send {
        let mut sm = (self.make_sm)();
        async move {
            let batch = entries(1..=3);
            sm.apply(batch.clone()).await.expect("apply failed");
            // 崩溃重放会把同一批再投一次：实现方必须按 `last_applied` 去重
            // （`StateMachine::apply` 的文档契约）。
            sm.apply(batch)
                .await
                .expect("re-applying the same batch must succeed");
            let applied = sm.applied_state().await.expect("applied_state failed");
            assert_eq!(applied.last_applied, 3, "re-applying must not double-count");
        }
    }

    fn sm_busy_can_be_retried(&self) -> impl Future<Output = ()> + Send {
        let mut sm = (self.make_sm)();
        async move {
            // `Busy` 的语义是「现在不行，等下来」——引擎会退避重试。
            // 这条用例要求：一次 `Busy` 不能把状态机推进到半途（否则重试会重复应用）。
            let mut retried = false;
            for _ in 0..100 {
                match sm.apply(entries(1..=2)).await {
                    Ok(_) => {
                        retried = true;
                        break;
                    }
                    Err(IoError::Busy) => {}
                    Err(e) => panic!("apply must only fail with Busy when transient, got {e:?}"),
                }
            }
            assert!(
                retried,
                "a Busy state machine must eventually accept the batch"
            );
            let applied = sm.applied_state().await.expect("applied_state failed");
            assert_eq!(applied.last_applied, 2);
        }
    }

    fn sm_snapshot_round_trips(&self) -> impl Future<Output = ()> + Send {
        let mut sm = (self.make_sm)();
        async move {
            sm.apply(entries(1..=4)).await.expect("apply failed");
            let before = sm.applied_state().await.expect("applied_state failed");
            let snapshot = sm.build_snapshot().await.expect("build_snapshot failed");
            assert!(
                snapshot.meta.last_index >= before.last_applied,
                "a snapshot cannot be older than what was applied"
            );
            // 安装到同一份状态机：结果必须一致，且 `applied_state` 的水位不低于快照。
            let meta = snapshot.meta.clone();
            sm.install_snapshot(snapshot)
                .await
                .expect("install_snapshot failed");
            let after = sm
                .applied_state()
                .await
                .expect("applied_state after install failed");
            assert!(
                after.last_applied >= meta.last_index,
                "installing a snapshot must move last_applied to it"
            );
            assert!(
                matches!(after.last_snapshot, Some(ref m) if m.last_index == meta.last_index),
                "current snapshot must be recorded, got {:?}",
                after.last_snapshot
            );
        }
    }
}

fn entries<C: PaxosTypeConfig>(range: std::ops::RangeInclusive<LogIndex>) -> Vec<StoredEntry<C>>
where
    CmdOf<C>: Clone,
{
    range
        .map(|index| StoredEntry {
            index,
            entry: Entry::Blank,
        })
        .collect()
}

/// 只在测试里用得上的辅助：把 `AppliedState` 压成 `(last_applied, snapshot_index)`。
///
/// 有它才能在不引入额外 trait 的情况下对「安装快照后水位」做断言。
#[must_use]
pub fn applied_shape<C: PaxosTypeConfig>(state: &AppliedState<C>) -> (LogIndex, Option<LogIndex>) {
    (
        state.last_applied,
        state
            .last_snapshot
            .as_ref()
            .map(|m: &SnapshotMeta<C>| m.last_index),
    )
}
