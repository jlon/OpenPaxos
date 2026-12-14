//! `openpaxos-memstore`：内存版 `LogStore` 与 `StateMachine` 参照实现。
//!
//! # 它的位置
//!
//! 这是**参照实现**，不是玩具：它逐条满足 `docs/DESIGN.md` §6 的存储契约，
//! 并通过 `openpaxos-testing` 的 `StorageSuite`。想写 `RocksDB` / `sled` / WAL 版本的人
//! 应该先读这里的三个关键选择：
//!
//! 1. **一份 `RwLock` 包住整份日志状态**：`write` 拿写锁做一次整体替换，
//!    `reader` 拿读锁。于是「截断已生效但追加尚未可见」的中间态在物理上不存在
//!    （`DESIGN.md` §6 的可见性契约）。
//! 2. **先校验后生效**：所有拒绝条件在改数据之前检查完，任一条不满足就整批返回
//!    `Err`，一个字节都不改。这就是原子性。
//! 3. **被压缩的区间读起来是错误不是空**：空结果会被引擎解释成「这段没有条目」，
//!    而它其实是「这段已经不在了」，两者的后续动作完全不同（继续 vs 装快照）。

#![warn(missing_docs)]

use openpaxos_types::{
    AppliedState, Entry, IoError, LogBatch, LogIndex, LogReader, LogState, LogStore,
    PaxosTypeConfig, Snapshot, SnapshotMeta, StateMachine, StoredEntry,
};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

/// 把一条消息包成 `IoError::Storage`。
fn storage_err(msg: impl std::fmt::Display) -> IoError {
    IoError::Storage(msg.to_string().into())
}

/// 内存日志的共享内核。
struct Inner<C: PaxosTypeConfig> {
    entries: BTreeMap<LogIndex, StoredEntry<C>>,
    state: LogState<C>,
}

/// 内存 [`LogStore`]。
///
/// `Clone` 是**共享**（`Arc` 内部），不是复制：多节点测试里可以把手柄发给别人，
/// 看到的是同一份数据。
pub struct MemLog<C: PaxosTypeConfig> {
    inner: Arc<RwLock<Inner<C>>>,
}

impl<C: PaxosTypeConfig> Clone for MemLog<C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<C: PaxosTypeConfig> Default for MemLog<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: PaxosTypeConfig> MemLog<C> {
    /// 空日志。
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(Inner {
                entries: BTreeMap::new(),
                state: LogState {
                    promised: openpaxos_types::Ballot::zero(),
                    accepted_ballot: openpaxos_types::Ballot::zero(),
                    accepted_idx: 0,
                    decided_idx: 0,
                    first_index: 1,
                    last_index: 0,
                    last_config: None,
                },
            })),
        }
    }

    /// 直接灌一段日志（测试与示例用，绕过 `write` 的校验）。
    ///
    /// 仅供「先把库摆到某个状态」的场景；正常路径一律走 [`LogStore::write`]。
    ///
    /// # Panics
    /// 传入的 `entries` 索引不连续时 panic——这是构造错误，不是运行时错误。
    pub fn seed(&self, entries: &[StoredEntry<C>], decided_idx: LogIndex) {
        let mut g = self.inner.write().expect("memstore lock");
        for e in entries {
            g.entries.insert(e.index, e.clone());
        }
        let last = entries.last().map_or(0, |e| e.index);
        g.state.last_index = last.max(g.state.last_index);
        g.state.accepted_idx = g.state.last_index;
        g.state.decided_idx = decided_idx;
        g.state.last_config = g.entries.values().rev().find_map(|e| match &e.entry {
            Entry::Config(c) => Some((e.index, c.clone())),
            _ => None,
        });
    }
}

impl<C: PaxosTypeConfig> LogStore<C> for MemLog<C> {
    type Reader = MemReader<C>;

    fn state(&mut self) -> impl std::future::Future<Output = Result<LogState<C>, IoError>> + Send {
        // 先把状态复制出来，再返回 future：future 不能借用 `self`。
        let state = self.inner.read().expect("memstore lock").state.clone();
        async move { Ok(state) }
    }

    fn reader(&self) -> Self::Reader {
        MemReader {
            inner: Arc::clone(&self.inner),
            first_index: self.inner.read().expect("memstore lock").state.first_index,
        }
    }

    fn write(
        &mut self,
        batch: LogBatch<C>,
    ) -> impl std::future::Future<Output = Result<LogState<C>, IoError>> + Send {
        let mut g = self.inner.write().expect("memstore lock");
        // ---- 校验阶段：任何一条不满足就整体拒绝，数据不动 ----
        if let Some(from) = batch.truncate_from
            && from <= g.state.decided_idx
        {
            return ready(Err(storage_err(format!(
                "truncate_from {from} <= decided_idx {} (I5)",
                g.state.decided_idx
            ))));
        }
        if let Some(d) = batch.decided_idx
            && d < g.state.decided_idx
        {
            return ready(Err(storage_err(format!(
                "decided_idx would regress from {} to {d}",
                g.state.decided_idx
            ))));
        }
        if let Some(upto) = batch.purge_upto
            && upto > g.state.decided_idx
        {
            // 压缩到 decide 之后会连「已接受未决定」的条目一起抹掉，而这些条目的
            // ballot 还挂在 `accepted_ballot` 上——重启后无法解释。
            return ready(Err(storage_err(format!(
                "purge_upto {upto} > decided_idx {}",
                g.state.decided_idx
            ))));
        }
        if let Some(first) = batch.entries.first() {
            // 追加必须紧接在「本批截断之后」的末尾：`truncate_from` 把日志截到 `from - 1`，
            // 所以新条目必须从 `from` 开始；没有截断时就从 `last_index + 1` 开始。
            // 允许「截断后不追加」和「只追加」两种组合，但两者混用时起点必须对得上，
            // 否则日志里会出现引擎无法解释的洞。
            let expect = batch.truncate_from.unwrap_or(g.state.last_index + 1);
            if first.index != expect {
                return ready(Err(storage_err(format!(
                    "append starts at {} but the log expects {expect}",
                    first.index
                ))));
            }
        }
        if !batch
            .entries
            .windows(2)
            .all(|w| w[1].index == w[0].index + 1)
        {
            return ready(Err(storage_err("appended entries are not contiguous")));
        }

        // ---- 生效阶段：先算好新状态，再一次性提交 ----
        if let Some(upto) = batch.purge_upto {
            g.entries.retain(|i, _| *i > upto);
            g.state.first_index = g.state.first_index.max(upto + 1);
        }
        if let Some(from) = batch.truncate_from {
            g.entries.retain(|i, _| *i < from);
            g.state.last_index = from - 1;
            g.state.accepted_idx = g.state.accepted_idx.min(from - 1);
        }
        for e in batch.entries {
            if let Entry::Config(c) = &e.entry {
                g.state.last_config = Some((e.index, c.clone()));
            }
            g.state.last_index = e.index;
            g.state.accepted_idx = g.state.accepted_idx.max(e.index);
            g.entries.insert(e.index, e);
        }
        if let Some(b) = batch.promised {
            g.state.promised = b;
        }
        if let Some(b) = batch.accepted_ballot {
            g.state.accepted_ballot = b;
        }
        if let Some(d) = batch.decided_idx {
            g.state.decided_idx = d;
        }
        let state = g.state.clone();
        drop(g);
        ready(Ok(state))
    }
}

/// 立刻就绪的 future（避免 `async move` 带来的额外状态机）。
fn ready<T>(v: T) -> std::future::Ready<T> {
    std::future::ready(v)
}

/// 日志读句柄。
///
/// 持有 `Arc<RwLock<..>>` 而不持有 `&MemLog`：这样 `LogStore` 被移进 `Core` 之后
/// 读句柄仍然可用（复制流就是这样用的）。
pub struct MemReader<C: PaxosTypeConfig> {
    inner: Arc<RwLock<Inner<C>>>,
    /// 句柄创建时的下界，只用于诊断信息。
    first_index: LogIndex,
}

impl<C: PaxosTypeConfig> Clone for MemReader<C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            first_index: self.first_index,
        }
    }
}

impl<C: PaxosTypeConfig> LogReader<C> for MemReader<C> {
    fn entries(
        &self,
        range: std::ops::Range<LogIndex>,
    ) -> impl std::future::Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send {
        let g = self.inner.read().expect("memstore lock");
        // **被压缩的区间必须报错**：返回空会被当成「这段本来就没有」，引擎就不会去装快照。
        if range.start < g.state.first_index {
            let first = g.state.first_index;
            let start = range.start;
            let hint = self.first_index;
            drop(g);
            return ready(Err(storage_err(format!(
                "reading {start} is below first_index {first} (handle created at {hint}); take a snapshot instead"
            ))));
        }
        let mut out =
            Vec::with_capacity(usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0));
        for i in range {
            let Some(e) = g.entries.get(&i) else { break };
            out.push(e.clone());
        }
        // 请求的区间超过了日志末尾：这不是错误（正常追赶），但不能凭空补洞。
        drop(g);
        ready(Ok(out))
    }
}

/// 内存状态机的内核。
struct SmInner<C: PaxosTypeConfig> {
    applied: Vec<StoredEntry<C>>,
    last_applied: LogIndex,
    snapshot: Option<SnapshotMeta<C>>,
    /// `apply` 在第一次被调用时返回一次 `Busy`（模拟「正在建快照」），
    /// 让 `StorageSuite` 的重试用例有东西可测。
    busy_once: bool,
}

/// 内存状态机：把命令按索引累加进一个 `Vec`。
///
/// `Clone` 是共享（`Arc` 内部），多个节点可以指向同一个状态机来观察最终一致性。
pub struct MemSm<C: PaxosTypeConfig> {
    inner: Arc<RwLock<SmInner<C>>>,
}

impl<C: PaxosTypeConfig> Clone for MemSm<C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<C: PaxosTypeConfig> Default for MemSm<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: PaxosTypeConfig> MemSm<C> {
    /// 空状态机。
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(SmInner {
                applied: Vec::new(),
                last_applied: 0,
                snapshot: None,
                busy_once: false,
            })),
        }
    }

    /// 让**下一次** `apply` 返回一次 [`IoError::Busy`]（用于验证引擎的重试路径）。
    pub fn fail_next_apply_with_busy(&self) {
        let mut g = self.inner.write().expect("memstore lock");
        g.busy_once = true;
    }

    /// 已应用的记录（测试断言用）。
    #[must_use]
    pub fn applied(&self) -> Vec<StoredEntry<C>> {
        self.inner.read().expect("memstore lock").applied.clone()
    }

    /// 已应用到哪。
    #[must_use]
    pub fn last_applied(&self) -> LogIndex {
        self.inner.read().expect("memstore lock").last_applied
    }
}

impl<C: PaxosTypeConfig> StateMachine<C> for MemSm<C> {
    type SnapshotData = Vec<StoredEntry<C>>;

    fn applied_state(
        &mut self,
    ) -> impl std::future::Future<Output = Result<AppliedState<C>, IoError>> + Send {
        let g = self.inner.read().expect("memstore lock");
        let out = AppliedState {
            last_applied: g.last_applied,
            last_snapshot: g.snapshot.clone(),
        };
        drop(g);
        ready(Ok(out))
    }

    fn apply(
        &mut self,
        entries: Vec<StoredEntry<C>>,
    ) -> impl std::future::Future<
        Output = Result<Vec<(LogIndex, openpaxos_types::CmdResultOf<C>)>, IoError>,
    > + Send {
        let mut g = self.inner.write().expect("memstore lock");
        if g.busy_once {
            g.busy_once = false;
            drop(g);
            return ready(Err(IoError::Busy));
        }
        // 幂等：只接受 `index > last_applied` 的条目。崩溃重放必然重复投递。
        for e in entries {
            if e.index > g.last_applied {
                g.last_applied = e.index;
                g.applied.push(e);
            }
        }
        drop(g);
        ready(Ok(Vec::new()))
    }

    fn build_snapshot(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>>
    + Send
    + 'static {
        // **立刻把数据取出来，返回一个不借用 `self` 的 future**（trait 的硬要求：
        // 建快照期间 `apply` 还要能跑）。
        let (meta, data) = {
            let mut g = self.inner.write().expect("memstore lock");
            let meta = SnapshotMeta {
                last_index: g.last_applied,
                last_ballot: openpaxos_types::Ballot::zero(),
                snapshot_id: format!("mem-{}", g.last_applied),
                config: None,
            };
            g.snapshot = Some(meta.clone());
            (meta, g.applied.clone())
        };
        ready(Ok(Snapshot { meta, data }))
    }

    fn install_snapshot(
        &mut self,
        snapshot: Snapshot<C, Self::SnapshotData>,
    ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
        let mut g = self.inner.write().expect("memstore lock");
        // 安装快照是「整体替换」，不是合并：快照就是某一时刻的全量状态。
        g.applied = snapshot.data;
        g.last_applied = g.last_applied.max(snapshot.meta.last_index);
        g.snapshot = Some(snapshot.meta);
        drop(g);
        ready(Ok(()))
    }

    fn current_snapshot(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send
    {
        let out = {
            let g = self.inner.read().expect("memstore lock");
            g.snapshot.as_ref().map(|meta| Snapshot {
                meta: meta.clone(),
                data: g.applied.clone(),
            })
        };
        ready(Ok(out))
    }
}
