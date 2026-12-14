//! OpenPaxos 设计文档的**类型骨架**——不是实现，只是让 `rustc` 检查文档里的类型能否共存。
//!
//! 由来：文档（DESIGN.md / API.md / PROTOCOL.md）写完了 5 轮自审 + 3 轮独立评审，
//! 但类型层面的矛盾（`NodeId` 当字段类型、`Responder<T>` 装不下异构回执、
//! `Joint` 塞进单侧规则、`derive(Eq)` 的 bound 过宽）都是**编译器**抓出来的，不是读出来的。
//! 因此把文档里所有 `struct`/`enum`/`trait` 抽成这一个文件，`cargo build` + `cargo test` 必须通过。
//!
//! 用法：
//! ```text
//! mkdir -p /tmp/skel/src && cp type_skeleton.rs /tmp/skel/src/lib.rs
//! cp type_skeleton_tests.rs /tmp/skel/tests/smoke.rs
//! cd /tmp/skel && cat > Cargo.toml <<'EOF'
//! [package]
//! name = "skel"
//! version = "0.0.0"
//! edition = "2021"
//! EOF
//! cargo test
//! ```
//!
//! 已验证：`rustc 1.99.1`，7 个测试全部通过（ballot Eq 忽略 config_id、零 ballot 最小、
//! round 压过 priority、joint 必须两侧同时满足、Explicit 相交是充要条件、
//! Majority 恒相交、跨种类 fail-closed）。
//!
//! 与文档同步的纪律：改文档里的类型形状时**先改这里**，编译过再改文档。

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

// ---------- 关联类型约束 ----------
// **必须有 blanket impl**：孤儿规则禁止使用者为 `u64` 实现这些 trait
// （`error[E0117]: only traits defined in the current crate can be implemented for
// primitive types`），而没有 impl 则 `type NodeId = u64` 直接 `error[E0277]`。
// 与 openraft 一致：`openraft/src/node.rs:48`、`:62`、`openraft/src/lib.rs:174`。
pub trait Cmd: Clone + std::fmt::Debug + Send + Sync + 'static {}
impl<T: Clone + std::fmt::Debug + Send + Sync + 'static> Cmd for T {}

pub trait CmdResult: Clone + std::fmt::Debug + Send + Sync + 'static {}
impl<T: Clone + std::fmt::Debug + Send + Sync + 'static> CmdResult for T {}

pub trait NodeId: Ord + Clone + std::fmt::Debug + std::fmt::Display + std::hash::Hash + Send + Sync + 'static {}
impl<T: Ord + Clone + std::fmt::Debug + std::fmt::Display + std::hash::Hash + Send + Sync + 'static> NodeId for T {}

pub trait Node: Eq + Clone + std::fmt::Debug + Send + Sync + 'static {}
impl<T: Eq + Clone + std::fmt::Debug + Send + Sync + 'static> Node for T {}

pub trait Instant: Copy + Ord + Send + Sync + 'static {}
impl<T: Copy + Ord + Send + Sync + 'static> Instant for T {}
pub trait ErrorSource: Clone + std::fmt::Debug + Send + Sync + 'static {}
impl<T: Clone + std::fmt::Debug + Send + Sync + 'static> ErrorSource for T {}
pub trait SnapshotData: Clone + std::fmt::Debug + Send + Sync + 'static {}

pub trait PaxosTypeConfig:
    Sized + Send + Sync + std::fmt::Debug + Clone + Copy + Default + Eq + PartialEq + 'static
{
    type Cmd: Cmd;
    type CmdResult: CmdResult;
    type NodeId: NodeId;
    type Node: Node;
    type Instant: Instant;
    type ErrorSource: ErrorSource;
}
pub type NodeIdOf<C> = <C as PaxosTypeConfig>::NodeId;
pub type CmdOf<C> = <C as PaxosTypeConfig>::Cmd;
pub type NodeOf<C> = <C as PaxosTypeConfig>::Node;

pub type LogIndex = u64;

// ---------- §4.1 Ballot ----------
#[derive(Debug, Clone, Copy, Default)]
pub struct Ballot<N> {
    pub config_id: u64,
    pub round: u64,
    pub priority: u32,
    pub node_id: N,
}
pub type BallotOf<C> = Ballot<NodeIdOf<C>>;

impl<N: Ord> PartialEq for Ballot<N> { fn eq(&self, o: &Self) -> bool { self.cmp(o) == std::cmp::Ordering::Equal } }
impl<N: Ord> Eq for Ballot<N> {}
impl<N: Ord> PartialOrd for Ballot<N> { fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(o)) } }
impl<N: Ord> Ord for Ballot<N> {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        (&self.round, &self.priority, &self.node_id).cmp(&(&o.round, &o.priority, &o.node_id))
    }
}

// ---------- §8 Quorum ----------
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumError { EmptyRule, NoIntersection, IdsMismatch }

pub trait QuorumSet: Clone + std::fmt::Debug + Eq + Send + Sync + 'static {
    type Id: Ord + Clone + std::fmt::Debug + Send + Sync;
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a Self::Id>) -> bool;
    fn ids(&self) -> BTreeSet<Self::Id>;
    fn validate(&self) -> Result<(), QuorumError>;
    fn intersects_with(&self, other: &Self) -> Option<bool>;
    /// DESIGN §8.8-2：规则里的 id 集合必须与配置的 voters 相容（见各实现的语义）。
    fn validate_against(&self, voters: &BTreeSet<Self::Id>) -> Result<(), QuorumError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Majority<N> { pub voters: BTreeSet<N> }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Explicit<N> { pub ids: BTreeSet<N>, pub quorum_size: u64 }

impl<N: Ord + Clone + std::fmt::Debug + Send + Sync + 'static> QuorumSet for Majority<N> {
    type Id = N;
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N>) -> bool {
        let hit = ids.into_iter().filter(|i| self.voters.contains(*i)).count() as u64;
        hit > self.voters.len() as u64 / 2
    }
    fn ids(&self) -> BTreeSet<N> { self.voters.clone() }
    fn validate(&self) -> Result<(), QuorumError> { if self.voters.is_empty() { Err(QuorumError::EmptyRule) } else { Ok(()) } }
    fn intersects_with(&self, _o: &Self) -> Option<bool> { Some(true) }
    // `Majority` 的 `voters` 必须**恰好等于**配置的 voters，否则「多数」按错的 n 算。
    fn validate_against(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        if &self.voters == voters { Ok(()) } else { Err(QuorumError::IdsMismatch) }
    }
}
impl<N: Ord + Clone + std::fmt::Debug + Send + Sync + 'static> QuorumSet for Explicit<N> {
    type Id = N;
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N>) -> bool {
        ids.into_iter().filter(|i| self.ids.contains(*i)).count() as u64 >= self.quorum_size
    }
    fn ids(&self) -> BTreeSet<N> { self.ids.clone() }
    fn validate(&self) -> Result<(), QuorumError> {
        if self.ids.is_empty() { return Err(QuorumError::EmptyRule); }
        if self.quorum_size == 0 || self.quorum_size > self.ids.len() as u64 { return Err(QuorumError::IdsMismatch); }
        Ok(())
    }
    /// **充要条件**：`rs + ws > |R ∪ W|`。
    ///
    /// 推导：`Explicit(ids, k)` 的每个 quorum 都是 `ids` 的 `k` 元子集。
    /// 存在不相交的 `A ⊆ R`（`|A| >= rs`）与 `B ⊆ W`（`|B| >= ws`）
    /// 当且仅当能把 `rs + ws` 个互不相同的元素放进 `R ∪ W`，即 `rs + ws <= |R ∪ W|`。
    /// 已用暴力枚举验证（5 元素全集，多组 R/W/rs/ws 组合，0 反例）。
    ///
    /// 注意**不能用 `|R|` 或 `|W|`**：当两侧 id 集合不同（§8.8-2 允许 `Explicit` 只取 voter 的子集）时，
    /// `rs + ws > |R|` 既非充分也非必要。
    fn intersects_with(&self, o: &Self) -> Option<bool> {
        let union: usize = self.ids.union(&o.ids).count();
        Some(self.quorum_size + o.quorum_size > union as u64)
    }
    // `Explicit` 允许只让部分 voter 参与某一侧，故只要求子集。
    fn validate_against(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        if self.ids.is_subset(voters) { Ok(()) } else { Err(QuorumError::IdsMismatch) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuorumRule<N> { Majority(Majority<N>), Explicit(Explicit<N>) }

impl<N: Ord + Clone + std::fmt::Debug + Send + Sync + 'static> QuorumRule<N> {
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N>) -> bool {
        match self { Self::Majority(m) => m.is_quorum(ids), Self::Explicit(e) => e.is_quorum(ids) }
    }
    pub fn intersects_with(&self, other: &Self) -> Option<bool> {
        match (self, other) {
            (Self::Majority(a), Self::Majority(b)) => a.intersects_with(b),
            (Self::Explicit(a), Self::Explicit(b)) => a.intersects_with(b),
            _ => None,
        }
    }
    pub fn validate(&self) -> Result<(), QuorumError> {
        match self { Self::Majority(m) => m.validate(), Self::Explicit(e) => e.validate() }
    }
    pub fn validate_against(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        match self { Self::Majority(m) => m.validate_against(voters), Self::Explicit(e) => e.validate_against(voters) }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BothQuorums<N> {
    Single { read: QuorumRule<N>, write: QuorumRule<N> },
    Joint  { old: Box<BothQuorums<N>>, new: Box<BothQuorums<N>> },
}

impl<N: Ord + Clone + std::fmt::Debug + Send + Sync + 'static> BothQuorums<N> {
    pub fn is_read_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N> + Clone) -> bool {
        match self {
            Self::Single { read, .. } => read.is_quorum(ids),
            Self::Joint { old, new } => old.is_read_quorum(ids.clone()) && new.is_read_quorum(ids),
        }
    }
    pub fn is_write_quorum<'a>(&self, ids: impl IntoIterator<Item = &'a N> + Clone) -> bool {
        match self {
            Self::Single { write, .. } => write.is_quorum(ids),
            Self::Joint { old, new } => old.is_write_quorum(ids.clone()) && new.is_write_quorum(ids),
        }
    }
    pub fn validate(&self) -> Result<(), QuorumError> {
        match self {
            Self::Single { read, write } => {
                read.validate()?; write.validate()?;
                match read.intersects_with(write) {
                    Some(true) => Ok(()),
                    Some(false) => Err(QuorumError::NoIntersection),
                    None => Err(QuorumError::NoIntersection),
                }
            }
            Self::Joint { old, new } => { old.validate()?; new.validate()?; Ok(()) }
        }
    }
    /// DESIGN §8.8-2：把「规则里的 id 集合」与「配置的 voters」对齐。
    pub fn validate_against(&self, voters: &BTreeSet<N>) -> Result<(), QuorumError> {
        match self {
            Self::Single { read, write } => { read.validate_against(voters)?; write.validate_against(voters) }
            Self::Joint { old, new } => { old.validate_against(voters)?; new.validate_against(voters) }
        }
    }
}

// ---------- PROTOCOL §5.0 ClusterConfig ----------
#[derive(Clone)]
pub struct ClusterConfig<C: PaxosTypeConfig> {
    pub voters:   BTreeMap<NodeIdOf<C>, C::Node>,
    pub learners: BTreeMap<NodeIdOf<C>, C::Node>,
    pub quorum:   BothQuorums<NodeIdOf<C>>,
}
// 关键：Eq/Debug **不**要求 `C::Node: Eq/Debug` 之外的东西（`NodeId` 已在 trait 里约束）。
impl<C: PaxosTypeConfig> PartialEq for ClusterConfig<C> where C::Node: PartialEq {
    fn eq(&self, o: &Self) -> bool { self.voters == o.voters && self.learners == o.learners && self.quorum == o.quorum }
}
impl<C: PaxosTypeConfig> Eq for ClusterConfig<C> where C::Node: Eq {}
impl<C: PaxosTypeConfig> std::fmt::Debug for ClusterConfig<C> where C::Node: std::fmt::Debug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterConfig").field("voters", &self.voters)
            .field("learners", &self.learners).field("quorum", &self.quorum).finish()
    }
}
impl<C: PaxosTypeConfig> ClusterConfig<C> {
    pub fn validate(&self) -> Result<(), QuorumError> {
        if self.voters.keys().any(|k| self.learners.contains_key(k)) { return Err(QuorumError::IdsMismatch); }
        // 顺序有意义：先校验「规则引用的是不是合法节点」，再校验相交性。
        // 反过来会把「引用了不存在的节点」误报成 `NoIntersection`，掩盖真正的错误。
        self.quorum.validate_against(&self.voters.keys().cloned().collect())?;
        self.quorum.validate()
    }
}

// ---------- 日志 / 快照 ----------
#[derive(Clone)]
pub enum Entry<C: PaxosTypeConfig> { Normal(CmdOf<C>), Blank, Config(ClusterConfig<C>) }
impl<C: PaxosTypeConfig> PartialEq for Entry<C> where CmdOf<C>: PartialEq, C::Node: PartialEq {
    fn eq(&self, o: &Self) -> bool {
        match (self, o) {
            (Self::Normal(a), Self::Normal(b)) => a == b,
            (Self::Config(a), Self::Config(b)) => a == b,
            (Self::Blank, Self::Blank) => true,
            _ => false,
        }
    }
}
impl<C: PaxosTypeConfig> Eq for Entry<C> where CmdOf<C>: Eq, C::Node: Eq {}
impl<C: PaxosTypeConfig> std::fmt::Debug for Entry<C> where CmdOf<C>: std::fmt::Debug, C::Node: std::fmt::Debug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self { Self::Normal(c) => f.debug_tuple("Normal").field(c).finish(),
                     Self::Blank => f.write_str("Blank"), Self::Config(c) => f.debug_tuple("Config").field(c).finish() }
    }
}
#[derive(Clone)]
pub struct StoredEntry<C: PaxosTypeConfig> { pub index: LogIndex, pub entry: Entry<C> }
impl<C: PaxosTypeConfig> PartialEq for StoredEntry<C> where Entry<C>: PartialEq {
    fn eq(&self, o: &Self) -> bool { self.index == o.index && self.entry == o.entry }
}
impl<C: PaxosTypeConfig> Eq for StoredEntry<C> where Entry<C>: Eq {}
impl<C: PaxosTypeConfig> std::fmt::Debug for StoredEntry<C> where Entry<C>: std::fmt::Debug {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredEntry").field("index", &self.index).field("entry", &self.entry).finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta<C: PaxosTypeConfig> {
    pub last_index: LogIndex,
    pub last_ballot: BallotOf<C>,
    pub snapshot_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot<C: PaxosTypeConfig, D> { pub meta: SnapshotMeta<C>, pub data: D }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotPolicy { LogsSinceLast(u64), Never }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogIoId<C: PaxosTypeConfig> { pub ballot: BallotOf<C>, pub upto: LogIndex }
#[derive(Clone, Debug)]
pub struct LogState<C: PaxosTypeConfig> {
    pub promised: BallotOf<C>,
    pub accepted_ballot: BallotOf<C>,
    pub accepted_idx: LogIndex,
    pub decided_idx: LogIndex,
    pub first_index: LogIndex,
    pub last_index: LogIndex,
    pub last_config: Option<(LogIndex, ClusterConfig<C>)>,
}
#[derive(Clone, Debug)]
pub struct LogBatch<C: PaxosTypeConfig> {
    pub entries: Vec<StoredEntry<C>>,
    pub truncate_from: Option<LogIndex>,
    pub purge_upto: Option<LogIndex>,
    pub promised: Option<BallotOf<C>>,
    pub accepted_ballot: Option<BallotOf<C>>,
    pub decided_idx: Option<LogIndex>,
}

// ---------- 错误 ----------
#[derive(Debug)]
pub enum IoError { Transport(Box<dyn Error>), Storage(Box<dyn Error>), StateMachine(Box<dyn Error>), Busy }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fatal { DecidedRegressed { from: LogIndex, to: LogIndex }, LogGap { first: LogIndex, last: LogIndex } }
#[derive(Debug)]
pub enum RespondError { Dropped, Overwritten, Busy, Fatal(Fatal) }
#[derive(Debug)]
pub enum ClientWriteError<C: PaxosTypeConfig> {
    ForwardToLeader(Option<NodeIdOf<C>>), Timeout, Respond(RespondError),
}
#[derive(Debug)]
pub enum LinearizableReadError<C: PaxosTypeConfig> {
    ForwardToLeader(Option<NodeIdOf<C>>), NoQuorum, Fatal(Fatal),
}
pub type IdSet<C> = BTreeSet<NodeIdOf<C>>;

// ---------- §5.1 事件与动作 ----------
/// 占位：真实实现用 tokio::sync::oneshot，这里用闭包记录，
/// 目的只是验证「Drop 时若未应答则发 Dropped」这一语义在类型上可行。
pub struct Responder<T> { slot: Option<Box<dyn FnOnce(Result<T, RespondError>) + Send + Sync>> }
impl<T> Responder<T> {
    pub fn send(mut self, v: Result<T, RespondError>) {
        if let Some(f) = self.slot.take() { f(v); }
    }
}
impl<T> Drop for Responder<T> {
    fn drop(&mut self) {
        if let Some(f) = self.slot.take() { f(Err(RespondError::Dropped)); }
    }
}
impl<T> std::fmt::Debug for Responder<T> { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("Responder") } }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RespondWhen { Applied, Decided, Never }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteResult<C: PaxosTypeConfig> { pub first_index: LogIndex, pub count: u32, pub ballot: BallotOf<C> }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadState<C: PaxosTypeConfig> { pub index: LogIndex, pub ballot: BallotOf<C> }

#[derive(Debug)]
pub enum Message<C: PaxosTypeConfig> {
    Prepare { ballot: BallotOf<C>, last: Option<(LogIndex, BallotOf<C>)> },
    Promise { ballot: BallotOf<C>, accepted_idx: LogIndex },
    AcceptSync { ballot: BallotOf<C>, source: BallotOf<C> },
    AcceptDecide { ballot: BallotOf<C>, from: LogIndex, entries: Vec<StoredEntry<C>> },
    Accepted { ballot: BallotOf<C>, upto: LogIndex },
    Decide { ballot: BallotOf<C>, upto: LogIndex },
    InstallSnapshot { meta: SnapshotMeta<C>, data: Arc<[u8]> },
    NotAccepted { ballot: BallotOf<C>, reason: NotAcceptedReason },
    Heartbeat { ballot: BallotOf<C>, commit: LogIndex },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotAcceptedReason { StaleSnapshot, BallotTooLow }

#[derive(Debug)]
pub enum Event<C: PaxosTypeConfig> {
    Propose { entries: Vec<CmdOf<C>>, when: RespondWhen, respond: Responder<WriteResult<C>> },
    ReadIndex { respond: Responder<ReadState<C>> },
    ChangeMembership { goal: ClusterConfig<C>, respond: Responder<()> },
    Recv { from: NodeIdOf<C>, msg: Message<C> },
    Tick { now: C::Instant },
    LogWritten { io: LogIoId<C>, result: Result<(), IoError> },
    LogPurged { upto: LogIndex, result: Result<(), IoError> },
    SnapshotBuilt { meta: SnapshotMeta<C>, data: Arc<[u8]>, result: Result<(), IoError> },
    SnapshotInstalled { meta: SnapshotMeta<C>, result: Result<(), IoError> },
    Applied { upto: LogIndex },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerKind { Election, Heartbeat, Backoff, SnapshotTransfer }
#[derive(Debug)]
pub enum TimerOp { Reset { kind: TimerKind, deadline: std::time::Instant }, Cancel { kind: TimerKind } }
#[derive(Debug)]
pub enum NetOp<C: PaxosTypeConfig> { Send { to: NodeIdOf<C>, msg: Message<C> } }
#[derive(Debug)]
pub enum SmOp<C: PaxosTypeConfig> {
    Apply { upto: LogIndex },
    BuildSnapshot,
    InstallSnapshot { meta: SnapshotMeta<C>, data: Arc<[u8]> },
}
#[derive(Debug)]
pub enum RespondOp<C: PaxosTypeConfig> {
    Write { index: LogIndex, respond: Responder<WriteResult<C>> },
    Read { state: ReadState<C>, respond: Responder<ReadState<C>> },
    Membership { index: LogIndex, respond: Responder<()> },
}
#[derive(Debug)]
pub enum Action<C: PaxosTypeConfig> {
    Log(LogBatch<C>),
    Net(NetOp<C>),
    Sm(SmOp<C>),
    Timer(TimerOp),
    Respond(RespondOp<C>),
}

// ---------- §4.2 节点状态 ----------
#[derive(Clone)]
pub struct NodeState<C: PaxosTypeConfig> {
    pub promised: BallotOf<C>,
    pub accepted_ballot: BallotOf<C>,
    pub accepted_idx: LogIndex,
    pub decided_idx: LogIndex,
    pub committed_config: ClusterConfig<C>,
    pub effective_config: ClusterConfig<C>,
    pub inflight_config: Option<ClusterConfig<C>>,
    pub mode: Mode<C>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mode<C: PaxosTypeConfig> {
    Follower,
    PreCandidate { since: C::Instant },
    Candidate { ballot: BallotOf<C>, grants: IdSet<C> },
    Leader(Leader<C>),
    Fatal(Fatal),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leader<C: PaxosTypeConfig> {
    pub ballot: BallotOf<C>,
    pub phase: LeaderPhase<C>,
    pub progress: BTreeMap<NodeIdOf<C>, Progress<C>>,
    /// 本次 Sync 的目标水位（DESIGN §5.5.1 的 `can_enter_accept`）
    pub sync_up_to: LogIndex,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaderPhase<C: PaxosTypeConfig> {
    Recover,                       // 已承诺自己，等待 read quorum 的 Promise
    Sync { source: BallotOf<C> },  // 已选定权威日志，正在重写自身
    Accept,                        // 正常受理
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress<C: PaxosTypeConfig> {
    pub matched: LogIndex,                       // 已确认该 peer 持有到的最高索引
    pub next_index: LogIndex,                    // 下一条要发的索引；< first_index ⇒ 转快照
    pub snapshotting: bool,
    pub synced_ballot: Option<BallotOf<C>>,      // 收到 AcceptSync 的 Accepted{n==b} 后置位
    pub self_submitted: LogIndex,                // 已提交给 LogStore、尚未确认落盘
    pub self_durable: LogIndex,                  // 确认已落盘（LogWritten 推进）
}

// ---------- §5.6 pending 三表 ----------
pub struct PendingWrite<C: PaxosTypeConfig> {
    pub first_index: LogIndex,
    pub count: u32,
    pub respond: Responder<WriteResult<C>>,
}
pub struct PendingRead<C: PaxosTypeConfig> {
    pub at: ReadState<C>,
    pub respond: Responder<ReadState<C>>,
}
pub struct PendingMembership<C: PaxosTypeConfig> {
    pub index: LogIndex,     // 变更 entry 的索引：truncate / 换 ballot 时靠它定位
    pub goal: ClusterConfig<C>,
    pub respond: Responder<()>,
}
pub struct Pending<C: PaxosTypeConfig> {
    pub writes: BTreeMap<LogIndex, PendingWrite<C>>,           // when == Applied
    pub decided_pending: BTreeMap<LogIndex, PendingWrite<C>>,  // when == Decided
    pub reads: BTreeMap<BallotOf<C>, PendingRead<C>>,          // 键 = 探测时的 ballot
    pub membership: Option<PendingMembership<C>>,
}

// ---------- §7.3 状态机 ----------
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedState<C: PaxosTypeConfig> {
    pub last_applied: LogIndex,
    pub last_snapshot: Option<SnapshotMeta<C>>,
}
pub trait StateMachine<C: PaxosTypeConfig>: Send + 'static {
    type SnapshotData: SnapshotData;
    fn applied_state(&mut self) -> impl Future<Output = Result<AppliedState<C>, IoError>> + Send;
    fn apply(&mut self, entries: Vec<StoredEntry<C>>) -> impl Future<Output = Result<(), IoError>> + Send;
    fn build_snapshot(&mut self) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send + 'static;
    fn install_snapshot(&mut self, s: Snapshot<C, Self::SnapshotData>) -> impl Future<Output = Result<(), IoError>> + Send;
    fn current_snapshot(&mut self) -> impl Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send;
}

// ---------- §7.1 / §7.2 存储与网络 ----------
pub trait LogStore<C: PaxosTypeConfig>: Send + 'static {
    type Reader: LogReader<C>;
    fn state(&mut self) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
    fn reader(&self) -> Self::Reader;
    fn write(&mut self, batch: LogBatch<C>) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
}
pub trait LogReader<C: PaxosTypeConfig>: Clone + Send + 'static {
    fn entries(&self, range: Range<LogIndex>) -> impl Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send;
}
pub trait NetworkClient<C: PaxosTypeConfig>: Send + 'static {
    fn send(&mut self, msg: Message<C>) -> impl Future<Output = Result<(), IoError>> + Send;
}
pub trait Network<C: PaxosTypeConfig>: Send + Sync + 'static {
    type Client: NetworkClient<C>;
    fn client(&self, target: NodeIdOf<C>) -> impl Future<Output = Result<Self::Client, IoError>> + Send;
}
pub trait Clock<C: PaxosTypeConfig>: Send + Sync + 'static {
    fn now(&self) -> C::Instant;
}
