//! 存储、网络、状态机与时钟的 trait。
//!
//! 使用者只实现这四个（时钟由 `openpaxos-rt-tokio` 提供实现）。
//! 全部用 RPITIT（`impl Future<..> + Send`）而不是 `async fn`：需要 `Send` 才能在
//! `tokio::spawn` 里被 `FuturesUnordered` 驱动，而 `async fn` 在 trait 里不保证 `Send`。

use crate::SnapshotData;
use crate::entry::{LogBatch, LogState, StoredEntry};
use crate::message::{Message, Snapshot};
use crate::{CmdResultOf, InstantOf, LogIndex, NodeIdOf, PaxosTypeConfig};
use std::ops::Range;
use std::time::Duration;

/// I/O 失败。
#[derive(Debug)]
pub enum IoError {
    /// 网络层失败。
    Transport(Box<dyn std::error::Error + Send + Sync>),
    /// 日志存储失败。
    Storage(Box<dyn std::error::Error + Send + Sync>),
    /// 状态机失败。
    StateMachine(Box<dyn std::error::Error + Send + Sync>),
    /// 暂时不可用，**可重试**。
    ///
    /// 与前三个变体的区别是语义而非来源：它们表示「失败了」，它表示「现在不行等一下」。
    /// 引擎把 `Busy` 当成一次可重试的 IO 失败（`DESIGN.md` §7.3）。
    Busy,
}

impl core::fmt::Display for IoError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Transport(e) => write!(f, "transport error: {e}"),
            Self::Storage(e) => write!(f, "storage error: {e}"),
            Self::StateMachine(e) => write!(f, "state machine error: {e}"),
            Self::Busy => f.write_str("temporarily unavailable"),
        }
    }
}

impl core::error::Error for IoError {}

/// IO 版本号：让迟到的完成事件能被识别并丢弃。
///
/// 一次写的完成事件若 `io` 与当前在途的不一致，说明是上一轮的残留
/// （例如已被更高的 ballot 覆盖），必须忽略而不是推进进度。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogIoId<C: PaxosTypeConfig> {
    /// 发起这次写时的 ballot。
    pub ballot: crate::id::Ballot<NodeIdOf<C>>,
    /// 这次写覆盖到的最高索引。
    pub upto: LogIndex,
    /// 这次写是为了什么。完成事件按它决定后续动作。
    pub purpose: IoPurpose,
}

/// 一次日志写的目的。
///
/// 必须显式记录：同一时刻可能有多个 `Log` 在途（承诺、追加、推进 decided），
/// 完成事件如果不带目的就无法判断该「回 `Accepted`」还是「发 `Decide`」还是「应答客户端」。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoPurpose {
    /// 持久化 `promised`（竞选）。
    Promised,
    /// 追加了一批 `AcceptDecide` 记录（follower）。
    Appended,
    /// 重写后缀到 `decided_idx`（`AcceptSync`）。
    Truncated,
    /// 推进 `decided_idx`（leader）。
    Decided,
    /// 采用权威后缀（`LogSuffix`）。
    Adopted,
    /// 空集群自举：写下第一条配置（`Event::Bootstrap`）。
    ///
    /// 单独立一个变体而不是复用 `Appended`：回执类型不同（`Responder<LogIndex>`
    /// vs `Responder<WriteResult<C>>`），失败语义也不同——追加失败可以重试或丢弃
    /// 这一批，自举失败意味着集群根本还没起来。共用一个变体会让 `io_done` 必须
    /// 靠「`bootstrap_slot` 是否为空」去猜这次写属于谁。
    Bootstrapped,
}

/// 日志存储。
///
/// 单写者（`&mut self`）：原子批要求无内部锁，由 core 唯一持有。
pub trait LogStore<C: PaxosTypeConfig>: Send + 'static {
    /// 顺序读句柄。
    type Reader: LogReader<C>;

    /// 读取当前持久化状态。
    fn state(&mut self) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;

    /// 取得读句柄。与写可并发。
    fn reader(&self) -> Self::Reader;

    /// 原子地应用一批改动，返回新状态。
    fn write(
        &mut self,
        batch: LogBatch<C>,
    ) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
}

/// 日志读句柄。
///
/// **不提供快照读取**：快照属于状态机（`DESIGN.md` §7.1），日志层只存 entry。
/// 把快照放在这里是最容易犯的错。
pub trait LogReader<C: PaxosTypeConfig>: Clone + Send + 'static {
    /// 读 `[start, end)`。范围超出 `first_index` 时返回 `Storage` 错误，交由引擎转快照。
    fn entries(
        &self,
        range: Range<LogIndex>,
    ) -> impl Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send;
}

/// 业务状态机。
pub trait StateMachine<C: PaxosTypeConfig>: Send + 'static {
    /// 快照载荷类型。
    type SnapshotData: SnapshotData;

    /// 已应用到的水位与最后一次快照。
    fn applied_state(&mut self) -> impl Future<Output = Result<AppliedState<C>, IoError>> + Send;

    /// 应用一批记录，可选返回 `(index, CmdResult)` 供 `client_write(..., RespondWhen::Applied)` 回传。
    ///
    /// 契约：在**同一个原子批**内把 `last_applied` 推进到 `entries.last().index`。
    /// 崩溃重放时同一批可能被再次投递，实现方需按 `last_applied` 去重。
    /// 不需要业务返回值的状态机直接返回 `Ok(Vec::new())` 即可。
    fn apply(
        &mut self,
        entries: Vec<StoredEntry<C>>,
    ) -> impl Future<Output = Result<Vec<(LogIndex, CmdResultOf<C>)>, IoError>> + Send;

    /// 开始建快照。
    ///
    /// 必须**立刻**返回一个不借用 `self` 的 future，让 `apply` 能继续；
    /// 无法并发的实现（例如内部只有一把锁）应让 `apply` 返回 [`IoError::Busy`]，
    /// 由引擎退避后重试 apply，而不是把停顿变成静默超时。
    fn build_snapshot(
        &mut self,
    ) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send + 'static;

    /// 安装快照，并把内部水位推进到快照覆盖的位置。
    fn install_snapshot(
        &mut self,
        snapshot: Snapshot<C, Self::SnapshotData>,
    ) -> impl Future<Output = Result<(), IoError>> + Send;

    /// 当前快照（若已有）。
    fn current_snapshot(
        &mut self,
    ) -> impl Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send;
}

/// 状态机的应用水位。
///
/// **没有 `cluster_config` 字段**——这是与 openraft 的关键差异：
/// 引擎必须**在 apply 之前**就能算 quorum，所以配置由引擎自己持有（`DESIGN.md` §4.2.1）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedState<C: PaxosTypeConfig> {
    /// 已应用到该索引（含）。
    pub last_applied: LogIndex,
    /// 最后一次快照。
    pub last_snapshot: Option<crate::message::SnapshotMeta<C>>,
}

/// 到单个节点的发送通道。
pub trait NetworkClient<C: PaxosTypeConfig>: Send + 'static {
    /// 发送。同一 client 内保序；连接断开后语义退化为 **at-most-once**（可能丢、可能重复）。
    fn send(&mut self, msg: Message<C>) -> impl Future<Output = Result<(), IoError>> + Send;
}

/// 入站消息流。
///
/// **必须是 `&mut self` 的拉取**，不是「注册回调」：回调会把引擎的入站顺序
/// 交给网络实现决定，而 `DESIGN.md` §5.5 要求「同一发送方的消息按发出顺序处理」。
/// 拉取让 core 明确地「一次取一条、处理完再取下一条」。
pub trait NetworkListener<C: PaxosTypeConfig>: Send + 'static {
    /// 取下一条消息。连接关闭时返回 [`IoError::Transport`]。
    fn recv(&mut self) -> impl Future<Output = Result<(NodeIdOf<C>, Message<C>), IoError>> + Send;
}

/// 网络。
///
/// 分成发送（[`NetworkClient`]）与接收（[`NetworkListener`]）两半：发送是
/// 每个目标一个队列（保证 `(src, dst)` 保序），接收是一个全局流（所有对端
/// 汇入同一个引擎）。若把两者塞进一个 trait，使用者就得在同一个类型上
/// 同时实现「按目标分片」与「全局汇入」，而这两者的并发模型相反。
pub trait Network<C: PaxosTypeConfig>: Send + Sync + 'static {
    /// 到单个节点的通道。
    type Client: NetworkClient<C>;

    /// 入站流。
    type Listener: NetworkListener<C>;

    /// 建立（或复用）到目标节点的通道。
    fn client(
        &self,
        target: NodeIdOf<C>,
    ) -> impl Future<Output = Result<Self::Client, IoError>> + Send;

    /// 取入站流。整个节点只有一个。
    fn listen(&self) -> impl Future<Output = Result<Self::Listener, IoError>> + Send;
}

/// 时钟。引擎不持有时钟本身，只从 `Event::Tick` 拿时间，便于确定性模拟。
pub trait Clock<C: PaxosTypeConfig>: Send + Sync + 'static {
    /// 当前时间。
    fn now(&self) -> InstantOf<C>;

    /// 从现在起 `d` 之后的时刻。
    fn add(now: InstantOf<C>, d: Duration) -> InstantOf<C>;
}
