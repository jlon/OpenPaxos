//! 引擎产出的动作。

use openpaxos_types::{
    Ballot, LogBatch, LogIndex, Message, NodeIdOf, PaxosTypeConfig, ReadState, Responder,
    SnapshotMeta, WriteResult,
};
use std::sync::Arc;

/// 一次原子日志写。
#[derive(Debug)]
pub struct LogOp<C: PaxosTypeConfig> {
    /// 要原子应用的改动。
    pub batch: LogBatch<C>,
    /// 这次写的语义。
    ///
    /// **必须由引擎给出，不能由 runtime 推断**：`runtime` 只看得到 `LogBatch`
    /// 里填了哪些字段，而多个语义可以填出完全相同的字段组合——
    /// 例如「截断到 `decided_idx`」（`AcceptSync`）与「采用权威后缀」（`LogSuffix`）
    /// 都可能只是 `truncate_from: Some(x)`。两者落盘后的动作却不同：
    /// 前者只回 `Accepted`，后者还要把 `decided_idx` 推到 `max_decided`、
    /// 再尝试 `enter_accept`。让 runtime 猜等于把协议语义复制一份到 runtime，
    /// 而它没有 `promises`、没有 `LeaderPhase`，猜不出来。
    pub io: openpaxos_types::LogIoId<C>,
}

/// 一次 purge。
#[derive(Debug)]
pub struct PurgeOp<C: PaxosTypeConfig> {
    /// 压缩到该索引（含）。
    pub upto: LogIndex,
    /// 供 `Event::LogPurged` 回带。
    pub _marker: core::marker::PhantomData<C>,
}

/// 网络动作。
#[derive(Debug)]
pub enum NetOp<C: PaxosTypeConfig> {
    /// 发往单个节点。
    Send {
        /// 目标。
        to: NodeIdOf<C>,
        /// 消息。
        msg: Message<C>,
    },
}

/// 状态机动作。**都不带 responder**：回执由引擎按索引单独发出（`DESIGN.md` §5.6）。
#[derive(Debug)]
pub enum SmOp<C: PaxosTypeConfig> {
    /// 应用到 `upto`（含）。
    Apply {
        /// 应用的最后一个索引。
        upto: LogIndex,
    },
    /// 开始构建快照。
    BuildSnapshot,
    /// 从状态机取一份**已有的**快照，用于发给 `to`。
    ///
    /// 与 `BuildSnapshot` 分开：后者是「按策略该压缩了」（本地动作，结果走
    /// `Event::SnapshotBuilt`），前者是「我没法给这个 follower 发日志了，必须给它
    /// 一份快照」（复制路径，结果走 `Event::SnapshotLoaded`）。合并成一个动作会让
    /// runtime 无法判断结果该回哪个事件。
    ReadSnapshot {
        /// 接收方。
        to: NodeIdOf<C>,
    },
    /// 读本地日志 `[from, upto]` 并发给 `to`。
    ///
    /// 引擎不读日志 payload（D13）：它只描述「把这段读出来发给谁」，
    /// 真正的读取由 runtime 执行并决定包成哪种消息。
    ReadLogAndSend {
        /// 目标节点。
        to: NodeIdOf<C>,
        /// 起始索引（含）。
        from: LogIndex,
        /// 结束索引（含）。
        upto: LogIndex,
        /// 附带哪个 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 这条读是为了什么——决定 runtime 包成 `LogSuffix` 还是 `AcceptDecide`。
        purpose: ReadPurpose,
    },
    /// 安装快照。
    InstallSnapshot {
        /// 元信息。
        meta: SnapshotMeta<C>,
        /// 不透明载荷。
        data: Arc<[u8]>,
    },
}

/// 一次日志读取的用途。
///
/// 两者不能混：`Adopt` 是「把更权威的后缀搬回自己」，允许截断重写；
/// `Replicate` 是「把新内容追加上去」，必须无缺口、绝不覆盖已接受的内容。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadPurpose {
    /// 回答 `FetchLog`（`-> Message::LogSuffix`）。
    Adopt,
    /// 向已完成 Sync 的 follower 复制（`-> Message::AcceptDecide`）。
    Replicate,
}

/// 定时器种类。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TimerKind {
    /// 选举超时。
    Election,
    /// 空闲心跳。
    Heartbeat,
    /// IO 重试退避。
    Backoff,
    /// 快照传输兜底超时。
    SnapshotTransfer,
}

/// 定时器动作。
#[derive(Debug)]
pub enum TimerOp<C: PaxosTypeConfig> {
    /// 设置（或覆盖）一个定时器。
    Reset {
        /// 种类。
        kind: TimerKind,
        /// 到点时刻。
        deadline: openpaxos_types::InstantOf<C>,
    },
    /// 取消。
    Cancel {
        /// 种类。
        kind: TimerKind,
    },
}

/// 回执动作。三种载荷类型不同，必须是三个变体（`DESIGN.md` §5.1）。
#[derive(Debug)]
pub enum RespondOp<C: PaxosTypeConfig> {
    /// 写回执。
    Write {
        /// 完整结果。
        ///
        /// 不能只带 `index`：`WriteResult` 还需要 `first_index`、`count` 与 `ballot`，
        /// 而这三者只在引擎里有（`PendingWrite` 与 `NodeState::accepted_ballot`）。
        /// 让 runtime 自己去拼，就必须把 `PendingWrite` 复制一份到 runtime。
        result: WriteResult<C>,
        /// 回执通道。
        respond: Responder<WriteResult<C>>,
    },
    /// 线性读回执。
    Read {
        /// 水位。
        state: ReadState<C>,
        /// 回执通道。
        respond: Responder<ReadState<C>>,
    },
    /// 成员变更回执。
    Membership {
        /// 配置条目的索引。
        index: LogIndex,
        /// 回执通道。
        respond: Responder<()>,
    },
}

/// 引擎的动作集合。
///
/// 用 `Vec` 而不是 `SmallVec`：v0.1 不引入额外依赖，单次事件通常只有 1~3 个动作，
/// `Vec` 的一次分配在本项目的量级上不可见（`DESIGN.md` §5.2 已把这条标为「实现时再优化」）。
pub type Actions<C> = Vec<Action<C>>;

/// 引擎要求 runtime 执行的一步。
#[derive(Debug)]
pub enum Action<C: PaxosTypeConfig> {
    /// 原子日志写。
    Log(LogOp<C>),
    /// 压缩日志。
    Purge(PurgeOp<C>),
    /// 发送消息。
    Net(NetOp<C>),
    /// 驱动状态机。
    Sm(SmOp<C>),
    /// 维护定时器。
    Timer(TimerOp<C>),
    /// 应答客户端。
    Respond(RespondOp<C>),
}
