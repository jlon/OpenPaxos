//! 引擎的输入事件。

use openpaxos_types::{
    ClusterConfig, CmdOf, CmdResultOf, InstantOf, LogIndex, LogIoId, Message, NodeIdOf,
    PaxosTypeConfig, ReadState, RespondWhen, Responder, SnapshotMeta, WriteResult,
};
use std::sync::Arc;

/// 单条客户端写请求（供 [`Event::ProposeBatch`] 合并提交使用）。
pub type ProposeRequest<C> = (Vec<CmdOf<C>>, RespondWhen, Responder<WriteResult<C>>);

/// 引擎的一次输入。
#[derive(Debug)]
pub enum Event<C: PaxosTypeConfig> {
    /// 客户端写。
    Propose {
        /// 要写入的条目。
        entries: Vec<CmdOf<C>>,
        /// 期望在哪个阶段应答。
        when: RespondWhen,
        /// 回执通道。`when == Never` 时调用方应传一个不会被使用的 responder。
        respond: Responder<WriteResult<C>>,
    },
    /// 批量客户端写（Group Commit：多个并发写合并为单次原子日志落盘与单波复制）。
    ProposeBatch {
        /// 待合并的写请求列表。
        requests: Vec<ProposeRequest<C>>,
    },
    /// 线性读：探测 read quorum 得到水位。
    ReadIndex {
        /// 回执通道。
        respond: Responder<ReadState<C>>,
    },
    /// 批量线性读：同一时刻到达的多个读合并为单次 `ReadProbe` 往返（严格线性一致）。
    ReadIndexBatch {
        /// 回执通道列表。
        responds: Vec<Responder<ReadState<C>>>,
    },
    /// 成员变更。
    ChangeMembership {
        /// 目标配置。
        goal: ClusterConfig<C>,
        /// 回执通道。
        respond: Responder<()>,
    },
    /// 主动将领导权转让给指定 voter。
    TransferLeader {
        /// 目标节点 id（必须是当前配置的 voter）。
        target: NodeIdOf<C>,
        /// 回执通道。
        respond: Responder<()>,
    },
    /// 写下层一配置（空集群自举）。
    ///
    /// **不走共识**：还没有任何日志时不存在「谁决定」的问题，直接追一条
    /// [`Entry::Config`](openpaxos_types::Entry::Config)。与 openraft 同构
    /// （`refs/openraft/src/engine/engine_impl.rs:238` 的 `initialize` 也是直接
    /// `append_entries`）。
    ///
    /// 它**不推进 `decided_idx`**：引擎看不到条目内容（D13），无法判断两个节点
    /// 是否各自用不同成员集合自举；本地把那条记成「已决定」会静默把集群劈成两半。
    /// 推进由第一次选举完成——新 leader 当选后 decide 自己 `Sync` 到的后缀。
    Bootstrap {
        /// 初始配置（`config_id` 被重写为 0，调用方不需要关心代次）。
        config: ClusterConfig<C>,
        /// 回执通道：`Ok(1)` = 配置已写入索引 1。
        respond: Responder<LogIndex, openpaxos_types::InitializeError>,
    },
    /// 收到网络消息。
    Recv {
        /// 发送方。
        from: NodeIdOf<C>,
        /// 消息。
        msg: Message<C>,
    },
    /// 时间推进。
    Tick {
        /// 当前时刻。
        now: InstantOf<C>,
    },
    /// 日志写完成。
    LogWritten {
        /// 对应哪一次写。
        io: LogIoId<C>,
        /// 写完成后的持久化状态（成功时由 `LogStore::write` 的返回值给出）。
        state: openpaxos_types::LogState<C>,
        /// 结果。
        result: Result<(), openpaxos_types::IoError>,
    },
    /// 日志压缩完成。
    LogPurged {
        /// 压缩到的索引。
        upto: LogIndex,
        /// 结果。
        result: Result<(), openpaxos_types::IoError>,
    },
    /// 快照字节已就绪（`SmOp::BuildSnapshot` -> `SmOp::ReadSnapshot` 的第二步）。
    ///
    /// 分两步是因为引擎只知道「我决定给谁发快照」，载荷必须由 runtime 从状态机取。
    /// 若状态机手上没有可用的快照（已经被清理），`data` 为 `None`，引擎会退回
    /// 「逐条复制」并重新请求构建。
    SnapshotLoaded {
        /// 请求它是要发给谁。
        to: NodeIdOf<C>,
        /// 元信息。
        meta: SnapshotMeta<C>,
        /// 载荷；`None` 表示状态机没有这份快照了。
        data: Option<Arc<[u8]>>,
    },
    /// 快照构建完成。
    SnapshotBuilt {
        /// 元信息。
        meta: SnapshotMeta<C>,
        /// 不透明载荷。
        data: Arc<[u8]>,
        /// 结果。
        result: Result<(), openpaxos_types::IoError>,
    },
    /// 快照安装完成。
    SnapshotInstalled {
        /// 元信息。
        meta: SnapshotMeta<C>,
        /// 结果。
        result: Result<(), openpaxos_types::IoError>,
    },
    /// 状态机应用完成。
    Applied {
        /// 应用到该索引（含）。
        upto: LogIndex,
        /// 状态机返回的可选业务结果 `(index, CmdResult)`。
        results: Vec<(LogIndex, CmdResultOf<C>)>,
    },
}
