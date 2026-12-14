//! Multi-Paxos-Group 抽象契约：多组共享存储、多组状态机、多路复用传输。

use openpaxos_types::{
    AppliedState, CmdResultOf, IoError, LogBatch, LogIndex, LogState, Message, NodeIdOf,
    PaxosTypeConfig, Snapshot, StoredEntry,
};
use serde::{Serialize, de::DeserializeOwned};
use std::fmt::{Debug, Display};
use std::future::Future;
use std::hash::Hash;
use std::ops::Range;

/// 共识组（分片 / Region）标识。
///
/// 常见实现为 `u64` / `u128`；带 blanket impl，所有满足约束的值类型自动实现。
pub trait GroupId: Copy + Ord + Hash + Debug + Display + Send + Sync + 'static {}

impl<T: Copy + Ord + Hash + Debug + Display + Send + Sync + 'static> GroupId for T {}

/// 多组共享日志只读句柄（可跨任务廉价克隆，并发冷读与 apply 用）。
pub trait MultiLogReader<G: GroupId, C: PaxosTypeConfig>: Clone + Send + Sync + 'static {
    /// 读取指定组在 `range` 内的连续日志条目。
    ///
    /// 若 `range.start < first_index`（已被压缩），必须返回 `Err(IoError::Storage(..))`。
    fn entries(
        &self,
        group: G,
        range: Range<LogIndex>,
    ) -> impl Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send;
}

/// 多组共享日志存储：核心是 [`Self::write_multi`]，把多组写入合并进一次原子落盘与一次 `fsync`。
pub trait MultiLogStore<G: GroupId, C: PaxosTypeConfig>: Send + Sync + 'static {
    /// 并发只读句柄类型。
    type Reader: MultiLogReader<G, C>;

    /// 读取指定组的持久化日志状态（新组返回空初始状态）。
    fn state(&self, group: G) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;

    /// 获取可克隆的只读句柄。
    fn reader(&self) -> Self::Reader;

    /// **跨组原子批写**：一次将多个组的 [`LogBatch`] 持久化并同步落盘，按输入顺序返回各组更新后的 [`LogState`]。
    ///
    /// 实现方应将整批写入同一 WAL 帧或 `RocksDB` `WriteBatch`，仅执行**一次** `fsync`。
    fn write_multi(
        &self,
        batches: Vec<(G, LogBatch<C>)>,
    ) -> impl Future<Output = Result<Vec<(G, LogState<C>)>, IoError>> + Send;

    /// 动态移除指定组的持久化数据（默认空实现）。
    fn remove_group(&self, _group: G) -> impl Future<Output = Result<(), IoError>> + Send {
        std::future::ready(Ok(()))
    }
}

/// 单组批量应用返回的业务回执列表。
pub type GroupApplyResults<G, C> = Vec<(G, Vec<(LogIndex, CmdResultOf<C>)>)>;

/// 多组共享状态机：支持跨组批量 `apply_multi` 与非阻塞 `'static` 快照构建。
pub trait MultiStateMachine<G: GroupId, C: PaxosTypeConfig>: Send + Sync + 'static {
    /// 快照负载类型。
    type SnapshotData: Serialize + DeserializeOwned + Send + Sync + 'static;

    /// 读取指定组的应用水位与最新快照元信息。
    fn applied_state(
        &self,
        group: G,
    ) -> impl Future<Output = Result<AppliedState<C>, IoError>> + Send;

    /// 跨组批量应用已决定条目，按组返回 `(LogIndex, CmdResult)` 回执。
    fn apply_multi(
        &self,
        items: Vec<(G, Vec<StoredEntry<C>>)>,
    ) -> impl Future<Output = Result<GroupApplyResults<G, C>, IoError>> + Send;

    /// 异步构建指定组的快照（`'static` 契约确保构建与 `apply_multi` 并发执行）。
    fn build_snapshot(
        &self,
        group: G,
    ) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send + 'static;

    /// 安装指定组的快照。
    fn install_snapshot(
        &self,
        group: G,
        snapshot: Snapshot<C, Self::SnapshotData>,
    ) -> impl Future<Output = Result<(), IoError>> + Send;

    /// 读取指定组当前持有的快照。
    fn current_snapshot(
        &self,
        group: G,
    ) -> impl Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send;

    /// 动态清理已移除组的状态机资源（默认空实现）。
    fn remove_group(&self, _group: G) -> impl Future<Output = Result<(), IoError>> + Send {
        std::future::ready(Ok(()))
    }
}

/// 节点级多路复用出站客户端：单条连接承载发往目标节点的全部共识组消息。
pub trait MultiNetworkClient<G: GroupId, C: PaxosTypeConfig>: Send + 'static {
    /// 发送单条带组号的消息。
    fn send(
        &mut self,
        group: G,
        msg: Message<C>,
    ) -> impl Future<Output = Result<(), IoError>> + Send;

    /// 批量发送多条消息（传输层可重写此方法在单次 `flush` 中合帧发出，大幅降低系统调用次数）。
    fn send_batch(
        &mut self,
        msgs: Vec<(G, Message<C>)>,
    ) -> impl Future<Output = Result<(), IoError>> + Send {
        async move {
            for (g, m) in msgs {
                self.send(g, m).await?;
            }
            Ok(())
        }
    }
}

/// 节点级多路复用入站流：汇聚所有对端发往本节点所有组的消息。
pub trait MultiNetworkListener<G: GroupId, C: PaxosTypeConfig>: Send + 'static {
    /// 接收下一条 `(发送节点, 组号, 消息)`。
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<(NodeIdOf<C>, G, Message<C>), IoError>> + Send;
}

/// 节点级多路复用网络工厂：全节点共用一个 `listen()`，每远程节点共用一个 `client(target)`。
pub trait MultiNetwork<G: GroupId, C: PaxosTypeConfig>: Send + Sync + 'static {
    /// 出站客户端。
    type Client: MultiNetworkClient<G, C>;
    /// 入站监听器。
    type Listener: MultiNetworkListener<G, C>;

    /// 建立到目标节点的共享多路复用连接。
    fn client(
        &self,
        target: NodeIdOf<C>,
    ) -> impl Future<Output = Result<Self::Client, IoError>> + Send;

    /// 开启节点级唯一入站流。
    fn listen(&self) -> impl Future<Output = Result<Self::Listener, IoError>> + Send;
}
