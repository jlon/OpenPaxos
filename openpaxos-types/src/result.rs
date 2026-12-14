//! 引擎的对外结果类型。

use crate::id::{Ballot, LogIndex};
#[allow(unused_imports)]
use crate::{CmdResultOf, NodeIdOf, PaxosTypeConfig};

/// 一次写成功后的结果。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize, CmdResultOf<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>, CmdResultOf<C>: serde::Deserialize<'de>"
    ))
)]
#[derive(Clone, Debug)]
pub struct WriteResult<C: PaxosTypeConfig> {
    /// 该批第一条的索引。
    pub first_index: LogIndex,
    /// 批内条数。
    pub count: u32,
    /// 应答时刻的 `accepted_ballot`。
    pub ballot: Ballot<NodeIdOf<C>>,
    /// 状态机 `apply` 返回的业务结果（按批内顺序）。
    ///
    /// - `RespondWhen::Applied`：包含状态机返回的对应索引结果（若状态机未返回结果则为空）；
    /// - `RespondWhen::Decided` / `Never`：空。
    #[cfg_attr(feature = "serde", serde(default))]
    pub results: Vec<CmdResultOf<C>>,
}

impl<C: PaxosTypeConfig> PartialEq for WriteResult<C>
where
    CmdResultOf<C>: PartialEq,
{
    fn eq(&self, other: &Self) -> bool {
        self.first_index == other.first_index
            && self.count == other.count
            && self.ballot == other.ballot
            && self.results == other.results
    }
}

impl<C: PaxosTypeConfig> Eq for WriteResult<C> where CmdResultOf<C>: Eq {}

/// 线性读的水位：读到哪个索引、属于哪个 ballot。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>"
    ))
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadState<C: PaxosTypeConfig> {
    /// 读已确认到的索引。
    pub index: LogIndex,
    /// 该索引所属的 ballot。
    pub ballot: Ballot<NodeIdOf<C>>,
}

/// 写请求期望在哪个阶段应答客户端。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RespondWhen {
    /// 已 apply。写后读可见（默认）。
    #[default]
    Applied,
    /// 已 decide 且 `decided_idx` 已持久化。
    ///
    /// **不早于 `decided_idx` 落盘**：虽然条目已 decide，但若崩溃后 `decided_idx` 回退，
    /// 客户端已经拿到 `Ok` 会误认为某个值已决定，而集群可能重新决定另一个值（违反 T2）。
    Decided,
    /// 不建表项，不等应答（`client_write_ff`）。
    Never,
}

/// 面向使用者的写错误：在 [`RespondError`](crate::RespondError) 之上再加「我不是 leader」与「超时」。
///
/// 两层分开的理由（`docs/API.md` §8）：[`Responder`](crate::Responder) 存在引擎里，引擎不该知道
/// `C::Node`；`ForwardToLeader` 只能在**入口**产生，`Timeout` 只能由 runtime
/// 的 deadline 产生，两者都不经过 responder。合并成一个类型会强迫引擎持有它算不出的信息。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientWriteError<C: PaxosTypeConfig> {
    /// 非 leader，附带已知 leader（`None` 表示不知道是谁）。
    ForwardToLeader(Option<NodeIdOf<C>>),
    /// 超时：**可能已经提交**。
    ///
    /// 这是 Paxos 与 Raft 最大的语义差异（`PROTOCOL.md` §7）：存活但没有应答，
    /// 结论未知。调用方必须用 `when == Applied` 或幂等业务键来消解，不能假定失败。
    Timeout,
    /// 由应答侧上来的错误。
    Respond(crate::RespondError),
}

impl<C: PaxosTypeConfig> From<crate::RespondError> for ClientWriteError<C> {
    fn from(e: crate::RespondError) -> Self {
        Self::Respond(e)
    }
}

impl<C: PaxosTypeConfig> core::fmt::Display for ClientWriteError<C> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::ForwardToLeader(Some(id)) => write!(f, "not the leader, try node {id:?}"),
            Self::ForwardToLeader(None) => f.write_str("not the leader, leader unknown"),
            // 「可能已提交」必须说出来：调用方据此决定是重试还是查幂等键。
            Self::Timeout => f.write_str("timed out, the write may already be committed"),
            Self::Respond(e) => write!(f, "{e}"),
        }
    }
}

/// **不是** `std::error::Error`：`source()` 需要 `dyn Error`，而这里唯一的
/// 嵌套错误 `RespondError` 本身是值类型（不持有 I/O 错误）。实现 `Error` 只为了
/// 能用 `?` 传播，`source()` 一律返回 `None`。
impl<C: PaxosTypeConfig> core::error::Error for ClientWriteError<C> {}

/// 自举失败的原因。
///
/// 与 [`ClientWriteError`] 分开的理由：自举时**还没有集群**，所以
/// `ForwardToLeader` / `Timeout` 都没有意义——没有 leader 可去，也没有「可能已提交」
/// 的模糊地带（配置要么写进索引 1，要么没有）。硬塞进 `ClientWriteError` 会逼着
/// 调用方为不可能的分支写处理代码。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InitializeError {
    /// 日志非空：已经初始化过，或已有数据。
    LogNotEmpty,
    /// 给出的配置里没有本节点。这样的节点永远当不上 leader，必须明确失败。
    NotAMember,
    /// 成员集合为空，凑不出任何 quorum。
    EmptyConfig,
    /// 节点正在关闭。
    Shutdown,
}

impl core::fmt::Display for InitializeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::LogNotEmpty => {
                f.write_str("log is not empty: the cluster is already initialized")
            }
            Self::NotAMember => f.write_str("the given config does not contain this node"),
            Self::EmptyConfig => f.write_str("the given config has no voter"),
            Self::Shutdown => f.write_str("node is shutting down"),
        }
    }
}

impl core::error::Error for InitializeError {}

impl crate::Unsent for InitializeError {
    fn unsent() -> Self {
        Self::Shutdown
    }
}
