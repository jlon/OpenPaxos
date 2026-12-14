//! 节点间消息（`DESIGN.md` §5.1.1）。
//!
//! 只有 `C` 一个泛型参数：快照载荷是**不透明字节** `Arc<[u8]>`，
//! 引擎只透传、不解析（`DESIGN.md` D13）。

use crate::entry::StoredEntry;
// `Entry` 与 `NodeOf` 只出现在 serde 的 bound 字符串里，编译器看不见引用。
#[allow(unused_imports)]
use crate::entry::Entry;
use crate::id::{Ballot, BallotOf};
use crate::membership::ClusterConfig;
#[allow(unused_imports)]
use crate::{CmdOf, LogIndex, NodeIdOf, NodeOf, PaxosTypeConfig};
use std::sync::Arc;

/// 拒绝的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum NotAcceptedReason {
    /// 快照太旧：`snapshot.last_index < decided_idx`，装上会抹掉已决定的值。
    StaleSnapshot,
    /// ballot 不高于本地 `promised`。
    BallotTooLow,
}

/// 一份快照的元信息。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize, NodeOf<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>, NodeOf<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotMeta<C: PaxosTypeConfig> {
    /// 快照覆盖到的日志索引（含）。
    pub last_index: LogIndex,
    /// 该索引处的 ballot。
    pub last_ballot: Ballot<NodeIdOf<C>>,
    /// 使用者定义的标识（文件名、对象键等）。引擎只比较相等。
    pub snapshot_id: String,
    /// 快照水位处的生效集群配置。
    ///
    /// 日志 purge 后，配置条目可能已从日志中消失；落后节点或新加入节点安装快照时
    /// 必须靠此字段恢复成员表与 quorum 规则，否则重启或参选后将丢失拓扑视图。
    #[cfg_attr(feature = "serde", serde(default))]
    pub config: Option<ClusterConfig<C>>,
}

/// 快照：元信息 + 载荷。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "C: PaxosTypeConfig, NodeIdOf<C>: serde::Serialize, NodeOf<C>: serde::Serialize, D: serde::Serialize",
        deserialize = "C: PaxosTypeConfig, NodeIdOf<C>: serde::Deserialize<'de>, NodeOf<C>: serde::Deserialize<'de>, D: serde::Deserialize<'de>",
    ))
)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot<C: PaxosTypeConfig, D> {
    /// 元信息。
    pub meta: SnapshotMeta<C>,
    /// 载荷。
    pub data: D,
}

/// 节点间消息。
///
/// 九种消息对应 `PROTOCOL.md` 的七个阶段。`AcceptSync` 与 `AcceptDecide`
/// 拆成两条（Raft 的 `AppendEntries` 是一体）是因为 Paxos 的新 leader
/// 必须**先重写** follower 的后缀、再**追加**新值，两步的语义与前置条件都不同。
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(
    feature = "serde",
    serde(bound(
        serialize = "NodeIdOf<C>: serde::Serialize, NodeOf<C>: serde::Serialize, Entry<C>: serde::Serialize",
        deserialize = "NodeIdOf<C>: serde::Deserialize<'de>, NodeOf<C>: serde::Deserialize<'de>, Entry<C>: serde::Deserialize<'de>",
    ))
)]
#[derive(Debug, Clone)]
pub enum Message<C: PaxosTypeConfig> {
    /// 预投票（Pre-Vote）：在不抬高本地与对端 `promised` 的前提下探测是否可能赢得选举，
    /// 防止被分区的少数派节点回归时靠超高 `round` 扰乱健康集群。
    PreVote {
        /// 候选者打算使用的下一轮 ballot（尚未持久化）。
        ballot: Ballot<NodeIdOf<C>>,
        /// 候选者当前的 `(accepted_idx, accepted_ballot)`。
        last: Option<(LogIndex, Ballot<NodeIdOf<C>>)>,
    },
    /// 对 [`Message::PreVote`] 的应答。
    PreVoteResp {
        /// 对应哪次预投票的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 是否同意发起正式竞选。
        granted: bool,
    },
    /// 领导权转让通知：旧 leader 确认目标已追平后发出，指示目标跳过 Pre-Vote 立刻竞选。
    TimeoutNow {
        /// 发出转让的旧 leader ballot。
        ballot: Ballot<NodeIdOf<C>>,
    },
    /// 选举：请求承诺。
    Prepare {
        /// 竞选者的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// `(accepted_idx, accepted_ballot)`，让竞选者少一次往返就能算出权威后缀。
        last: Option<(LogIndex, Ballot<NodeIdOf<C>>)>,
    },
    /// 承诺不再接受更低的 ballot。
    ///
    /// 三个水位让竞选者一次往返就够：`accepted_ballot` 用于比较「谁的接受播更高」，
    /// `accepted_idx` 仅供诊断，**`decided_idx` 才是安全必需的**——新 leader 必须
    /// 继承所有已 decide 的前缀（T2），而它只能从这里得知别人的 decided 水位。
    Promise {
        /// 承诺的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 本地后缀的接受播。
        accepted_ballot: Ballot<NodeIdOf<C>>,
        /// 本地已接受的最高索引（诊断用，不参与安全判定）。
        accepted_idx: LogIndex,
        /// 本地已决定的最高索引。
        decided_idx: LogIndex,
    },
    /// 让 follower 丢弃未决定后缀并改用自己的 ballot 接受（先重写，后追加）。
    ///
    /// 语义被刻意收窄成「截断到 `decided_idx` 并设 `accepted_ballot = ballot`」：
    /// **不携带任何 payload**，随后要装的内容一律走 [`Message::AcceptDecide`]。
    /// 这样引擎不需要读日志就能发这条消息（`DESIGN.md` D13）。
    AcceptSync {
        /// 本次接受的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 权威日志所在的 ballot（仅用于诊断与 leader 自检）。
        source: Ballot<NodeIdOf<C>>,
    },
    /// 新 leader 向某个 peer 索取自己缺失的日志区间。
    ///
    /// 必须搬 accepted 后缀（含未 decided 的部分），不能只搬 decided 前缀：
    /// 旧 leader 在发出 `Decide` 前崩溃时，已选出的值只有 accepted 层能证明。
    FetchLog {
        /// 索取方的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 起始索引（含）。
        from: LogIndex,
        /// 结束索引（含）。
        upto: LogIndex,
    },
    /// 对 [`Message::FetchLog`] 的应答。
    LogSuffix {
        /// 应答方的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 本批第一条的索引。
        from: LogIndex,
        /// 索引连续的记录。
        entries: Vec<StoredEntry<C>>,
    },
    /// 追加已决定/新提议的值。
    AcceptDecide {
        /// 本次接受的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 本批第一条的索引。
        from: LogIndex,
        /// 本批记录（索引连续）。
        entries: Vec<StoredEntry<C>>,
    },
    /// 已持久化到 `upto`。
    Accepted {
        /// 对应的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 已持久化到的索引。
        upto: LogIndex,
    },
    /// 通知某索引及其之前已决定。
    Decide {
        /// 决定者的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 已决定的最高索引。
        upto: LogIndex,
    },
    /// 安装快照。
    ///
    /// **必须携带发送方当前的 `ballot`**：`meta.last_ballot` 是**造这份快照的那个
    /// leader 的** ballot，可能远低于现在的 leader（新 leader 上任后会转发旧检查点）。
    /// 若拿 `meta.last_ballot` 做新鲜度判断，新 leader 转发的快照会被当成过期而拒，
    /// 落后的 follower 就永远追不上（活性死锁）。反过来，只有 `ballot` 才能挡住
    /// 分区旧 leader 用「`last_index` 恰好够大」的快照覆盖新 leader 已让人接受的后缀。
    InstallSnapshot {
        /// 发送方（当前 leader）的 ballot。
        ballot: BallotOf<C>,
        /// 快照元信息。
        meta: SnapshotMeta<C>,
        /// 不透明载荷。用 `Arc` 是为了同一份快照能发给多个落后 follower 而不深拷贝。
        data: Arc<[u8]>,
    },
    /// 流式分块安装快照：按 `offset` 连续切片传输，避免大状态机单帧 OOM 与 TCP 队头阻塞。
    InstallSnapshotChunk {
        /// 发送方（当前 leader）的 ballot。
        ballot: BallotOf<C>,
        /// 快照元信息（含唯一 `snapshot_id` 与可选 `config`）。
        meta: SnapshotMeta<C>,
        /// 本块在整份快照字节流中的起始字节偏移（首块必须为 0）。
        offset: u64,
        /// 当前分片字节负载。
        data: Arc<[u8]>,
        /// 是否为最后一个分片；为 `true` 时触发状态机安装。
        done: bool,
    },
    /// 拒绝：不满足接受条件。
    NotAccepted {
        /// 被拒的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 原因。
        reason: NotAcceptedReason,
    },
    /// 心跳：leader 在空闲窗口维持地位并推进 commit 水位。
    Heartbeat {
        /// leader 的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// leader 已知的 `decided_idx`。
        commit: LogIndex,
    },
    /// 心跳应答：启用 Lease Read 时 follower 回复此包以续期 leader 租约（不落盘、不改 promised）。
    HeartbeatAck {
        /// 被确认的 leader ballot。
        ballot: Ballot<NodeIdOf<C>>,
    },
    /// Follower 线性读请求：向当前 leader 申请线性读水位（不落盘、不改 promised）。
    ReadIndexReq {
        /// 目标 leader ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// Follower 侧请求编号。
        req_id: u64,
    },
    /// Leader 线性读回执：将 read-quorum/lease 确认后的水位回传给 Follower。
    ReadIndexResp {
        /// 确认该水位的 leader ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 对应 `ReadIndexReq.req_id`。
        req_id: u64,
        /// 线性一致水位（Follower 需等本地 `applied >= index` 后再放行读）。
        index: LogIndex,
    },
    /// 线性读探测：询问「在这个 ballot 下，你的 `decided_idx` 是多少」。
    ///
    /// 必须携带 `ballot`：这是 leader 证明「我现在仍是这一轮的 leader」的唯一凭据。
    /// follower 只有在 `ballot >= promised` 时才回答，且回答时**不改任何持久状态**
    /// ——探测不是一次投票，不能推迟 `promised`，否则并发的竞选会被它无谓地抬高。
    ReadProbe {
        /// 发起探测的 leader ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 探测的轮次，回包原样带回。
        round: u64,
    },
    /// 对 [`Message::ReadProbe`] 的应答。
    ReadProbeAck {
        /// 被探测的 ballot。
        ballot: Ballot<NodeIdOf<C>>,
        /// 原样带回的轮次。
        round: u64,
        /// 应答方的 `decided_idx`。
        decided_idx: LogIndex,
    },
}

impl<C: PaxosTypeConfig> PartialEq for Message<C>
where
    CmdOf<C>: PartialEq,
    crate::NodeOf<C>: PartialEq,
{
    // `Accepted` / `Decide` / `Heartbeat` 三个变体的比较式恰好相同，但语义不同
    // （提交推进 / 决定推进 / 心跳），并成一个 `|` 模式会让读者以为它们同义。
    //
    // 单字符绑定名在这里是唯一可读的写法：一个变体有 4 个字段，全用
    // `left_ballot`/`right_ballot` 之类会让比较式长到看不出结构。
    // 手写的 `eq` 必须逐变体展开：`#[derive(PartialEq)]` 会给 `C` 加上
    // `C: PartialEq` 的 bound（`CmdOf<C>` 可比较不等于 `C` 可比较），
    // 而我们要的正是「只在 `CmdOf<C>` 与 `NodeOf<C>` 上比较」。
    // 单个 match 无法再拆（拆开就要两两配对，更易错），故放开长度限制。
    #[allow(
        clippy::match_same_arms,
        clippy::many_single_char_names,
        clippy::too_many_lines
    )]
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::PreVote { ballot: a, last: b }, Self::PreVote { ballot: c, last: d }) => {
                a == c && b == d
            }
            (
                Self::PreVoteResp {
                    ballot: a,
                    granted: b,
                },
                Self::PreVoteResp {
                    ballot: c,
                    granted: d,
                },
            ) => a == c && b == d,
            (Self::TimeoutNow { ballot: a }, Self::TimeoutNow { ballot: b }) => a == b,
            (Self::Prepare { ballot: a, last: b }, Self::Prepare { ballot: c, last: d }) => {
                a == c && b == d
            }
            (
                Self::Promise {
                    ballot: a,
                    accepted_ballot: b,
                    accepted_idx: c,
                    decided_idx: d,
                },
                Self::Promise {
                    ballot: e,
                    accepted_ballot: f,
                    accepted_idx: g,
                    decided_idx: h,
                },
            ) => a == e && b == f && c == g && d == h,
            (
                Self::AcceptSync {
                    ballot: a,
                    source: b,
                },
                Self::AcceptSync {
                    ballot: c,
                    source: d,
                },
            ) => a == c && b == d,
            (
                Self::FetchLog {
                    ballot: a,
                    from: b,
                    upto: c,
                },
                Self::FetchLog {
                    ballot: d,
                    from: e,
                    upto: f,
                },
            ) => a == d && b == e && c == f,
            (
                Self::LogSuffix {
                    ballot: a,
                    from: b,
                    entries: c,
                },
                Self::LogSuffix {
                    ballot: d,
                    from: e,
                    entries: f,
                },
            ) => a == d && b == e && c == f,
            (
                Self::AcceptDecide {
                    ballot: a,
                    from: b,
                    entries: c,
                },
                Self::AcceptDecide {
                    ballot: d,
                    from: e,
                    entries: f,
                },
            ) => a == d && b == e && c == f,
            (Self::Accepted { ballot: a, upto: b }, Self::Accepted { ballot: c, upto: d }) => {
                a == c && b == d
            }
            (Self::Decide { ballot: a, upto: b }, Self::Decide { ballot: c, upto: d }) => {
                a == c && b == d
            }
            (
                Self::InstallSnapshot {
                    ballot: ab,
                    meta: a,
                    data: b,
                },
                Self::InstallSnapshot {
                    ballot: cb,
                    meta: c,
                    data: d,
                },
            ) => ab == cb && a == c && b == d,
            (
                Self::InstallSnapshotChunk {
                    ballot: ab,
                    meta: am,
                    offset: ao,
                    data: ad,
                    done: ae,
                },
                Self::InstallSnapshotChunk {
                    ballot: cb,
                    meta: cm,
                    offset: co,
                    data: cd,
                    done: ce,
                },
            ) => ab == cb && am == cm && ao == co && ad == cd && ae == ce,
            (
                Self::NotAccepted {
                    ballot: a,
                    reason: b,
                },
                Self::NotAccepted {
                    ballot: c,
                    reason: d,
                },
            ) => a == c && b == d,
            (
                Self::Heartbeat {
                    ballot: a,
                    commit: b,
                },
                Self::Heartbeat {
                    ballot: c,
                    commit: d,
                },
            ) => a == c && b == d,
            (Self::HeartbeatAck { ballot: a }, Self::HeartbeatAck { ballot: b }) => a == b,
            (
                Self::ReadIndexReq {
                    ballot: a,
                    req_id: b,
                },
                Self::ReadIndexReq {
                    ballot: c,
                    req_id: d,
                },
            ) => a == c && b == d,
            (
                Self::ReadIndexResp {
                    ballot: a,
                    req_id: b,
                    index: e,
                },
                Self::ReadIndexResp {
                    ballot: c,
                    req_id: d,
                    index: f,
                },
            ) => a == c && b == d && e == f,
            (
                Self::ReadProbe {
                    ballot: a,
                    round: b,
                },
                Self::ReadProbe {
                    ballot: c,
                    round: d,
                },
            ) => a == c && b == d,
            // `decided_idx` 必须参与比较：测试用它断言「回包带的是真实水位」，
            // 忽略它会让一个恒定回 0 的实现也通过。
            (
                Self::ReadProbeAck {
                    ballot: a,
                    round: b,
                    decided_idx: e,
                },
                Self::ReadProbeAck {
                    ballot: c,
                    round: d,
                    decided_idx: f,
                },
            ) => a == c && b == d && e == f,
            _ => false,
        }
    }
}

impl<C: PaxosTypeConfig> Eq for Message<C>
where
    CmdOf<C>: Eq,
    crate::NodeOf<C>: Eq,
{
}
