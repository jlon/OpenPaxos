//! leader 视角下每个 peer 的复制进度。

use openpaxos_types::{BallotOf, InstantOf, LogIndex, NodeIdOf, PaxosTypeConfig};
use std::collections::{BTreeMap, VecDeque};

/// 单 peer 复制流控状态（对标 etcd-raft / `TiKV` 三态流控）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgressState {
    /// 探测态：一次只允许发 1 批，防止向慢节点或断连节点倾泻消息打满队列。
    Probe,
    /// 流水线复制态：允许最多 `Config::max_inflight_msgs` 批并发在途。
    Replicate,
    /// 快照传输态：暂停常规日志复制直到快照安装完成或超时。
    Snapshot,
}

/// 单个 peer 的复制进度。**只在 `Leader` 里存在**（`DESIGN.md` §5.5.1）。
#[derive(Debug, Clone)]
pub struct Progress<C: PaxosTypeConfig> {
    /// 已确认该 peer 持有到的最高索引（收到 `Accepted` 才推进）。
    pub matched: LogIndex,
    /// 下一条要发给它的索引（流水线窗口前缘：`next_index >= matched + 1`）。
    pub next_index: LogIndex,
    /// 当前复制流控状态。
    pub state: ProgressState,
    /// 正在在途的 `AcceptDecide` 批次末尾索引队列（用于 `max_inflight_msgs` 滑动窗口流控）。
    pub inflight: VecDeque<LogIndex>,
    /// `Probe` 态下是否已发出探测批（收到 `Accepted` 或心跳周期重置）。
    pub probe_sent: bool,
    /// 最近一次收到该 peer 对当前 leader ballot 有效确认的时刻（Lease Read 租约计算依据）。
    pub last_ack_at: Option<InstantOf<C>>,
    /// 正在给它发快照。
    pub snapshotting: bool,
    /// 快照传输兜底超时时刻；到点未收到 `Accepted` 则释放 `snapshotting`。
    pub snapshot_deadline: Option<InstantOf<C>>,
    /// 该 peer 已按哪个 ballot 完成 Sync。
    pub synced_ballot: Option<BallotOf<C>>,
    /// 我自己已提交给 `LogStore` 的最高索引（尚未确认落盘）。
    pub self_submitted: LogIndex,
    /// 我已确认落盘的索引。
    pub self_durable: LogIndex,
}

impl<C: PaxosTypeConfig> Progress<C> {
    /// 新 peer 的初始进度。
    #[must_use]
    pub fn new() -> Self {
        Self {
            matched: 0,
            next_index: 1,
            state: ProgressState::Probe,
            inflight: VecDeque::new(),
            probe_sent: false,
            last_ack_at: None,
            snapshotting: false,
            snapshot_deadline: None,
            synced_ballot: None,
            self_submitted: 0,
            self_durable: 0,
        }
    }

    /// 切回探测态并清空在途窗口（丢包、拒绝或重同步时调用）。
    pub fn become_probe(&mut self) {
        self.state = ProgressState::Probe;
        self.probe_sent = false;
        self.inflight.clear();
        self.snapshotting = false;
        self.snapshot_deadline = None;
    }

    /// 切换为流水线复制态。
    pub fn become_replicate(&mut self) {
        self.state = ProgressState::Replicate;
        self.probe_sent = false;
        self.snapshotting = false;
        self.snapshot_deadline = None;
    }

    /// 切换为快照传输态。
    pub fn become_snapshot(&mut self) {
        self.state = ProgressState::Snapshot;
        self.probe_sent = false;
        self.inflight.clear();
        self.snapshotting = true;
    }
}

impl<C: PaxosTypeConfig> Default for Progress<C> {
    fn default() -> Self {
        Self::new()
    }
}

/// 一次 `Promise` 的内容。
///
/// 用结构体而不是四元组：`(id, ballot, accepted, decided)` 四个 `u64`/`Ballot`
/// 放在一起，读代码的人必须靠猜才知道哪个是哪个。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PromiseInfo<C: PaxosTypeConfig> {
    /// 承诺者。
    pub from: NodeIdOf<C>,
    /// 承诺者的 `accepted_ballot`（决定谁的日志更权威）。
    pub accepted_ballot: BallotOf<C>,
    /// 承诺者的 `accepted_idx`。
    pub accepted_idx: LogIndex,
    /// 承诺者的 `decided_idx`。
    pub decided_idx: LogIndex,
}

/// leader 的阶段。
#[derive(Debug, Clone)]
pub enum LeaderPhase<C: PaxosTypeConfig> {
    /// 已承诺自己，等待 read quorum 的 `Promise`。
    Recover,
    /// 已选定权威日志，正在把该后缀写回自身。
    Sync {
        /// 权威日志来自哪个 ballot。
        source: BallotOf<C>,
    },
    /// 正常受理。
    Accept,
}

/// 预投票阶段的内存态（不持久化、不抬高 `promised`）。
#[derive(Debug, Clone)]
pub struct PreVoteState<C: PaxosTypeConfig> {
    /// 预探测的目标 ballot（尚未使用）。
    pub ballot: BallotOf<C>,
    /// 已同意本轮预投票的 voter。
    pub granted: Vec<NodeIdOf<C>>,
}

/// leader 的全部状态。
#[derive(Debug)]
pub struct Leader<C: PaxosTypeConfig> {
    /// 本轮 ballot。
    pub ballot: BallotOf<C>,
    /// 阶段。
    pub phase: LeaderPhase<C>,
    /// 每个 peer 的进度（含自己）。
    pub progress: BTreeMap<NodeIdOf<C>, Progress<C>>,
    /// 本次 Sync 的目标水位。
    pub sync_up_to: LogIndex,
    /// 已收到的承诺，用于凑 read quorum 并选出权威后缀。
    pub promises: Vec<PromiseInfo<C>>,
}
