//! 引擎状态。

mod progress;

pub use progress::{Leader, LeaderPhase, PreVoteState, Progress, ProgressState, PromiseInfo};

use openpaxos_types::{
    BallotOf, ClusterConfig, LogIndex, NodeIdOf, PaxosTypeConfig, ReadState, Responder,
    SnapshotMeta, WriteResult,
};
use std::collections::BTreeMap;

/// 一次写请求的挂起状态。
#[derive(Debug)]
pub struct PendingWrite<C: PaxosTypeConfig> {
    /// 该批第一条的索引。
    pub first_index: LogIndex,
    /// 批内条数。
    pub count: u32,
    /// 回执通道。
    pub respond: Responder<WriteResult<C>>,
}

/// 一次线性读（或合并后的读批）的挂起状态。
#[derive(Debug)]
pub struct PendingRead<C: PaxosTypeConfig> {
    /// 探测得到的水位。
    pub at: ReadState<C>,
    /// 已应答的 voter。用 `Vec` 不用 `BTreeSet`：集群规模是个位数，
    /// 线性 `contains` 比建树快，且省一次分配。
    pub granted: Vec<NodeIdOf<C>>,
    /// 本地回执通道（同一批合并的多个并发读共享一次 read-quorum 探测）。
    pub responds: Vec<Responder<ReadState<C>>>,
    /// 来自 Follower Read 的远端请求方 `(follower_id, req_id)`。
    pub remote_requesters: Vec<(NodeIdOf<C>, u64)>,
}

/// Follower 侧挂起的线性读请求（等待 Leader 返回水位并等本地 `last_applied >= index`）。
#[derive(Debug)]
pub struct PendingFollowerRead<C: PaxosTypeConfig> {
    /// 回执通道列表。
    pub responds: Vec<Responder<ReadState<C>>>,
    /// Leader 已确认的线性水位（收到 `ReadIndexResp` 后填充）。
    pub target: Option<ReadState<C>>,
}

/// 一次成员变更的挂起状态。
#[derive(Debug)]
pub struct PendingMembership<C: PaxosTypeConfig> {
    /// 变更条目的索引（由 `next_index` 预分配，写入成功后由 `LogWritten` 钉死）。
    pub index: LogIndex,
    /// 目标配置。
    ///
    /// 必须存：并发的另一次变更可能先被 decide，此时我这次请求的目标根本没有达成，
    /// 但「有条目在 index 处被 decide」是真的。只看 index 会把别人的成功当成我的。
    pub goal: ClusterConfig<C>,
    /// 回执通道。
    pub respond: Responder<()>,
}

/// 所有挂起请求。生命周期各不相同，必须分开存（`DESIGN.md` §5.6）。
#[derive(Debug, Default)]
pub struct Pending<C: PaxosTypeConfig> {
    /// `when == Applied` 的写：等 `Applied { upto }`。
    pub writes: BTreeMap<LogIndex, PendingWrite<C>>,
    /// `when == Decided` 的写：等 `LogWritten { decoded_idx }`。
    pub decided_pending: BTreeMap<LogIndex, PendingWrite<C>>,
    /// 线性读：等 read quorum 回包。
    pub reads: BTreeMap<u64, PendingRead<C>>,
    /// Follower 线性读：向 Leader 申请水位并等待本地 apply 追平。
    pub follower_reads: BTreeMap<u64, PendingFollowerRead<C>>,
    /// 成员变更：至多一个在途。
    pub membership: Option<PendingMembership<C>>,
}

impl<C: PaxosTypeConfig> Pending<C> {
    /// 挂起项总数，用于 `max_pending_requests` 限流。
    #[must_use]
    pub fn len(&self) -> usize {
        self.writes.len()
            + self.decided_pending.len()
            + self.reads.len()
            + self.follower_reads.len()
            + usize::from(self.membership.is_some())
    }

    /// 是否为空。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 节点角色。
///
/// **没有独立的 `Candidate` 状态**：竞选就是 `Leader` 的 `Recover` 阶段。
/// 两者状态完全重合（同一个 ballot、同一份 `promises`、同样不能受理写），
/// 拆成两个枚举变体只会让「收到 Promise 时该往哪写」变成两套代码。
#[derive(Debug)]
pub enum Mode<C: PaxosTypeConfig> {
    /// 跟随者。
    Follower,
    /// 竞选者或 leader，由 [`LeaderPhase`] 区分。
    Leader(Leader<C>),
}

/// 一个节点的完整状态。
#[derive(Debug)]
pub struct NodeState<C: PaxosTypeConfig> {
    // ---- 与日志同一次原子写持久化 ----
    /// 我承诺不再接受更低的 ballot。
    pub promised: BallotOf<C>,
    /// 我日志后缀 `(decided, accepted]` 所接受的 ballot。
    pub accepted_ballot: BallotOf<C>,
    /// 已接受的最高索引。
    pub accepted_idx: LogIndex,
    /// 已决定的最高索引。
    pub decided_idx: LogIndex,

    // ---- 仅内存，但可完整重建 ----
    /// 已 decide 的最后配置：quorum 判定的唯一依据。
    pub committed_config: ClusterConfig<C>,
    /// 已写入日志的最后配置（可能未 decide）。
    pub effective_config: ClusterConfig<C>,
    /// 已受理但还没写成 entry 的配置。
    pub inflight_config: Option<ClusterConfig<C>>,
    /// 日志里**最后一条** `Entry::Config` 及其索引（可能尚未 decide）。
    ///
    /// 与 `LogState::last_config` 同源，但引擎需要它来在 `decided_idx` 推进时
    /// 就地更新 `committed_config`（`DESIGN.md` §16.2），不能等存储回传。
    pub last_config: Option<(LogIndex, ClusterConfig<C>)>,

    /// 角色与阶段。
    pub mode: Mode<C>,
    /// 日志下界（此索引之前不可读）。
    pub first_index: LogIndex,
    /// 日志里最后一条的索引。
    pub last_index: LogIndex,
    /// 我已为哪个 ballot 完成过 `AcceptSync`（截断落盘后置位）。
    ///
    /// 必须有这个字段：`AcceptSync` 的效果是「截断到 `decided_idx`」，
    /// 而重复的 `AcceptSync`（leader 重试、或重连后重发）若再截一次，
    /// 会把期间通过 `AcceptDecide` 追加、且 leader 已收到 `Accepted` 的条目删掉。
    /// leader 的 `next_index` 只增不减，不会重发那段——数据就永久丢了。
    /// `accepted_ballot` 不能代替它：那个字段在**发起**截断时就置位了，
    /// 而截断可能还没落盘，那时不能对 leader 声称「我已同步好」。
    pub synced_ballot: Option<BallotOf<C>>,

    /// 挂起请求。
    pub pending: Pending<C>,
}

impl<C: PaxosTypeConfig> NodeState<C> {
    /// 算 quorum 与「该给谁发消息」时用的配置。
    ///
    /// # 为什么不是无条件 `committed_config`
    ///
    /// 空集群自举（`Engine::bootstrap`）写下的那条 [`Entry::Config`](openpaxos_types::Entry::Config)
    /// **不推进 `decided_idx`**——引擎看不到条目内容（D13），无法判断两个节点是否各自
    /// 用不同的成员集合自举；本地把它记成「已决定」会静默把集群劈成两半。
    ///
    /// 但那样一来 `committed_config` 在自举窗口里是空的，`start_candidacy` 的
    /// 「自己在配置里才能竞选」会永远为假，集群永远选不出 leader——死锁。
    ///
    /// 所以窗口内回退到 `effective_config`（= 日志里最后一条配置，可能尚未决定），
    /// 这与 openraft 的规则一致：其 `MembershipState` 文档原文是
    /// 「Voting and quorum checks use only the effective membership」，
    /// 而竞选资格用 `is_campaigner_in_effective_or_committed`。
    ///
    /// # 窗口的边界
    ///
    /// 判据只能是「`committed_config` 是否为空」：`ClusterConfig::with_learners`
    /// 拒绝空 voter 集（`QuorumError::EmptyRule`），所以**空 voter 集 ⟺ 还没决定过任何配置**。
    /// 一旦有配置被 decide，`promote_committed_config` 填上它，本函数立刻回到
    /// `committed_config`，窗口关闭。
    ///
    /// 窗口内 `effective_config` 只可能是自举那条：成员变更要求从 `committed_config`
    /// 构造 joint（`handler::membership::handle`），空 voter 集连 joint 都造不出来。
    #[must_use]
    pub fn active_config(&self) -> &ClusterConfig<C> {
        if self.committed_config.voters.is_empty() {
            &self.effective_config
        } else {
            &self.committed_config
        }
    }

    /// leader 本次 Sync 的目标水位（非 leader / 已进 `Accept` 时为 `None` 之外的值）。
    pub fn leader_sync_up_to(&self) -> Option<LogIndex> {
        match &self.mode {
            Mode::Leader(l) if matches!(l.phase, LeaderPhase::Sync { .. }) => Some(l.sync_up_to),
            _ => None,
        }
    }

    /// leader 已收到的承诺（非 leader 时为空）。
    pub fn leader_promises(&self) -> &[PromiseInfo<C>] {
        match &self.mode {
            Mode::Leader(l) => &l.promises,
            Mode::Follower => &[],
        }
    }

    /// 当前阶段（非 leader 为 `None`）。
    pub fn leader_phase(&self) -> Option<&LeaderPhase<C>> {
        match &self.mode {
            Mode::Leader(l) => Some(&l.phase),
            Mode::Follower => None,
        }
    }

    /// 当前 leader ballot（非 leader 时 `None`）。
    pub fn leader_ballot(&self) -> Option<BallotOf<C>> {
        match &self.mode {
            Mode::Leader(l) => Some(l.ballot),
            Mode::Follower => None,
        }
    }

    /// 是否 `Accept` 阶段的 leader。
    pub fn is_accepting(&self) -> bool {
        matches!(&self.mode, Mode::Leader(l) if matches!(l.phase, LeaderPhase::Accept))
    }

    /// 从持久化的 [`LogState`](openpaxos_types::LogState) 重建内存状态。
    ///
    /// **`committed_config` 只认 `index <= decided_idx` 的配置**：日志里更新的配置条目
    /// 可能已被写入但尚未决定，那时它还不是「承诺配置」，不能用来算 quorum
    /// （`DESIGN.md` §16.2）。`effective_config` 则取最后写入的那条。
    ///
    /// 这是**唯一**的恢复入口：`Core` 与门面层都必须走它，否则两处各写一份
    /// 「哪条配置才算 committed」的规则，迟早分叉。
    #[must_use]
    pub fn restore(state: openpaxos_types::LogState<C>) -> Self {
        // 没有配置条目时用一个空投票集：它凑不出任何 quorum，于是节点只能靠外部
        // 灌入配置（`initialize`）才可能当选。**绝不凭空造一个自己说了算的集群。**
        let empty = || {
            let rule = openpaxos_types::QuorumRule::Majority(openpaxos_types::Majority::empty());
            openpaxos_types::ClusterConfig {
                config_id: 0,
                voters: std::collections::BTreeMap::new(),
                learners: std::collections::BTreeMap::new(),
                quorum: openpaxos_types::BothQuorums::Single {
                    read: rule.clone(),
                    write: rule,
                },
            }
        };
        let effective_config = state
            .last_config
            .as_ref()
            .map_or_else(empty, |(_, c)| c.clone());
        let committed_config = state
            .last_config
            .as_ref()
            .filter(|(index, _)| *index <= state.decided_idx)
            .map_or_else(empty, |(_, c)| c.clone());
        Self {
            promised: state.promised,
            accepted_ballot: state.accepted_ballot,
            accepted_idx: state.accepted_idx,
            decided_idx: state.decided_idx,
            committed_config,
            effective_config,
            inflight_config: None,
            last_config: state.last_config,
            mode: Mode::Follower,
            first_index: state.first_index,
            last_index: state.last_index,
            synced_ballot: None,
            pending: Pending::default(),
        }
    }

    /// 恢复，并把日志水位与状态机对齐（`DESIGN.md` §15 的启动序列）。
    ///
    /// # 为什么要对齐，而不是各自信任自己
    ///
    /// 日志与状态机是**两次**持久化（`LogStore::write` 与 `StateMachine::apply`），
    /// 崩溃可能落在两者之间：
    ///
    /// - 日志 `decided_idx = 100`、状态机 `last_applied = 90`：正常，apply 落后，重放即可。
    /// - 日志 `decided_idx = 90`、状态机 `last_applied = 100`：**日志落后于状态机**。
    ///   这只会在「apply 已落盘、日志的 decided 批还没落盘」时出现，重放会**重复应用**
    ///   已应用的条目（违反「每条 apply 一次」的隐含假设，且若条目非幂等就是数据损坏）。
    ///   所以 `decided_idx` 必须取两者的最大值。
    /// - 日志 `first_index = 51`、状态机 `last_applied = 10`：中间 40 条已被 purge 而状态机
    ///   从没应用过。**这只是数据缺失，不是可以「跳过」的进度**——继续跑会让状态机
    ///   带着空洞前进。唯一正解是从快照恢复；在那之前拒绝启动。
    ///
    /// # Errors
    /// 状态机落后于日志的压缩水位（`first_index > last_applied + 1`）时返回
    /// [`Fatal::LogGap`](openpaxos_types::Fatal::LogGap)。
    pub fn restore_aligned(
        state: openpaxos_types::LogState<C>,
        applied: &openpaxos_types::AppliedState<C>,
    ) -> Result<Self, openpaxos_types::Fatal> {
        let snapshot_idx = applied.last_snapshot.as_ref().map_or(0, |m| m.last_index);
        // 状态机比日志走得远时，日志的 `first_index` 由快照决定（快照覆盖的前缀已被吃掉）。
        let gap_from = applied.last_applied + 1;
        if state.first_index > gap_from && state.first_index > snapshot_idx + 1 {
            return Err(openpaxos_types::Fatal::LogGap {
                first: state.first_index,
                last: applied.last_applied,
            });
        }
        let mut state = state;
        state.decided_idx = state
            .decided_idx
            .max(applied.last_applied)
            .max(snapshot_idx);
        // `accepted_idx` 不能低于 `decided_idx`（I3：`decided <= accepted`）。
        state.accepted_idx = state.accepted_idx.max(state.decided_idx);
        state.last_index = state.last_index.max(state.accepted_idx);
        if let Some(meta) = &applied.last_snapshot
            && meta.last_index >= state.first_index
        {
            // 快照已经覆盖到 `first_index` 之后：那一段日志确实可以被认为不存在了。
            state.first_index = state.first_index.max(meta.last_index + 1);
        }
        Ok(Self::restore(state))
    }

    /// 全部 peer 的 id（leader 视角）。
    pub fn progress_of_peers(&self) -> Vec<NodeIdOf<C>> {
        match &self.mode {
            Mode::Leader(l) => l.progress.keys().copied().collect(),
            Mode::Follower => Vec::new(),
        }
    }

    /// 某 peer 的复制进度。
    pub fn progress(&self, id: &NodeIdOf<C>) -> Option<&Progress<C>> {
        match &self.mode {
            Mode::Leader(l) => l.progress.get(id),
            Mode::Follower => None,
        }
    }

    /// 可变引用：某 peer 的复制进度。
    pub fn progress_mut(&mut self, id: &NodeIdOf<C>) -> Option<&mut Progress<C>> {
        match &mut self.mode {
            Mode::Leader(l) => l.progress.get_mut(id),
            Mode::Follower => None,
        }
    }

    /// `(decided_idx, accepted_idx]` 的长度。
    pub fn uncommitted(&self) -> LogIndex {
        self.accepted_idx.saturating_sub(self.decided_idx)
    }
}

/// 构造一批只改水位与 ballot 的日志写。
pub(crate) fn watermarks<C: PaxosTypeConfig>(
    promised: Option<BallotOf<C>>,
    accepted: Option<BallotOf<C>>,
    decided: Option<LogIndex>,
) -> openpaxos_types::LogBatch<C> {
    openpaxos_types::LogBatch {
        promised,
        accepted_ballot: accepted,
        decided_idx: decided,
        ..Default::default()
    }
}

/// 构造一次日志写的标识。
///
/// `purpose` 由调用方给出（引擎知道自己在做什么），`upto` 取本次批的**最高受影响索引**：
/// 追加取 `entries.last()`，截断取 `truncate_from` 的前一格，纯水位推进取 `decided_idx`。
pub(crate) fn log_io<C: PaxosTypeConfig>(
    ballot: BallotOf<C>,
    upto: LogIndex,
    purpose: openpaxos_types::IoPurpose,
) -> openpaxos_types::LogIoId<C> {
    openpaxos_types::LogIoId {
        ballot,
        upto,
        purpose,
    }
}

/// 快照安装的挂起信息。
#[derive(Debug)]
pub struct PendingSnapshot<C: PaxosTypeConfig> {
    /// 正在安装的元信息。
    pub meta: SnapshotMeta<C>,
    /// 安装完成后要通知的 leader ballot（若有）。
    pub leader: Option<BallotOf<C>>,
    /// 这条快照是从哪来的。
    ///
    /// **不能拿 `meta.last_ballot.node_id` 代替**：快照的创建者与发送者常常不是同一个人
    /// （新 leader 会把旧 leader 造的检查点转发给落后的 follower）。`Accepted` 必须回给
    /// **发给我这条消息的人**，否则真 leader 永远收不到，节点卡在 `Sync`。
    pub from: NodeIdOf<C>,
}
