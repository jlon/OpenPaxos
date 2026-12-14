//! 引擎本体：`fn handle(&mut self, ev: Event) -> Actions`。

use crate::action::{Action, Actions, RespondOp, TimerKind, TimerOp};
use crate::event::Event;
use crate::handler;
use crate::state::{NodeState, PendingSnapshot, PreVoteState};
use openpaxos_types::{Config, InstantOf, NodeIdOf, PaxosTypeConfig, RespondError};
use std::collections::VecDeque;
use std::hash::{Hash, Hasher};

/// 一次日志写之前的标量水位（全 `Copy`，热路径零堆分配）。
#[derive(Debug, Clone, Copy)]
struct ScalarWatermark<C: PaxosTypeConfig> {
    promised: openpaxos_types::BallotOf<C>,
    accepted_ballot: openpaxos_types::BallotOf<C>,
    accepted_idx: openpaxos_types::LogIndex,
    last_index: openpaxos_types::LogIndex,
    decided_idx: openpaxos_types::LogIndex,
}

/// 写失败时需要恢复的旧配置对：`(last_config, effective_config)`。
type ConfigRollback<C> = (
    Option<(openpaxos_types::LogIndex, openpaxos_types::ClusterConfig<C>)>,
    openpaxos_types::ClusterConfig<C>,
);

/// 一次日志写要覆盖的水位（写失败时用来回滚）。
#[derive(Debug, Clone)]
pub(crate) struct LogWatermark<C: PaxosTypeConfig> {
    scalar: ScalarWatermark<C>,
    /// 仅当本次 `handle` 修改了配置时才保存旧配置，避免热路径每事件深拷贝 `ClusterConfig`。
    config: Option<ConfigRollback<C>>,
}

/// 一个 `Engine` 对应一个节点。全部可变状态都在 [`NodeState`] 里，引擎本身只额外持有
/// 节点 id、配置、当前时刻与定时器的到点时刻。
#[derive(Debug)]
pub struct Engine<C: PaxosTypeConfig> {
    /// 本节点 id。
    pub node_id: NodeIdOf<C>,
    /// 运行时参数。
    pub config: Config,
    /// 节点状态。
    pub state: NodeState<C>,
    /// 最近一次已知时刻。
    pub now: InstantOf<C>,
    /// 选举定时器何时到点。
    pub election_deadline: InstantOf<C>,
    /// 心跳定时器何时到点。
    pub heartbeat_deadline: InstantOf<C>,
    /// 本节点的运维优先级（写进自己的 ballot）。
    pub priority: u32,
    /// 致命错误（fail-stop）：一旦置位，引擎永久停机，拒绝一切请求与协议消息。
    pub fatal: Option<openpaxos_types::Fatal>,
    /// 已确认落盘的最高 `promised`（保证任何回滚都不会违背 I6 单调性）。
    durable_promised: openpaxos_types::BallotOf<C>,
    /// 已确认落盘的最高 `decided_idx`（保证任何回滚都不会违背 I1/I3）。
    durable_decided: openpaxos_types::LogIndex,
    /// 在途日志写的水位队列：按写提交顺序记录，避免多条 `Action::Log` 相互覆盖。
    in_flight: VecDeque<(openpaxos_types::LogIoId<C>, LogWatermark<C>)>,
    /// 当前事件中若修改了配置，暂存修改前的 `(last_config, effective_config)`。
    pending_config_rollback: Option<ConfigRollback<C>>,
    /// 上一个已安装快照覆盖到的索引（快照策略的基准）。
    pub last_snapshot_index: openpaxos_types::LogIndex,
    /// 是否有一份快照正在构建。
    pub snapshot_in_progress: bool,
    /// 待清理到的索引。
    pub purge_target: openpaxos_types::LogIndex,
    /// 是否已有 purge 在途（避免在 `LogPurged` 返回前重复发起或提前修改 `first_index`）。
    pub purge_in_flight: bool,
    /// 正在安装的快照。
    pub pending_snapshot: Option<PendingSnapshot<C>>,
    /// 正在按分片流式组装中的入站快照缓冲。
    pub(crate) incoming_snapshot: Option<IncomingSnapshot<C>>,
    /// 当前我在跟着哪个 leader 接受复制。
    pub peer_leader: Option<(NodeIdOf<C>, openpaxos_types::BallotOf<C>)>,
    /// 最近一次收到合法 leader 存活消息的时刻（Pre-Vote 据此保护健康 leader）。
    pub last_leader_seen: Option<InstantOf<C>>,
    /// 正在进行的预投票（`Config::enable_pre_vote`）。
    pub pre_vote: Option<PreVoteState<C>>,
    /// 等待 `promised` 落盘的自票。
    pub self_votes: Vec<openpaxos_types::BallotOf<C>>,
    /// 已应答的 `decided` 水位（用于 `when == Decided` 的落盘确认）。
    pub pending_decided_flush: openpaxos_types::LogIndex,
    /// 线性读的键序列。
    pub read_seq: u64,
    /// 状态机已应用的最高水位（供 Follower Read 判断何时可安全放行本地读）。
    pub last_applied: openpaxos_types::LogIndex,
    /// `IoError::Busy` 后待退避重试的 apply 目标水位。
    pub pending_retry_apply: Option<openpaxos_types::LogIndex>,
    /// 退避定时器到点时刻。
    pub backoff_deadline: Option<InstantOf<C>>,
    /// 等待自举写落盘的回执。
    pub bootstrap_slot: Option<
        openpaxos_types::Responder<openpaxos_types::LogIndex, openpaxos_types::InitializeError>,
    >,
}

/// 接收端正在组装中的流式分块快照缓存。
#[derive(Debug)]
pub(crate) struct IncomingSnapshot<C: PaxosTypeConfig> {
    pub(crate) from: NodeIdOf<C>,
    pub(crate) ballot: openpaxos_types::BallotOf<C>,
    pub(crate) meta: openpaxos_types::SnapshotMeta<C>,
    pub(crate) buf: Vec<u8>,
}

impl<C: PaxosTypeConfig> Engine<C> {
    /// 用恢复出的状态构造引擎。
    ///
    /// 调用方需先按 `LogState` 重建 `NodeState`（`DESIGN.md` §16.2）：
    /// `committed_config` 取 `last_config` 中 `index <= decided_idx` 的那条。
    pub fn new(
        node_id: NodeIdOf<C>,
        config: Config,
        state: NodeState<C>,
        now: InstantOf<C>,
        priority: u32,
    ) -> Self {
        let durable_promised = state.promised;
        let durable_decided = state.decided_idx;
        Self {
            node_id,
            config,
            state,
            now,
            election_deadline: now,
            heartbeat_deadline: now,
            priority,
            fatal: None,
            durable_promised,
            durable_decided,
            in_flight: VecDeque::new(),
            pending_config_rollback: None,
            last_snapshot_index: 0,
            snapshot_in_progress: false,
            purge_target: 0,
            purge_in_flight: false,
            pending_snapshot: None,
            incoming_snapshot: None,
            peer_leader: None,
            last_leader_seen: None,
            pre_vote: None,
            self_votes: Vec::new(),
            pending_decided_flush: 0,
            read_seq: 0,
            last_applied: 0,
            pending_retry_apply: None,
            backoff_deadline: None,
            bootstrap_slot: None,
        }
    }

    /// 引擎是否已进入 fail-stop 状态。
    #[must_use]
    pub fn is_fatal(&self) -> bool {
        self.fatal.is_some()
    }

    /// 处理一个事件，返回要执行的动作。
    pub fn handle(&mut self, ev: Event<C>) -> Actions<C> {
        if let Some(fatal) = self.fatal {
            Self::reject_on_fatal(ev, fatal);
            return Actions::new();
        }
        let before = self.scalar_watermark();
        self.pending_config_rollback = None;
        let mut acts = Actions::new();
        match ev {
            Event::Recv { from, msg } => handler::recv::handle(self, from, msg, &mut acts),
            Event::Propose {
                entries,
                when,
                respond,
            } => {
                handler::propose::handle(self, entries, when, respond, &mut acts);
            }
            Event::ProposeBatch { requests } => {
                handler::propose::handle_batch(self, requests, &mut acts);
            }
            Event::ReadIndex { respond } => handler::read_index::handle(self, respond, &mut acts),
            Event::ReadIndexBatch { responds } => {
                handler::read_index::handle_batch(self, responds, &mut acts);
            }
            Event::ChangeMembership { goal, respond } => {
                handler::membership::handle(self, goal, respond, &mut acts);
            }
            Event::TransferLeader { target, respond } => {
                self.handle_transfer_leader(target, respond, &mut acts);
            }
            Event::Bootstrap { config, respond } => {
                handler::bootstrap::handle(self, config, respond, &mut acts);
            }
            Event::Tick { now } => {
                self.now = now;
                handler::tick::handle(self, &mut acts);
            }
            Event::LogWritten { io, state, result } => {
                handler::io_done::log_written(self, io, state, result, &mut acts);
            }
            Event::LogPurged { upto, result } => {
                handler::io_done::log_purged(self, upto, result, &mut acts);
            }
            Event::SnapshotBuilt { meta, data, result } => {
                handler::io_done::snapshot_built(self, meta, data, result, &mut acts);
            }
            Event::SnapshotLoaded { to, meta, data } => {
                handler::snapshot::on_snapshot_loaded(self, to, meta, data, &mut acts);
            }
            Event::SnapshotInstalled { meta, result } => {
                handler::io_done::snapshot_installed(self, meta, result, &mut acts);
            }
            Event::Applied { upto, results } => {
                handler::io_done::applied(self, upto, results, &mut acts);
            }
        }
        let config_rb = self.pending_config_rollback.take();
        // 合并同一次 `handle` 中由 `recv` 产生的纯 `Promised` 写与后续 `Truncated`/`Adopted`/`Appended` 写：
        // 既避免「两次 fsync 之间状态分叉」，又把新 leader 上任时的首轮落盘开销减半。
        coalesce_promised_log(&mut acts);
        for act in &acts {
            if let Action::Log(op) = act {
                self.in_flight.push_back((
                    op.io.clone(),
                    LogWatermark {
                        scalar: before,
                        config: config_rb.clone(),
                    },
                ));
            }
        }
        debug_assert!(
            before.decided_idx > before.accepted_idx
                || self.state.decided_idx <= self.state.accepted_idx,
            "I3 violated after handle on node {:?}: before={before:?} after=(dec={} acc={} last={})",
            self.node_id,
            self.state.decided_idx,
            self.state.accepted_idx,
            self.state.last_index
        );
        acts
    }

    /// fail-stop 状态下拒绝一切新请求并丢弃协议事件。
    fn reject_on_fatal(ev: Event<C>, fatal: openpaxos_types::Fatal) {
        match ev {
            Event::Propose { respond, .. } => respond.send(Err(RespondError::Fatal(fatal))),
            Event::ProposeBatch { requests } => {
                for (_, _, respond) in requests {
                    respond.send(Err(RespondError::Fatal(fatal)));
                }
            }
            Event::ReadIndex { respond } => respond.send(Err(RespondError::Fatal(fatal))),
            Event::ReadIndexBatch { responds } => {
                for respond in responds {
                    respond.send(Err(RespondError::Fatal(fatal)));
                }
            }
            Event::ChangeMembership { respond, .. } | Event::TransferLeader { respond, .. } => {
                respond.send(Err(RespondError::Fatal(fatal)));
            }
            Event::Bootstrap { respond, .. } => {
                respond.send(Err(openpaxos_types::InitializeError::Shutdown));
            }
            _ => {}
        }
    }

    /// 主动将领导权转让给指定 voter。
    fn handle_transfer_leader(
        &mut self,
        target: NodeIdOf<C>,
        respond: openpaxos_types::Responder<()>,
        acts: &mut Actions<C>,
    ) {
        if !self.state.is_accepting() {
            respond.send(Err(RespondError::Dropped));
            return;
        }
        if target == self.node_id {
            respond.send(Ok(()));
            return;
        }
        if !self.state.active_config().is_voter(&target) {
            respond.send(Err(RespondError::Busy));
            return;
        }
        let Some(ballot) = self.state.leader_ballot() else {
            respond.send(Err(RespondError::Dropped));
            return;
        };
        // 若目标落后，先补发未复制日志再发 TimeoutNow（T1 保序保证日志先于 TimeoutNow 到达）。
        self.replicate_to(target, acts);
        acts.push(Action::Net(crate::action::NetOp::Send {
            to: target,
            msg: openpaxos_types::Message::TimeoutNow { ballot },
        }));
        handler::accept::step_down(self, acts);
        respond.send(Ok(()));
    }

    /// 当前标量水位快照（纯栈复制，无堆分配）。
    fn scalar_watermark(&self) -> ScalarWatermark<C> {
        ScalarWatermark {
            promised: self.state.promised,
            accepted_ballot: self.state.accepted_ballot,
            accepted_idx: self.state.accepted_idx,
            last_index: self.state.last_index,
            decided_idx: self.state.decided_idx,
        }
    }

    /// 记下一次成功的日志落盘水位，并弹出对应的在途回滚项。
    pub(crate) fn commit_in_flight(
        &mut self,
        io: &openpaxos_types::LogIoId<C>,
        state: &openpaxos_types::LogState<C>,
    ) {
        self.durable_promised = self.durable_promised.max(state.promised);
        self.durable_decided = self.durable_decided.max(state.decided_idx);
        if let Some(pos) = self.in_flight.iter().position(|(id, _)| id == io) {
            self.in_flight.remove(pos);
        }
    }

    /// 修改配置前按需保存旧配置，供写失败回滚。
    fn capture_config_for_rollback(&mut self) {
        if self.pending_config_rollback.is_none() {
            self.pending_config_rollback = Some((
                self.state.last_config.clone(),
                self.state.effective_config.clone(),
            ));
        }
    }

    /// 本节点的运维优先级。
    pub fn priority(&self) -> u32 {
        self.priority
    }

    /// 重置选举定时器到「现在 + 抖动超时」。
    pub fn reset_election_timer(&mut self, acts: &mut Actions<C>) {
        let deadline = self.next_election_deadline();
        self.election_deadline = deadline;
        acts.push(Action::Timer(TimerOp::Reset {
            kind: TimerKind::Election,
            deadline,
        }));
    }

    /// 取消选举定时器（成为 leader 后不需要）。
    pub fn cancel_election_timer(&mut self, acts: &mut Actions<C>) {
        acts.push(Action::Timer(TimerOp::Cancel {
            kind: TimerKind::Election,
        }));
    }

    /// 重置心跳定时器。
    pub fn reset_heartbeat_timer(&mut self, acts: &mut Actions<C>) {
        if !self.config.enable_heartbeat {
            return;
        }
        let deadline = self.now + self.config.heartbeat_interval;
        self.heartbeat_deadline = deadline;
        acts.push(Action::Timer(TimerOp::Reset {
            kind: TimerKind::Heartbeat,
            deadline,
        }));
    }

    /// 在 `[min, max)` 内取一个超时。
    ///
    /// 不用随机数：用 `promised` 的轮次和 `node_id` 做确定性散列，保证 Sim 可复现
    /// （`DESIGN.md` §9）。同一个 node 在同一轮次内得到同一个超时，这也符合直觉。
    fn next_election_deadline(&self) -> InstantOf<C> {
        let min = self.config.election_timeout_min;
        let max = self.config.election_timeout_max;
        let span = max.saturating_sub(min);
        if span.is_zero() {
            return self.now + min;
        }
        // round 加进来，否则同一个节点每次选举都得到相同抖动，丧失分散效果。
        let seed =
            self.state.promised.round().wrapping_mul(0x9e37_79b9) ^ stable_hash(&self.node_id);
        let span_ms = u64::try_from(span.as_millis()).unwrap_or(u64::MAX);
        let offset = if span_ms == 0 { 0 } else { seed % span_ms };
        self.now + min + core::time::Duration::from_millis(offset)
    }

    /// 应答一条写。
    pub fn respond_write(
        &mut self,
        _index: openpaxos_types::LogIndex,
        pending: crate::state::PendingWrite<C>,
        acts: &mut Actions<C>,
    ) {
        let result = openpaxos_types::WriteResult {
            first_index: pending.first_index,
            count: pending.count,
            ballot: self.state.accepted_ballot,
            results: Vec::new(),
        };
        acts.push(Action::Respond(RespondOp::Write {
            result,
            respond: pending.respond,
        }));
    }

    /// 让全部挂起请求以 `error` 结束。
    ///
    /// 用在致命错误与 `Drop`：不主动清理会让客户端永久挂起，违反「必须应答」的契约。
    pub fn fail_all_pending(&mut self, error: RespondError) {
        // `fail_reads` 单独走一遍就够，其余三项用克隆。
        for (_, w) in core::mem::take(&mut self.state.pending.writes) {
            w.respond.send(Err(error.clone()));
        }
        for (_, w) in core::mem::take(&mut self.state.pending.decided_pending) {
            w.respond.send(Err(error.clone()));
        }
        for (_, r) in core::mem::take(&mut self.state.pending.reads) {
            for respond in r.responds {
                respond.send(Err(error.clone()));
            }
        }
        if let Some(m) = self.state.pending.membership.take() {
            m.respond.send(Err(error));
        }
    }
}

impl<C: PaxosTypeConfig> Drop for Engine<C> {
    fn drop(&mut self) {
        self.fail_all_pending(RespondError::Shutdown);
    }
}

impl<C: PaxosTypeConfig> Engine<C> {
    /// 受理了新的一条（或一批）：记下要等 `Accepted` 的区间。
    pub(crate) fn mark_new_accepted(
        &mut self,
        _first: openpaxos_types::LogIndex,
        last: openpaxos_types::LogIndex,
        ballot: openpaxos_types::BallotOf<C>,
        _acts: &mut Actions<C>,
    ) {
        if let Some(p) = self.state.progress_mut(&self.node_id.clone()) {
            p.self_submitted = p.self_submitted.max(last);
        }
        self.state.accepted_ballot = ballot;
    }

    /// 记录一批**即将写入本地日志**的条目里最后一条配置。
    ///
    /// 三条路径会写配置：leader 自己 `ChangeMembership`、follower 收 `AcceptDecide`、
    /// 以及 `LogSuffix` 搬运。漏掉任何一条，follower 上的 `last_config` 就永远是
    /// `None`，`promote_committed_config` 空转——配置永不生效，quorum 永远按旧成员算。
    /// 所以这里做成一个函数被三处调用，而不是各写一遍。
    pub(crate) fn note_config_entries(&mut self, entries: &[openpaxos_types::StoredEntry<C>]) {
        let Some(last) = entries.iter().rev().find_map(|e| match &e.entry {
            openpaxos_types::Entry::Config(config) => Some((e.index, config.clone())),
            // `Blank` 是屏障写，没有业务语义，也不可能是配置。
            openpaxos_types::Entry::Normal(_) | openpaxos_types::Entry::Blank => None,
        }) else {
            return;
        };
        // `last_config` 的语义是「日志里最后一条配置」，索引必须单调：
        // 搬运一段**更早**的后缀不能把已有的记录覆盖成旧的。
        if self
            .state
            .last_config
            .as_ref()
            .is_none_or(|(index, _)| *index < last.0)
        {
            self.capture_config_for_rollback();
            self.state.effective_config.clone_from(&last.1);
            self.state.last_config = Some(last);
        }
    }

    /// 后缀从 `from` 起被截断：被截掉的那条配置记录必须一起忘掉。
    pub(crate) fn forget_config_from(&mut self, from: openpaxos_types::LogIndex) {
        if self
            .state
            .last_config
            .as_ref()
            .is_some_and(|(index, _)| *index >= from)
        {
            self.capture_config_for_rollback();
            self.state.last_config = None;
            self.state.effective_config = self.state.committed_config.clone();
        }
    }

    /// 后缀从 `from` 起被覆盖：这些索引上的请求永远不会成功，必须立刻回
    /// `Err(Overwritten)`，否则客户端挂到进程退出。
    ///
    /// 三张表都要清。第一版只清 `writes`，理由写的是「`decided_pending` 的键都
    /// `<= decided_idx`」——**这是错的**：`when == Decided` 的请求在 `Propose` 时就
    /// 按 `last` 插进 `decided_pending`，那时它还没被决定。`membership` 同理，
    /// 它的 `index` 是预分配的，也可能落在被截断的区间里。漏清的直接后果是
    /// responder 永久悬挂，且 `pending.membership` 一直是 `Some`，之后所有成员
    /// 变更都被 `Busy` 拒绝——成员变更功能永久失效。
    ///
    /// `reads` 不按索引失效（线性读没有条目），它的失效判据是 ballot，
    /// 由 `step_down` 统一清空。
    pub(crate) fn fail_overwritten_from(&mut self, from: openpaxos_types::LogIndex) {
        let keys: Vec<openpaxos_types::LogIndex> = self
            .state
            .pending
            .writes
            .range(from..)
            .map(|(k, _)| *k)
            .collect();
        for k in keys {
            if let Some(p) = self.state.pending.writes.remove(&k) {
                p.respond
                    .send(Err(openpaxos_types::RespondError::Overwritten));
            }
        }
        let keys: Vec<openpaxos_types::LogIndex> = self
            .state
            .pending
            .decided_pending
            .range(from..)
            .map(|(k, _)| *k)
            .collect();
        for k in keys {
            if let Some(p) = self.state.pending.decided_pending.remove(&k) {
                p.respond
                    .send(Err(openpaxos_types::RespondError::Overwritten));
            }
        }
        if let Some(m) = self.state.pending.membership.take_if(|m| m.index >= from) {
            m.respond
                .send(Err(openpaxos_types::RespondError::Overwritten));
        }
    }

    /// 记下我在跟着谁接受复制（`AcceptSync` 时设置）。
    pub(crate) fn note_leader(&mut self, from: NodeIdOf<C>, ballot: openpaxos_types::BallotOf<C>) {
        self.peer_leader = Some((from, ballot));
    }

    /// 回执目标：只有「当前 leader 的同一个 ballot」才需要 ack。
    fn ack_target(&self, ballot: openpaxos_types::BallotOf<C>) -> Option<NodeIdOf<C>> {
        self.peer_leader
            .filter(|(_, b)| *b == ballot)
            .map(|(to, _)| to)
    }

    /// 推进了 `decided_idx`：清理不可再被覆盖的挂起项。
    pub(crate) fn note_decided(&mut self, upto: openpaxos_types::LogIndex, _acts: &mut Actions<C>) {
        // `when == Decided` 的写不能在这里应答：必须等 `decided_idx` 落盘（T2）。
        self.pending_decided_flush = self.pending_decided_flush.max(upto);
    }

    /// `decided_idx` 推进后，把已决定的最后一条配置提升为 `committed_config`。
    ///
    /// 这是「配置什么时候生效」的唯一定义点（`DESIGN.md` §16.2）：配置 entry 被 decide
    /// 的那一刻就生效，**不等** apply 回传。理由：joint 一旦被决定，`old && new` 的
    /// 双重 quorum 就是唯一安全的判定方式；若等 apply（可能落后数百毫秒）才切换，
    /// 那段时间里按旧配置算 quorum 会违反 I9。
    pub(crate) fn promote_committed_config(&mut self, decided: openpaxos_types::LogIndex) {
        let Some((index, config)) = self.state.last_config.as_ref() else {
            return;
        };
        if *index > decided {
            return;
        }
        if config.config_id() <= self.state.committed_config.config_id() {
            return;
        }
        let advanced = config.config_id() > self.state.committed_config.config_id();
        self.state.committed_config = config.clone();
        // **配置代次跃迁后，当前 ballot 会瞬间变成「旧代次」**：`recv` 的过期包过滤
        // 是 `b.config_id < committed_config.config_id()` 就丢弃并回 `NotAccepted`。
        // leader 的 ballot 是在竞选时按当时的代次造的，配置一变它就低了一代——
        // 于是它发来的 `Accepted`/`AcceptSync`/`Heartbeat` 全被对端丢弃，
        // `matched` 不再推进，集群在成员变更完成的那一刻失去活性。
        //
        // 这正是本测试抓到的第五个真缺陷。修法**不是**放宽过滤（那会让被移出集群的
        // 旧 leader 重新有效），也不是重新竞选（会白白丢一轮可用性，而且新配置下的
        // 多数派可能还没同步好）——而是**就地给当前 ballot 换上新代次**：
        // `Ballot` 的 `Ord`/`Eq` 刻意忽略 `config_id`（`DESIGN.md` §4.1），所以
        // 换代次**不改变任何排序关系**，安全性一分未动；而对端的过滤条件
        // `incoming.config_id >= local` 立刻重新成立，活性恢复。
        if advanced {
            let new_config_id = self.state.committed_config.config_id;
            if let Some(ballot) = self.state.leader_ballot() {
                let rebound: openpaxos_types::BallotOf<C> = openpaxos_types::Ballot::new(
                    new_config_id,
                    ballot.round(),
                    ballot.priority,
                    ballot.node_id,
                );
                if let crate::state::Mode::Leader(l) = &mut self.state.mode {
                    l.ballot = rebound;
                }
                // `promised` 同步换代次：两者按 `Ord` 相等，但序列化出去的是新代次，
                // follower 用它做过滤，仍必须 `>=` 它们的代次。
                if self.state.promised.config_id < new_config_id {
                    self.state.promised = openpaxos_types::Ballot::new(
                        new_config_id,
                        self.state.promised.round(),
                        self.state.promised.priority,
                        self.state.promised.node_id,
                    );
                }
                if self.state.accepted_ballot.config_id < new_config_id {
                    self.state.accepted_ballot = openpaxos_types::Ballot::new(
                        new_config_id,
                        self.state.accepted_ballot.round(),
                        self.state.accepted_ballot.priority,
                        self.state.accepted_ballot.node_id,
                    );
                }
            }
        }
        // **自己被移出集群时必须让位**：leader 继续坐镇但它的一票已不算数，
        // `is_write_quorum` 只统计 `voter_ids()`，于是新配置下凑不够多数派，
        // 集群再也提交不了任何写（本测试抓到的第六个真缺陷）。
        //
        // 判据只能是 `committed_config`（joint 期间 voters = old ∪ new，仍含我，
        // 所以不会在 joint 中途误退）；一旦落成最终配置且我不在里面，立刻退位。
        // 退位后由剩下的节点选新 leader——它们都在新配置里，有完整的日志。
        if self.state.leader_ballot().is_some()
            && !self.state.committed_config.is_voter(&self.node_id)
        {
            self.state.mode = crate::state::Mode::Follower;
            self.state.synced_ballot = None;
        }
    }

    /// 通知状态机 apply 到 `upto`。
    pub(crate) fn request_apply(upto: openpaxos_types::LogIndex, acts: &mut Actions<C>) {
        acts.push(Action::Sm(crate::action::SmOp::Apply { upto }));
    }

    /// 记下自己给自己投的一票（`promised` 落盘后才计入）。
    pub(crate) fn note_self_vote(&mut self, ballot: openpaxos_types::BallotOf<C>) {
        self.self_votes.push(ballot);
    }

    /// 复制一段日志给某个 peer。
    ///
    /// `AcceptDecide` 不携带 payload 写进 `Message`：引擎对日志内容无感（D13），
    /// 只产出「把这个区间读出来发给谁」的 `SmOp::ReadLogAndSend`，
    /// 由 runtime 读盘后构造 `Message::LogSuffix`。
    ///
    /// 收件人必须已完成 Sync（§5.5.1）：未同步的 peer 顺序是先 `AcceptSync` 再复制，
    /// 否则它会在旧后缀上接受新 ballot（违 L3）。
    pub(crate) fn replicate_to(&mut self, to: NodeIdOf<C>, acts: &mut Actions<C>) {
        let Some(ballot) = self.state.leader_ballot() else {
            return;
        };
        if !matches!(
            self.state.leader_phase(),
            Some(crate::state::LeaderPhase::Accept)
        ) {
            return;
        }
        let accepted = self.state.accepted_idx;
        let first_index = self.state.first_index;
        let max_payload = self.config.max_payload_entries;
        let max_inflight = self.config.max_inflight_msgs.max(1);

        // 单次 `BTreeMap::get_mut` 完成整个窗口推进，消除热路径多次查表开销。
        let Some(p) = self.state.progress_mut(&to) else {
            return;
        };
        if p.synced_ballot != Some(ballot) {
            acts.push(Action::Net(crate::action::NetOp::Send {
                to,
                msg: openpaxos_types::Message::AcceptSync {
                    ballot,
                    source: ballot,
                },
            }));
            return;
        }
        if p.snapshotting || p.state == crate::state::ProgressState::Snapshot {
            return;
        }
        if p.state == crate::state::ProgressState::Probe && p.probe_sent {
            return;
        }

        while p.next_index <= accepted {
            let from = p.next_index;
            if p.state == crate::state::ProgressState::Replicate && p.inflight.len() >= max_inflight
            {
                break;
            }
            if from < first_index {
                p.become_snapshot();
                acts.push(Action::Sm(crate::action::SmOp::ReadSnapshot { to }));
                return;
            }
            let upto = accepted.min(upto_batch(from, max_payload));
            p.next_index = upto + 1;
            p.inflight.push_back(upto);
            let is_probe = p.state == crate::state::ProgressState::Probe;
            if is_probe {
                p.probe_sent = true;
            }
            acts.push(Action::Sm(crate::action::SmOp::ReadLogAndSend {
                to,
                from,
                upto,
                ballot,
                purpose: crate::action::ReadPurpose::Replicate,
            }));
            if is_probe {
                break;
            }
        }
    }

    /// 重发所有尚未送达的复制。
    ///
    /// TCP 断连会丢弃在途消息（T1 的 at-most-once 一面），只能靠周期性重试补偿。
    /// 对滞后且未在发快照的 peer 切回 `Probe` 态并回拨 `next_index = matched + 1`。
    pub(crate) fn retry_replication(&mut self, acts: &mut Actions<C>) {
        if !matches!(self.state.mode, crate::state::Mode::Leader(_)) {
            return;
        }
        let accepted = self.state.accepted_idx;
        let peers: Vec<NodeIdOf<C>> = self
            .state
            .progress_of_peers()
            .into_iter()
            .filter(|id| id != &self.node_id)
            .collect();
        for to in peers {
            if let Some(p) = self.state.progress_mut(&to)
                && !p.snapshotting
                && p.matched < accepted
            {
                p.become_probe();
                p.next_index = p.matched + 1;
            }
            self.replicate_to(to, acts);
        }
    }

    /// 记录某个 peer 对当前 leader ballot 的新鲜确认时刻（用于 Lease Read 租约窗口）。
    pub(crate) fn record_peer_ack(&mut self, from: NodeIdOf<C>) {
        let now = self.now;
        if let Some(p) = self.state.progress_mut(&from) {
            p.last_ack_at = Some(now);
        }
    }

    /// 检查当前 Leader 租约是否有效（0-RTT Lease Read 安全性判定）。
    pub(crate) fn is_lease_valid(&self) -> bool {
        if !self.config.enable_lease_read || !self.state.is_accepting() {
            return false;
        }
        let lease = self.config.election_timeout_min / 2;
        if lease.is_zero() {
            return false;
        }
        let now = self.now;
        let me = self.node_id;
        let cfg = self.state.active_config();
        cfg.quorum.is_read_quorum_by(|v| {
            if v == &me {
                return true;
            }
            cfg.voters.contains_key(v)
                && self
                    .state
                    .progress(v)
                    .and_then(|p| p.last_ack_at)
                    .is_some_and(|ack_at| ack_at + lease > now)
        })
    }

    /// 让全部线性读以 `error` 结束（含 Leader 侧与 Follower 侧）。
    pub(crate) fn fail_reads(&mut self, error: &openpaxos_types::RespondError) {
        for (_, r) in core::mem::take(&mut self.state.pending.reads) {
            for respond in r.responds {
                respond.send(Err(error.clone()));
            }
        }
        for (_, fr) in core::mem::take(&mut self.state.pending.follower_reads) {
            for respond in fr.responds {
                respond.send(Err(error.clone()));
            }
        }
    }

    /// 分配一个线性读的键。
    pub(crate) fn next_read_id(&mut self) -> u64 {
        self.read_seq = self.read_seq.wrapping_add(1);
        self.read_seq
    }

    /// 一次日志写失败：把乐观推进的状态退回去，并把对应的自票作废。
    ///
    /// 严格守住 I6（`promised >= durable_promised`）与 I3（`accepted_idx >= decided_idx`）。
    pub(crate) fn rollback(&mut self, io: &openpaxos_types::LogIoId<C>) {
        let before = self
            .in_flight
            .iter()
            .position(|(id, _)| id == io)
            .and_then(|pos| self.in_flight.remove(pos))
            .map(|(_, wm)| wm);

        match io.purpose {
            openpaxos_types::IoPurpose::Promised => {
                self.self_votes.retain(|b| *b != io.ballot);
                if self.state.promised == io.ballot {
                    if let Some(wm) = before {
                        self.state.promised = wm.scalar.promised.max(self.durable_promised);
                    } else {
                        self.state.promised = self.durable_promised;
                    }
                    if matches!(self.state.mode, crate::state::Mode::Leader(_)) {
                        self.state.mode = crate::state::Mode::Follower;
                    }
                }
            }
            openpaxos_types::IoPurpose::Appended => {
                let floor = self.state.decided_idx.max(self.durable_decided);
                let durable = io.upto.saturating_sub(1).max(floor);
                if let Some(p) = self.state.progress_mut(&self.node_id) {
                    p.self_durable = p.self_durable.min(durable);
                }
                self.state.accepted_idx = self.state.accepted_idx.min(durable).max(floor);
                self.state.last_index = self
                    .state
                    .last_index
                    .min(durable)
                    .max(self.state.accepted_idx);
                if let Some(wm) = before
                    && let Some((last_cfg, eff_cfg)) = wm.config
                {
                    self.state.last_config = last_cfg;
                    self.state.effective_config = eff_cfg;
                }
            }
            openpaxos_types::IoPurpose::Truncated
            | openpaxos_types::IoPurpose::Adopted
            | openpaxos_types::IoPurpose::Decided
            | openpaxos_types::IoPurpose::Bootstrapped => {
                if let Some(wm) = before {
                    let s = wm.scalar;
                    self.state.promised = s.promised.max(self.durable_promised);
                    self.state.accepted_ballot = s.accepted_ballot;
                    self.state.decided_idx = s.decided_idx.max(self.durable_decided);
                    self.state.accepted_idx = s.accepted_idx.max(self.state.decided_idx);
                    self.state.last_index = s.last_index.max(self.state.accepted_idx);
                    if let Some((last_cfg, eff_cfg)) = wm.config {
                        self.state.last_config = last_cfg;
                        self.state.effective_config = eff_cfg;
                    }
                }
                // 若 Adopted 写失败，不能继续留在 Leader(Sync/Accept) 对外受理写。
                if io.purpose == openpaxos_types::IoPurpose::Adopted
                    && self.state.leader_ballot() == Some(io.ballot)
                {
                    self.state.mode = crate::state::Mode::Follower;
                    self.fail_reads(&RespondError::Dropped);
                }
            }
        }
    }

    /// 报告一次 I/O 失败，让引擎退避重试或进入 fail-stop。
    pub fn on_io_failure(&mut self, error: openpaxos_types::IoError, acts: &mut Actions<C>) {
        match error {
            openpaxos_types::IoError::Busy => {
                let deadline = self.now + self.config.backoff.delay(0);
                self.backoff_deadline = Some(deadline);
                self.pending_retry_apply = Some(self.state.decided_idx);
                acts.push(Action::Timer(crate::action::TimerOp::Reset {
                    kind: crate::action::TimerKind::Backoff,
                    deadline,
                }));
            }
            openpaxos_types::IoError::Storage(e) | openpaxos_types::IoError::StateMachine(e) => {
                // 存储与状态机失败不可重试：进入永久 fail-stop，拒绝一切后续事件。
                let fatal = openpaxos_types::Fatal::LogGap {
                    first: self.state.first_index,
                    last: self.state.last_index,
                };
                let _ = e;
                self.fatal = Some(fatal);
                self.state.mode = crate::state::Mode::Follower;
                self.fail_all_pending(openpaxos_types::RespondError::Fatal(fatal));
            }
            openpaxos_types::IoError::Transport(e) => {
                let _ = e;
            }
        }
    }

    /// `promised` 已落盘且自己正在竞选：自己的承诺算一票。
    ///
    /// 自票必须等落盘：否则崩溃重启后 `promised` 回退，而 leader 已经靠这张票当选过，
    /// 两个节点会同时认为自己是 leader。
    pub(crate) fn on_promised_durable(
        &mut self,
        ballot: openpaxos_types::BallotOf<C>,
        acts: &mut Actions<C>,
    ) {
        // 票已由 `io_done::log_written` 统一移出待定表；这里只判它是否还算数。
        let me = self.node_id;
        // 落盘晚于下一轮竞选：这一票对应的 ballot 已经过时，不能算进新的一轮。
        if self.state.leader_ballot() != Some(ballot) {
            return;
        }
        if !matches!(
            self.state.leader_phase(),
            Some(crate::state::LeaderPhase::Recover)
        ) {
            return;
        }
        if let crate::state::Mode::Leader(l) = &mut self.state.mode {
            if l.promises.iter().any(|p| p.from == me) {
                return;
            }
            l.promises.push(crate::state::PromiseInfo {
                from: me,
                accepted_ballot: self.state.accepted_ballot,
                accepted_idx: self.state.accepted_idx,
                decided_idx: self.state.decided_idx,
            });
        }
        let voters = self.state.active_config().voter_ids();
        let granted: Vec<NodeIdOf<C>> = self
            .state
            .leader_promises()
            .iter()
            .map(|p| p.from)
            .filter(|id| voters.contains(id))
            .collect();
        if self
            .state
            .active_config()
            .quorum
            .is_read_quorum(granted.iter())
        {
            crate::handler::prepare::enter_sync(self, ballot, acts);
        }
    }

    /// 追加已落盘：回 `Accepted{upto = 这一批的最后一条}`。
    ///
    /// `upto` 由 `LogIoId` 携带（就是这批写的最后一个索引），**不能**读
    /// `state.accepted_idx`——后者可能已被后续 `AcceptDecide` 乐观推进，
    /// 用它会把自己还没落盘的内容 ack 成已持久（违 L2b）。
    pub(crate) fn on_appended_durable(
        &mut self,
        ballot: openpaxos_types::BallotOf<C>,
        upto: openpaxos_types::LogIndex,
        acts: &mut Actions<C>,
    ) {
        if let Some(p) = self.state.progress_mut(&self.node_id.clone()) {
            p.self_durable = p.self_durable.max(upto);
            p.matched = p.matched.max(upto);
        }
        if let Some(to) = self.ack_target(ballot) {
            acts.push(Action::Net(crate::action::NetOp::Send {
                to,
                msg: openpaxos_types::Message::Accepted { ballot, upto },
            }));
        }
        // 自己落盘后：Sync 阶段可能刚好凑齐 write quorum → 进 Accept；
        // Accept 阶段可能刚好让 write quorum 达成 → 推进 decided。
        if matches!(
            self.state.leader_phase(),
            Some(crate::state::LeaderPhase::Sync { .. })
        ) && crate::handler::accept::can_enter_accept(self, ballot)
        {
            crate::handler::prepare::enter_accept(self, ballot, acts);
        } else {
            crate::handler::accept::try_advance_decided(self, acts);
        }
    }

    /// 截断已落盘：回 `Accepted{upto = decided_idx}`。
    ///
    /// 截断把后缀清空到 `decided_idx`，所以「我持久化到的索引」就是 `decided_idx`。
    /// 不能用 `accepted_idx`（同上，可能已被乐观推进）。
    pub(crate) fn on_truncated_durable(
        &mut self,
        ballot: openpaxos_types::BallotOf<C>,
        acts: &mut Actions<C>,
    ) {
        // 截断落盘 = 本 ballot 的同步真正完成。置位后重复的 `AcceptSync` 才会被幂等拦住。
        self.state.synced_ballot = Some(ballot);
        let upto = self.state.decided_idx;
        if let Some(to) = self.ack_target(ballot) {
            acts.push(Action::Net(crate::action::NetOp::Send {
                to,
                msg: openpaxos_types::Message::Accepted { ballot, upto },
            }));
        }
    }

    /// `decided_idx` 已落盘：应答 `when == Decided` 的写（T2）。
    pub(crate) fn on_decided_durable(
        &mut self,
        decided: openpaxos_types::LogIndex,
        acts: &mut Actions<C>,
    ) {
        let keys: Vec<openpaxos_types::LogIndex> = self
            .state
            .pending
            .decided_pending
            .range(..=decided)
            .map(|(k, _)| *k)
            .collect();
        let ballot = self.state.accepted_ballot;
        for k in keys {
            if let Some(p) = self.state.pending.decided_pending.remove(&k) {
                let result = openpaxos_types::WriteResult {
                    first_index: p.first_index,
                    count: p.count,
                    ballot,
                    results: Vec::new(),
                };
                acts.push(Action::Respond(RespondOp::Write {
                    result,
                    respond: p.respond,
                }));
            }
        }
        // 成员变更的回执不早于「目标配置被决定」。`decided_idx` 已落盘是更强的条件，
        // 用它作触发点是对的：决定值若在崩溃后回退，客户端已经拿到 `Ok` 就会以为
        // 成员集合生效了（同 `when == Decided` 的理由）。
        self.complete_membership(decided);
    }

    /// 目标配置已决定则回执，并在新 leader 上补齐新成员的复制进度。
    ///
    /// 这是 `pending.membership` 的**唯一**成功出口。第一版没有它：`PendingMembership`
    /// 只在受理时插入、在截断/致命错误时失败，`change_membership` 的调用方永远等不到
    /// 结果（违 I8「每个请求的回执恰好一次」），而且 `pending.membership` 一直是 `Some`
    /// 会让后续所有成员变更被 `Busy` 永久拒绝。
    fn complete_membership(&mut self, decided: openpaxos_types::LogIndex) {
        let Some(m) = self.state.pending.membership.as_ref() else {
            return;
        };
        if m.index > decided {
            return;
        }
        // **joint 期间必须继续等，不能失败**：joint 只完成了一半（新 voter 还没追平、
        // 最终配置还没决定），此时回 `Overwritten` 会把一次正在正常推进的变更报成失败。
        if matches!(
            self.state.committed_config.quorum,
            openpaxos_types::BothQuorums::Joint { .. }
        ) {
            return;
        }
        // 同时校验代次与实际成员/仲裁规则，避免被更高 ballot 的其他变更误判成功。
        let reached_goal = m.goal.config_id() <= self.state.committed_config.config_id()
            && self.state.committed_config.voters == m.goal.voters
            && self.state.committed_config.quorum == m.goal.quorum;
        let Some(m) = self.state.pending.membership.take() else {
            return;
        };
        if reached_goal {
            m.respond.send(Ok(()));
            // 新配置里的 voter 可能是我从没发过消息的节点：`progress` 里没有它们的条目，
            // `replicate_to` 会静默什么也不做，新成员永远收不到日志（显然无法成为 voter）。
            self.ensure_progress_for_voters();
        } else {
            m.respond
                .send(Err(openpaxos_types::RespondError::Overwritten));
        }
    }

    /// 给 `committed_config` 里我没见过的 voter / learner 建进度条目。
    ///
    /// 只在 leader 下有效（follower 没有 `progress` 表）。
    pub(crate) fn ensure_progress_for_voters(&mut self) {
        let ids: Vec<NodeIdOf<C>> = self.state.committed_config.all_ids().into_iter().collect();
        let me = self.node_id;
        if let crate::state::Mode::Leader(l) = &mut self.state.mode {
            for id in ids {
                if id == me {
                    continue;
                }
                l.progress
                    .entry(id)
                    .or_insert_with(crate::state::Progress::new);
            }
        }
    }

    /// 权威后缀已落地：把自己当作 accept 阶段起点。
    pub(crate) fn on_adopted_durable(
        &mut self,
        ballot: openpaxos_types::BallotOf<C>,
        upto: openpaxos_types::LogIndex,
        acts: &mut Actions<C>,
    ) {
        self.state.accepted_ballot = ballot;
        // 只能抬高，不能倒退（避免覆盖同期乐观推进或已决定水位，守住 I3）。
        self.state.accepted_idx = self
            .state
            .accepted_idx
            .max(upto)
            .max(self.state.decided_idx);
        self.state.last_index = self.state.last_index.max(self.state.accepted_idx);
        let me = self.node_id;
        if let Some(p) = self.state.progress_mut(&me) {
            p.matched = p.matched.max(upto);
            p.self_durable = p.self_durable.max(upto);
        }
        // 搬运完成：把本地 `decided_idx` 推到 `max_decided`（现在本地真的有了），并落盘与 apply。
        let max_decided =
            crate::handler::prepare::max_decided_of(self).min(self.state.accepted_idx);
        if max_decided > self.state.decided_idx {
            crate::handler::accept::advance_decided(self, max_decided, acts);
        } else {
            self.promote_committed_config(self.state.decided_idx);
        }
        // 权威后缀已在本地以本轮 ballot 持久化落盘：现在可安全进入 Accept，
        // 向所有 peer 广播 `AcceptSync` 并开始复制权威后缀与受理新写。
        if let Some(sync_up_to) = self.state.leader_sync_up_to()
            && self.state.leader_ballot() == Some(ballot)
            && self.state.accepted_idx >= sync_up_to
        {
            crate::handler::prepare::enter_accept(self, ballot, acts);
        }
    }
}

/// 若同一次事件先产出了纯 `Promised` 元数据写，紧接着又产出了另一条 `Action::Log`，
/// 把 `promised` 合并进后者的原子批里，确保单次原子落盘且不会在两次写之间暴露中间态。
fn coalesce_promised_log<C: PaxosTypeConfig>(acts: &mut Actions<C>) {
    let mut promised_idx = None;
    let mut next_log_idx = None;
    for (i, act) in acts.iter().enumerate() {
        if let Action::Log(op) = act {
            if promised_idx.is_none()
                && op.io.purpose == openpaxos_types::IoPurpose::Promised
                && op.batch.entries.is_empty()
                && op.batch.truncate_from.is_none()
                && op.batch.purge_upto.is_none()
                && op.batch.decided_idx.is_none()
            {
                promised_idx = Some(i);
            } else if promised_idx.is_some() {
                next_log_idx = Some(i);
                break;
            }
        }
    }
    if let (Some(p_idx), Some(n_idx)) = (promised_idx, next_log_idx) {
        let promised = if let Action::Log(op) = &acts[p_idx] {
            op.batch.promised
        } else {
            None
        };
        if let (Some(b), Action::Log(target)) = (promised, &mut acts[n_idx]) {
            target.batch.promised = Some(target.batch.promised.map_or(b, |old| old.max(b)));
            acts.remove(p_idx);
        }
    }
}

/// 一批复制的上界（含）：`from + max_entries - 1`，溢出时饱和。
fn upto_batch(from: openpaxos_types::LogIndex, max_entries: u64) -> openpaxos_types::LogIndex {
    from.saturating_add(max_entries.saturating_sub(1))
}

/// 零堆分配 FNV-1a 64 确定性散列（替代原先的 `format!("{v:?}")`）。
struct Fnv64(u64);

impl Hasher for Fnv64 {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 ^= u64::from(b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

fn stable_hash<T: Hash>(v: &T) -> u64 {
    let mut h = Fnv64(0xcbf2_9ce4_8422_2325);
    v.hash(&mut h);
    h.finish()
}
