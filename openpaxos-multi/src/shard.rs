//! 分片调度器（TiKV `BatchSystem` 风格）：固定数量 shard worker 驱动任意数量纯 `Engine`。
//!
//! 每个分片包含三条解耦流水线：
//! 1. **主调度循环**（`ShardWorker`）：拥有本分片全部 `GroupSlot<C>`，负责事件驱动、共享 tick 轮盘、
//!    空闲组休眠（Hibernation）与热日志缓存；
//! 2. **跨组落盘任务**（`MultiLogWorker`）：聚合同一周期及队列中的多组 `LogBatch`，
//!    一次调用 [`MultiLogStore::write_multi`]，多组共享单次 `fsync`；
//! 3. **跨组状态机任务**（`MultiSmWorker`）：批量调用 [`MultiStateMachine::apply_multi`]，
//!    并独立 `tokio::spawn` 非阻塞 `'static` 快照构建。

use crate::config::MultiConfig;
use crate::metrics::{GroupView, HostMetrics};
use crate::router::PeerRouter;
use crate::traits::{GroupId, MultiLogReader, MultiLogStore, MultiNetwork, MultiStateMachine};
use bincode::Options as _;
use openpaxos_engine::{
    Action, Engine, Event, NetOp, ReadPurpose, RespondOp, SmOp, TimerKind, TimerOp,
};
use openpaxos_types::{
    ClientWriteError, ClusterConfig, CmdOf, Config, InitializeError, IoError, IoPurpose, LogBatch,
    LogIndex, LogIoId, LogState, Message, NodeIdOf, NodeOf, PaxosTypeConfig, ReadState,
    RespondError, RespondWhen, Responder, Snapshot, SnapshotMeta, StoredEntry, WriteResult,
};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot, watch};

const MAX_SNAPSHOT_BYTES: u64 = 512 * 1024 * 1024;

/// 发往分片主循环的命令或入站消息。
pub(crate) enum ShardMsg<G: GroupId, C: PaxosTypeConfig> {
    /// 动态注册一个新共识组。
    AddGroup {
        group: G,
        config: Config,
        reply: oneshot::Sender<Result<watch::Receiver<GroupView<C>>, IoError>>,
    },
    /// 动态移除共识组。
    RemoveGroup {
        group: G,
        reply: oneshot::Sender<Result<(), IoError>>,
    },
    /// 空组自举。
    Initialize {
        group: G,
        members: BTreeMap<NodeIdOf<C>, NodeOf<C>>,
        reply: oneshot::Sender<Result<LogIndex, InitializeError>>,
    },
    /// 自定义仲裁自举。
    Bootstrap {
        group: G,
        config: ClusterConfig<C>,
        reply: oneshot::Sender<Result<LogIndex, InitializeError>>,
    },
    /// 客户端写提案。
    Propose {
        group: G,
        entries: Vec<CmdOf<C>>,
        when: RespondWhen,
        reply: oneshot::Sender<Result<WriteResult<C>, ClientWriteError<C>>>,
    },
    /// 线性一致读。
    ReadIndex {
        group: G,
        reply: oneshot::Sender<Result<ReadState<C>, ClientWriteError<C>>>,
    },
    /// 成员变更。
    ChangeMembership {
        group: G,
        goal: ClusterConfig<C>,
        reply: oneshot::Sender<Result<(), ClientWriteError<C>>>,
    },
    /// 领导权转让。
    TransferLeader {
        group: G,
        target: NodeIdOf<C>,
        reply: oneshot::Sender<Result<(), ClientWriteError<C>>>,
    },
    /// 手动唤醒处于休眠态的组。
    Wake { group: G },
    /// 来自多路复用网络的入站协议消息。
    Net {
        from: NodeIdOf<C>,
        group: G,
        msg: Message<C>,
    },
}

/// 异步 worker 回灌给分片主循环的 I/O 完成事件。
pub(crate) enum ShardIoEvent<G: GroupId, C: PaxosTypeConfig> {
    Engine { group: G, event: Box<Event<C>> },
    IoFailure { group: G, err: IoError },
}

pub(crate) struct GroupLogWrite<G: GroupId, C: PaxosTypeConfig> {
    pub(crate) shard_idx: usize,
    pub(crate) group: G,
    pub(crate) batch: LogBatch<C>,
    pub(crate) io: LogIoId<C>,
    pub(crate) deferred_net: Vec<(NodeIdOf<C>, G, Message<C>)>,
    pub(crate) fallback_state: LogState<C>,
}

pub(crate) enum MultiLogJob<G: GroupId, C: PaxosTypeConfig> {
    WriteBatch(Vec<GroupLogWrite<G, C>>),
    Purge {
        shard_idx: usize,
        group: G,
        upto: LogIndex,
    },
}

enum MultiSmJob<G: GroupId, C: PaxosTypeConfig> {
    ApplyBatch(Vec<(G, LogIndex, LogIndex)>),
    BuildSnapshot {
        group: G,
        fallback_ballot: openpaxos_types::BallotOf<C>,
    },
    ReadSnapshot {
        group: G,
        to: NodeIdOf<C>,
        fallback_ballot: openpaxos_types::BallotOf<C>,
    },
    InstallSnapshot {
        group: G,
        meta: SnapshotMeta<C>,
        data: Arc<[u8]>,
    },
}

/// 每组有界内存热日志缓存。
struct GroupLogCache<C: PaxosTypeConfig> {
    entries: VecDeque<StoredEntry<C>>,
    max_entries: usize,
}

impl<C: PaxosTypeConfig> GroupLogCache<C> {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(max_entries.min(256)),
            max_entries: max_entries.max(32),
        }
    }

    fn apply_batch(&mut self, batch: &LogBatch<C>) {
        if let Some(upto) = batch.purge_upto {
            while self.entries.front().is_some_and(|e| e.index <= upto) {
                self.entries.pop_front();
            }
        }
        if let Some(from) = batch.truncate_from {
            while self.entries.back().is_some_and(|e| e.index >= from) {
                self.entries.pop_back();
            }
        }
        for e in &batch.entries {
            if let Some(last) = self.entries.back() {
                if e.index == last.index + 1 {
                    self.entries.push_back(e.clone());
                } else if e.index <= last.index {
                    while self.entries.back().is_some_and(|b| b.index >= e.index) {
                        self.entries.pop_back();
                    }
                    if self.entries.back().is_none_or(|b| b.index + 1 == e.index) {
                        self.entries.push_back(e.clone());
                    } else {
                        self.entries.clear();
                        self.entries.push_back(e.clone());
                    }
                } else {
                    self.entries.clear();
                    self.entries.push_back(e.clone());
                }
            } else {
                self.entries.push_back(e.clone());
            }
            while self.entries.len() > self.max_entries {
                self.entries.pop_front();
            }
        }
    }

    fn invalidate(&mut self) {
        self.entries.clear();
    }

    fn get_range(&self, from: LogIndex, upto: LogIndex) -> Option<Vec<StoredEntry<C>>> {
        if from > upto {
            return None;
        }
        let first = self.entries.front()?.index;
        let last = self.entries.back()?.index;
        if from < first || upto > last {
            return None;
        }
        let start = usize::try_from(from - first).ok()?;
        let len = usize::try_from(upto - from + 1).ok()?;
        if start + len > self.entries.len() {
            return None;
        }
        let mut out = Vec::with_capacity(len);
        for i in start..start + len {
            out.push(self.entries[i].clone());
        }
        Some(out)
    }
}

/// 分片中单个共识组的完整运行态槽位。
struct GroupSlot<C: PaxosTypeConfig<Instant = Instant>> {
    engine: Engine<C>,
    cache: GroupLogCache<C>,
    timers: [Option<Instant>; 4],
    durable_idx: LogIndex,
    applied_idx: LogIndex,
    pending_apply: Option<(LogIndex, LogIndex)>,
    in_flight_log: usize,
    hibernating: bool,
    quiet_ticks: u32,
    view_tx: watch::Sender<GroupView<C>>,
}

impl<C: PaxosTypeConfig<Instant = Instant>> GroupSlot<C> {
    fn timer_idx(kind: TimerKind) -> usize {
        match kind {
            TimerKind::Election => 0,
            TimerKind::Heartbeat => 1,
            TimerKind::Backoff => 2,
            TimerKind::SnapshotTransfer => 3,
        }
    }

    fn current_view(&self) -> GroupView<C> {
        let leader = if self.engine.state.is_accepting() {
            Some(self.engine.node_id)
        } else {
            self.engine.peer_leader.map(|(id, _)| id)
        };
        GroupView {
            leader,
            accepting: self.engine.state.is_accepting(),
            promised: self.engine.state.promised,
            decided_idx: self.engine.state.decided_idx,
            applied_idx: self.applied_idx,
            hibernating: self.hibernating,
        }
    }

    fn publish_view(&self) {
        let _ = self.view_tx.send(self.current_view());
    }

    /// 将引擎逻辑时钟单调推进到当前墙钟，确保 `Recv`/`Propose`/`ReadIndex` 触发的
    /// `reset_election_timer`、`last_ack_at`（Lease Read）与 `reset_heartbeat_timer` 基于实时时间计算。
    fn sync_clock(&mut self, now: Instant) {
        if now > self.engine.now {
            self.engine.now = now;
        }
    }

    fn wake(&mut self, metrics: &HostMetrics) {
        self.quiet_ticks = 0;
        if self.hibernating {
            self.hibernating = false;
            metrics.hibernating_groups.fetch_sub(1, Ordering::Relaxed);
            // 唤醒后立刻重设近期 tick，确保重新接管心跳或选举检测。
            let now = Instant::now();
            self.sync_clock(now);
            if self.engine.state.is_accepting() {
                self.timers[Self::timer_idx(TimerKind::Heartbeat)] = Some(now);
            } else if self.timers[Self::timer_idx(TimerKind::Election)].is_some() {
                self.timers[Self::timer_idx(TimerKind::Election)] =
                    Some(now + self.engine.config.election_timeout_min);
            }
            self.publish_view();
        }
    }

    /// 检查该组是否满足安全休眠条件：无未决业务、无在途落盘、日志已全部决定并应用、已知稳定 leader。
    fn can_hibernate(&self) -> bool {
        if self.in_flight_log > 0
            || self.pending_apply.is_some()
            || !self.engine.state.pending.writes.is_empty()
            || !self.engine.state.pending.reads.is_empty()
            || self.engine.state.pending.membership.is_some()
            || self.engine.state.accepted_idx != self.engine.state.decided_idx
            || self.applied_idx < self.engine.state.decided_idx
        {
            return false;
        }
        // 未初始化空组或尚未选出 leader 时不得休眠。
        if self.engine.state.active_config().voters.is_empty() {
            return false;
        }
        match &self.engine.state.mode {
            openpaxos_engine::Mode::Leader(l) => {
                // Leader 仅在所有 peer 已追平 `decided_idx` 且非快照中时才进入休眠。
                self.engine.state.is_accepting()
                    && l.progress
                        .values()
                        .all(|p| p.matched >= self.engine.state.decided_idx && !p.snapshotting)
            }
            openpaxos_engine::Mode::Follower => self.engine.peer_leader.is_some(),
        }
    }

    fn fallback_state(&self) -> LogState<C> {
        LogState {
            promised: self.engine.state.promised,
            accepted_ballot: self.engine.state.accepted_ballot,
            accepted_idx: self.engine.state.accepted_idx,
            decided_idx: self.engine.state.decided_idx,
            first_index: self.engine.state.first_index,
            last_index: self.engine.state.last_index,
            last_config: self.engine.state.last_config.clone(),
        }
    }

    fn has_due_timer(&self, now: Instant) -> bool {
        self.timers.iter().any(|t| t.is_some_and(|dl| dl <= now))
    }
}

/// 跨分片收集的一个轮询周期内的待派发动作。
struct CycleOut<G: GroupId, C: PaxosTypeConfig> {
    shard_idx: usize,
    log_writes: Vec<GroupLogWrite<G, C>>,
    purges: Vec<(G, LogIndex)>,
    applies: Vec<(G, LogIndex, LogIndex)>,
    sm_other: Vec<MultiSmJob<G, C>>,
}

impl<G: GroupId, C: PaxosTypeConfig> CycleOut<G, C> {
    fn new(shard_idx: usize) -> Self {
        Self {
            shard_idx,
            log_writes: Vec::new(),
            purges: Vec::new(),
            applies: Vec::new(),
            sm_other: Vec::new(),
        }
    }
}

/// 启动单个分片调度器（共享节点级 `log_tx` 实现跨分片 + 跨组单次 `fsync` 聚合）。
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_shard<G, C, L, S, N>(
    shard_idx: usize,
    node_id: NodeIdOf<C>,
    cfg: MultiConfig,
    store: Arc<L>,
    sm: Arc<S>,
    router: Arc<PeerRouter<G, C, N>>,
    log_tx: mpsc::Sender<MultiLogJob<G, C>>,
    mut cmd_rx: mpsc::Receiver<ShardMsg<G, C>>,
    io_tx: mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    mut io_rx: mpsc::UnboundedReceiver<ShardIoEvent<G, C>>,
    metrics: Arc<HostMetrics>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()>
where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
    L: MultiLogStore<G, C>,
    S: MultiStateMachine<G, C>,
    N: MultiNetwork<G, C>,
{
    let (sm_tx, sm_rx) = mpsc::channel::<MultiSmJob<G, C>>(cfg.shard_channel_cap);

    spawn_multi_sm_worker(
        Arc::clone(&sm),
        store.reader(),
        sm_rx,
        io_tx.clone(),
        Arc::clone(&metrics),
        shutdown.clone(),
    );

    tokio::spawn(async move {
        let mut groups: HashMap<G, GroupSlot<C>> = HashMap::new();
        let mut ticker = tokio::time::interval(cfg.tick_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let reader = store.reader();

        loop {
            let mut cycle = CycleOut::new(shard_idx);

            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                io_ev = io_rx.recv() => {
                    if let Some(first) = io_ev {
                        let now = Instant::now();
                        handle_io_event(first, now, &mut groups, &reader, &router, &io_tx, &metrics, &mut cycle);
                        let mut drained = 1;
                        while drained < cfg.max_batch_drain {
                            match io_rx.try_recv() {
                                Ok(ev) => {
                                    handle_io_event(ev, now, &mut groups, &reader, &router, &io_tx, &metrics, &mut cycle);
                                    drained += 1;
                                }
                                Err(_) => break,
                            }
                        }
                    }
                }
                cmd = cmd_rx.recv() => {
                    let Some(first) = cmd else { break };
                    let mut batch_cmds = Vec::with_capacity(64);
                    batch_cmds.push(first);
                    while batch_cmds.len() < cfg.max_batch_drain {
                        match cmd_rx.try_recv() {
                            Ok(c) => batch_cmds.push(c),
                            Err(_) => break,
                        }
                    }
                    handle_cmd_batch(
                        node_id,
                        &cfg,
                        &store,
                        &sm,
                        &reader,
                        &router,
                        &io_tx,
                        &metrics,
                        &mut groups,
                        batch_cmds,
                        &mut cycle,
                    ).await;
                }
                _ = ticker.tick() => {
                    let now = Instant::now();
                    for (&gid, slot) in &mut groups {
                        if slot.hibernating {
                            continue;
                        }
                        if cfg.enable_hibernation && slot.can_hibernate() {
                            slot.quiet_ticks = slot.quiet_ticks.saturating_add(1);
                            // Leader 必须显著晚于 Follower 进入休眠（2x 静默窗口），确保即便高负载调度抖动下
                            // Follower 也一定在心跳覆盖窗口内先安全休眠，彻底杜绝假选举唤醒。
                            let threshold = if slot.engine.state.is_accepting() {
                                cfg.hibernate_after_ticks.saturating_mul(2)
                            } else {
                                cfg.hibernate_after_ticks
                            };
                            if slot.quiet_ticks >= threshold {
                                slot.hibernating = true;
                                metrics.hibernating_groups.fetch_add(1, Ordering::Relaxed);
                                tracing::debug!(node_id = %node_id, group_id = %gid, "group entered hibernation");
                                slot.publish_view();
                                continue;
                            }
                        } else {
                            slot.quiet_ticks = 0;
                        }
                        if slot.has_due_timer(now) {
                            let acts = slot.engine.handle(Event::Tick { now });
                            dispatch_actions(gid, slot, acts, &reader, &router, &io_tx, &metrics, &mut cycle);
                        }
                    }
                }
            }

            // 一次性把本轮全部分片产生的日志写、压缩与状态机 apply 批量派发给后台 worker。
            flush_cycle(&log_tx, &sm_tx, cycle).await;
        }
    })
}

async fn flush_cycle<G: GroupId, C: PaxosTypeConfig>(
    log_tx: &mpsc::Sender<MultiLogJob<G, C>>,
    sm_tx: &mpsc::Sender<MultiSmJob<G, C>>,
    cycle: CycleOut<G, C>,
) {
    let shard_idx = cycle.shard_idx;
    if !cycle.log_writes.is_empty() {
        let _ = log_tx.send(MultiLogJob::WriteBatch(cycle.log_writes)).await;
    }
    for (group, upto) in cycle.purges {
        let _ = log_tx
            .send(MultiLogJob::Purge {
                shard_idx,
                group,
                upto,
            })
            .await;
    }
    if !cycle.applies.is_empty() {
        let _ = sm_tx.send(MultiSmJob::ApplyBatch(cycle.applies)).await;
    }
    for job in cycle.sm_other {
        let _ = sm_tx.send(job).await;
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn handle_cmd_batch<G, C, L, S, N>(
    node_id: NodeIdOf<C>,
    cfg: &MultiConfig,
    store: &Arc<L>,
    sm: &Arc<S>,
    reader: &L::Reader,
    router: &Arc<PeerRouter<G, C, N>>,
    io_tx: &mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    metrics: &Arc<HostMetrics>,
    groups: &mut HashMap<G, GroupSlot<C>>,
    cmds: Vec<ShardMsg<G, C>>,
    cycle: &mut CycleOut<G, C>,
) where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
    L: MultiLogStore<G, C>,
    S: MultiStateMachine<G, C>,
    N: MultiNetwork<G, C>,
{
    // 按组聚合本批内的并发 Propose 与 ReadIndex（同组内也享受 Group Commit 与读合并）。
    let now = Instant::now();
    let mut batched_proposes: HashMap<G, Vec<openpaxos_engine::ProposeRequest<C>>> = HashMap::new();
    let mut batched_reads: HashMap<G, Vec<Responder<ReadState<C>>>> = HashMap::new();

    for cmd in cmds {
        match cmd {
            ShardMsg::AddGroup {
                group,
                config,
                reply,
            } => {
                if let Some(existing) = groups.get(&group) {
                    let _ = reply.send(Ok(existing.view_tx.subscribe()));
                    continue;
                }
                if let Err(msg) = config.validate() {
                    let _ = reply.send(Err(IoError::Storage(msg.into())));
                    continue;
                }
                let log_state = match store.state(group).await {
                    Ok(s) => s,
                    Err(e) => {
                        let _ = reply.send(Err(e));
                        continue;
                    }
                };
                let applied = match sm.applied_state(group).await {
                    Ok(a) => a,
                    Err(e) => {
                        let _ = reply.send(Err(e));
                        continue;
                    }
                };
                let durable_idx = log_state.last_index;
                let applied_idx = applied.last_applied;
                let restored =
                    match openpaxos_engine::NodeState::restore_aligned(log_state, &applied) {
                        Ok(r) => r,
                        Err(f) => {
                            let _ = reply.send(Err(IoError::Storage(Box::new(f))));
                            continue;
                        }
                    };
                let priority = config.priority;
                let now = Instant::now();
                let mut engine = Engine::new(node_id, config, restored, now, priority);
                let mut timers = [None; 4];
                if !engine.state.active_config().voters.is_empty() {
                    // 非空配置启动时立刻安排选举定时器。
                    timers[GroupSlot::<C>::timer_idx(TimerKind::Election)] = Some(now);
                }
                let initial_view = GroupView {
                    leader: None,
                    accepting: false,
                    promised: engine.state.promised,
                    decided_idx: engine.state.decided_idx,
                    applied_idx,
                    hibernating: false,
                };
                let (view_tx, view_rx) = watch::channel(initial_view);
                let _ = &mut engine;
                let slot = GroupSlot {
                    engine,
                    cache: GroupLogCache::new(cfg.log_cache_entries_per_group),
                    timers,
                    durable_idx,
                    applied_idx,
                    pending_apply: None,
                    in_flight_log: 0,
                    hibernating: false,
                    quiet_ticks: 0,
                    view_tx,
                };
                slot.publish_view();
                groups.insert(group, slot);
                metrics.total_groups.fetch_add(1, Ordering::Relaxed);
                let _ = reply.send(Ok(view_rx));
            }
            ShardMsg::RemoveGroup { group, reply } => {
                if let Some(slot) = groups.remove(&group) {
                    metrics.total_groups.fetch_sub(1, Ordering::Relaxed);
                    if slot.hibernating {
                        metrics.hibernating_groups.fetch_sub(1, Ordering::Relaxed);
                    }
                    let res = match store.remove_group(group).await {
                        Ok(()) => sm.remove_group(group).await,
                        Err(e) => Err(e),
                    };
                    let _ = reply.send(res);
                } else {
                    let _ = reply.send(Ok(()));
                }
            }
            ShardMsg::Initialize {
                group,
                members,
                reply,
            } => {
                let ids: Vec<NodeIdOf<C>> = members.keys().copied().collect();
                let invalid = |_| InitializeError::EmptyConfig;
                let built = (|| {
                    let r = openpaxos_types::QuorumRule::Majority(
                        openpaxos_types::Majority::new(ids.clone()).map_err(invalid)?,
                    );
                    let w = openpaxos_types::QuorumRule::Majority(
                        openpaxos_types::Majority::new(ids).map_err(invalid)?,
                    );
                    ClusterConfig::new(
                        members,
                        openpaxos_types::BothQuorums::Single { read: r, write: w },
                    )
                    .map_err(invalid)
                })();
                match built {
                    Ok(config) => {
                        run_bootstrap(
                            group, config, reply, groups, reader, router, io_tx, metrics, cycle,
                        );
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e));
                    }
                }
            }
            ShardMsg::Bootstrap {
                group,
                config,
                reply,
            } => {
                run_bootstrap(
                    group, config, reply, groups, reader, router, io_tx, metrics, cycle,
                );
            }
            ShardMsg::Propose {
                group,
                entries,
                when,
                reply,
            } => {
                metrics.proposals_total.fetch_add(1, Ordering::Relaxed);
                let Some(slot) = groups.get_mut(&group) else {
                    let _ = reply.send(Err(ClientWriteError::Respond(RespondError::Shutdown)));
                    continue;
                };
                slot.wake(metrics);
                let view_rx = slot.view_tx.subscribe();
                let respond = Responder::new(move |r| {
                    let mapped = match r {
                        Ok(v) => Ok(v),
                        Err(RespondError::Dropped) => {
                            Err(ClientWriteError::ForwardToLeader(view_rx.borrow().leader))
                        }
                        Err(e) => Err(ClientWriteError::Respond(e)),
                    };
                    let _ = reply.send(mapped);
                });
                batched_proposes
                    .entry(group)
                    .or_default()
                    .push((entries, when, respond));
            }
            ShardMsg::ReadIndex { group, reply } => {
                metrics.reads_total.fetch_add(1, Ordering::Relaxed);
                let Some(slot) = groups.get_mut(&group) else {
                    let _ = reply.send(Err(ClientWriteError::Respond(RespondError::Shutdown)));
                    continue;
                };
                slot.wake(metrics);
                let view_rx = slot.view_tx.subscribe();
                let respond = Responder::new(move |r| {
                    let mapped = match r {
                        Ok(v) => Ok(v),
                        Err(RespondError::Dropped) => {
                            Err(ClientWriteError::ForwardToLeader(view_rx.borrow().leader))
                        }
                        Err(e) => Err(ClientWriteError::Respond(e)),
                    };
                    let _ = reply.send(mapped);
                });
                batched_reads.entry(group).or_default().push(respond);
            }
            ShardMsg::ChangeMembership { group, goal, reply } => {
                let Some(slot) = groups.get_mut(&group) else {
                    let _ = reply.send(Err(ClientWriteError::Respond(RespondError::Shutdown)));
                    continue;
                };
                slot.wake(metrics);
                let view_rx = slot.view_tx.subscribe();
                let respond = Responder::new(move |r| {
                    let mapped = match r {
                        Ok(()) => Ok(()),
                        Err(RespondError::Dropped) => {
                            Err(ClientWriteError::ForwardToLeader(view_rx.borrow().leader))
                        }
                        Err(e) => Err(ClientWriteError::Respond(e)),
                    };
                    let _ = reply.send(mapped);
                });
                slot.sync_clock(now);
                let acts = slot
                    .engine
                    .handle(Event::ChangeMembership { goal, respond });
                dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
            }
            ShardMsg::TransferLeader {
                group,
                target,
                reply,
            } => {
                let Some(slot) = groups.get_mut(&group) else {
                    let _ = reply.send(Err(ClientWriteError::Respond(RespondError::Shutdown)));
                    continue;
                };
                slot.wake(metrics);
                let view_rx = slot.view_tx.subscribe();
                let respond = Responder::new(move |r| {
                    let mapped = match r {
                        Ok(()) => Ok(()),
                        Err(RespondError::Dropped) => {
                            Err(ClientWriteError::ForwardToLeader(view_rx.borrow().leader))
                        }
                        Err(e) => Err(ClientWriteError::Respond(e)),
                    };
                    let _ = reply.send(mapped);
                });
                slot.sync_clock(now);
                let acts = slot
                    .engine
                    .handle(Event::TransferLeader { target, respond });
                dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
            }
            ShardMsg::Wake { group } => {
                if let Some(slot) = groups.get_mut(&group) {
                    slot.wake(metrics);
                }
            }
            ShardMsg::Net { from, group, msg } => {
                metrics.messages_received.fetch_add(1, Ordering::Relaxed);
                let Some(slot) = groups.get_mut(&group) else {
                    continue;
                };
                // 稳态纯心跳或无新进度的 Accepted 不打断静默计数，让闲置组能够收敛进入休眠。
                let is_quiet_msg = matches!(
                    &msg,
                    Message::Heartbeat { commit, .. } if *commit <= slot.engine.state.decided_idx
                ) || matches!(&msg, Message::HeartbeatAck { .. })
                    || matches!(
                        &msg,
                        Message::Accepted { upto, .. } if *upto <= slot.engine.state.decided_idx
                    );
                if !is_quiet_msg {
                    slot.wake(metrics);
                }
                slot.sync_clock(now);
                let acts = slot.engine.handle(Event::Recv { from, msg });
                dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
            }
        }
    }

    for (group, mut items) in batched_proposes {
        let Some(slot) = groups.get_mut(&group) else {
            continue;
        };
        let event = if items.len() == 1 {
            let (entries, when, respond) = items.pop().unwrap();
            Event::Propose {
                entries,
                when,
                respond,
            }
        } else {
            Event::ProposeBatch { requests: items }
        };
        slot.sync_clock(now);
        let acts = slot.engine.handle(event);
        dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
    }

    for (group, mut responds) in batched_reads {
        let Some(slot) = groups.get_mut(&group) else {
            continue;
        };
        let event = if responds.len() == 1 {
            Event::ReadIndex {
                respond: responds.pop().unwrap(),
            }
        } else {
            Event::ReadIndexBatch { responds }
        };
        slot.sync_clock(now);
        let acts = slot.engine.handle(event);
        dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
    }
}

#[allow(clippy::too_many_arguments)]
fn run_bootstrap<G, C, R, N>(
    group: G,
    config: ClusterConfig<C>,
    reply: oneshot::Sender<Result<LogIndex, InitializeError>>,
    groups: &mut HashMap<G, GroupSlot<C>>,
    reader: &R,
    router: &Arc<PeerRouter<G, C, N>>,
    io_tx: &mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    metrics: &Arc<HostMetrics>,
    cycle: &mut CycleOut<G, C>,
) where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
    R: MultiLogReader<G, C>,
    N: MultiNetwork<G, C>,
{
    let Some(slot) = groups.get_mut(&group) else {
        let _ = reply.send(Err(InitializeError::Shutdown));
        return;
    };
    slot.wake(metrics);
    let respond = Responder::new(move |r| {
        let _ = reply.send(r);
    });
    slot.sync_clock(Instant::now());
    let acts = slot.engine.handle(Event::Bootstrap { config, respond });
    dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
}

#[allow(clippy::too_many_arguments)]
fn handle_io_event<G, C, R, N>(
    ev: ShardIoEvent<G, C>,
    now: Instant,
    groups: &mut HashMap<G, GroupSlot<C>>,
    reader: &R,
    router: &Arc<PeerRouter<G, C, N>>,
    io_tx: &mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    metrics: &Arc<HostMetrics>,
    cycle: &mut CycleOut<G, C>,
) where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
    R: MultiLogReader<G, C>,
    N: MultiNetwork<G, C>,
{
    match ev {
        ShardIoEvent::Engine { group, event } => {
            let Some(slot) = groups.get_mut(&group) else {
                return;
            };
            slot.sync_clock(now);
            match &*event {
                Event::LogWritten { state, result, .. } => {
                    slot.in_flight_log = slot.in_flight_log.saturating_sub(1);
                    if result.is_ok() {
                        slot.durable_idx = state.last_index;
                        if let Some((upto, first)) = slot.pending_apply
                            && slot.durable_idx >= upto
                        {
                            slot.pending_apply = None;
                            cycle.applies.push((group, upto, first));
                        }
                    } else {
                        slot.cache.invalidate();
                    }
                }
                Event::Applied { upto, .. } => {
                    slot.applied_idx = slot.applied_idx.max(*upto);
                }
                Event::SnapshotInstalled { meta, result } if result.is_ok() => {
                    slot.applied_idx = slot.applied_idx.max(meta.last_index);
                }
                _ => {}
            }
            let acts = slot.engine.handle(*event);
            dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
        }
        ShardIoEvent::IoFailure { group, err } => {
            tracing::error!(group_id = %group, error = %err, "multi-paxos group io failure");
            let Some(slot) = groups.get_mut(&group) else {
                return;
            };
            let mut acts = Vec::new();
            slot.engine.on_io_failure(err, &mut acts);
            dispatch_actions(group, slot, acts, reader, router, io_tx, metrics, cycle);
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
fn dispatch_actions<G, C, R, N>(
    group: G,
    slot: &mut GroupSlot<C>,
    acts: openpaxos_engine::Actions<C>,
    reader: &R,
    router: &Arc<PeerRouter<G, C, N>>,
    io_tx: &mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    metrics: &Arc<HostMetrics>,
    cycle: &mut CycleOut<G, C>,
) where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
    R: MultiLogReader<G, C>,
    N: MultiNetwork<G, C>,
{
    let mut pending_promised_idx: Option<usize> = None;

    for action in acts {
        match action {
            Action::Log(op) => {
                slot.cache.apply_batch(&op.batch);
                slot.in_flight_log += 1;
                let is_promised = op.io.purpose == IoPurpose::Promised;
                let idx = cycle.log_writes.len();
                cycle.log_writes.push(GroupLogWrite {
                    shard_idx: cycle.shard_idx,
                    group,
                    batch: op.batch,
                    io: op.io,
                    deferred_net: Vec::new(),
                    fallback_state: slot.fallback_state(),
                });
                if is_promised {
                    pending_promised_idx = Some(idx);
                }
            }
            Action::Purge(p) => {
                cycle.purges.push((group, p.upto));
            }
            Action::Net(NetOp::Send { to, msg }) => {
                // `Promise` 必须在对应 `Log(Promised)` 落盘成功后发出（严守 I6）；
                // 其余消息（如 leader 的 `AcceptDecide`）与本地写盘并行发出，保持 1 RTT。
                if matches!(msg, Message::Promise { .. })
                    && let Some(idx) = pending_promised_idx
                {
                    cycle.log_writes[idx].deferred_net.push((to, group, msg));
                } else {
                    router.send(to, group, msg);
                }
            }
            Action::Sm(sm_op) => match sm_op {
                SmOp::Apply { upto } => {
                    let first = slot.engine.state.first_index;
                    if slot.durable_idx >= upto {
                        cycle.applies.push((group, upto, first));
                    } else {
                        slot.pending_apply = Some(match slot.pending_apply {
                            Some((prev_u, prev_f)) => (prev_u.max(upto), prev_f.max(first)),
                            None => (upto, first),
                        });
                    }
                }
                SmOp::BuildSnapshot => {
                    cycle.sm_other.push(MultiSmJob::BuildSnapshot {
                        group,
                        fallback_ballot: slot.engine.state.promised,
                    });
                }
                SmOp::ReadSnapshot { to } => {
                    cycle.sm_other.push(MultiSmJob::ReadSnapshot {
                        group,
                        to,
                        fallback_ballot: slot.engine.state.promised,
                    });
                }
                SmOp::InstallSnapshot { meta, data } => {
                    cycle
                        .sm_other
                        .push(MultiSmJob::InstallSnapshot { group, meta, data });
                }
                SmOp::ReadLogAndSend {
                    to,
                    from,
                    upto,
                    ballot,
                    purpose,
                } => {
                    if let Some(entries) = slot.cache.get_range(from, upto) {
                        metrics.log_cache_hits.fetch_add(1, Ordering::Relaxed);
                        let msg = match purpose {
                            ReadPurpose::Adopt => Message::LogSuffix {
                                ballot,
                                from,
                                entries,
                            },
                            ReadPurpose::Replicate => Message::AcceptDecide {
                                ballot,
                                from,
                                entries,
                            },
                        };
                        router.send(to, group, msg);
                    } else if upto <= slot.durable_idx {
                        metrics.log_cache_misses.fetch_add(1, Ordering::Relaxed);
                        let r = reader.clone();
                        let peer_tx = router.sender_for(to);
                        let tx = io_tx.clone();
                        tokio::spawn(async move {
                            match r.entries(group, from..upto + 1).await {
                                Ok(entries) if !entries.is_empty() => {
                                    let msg = match purpose {
                                        ReadPurpose::Adopt => Message::LogSuffix {
                                            ballot,
                                            from,
                                            entries,
                                        },
                                        ReadPurpose::Replicate => Message::AcceptDecide {
                                            ballot,
                                            from,
                                            entries,
                                        },
                                    };
                                    let _ = peer_tx.try_send((group, msg));
                                }
                                Ok(_) => {}
                                Err(err) => {
                                    let _ = tx.send(ShardIoEvent::IoFailure { group, err });
                                }
                            }
                        });
                    }
                }
            },
            Action::Timer(TimerOp::Reset { kind, deadline }) => {
                slot.timers[GroupSlot::<C>::timer_idx(kind)] = Some(deadline);
            }
            Action::Timer(TimerOp::Cancel { kind }) => {
                slot.timers[GroupSlot::<C>::timer_idx(kind)] = None;
            }
            Action::Respond(r) => match r {
                RespondOp::Write { result, respond } => respond.send(Ok(result)),
                RespondOp::Read { state, respond } => respond.send(Ok(state)),
                RespondOp::Membership { respond, .. } => respond.send(Ok(())),
            },
        }
    }

    slot.publish_view();
}

/// 节点级共享跨分片/跨组 WAL 落盘任务：聚合全节点所有分片的并发写批为单次 `write_multi` + 单次 `fsync`。
#[allow(clippy::too_many_lines)]
pub(crate) fn spawn_shared_log_worker<G, C, L, N>(
    store: Arc<L>,
    router: Arc<PeerRouter<G, C, N>>,
    mut rx: mpsc::Receiver<MultiLogJob<G, C>>,
    shard_io_txs: Vec<mpsc::UnboundedSender<ShardIoEvent<G, C>>>,
    metrics: Arc<HostMetrics>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()>
where
    G: GroupId,
    C: PaxosTypeConfig,
    L: MultiLogStore<G, C>,
    N: MultiNetwork<G, C>,
{
    tokio::spawn(async move {
        let mut pending: Option<MultiLogJob<G, C>> = None;
        loop {
            let job = if let Some(p) = pending.take() {
                p
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    j = rx.recv() => match j {
                        Some(j) => j,
                        None => break,
                    }
                }
            };

            match job {
                MultiLogJob::WriteBatch(mut items) => {
                    // 排空全节点所有分片入队的 `WriteBatch`，合成单次 `write_multi` / 单次 `fsync`！
                    while let Ok(next) = rx.try_recv() {
                        match next {
                            MultiLogJob::WriteBatch(more) => items.extend(more),
                            other @ MultiLogJob::Purge { .. } => {
                                pending = Some(other);
                                break;
                            }
                        }
                    }

                    let batch_len = items.len() as u64;
                    let mut raw_batches = Vec::with_capacity(items.len());
                    let mut metas = Vec::with_capacity(items.len());
                    for w in items {
                        raw_batches.push((w.group, w.batch));
                        metas.push((w.shard_idx, w.group, w.io, w.deferred_net, w.fallback_state));
                    }

                    match store.write_multi(raw_batches).await {
                        Ok(states) => {
                            metrics.wal_batches_total.fetch_add(1, Ordering::Relaxed);
                            metrics
                                .wal_group_writes_total
                                .fetch_add(batch_len, Ordering::Relaxed);
                            for ((shard_idx, group, io, deferred, _), (_, state)) in
                                metas.into_iter().zip(states)
                            {
                                for (to, g, msg) in deferred {
                                    router.send(to, g, msg);
                                }
                                let _ = shard_io_txs[shard_idx].send(ShardIoEvent::Engine {
                                    group,
                                    event: Box::new(Event::LogWritten {
                                        io,
                                        state,
                                        result: Ok(()),
                                    }),
                                });
                            }
                        }
                        Err(e) => {
                            let is_busy = matches!(e, IoError::Busy);
                            let msg = e.to_string();
                            let mut err_opt = Some(e);
                            for (shard_idx, group, io, _, fallback_state) in metas {
                                let result = Err(err_opt.take().unwrap_or_else(|| {
                                    if is_busy {
                                        IoError::Busy
                                    } else {
                                        IoError::Storage(msg.clone().into())
                                    }
                                }));
                                let _ = shard_io_txs[shard_idx].send(ShardIoEvent::Engine {
                                    group,
                                    event: Box::new(Event::LogWritten {
                                        io,
                                        state: fallback_state,
                                        result,
                                    }),
                                });
                            }
                        }
                    }
                }
                MultiLogJob::Purge {
                    shard_idx,
                    group,
                    upto,
                } => {
                    let result = store
                        .write_multi(vec![(
                            group,
                            LogBatch {
                                purge_upto: Some(upto),
                                ..LogBatch::default()
                            },
                        )])
                        .await
                        .map(|_| ());
                    let _ = shard_io_txs[shard_idx].send(ShardIoEvent::Engine {
                        group,
                        event: Box::new(Event::LogPurged { upto, result }),
                    });
                }
            }
        }
    })
}

/// 分片级跨组状态机工作任务：聚合多组 `Apply` 为一次 `apply_multi`，快照构建异步 `spawn`。
#[allow(clippy::too_many_lines)]
fn spawn_multi_sm_worker<G, C, S, R>(
    sm: Arc<S>,
    reader: R,
    mut rx: mpsc::Receiver<MultiSmJob<G, C>>,
    io_tx: mpsc::UnboundedSender<ShardIoEvent<G, C>>,
    metrics: Arc<HostMetrics>,
    mut shutdown: watch::Receiver<bool>,
) where
    G: GroupId,
    C: PaxosTypeConfig,
    S: MultiStateMachine<G, C>,
    R: MultiLogReader<G, C>,
{
    tokio::spawn(async move {
        let mut pending: Option<MultiSmJob<G, C>> = None;
        loop {
            let job = if let Some(p) = pending.take() {
                p
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    j = rx.recv() => match j {
                        Some(j) => j,
                        None => break,
                    }
                }
            };

            match job {
                MultiSmJob::ApplyBatch(mut targets) => {
                    while let Ok(next) = rx.try_recv() {
                        match next {
                            MultiSmJob::ApplyBatch(more) => targets.extend(more),
                            other => {
                                pending = Some(other);
                                break;
                            }
                        }
                    }
                    // 同组去重，取最大 `(upto, first_index)`。
                    let mut merged: HashMap<G, (LogIndex, LogIndex)> = HashMap::new();
                    for (g, upto, first) in targets {
                        merged
                            .entry(g)
                            .and_modify(|(u, f)| {
                                *u = (*u).max(upto);
                                *f = (*f).max(first);
                            })
                            .or_insert((upto, first));
                    }

                    let mut to_apply = Vec::with_capacity(merged.len());
                    let mut reached_map = HashMap::with_capacity(merged.len());
                    for (group, (upto, first_index)) in merged {
                        let last_applied = match sm.applied_state(group).await {
                            Ok(st) => st.last_applied,
                            Err(err) => {
                                let _ = io_tx.send(ShardIoEvent::IoFailure { group, err });
                                continue;
                            }
                        };
                        let from = last_applied + 1;
                        if from < first_index {
                            let _ = io_tx.send(ShardIoEvent::IoFailure {
                                group,
                                err: IoError::Storage(
                                    format!(
                                        "group {group}: applied gap last_applied={last_applied} < first_index={first_index}"
                                    )
                                    .into(),
                                ),
                            });
                            continue;
                        }
                        if from > upto {
                            let _ = io_tx.send(ShardIoEvent::Engine {
                                group,
                                event: Box::new(Event::Applied {
                                    upto: last_applied,
                                    results: Vec::new(),
                                }),
                            });
                            continue;
                        }
                        match reader.entries(group, from..upto + 1).await {
                            Ok(entries) => {
                                let reached = entries.last().map_or(last_applied, |e| e.index);
                                reached_map.insert(group, reached);
                                to_apply.push((group, entries));
                            }
                            Err(err) => {
                                let _ = io_tx.send(ShardIoEvent::IoFailure { group, err });
                            }
                        }
                    }

                    if !to_apply.is_empty() {
                        metrics.apply_batches_total.fetch_add(1, Ordering::Relaxed);
                        match sm.apply_multi(to_apply).await {
                            Ok(results_by_group) => {
                                for (group, results) in results_by_group {
                                    let upto = reached_map.remove(&group).unwrap_or(0);
                                    let _ = io_tx.send(ShardIoEvent::Engine {
                                        group,
                                        event: Box::new(Event::Applied { upto, results }),
                                    });
                                }
                                for (group, upto) in reached_map {
                                    let _ = io_tx.send(ShardIoEvent::Engine {
                                        group,
                                        event: Box::new(Event::Applied {
                                            upto,
                                            results: Vec::new(),
                                        }),
                                    });
                                }
                            }
                            Err(e) => {
                                let msg = e.to_string();
                                let is_busy = matches!(e, IoError::Busy);
                                for (group, _) in reached_map {
                                    let err = if is_busy {
                                        IoError::Busy
                                    } else {
                                        IoError::StateMachine(msg.clone().into())
                                    };
                                    let _ = io_tx.send(ShardIoEvent::IoFailure { group, err });
                                }
                            }
                        }
                    }
                }
                MultiSmJob::BuildSnapshot {
                    group,
                    fallback_ballot,
                } => {
                    let fut = sm.build_snapshot(group);
                    let tx = io_tx.clone();
                    tokio::spawn(async move {
                        match fut.await {
                            Ok(snapshot) => {
                                let meta = snapshot.meta.clone();
                                match bincode::DefaultOptions::new().serialize(&snapshot.data) {
                                    Ok(bytes) => {
                                        let _ = tx.send(ShardIoEvent::Engine {
                                            group,
                                            event: Box::new(Event::SnapshotBuilt {
                                                meta,
                                                data: bytes.into(),
                                                result: Ok(()),
                                            }),
                                        });
                                    }
                                    Err(e) => {
                                        let _ = tx.send(ShardIoEvent::Engine {
                                            group,
                                            event: Box::new(Event::SnapshotBuilt {
                                                meta,
                                                data: Vec::new().into(),
                                                result: Err(IoError::StateMachine(Box::new(e))),
                                            }),
                                        });
                                    }
                                }
                            }
                            Err(e) => {
                                let _ = tx.send(ShardIoEvent::Engine {
                                    group,
                                    event: Box::new(Event::SnapshotBuilt {
                                        meta: SnapshotMeta {
                                            last_index: 0,
                                            last_ballot: fallback_ballot,
                                            snapshot_id: String::new(),
                                            config: None,
                                        },
                                        data: Vec::new().into(),
                                        result: Err(e),
                                    }),
                                });
                            }
                        }
                    });
                }
                MultiSmJob::ReadSnapshot {
                    group,
                    to,
                    fallback_ballot,
                } => match sm.current_snapshot(group).await {
                    Ok(Some(snapshot)) => {
                        let meta = snapshot.meta.clone();
                        let data = bincode::DefaultOptions::new()
                            .serialize(&snapshot.data)
                            .ok()
                            .map(Into::into);
                        let _ = io_tx.send(ShardIoEvent::Engine {
                            group,
                            event: Box::new(Event::SnapshotLoaded { to, meta, data }),
                        });
                    }
                    Ok(None) => {
                        let _ = io_tx.send(ShardIoEvent::Engine {
                            group,
                            event: Box::new(Event::SnapshotLoaded {
                                to,
                                meta: SnapshotMeta {
                                    last_index: 0,
                                    last_ballot: fallback_ballot,
                                    snapshot_id: String::new(),
                                    config: None,
                                },
                                data: None,
                            }),
                        });
                    }
                    Err(err) => {
                        let _ = io_tx.send(ShardIoEvent::IoFailure { group, err });
                    }
                },
                MultiSmJob::InstallSnapshot { group, meta, data } => {
                    let decoded = bincode::DefaultOptions::new()
                        .with_limit(MAX_SNAPSHOT_BYTES)
                        .deserialize::<S::SnapshotData>(&data);
                    let result = match decoded {
                        Ok(payload) => {
                            sm.install_snapshot(
                                group,
                                Snapshot {
                                    meta: meta.clone(),
                                    data: payload,
                                },
                            )
                            .await
                        }
                        Err(e) => Err(IoError::Storage(Box::new(e))),
                    };
                    let _ = io_tx.send(ShardIoEvent::Engine {
                        group,
                        event: Box::new(Event::SnapshotInstalled { meta, result }),
                    });
                }
            }
        }
    });
}
