//! 并发异步事件循环与 Group Commit 调度器。
//!
//! 架构模型（引擎单写者 + I/O 并发独立任务）：
//! - **主循环（`Core`）**：独占纯逻辑 [`Engine`]，绝不阻塞在磁盘、状态机或网络建连上；
//!   入口自动排空合并连续的 `Propose`（Group Commit）与 `ReadIndex`（Read Batching）；
//! - **`LogWorker`**：独占 [`LogStore`]，严格 FIFO 串行写盘；
//! - **`SmWorker`**：独占 [`StateMachine`]，与共识并发 apply，并真正后台 `spawn` 快照构建；
//! - **`PeerWorker`**：每目标节点独立任务，异步建连与退避重连，严格按 `(src, dst)` 保序（T1）；
//! - **`LogCache`**：有界内存热缓存，主路径复制零磁盘读。

use crate::worker::{
    ColdReadRequest, LogCache, LogJob, LogWriteJob, PeerSender, SmJob, WorkerEvent,
    spawn_cold_read, spawn_log_worker, spawn_peer_worker, spawn_sm_worker,
};
use openpaxos_engine::{
    Action, Engine, Event, NetOp, ProposeRequest, ReadPurpose, RespondOp, SmOp, TimerKind, TimerOp,
};
use openpaxos_types::{
    Fatal, InstantOf, IoPurpose, LogIndex, LogState, LogStore, Message, Network, NetworkListener,
    NodeIdOf, PaxosTypeConfig, ReadState, RespondWhen, Responder, StateMachine, WriteResult,
};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch};

/// 每次 `Propose` / `ReadIndex` 排空合并的最大请求数，防止单批过大推高尾延迟。
const MAX_DRAIN_BATCH: usize = 256;
/// 每个 peer 数据面出站队列容量（满则丢弃，依赖 T1 at-most-once + 心跳重发）。
const PEER_QUEUE_CAPACITY: usize = 1024;
/// 每个 peer 控制面出站队列容量（心跳/选举/读探针独立优先车道）。
const PEER_CTRL_QUEUE_CAPACITY: usize = 256;
/// `LogWorker` / `SmWorker` 任务队列容量。
const WORKER_QUEUE_CAPACITY: usize = 256;

fn escape_prom_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// 使用者对 `Paxos` 门面的命令。
pub enum Command<C: PaxosTypeConfig> {
    /// 写。
    Propose {
        /// 条目。
        entries: Vec<openpaxos_types::CmdOf<C>>,
        /// 应答时点。
        when: RespondWhen,
        /// 回执。
        respond: Responder<WriteResult<C>>,
    },
    /// 线性读。
    ReadIndex {
        /// 回执。
        respond: Responder<ReadState<C>>,
    },
    /// 成员变更。
    ChangeMembership {
        /// 目标配置。
        goal: openpaxos_types::ClusterConfig<C>,
        /// 回执。
        respond: Responder<()>,
    },
    /// 主动将领导权转让给指定 voter。
    TransferLeader {
        /// 目标 voter id。
        target: NodeIdOf<C>,
        /// 回执。
        respond: Responder<()>,
    },
    /// 主动触发快照构建。
    BuildSnapshot,
    /// 空集群自举：写下第一条配置，不走共识。
    Initialize {
        /// 初始配置。
        config: openpaxos_types::ClusterConfig<C>,
        /// 回执：配置所在的索引（恒为 1）。
        respond: Responder<LogIndex, openpaxos_types::InitializeError>,
    },
}

impl<C: PaxosTypeConfig> core::fmt::Debug for Command<C> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Propose { entries, when, .. } => f
                .debug_struct("Propose")
                .field("count", &entries.len())
                .field("when", when)
                .finish(),
            Self::ReadIndex { .. } => f.write_str("ReadIndex"),
            Self::ChangeMembership { goal, .. } => {
                f.debug_tuple("ChangeMembership").field(goal).finish()
            }
            Self::TransferLeader { target, .. } => {
                f.debug_tuple("TransferLeader").field(target).finish()
            }
            Self::BuildSnapshot => f.write_str("BuildSnapshot"),
            Self::Initialize { .. } => f.write_str("Initialize"),
        }
    }
}

/// 轻量只读运行指标（随 [`View`] 通过无锁 `watch` 发布，零额外锁竞争）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CoreMetrics {
    /// 受理的写请求总数。
    pub proposals_total: u64,
    /// Group Commit 合并后的写批次数。
    pub propose_batches_total: u64,
    /// 受理的线性读总数。
    pub reads_total: u64,
    /// 合并后的 `ReadProbe` 轮次数。
    pub read_batches_total: u64,
    /// 内存热日志缓存命中次数。
    pub log_cache_hits: u64,
    /// 内存热日志缓存未命中次数（回退磁盘读）。
    pub log_cache_misses: u64,
    /// 已完成的快照构建次数。
    pub snapshots_built: u64,
    /// 已完成的快照安装次数。
    pub snapshots_installed: u64,
    /// 流式分块快照发出的分片总数。
    pub snapshot_chunks_sent: u64,
    /// 底层 `LogStore::write` 物理落盘次数（含 fsync）。
    pub wal_write_count: u64,
    /// 底层 `LogStore::write` 累计耗时（微秒）。
    pub wal_write_us_total: u64,
    /// `LogWorker` WAL Group-Commit 合并落盘的逻辑批总数。
    pub wal_coalesced_ops_total: u64,
    /// 观测到的 leader 切换次数。
    pub leader_changes_total: u64,
    /// 因 peer 队列满按 T1 背压策略丢弃的出站消息数。
    pub outbound_dropped_total: u64,
}

impl CoreMetrics {
    /// 导出标准 Prometheus 文本抓取格式（`text/plain; version=0.0.4`），零额外依赖。
    #[must_use]
    pub fn to_prometheus(&self, node_id: impl core::fmt::Display) -> String {
        let label = escape_prom_label(&node_id.to_string());
        let mut out = String::with_capacity(1024);
        let rows: [(&str, &str, &str, u64); 14] = [
            (
                "openpaxos_proposals_total",
                "Total client write proposals accepted",
                "counter",
                self.proposals_total,
            ),
            (
                "openpaxos_propose_batches_total",
                "Total group-commit proposal batches",
                "counter",
                self.propose_batches_total,
            ),
            (
                "openpaxos_reads_total",
                "Total linearizable read requests",
                "counter",
                self.reads_total,
            ),
            (
                "openpaxos_read_batches_total",
                "Total coalesced read batches",
                "counter",
                self.read_batches_total,
            ),
            (
                "openpaxos_log_cache_hits_total",
                "Hot in-memory log cache hits",
                "counter",
                self.log_cache_hits,
            ),
            (
                "openpaxos_log_cache_misses_total",
                "Hot in-memory log cache misses",
                "counter",
                self.log_cache_misses,
            ),
            (
                "openpaxos_snapshots_built_total",
                "Completed state-machine snapshots built",
                "counter",
                self.snapshots_built,
            ),
            (
                "openpaxos_snapshots_installed_total",
                "Completed snapshots installed on followers",
                "counter",
                self.snapshots_installed,
            ),
            (
                "openpaxos_snapshot_chunks_sent_total",
                "Streaming snapshot chunks sent",
                "counter",
                self.snapshot_chunks_sent,
            ),
            (
                "openpaxos_wal_writes_total",
                "Physical WAL batch writes including fsync",
                "counter",
                self.wal_write_count,
            ),
            (
                "openpaxos_wal_write_microseconds_total",
                "Cumulative WAL write latency in microseconds",
                "counter",
                self.wal_write_us_total,
            ),
            (
                "openpaxos_wal_coalesced_ops_total",
                "Logical WAL write operations coalesced into physical writes",
                "counter",
                self.wal_coalesced_ops_total,
            ),
            (
                "openpaxos_leader_changes_total",
                "Observed leader transitions",
                "counter",
                self.leader_changes_total,
            ),
            (
                "openpaxos_outbound_dropped_total",
                "Outbound peer messages dropped under T1 backpressure",
                "counter",
                self.outbound_dropped_total,
            ),
        ];
        for (name, help, kind, val) in rows {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} {kind}");
            let _ = writeln!(out, "{name}{{node=\"{label}\"}} {val}");
        }
        out
    }
}

/// 引擎状态的只读镜像与可观测指标。
#[derive(Debug, Clone)]
pub struct View<C: PaxosTypeConfig> {
    /// 本节点的承诺水位。
    pub promised: openpaxos_types::BallotOf<C>,
    /// 已接受水位。
    pub accepted_idx: LogIndex,
    /// 已决定水位。
    pub decided_idx: LogIndex,
    /// 状态机已应用水位。
    pub last_applied: LogIndex,
    /// 是否处于「可以受理客户端写」的状态。
    pub accepting: bool,
    /// 已知的 leader（leader 上报自己；follower 报最近一次 `AcceptSync`/`AcceptDecide` 的发送方）。
    pub leader: Option<NodeIdOf<C>>,
    /// 若节点触发了 fail-stop，记录原因。
    pub fatal: Option<Fatal>,
    /// 累计性能与行为指标。
    pub metrics: CoreMetrics,
}

impl<C: PaxosTypeConfig> View<C> {
    fn of(engine: &Engine<C>, last_applied: LogIndex, metrics: CoreMetrics) -> Self {
        let accepting = engine.state.is_accepting();
        Self {
            promised: engine.state.promised,
            accepted_idx: engine.state.accepted_idx,
            decided_idx: engine.state.decided_idx,
            last_applied,
            accepting,
            leader: if accepting {
                Some(engine.node_id)
            } else {
                engine.peer_leader.as_ref().map(|(id, _)| *id)
            },
            fatal: engine.fatal,
            metrics,
        }
    }
}

/// 门面句柄：往 `Core` 入口队列发送命令，并通过无锁 `watch` 读取状态镜像。
#[derive(Debug)]
pub struct CoreHandle<C: PaxosTypeConfig> {
    tx: mpsc::Sender<Command<C>>,
    view_rx: watch::Receiver<View<C>>,
}

impl<C: PaxosTypeConfig> Clone for CoreHandle<C> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            view_rx: self.view_rx.clone(),
        }
    }
}

impl<C: PaxosTypeConfig> CoreHandle<C> {
    /// 读当前状态镜像与指标（无写锁阻塞）。
    #[must_use]
    pub fn view(&self) -> View<C> {
        self.view_rx.borrow().clone()
    }

    /// 订阅状态变化（可用于事件驱动地等待选主或水位推进，替代轮询 sleep）。
    #[must_use]
    pub fn watch_view(&self) -> watch::Receiver<View<C>> {
        self.view_rx.clone()
    }

    /// 提交一条命令。队列满时会等待（天然背压）。
    ///
    /// # Errors
    /// core 已停止时返回原命令。
    pub async fn send(&self, cmd: Command<C>) -> Result<(), Box<Command<C>>> {
        self.tx.send(cmd).await.map_err(|e| Box::new(e.0))
    }
}

/// 事件循环本体。
pub struct Core<C: PaxosTypeConfig, L, S, N> {
    engine: Engine<C>,
    log: Option<L>,
    sm: Option<S>,
    net: Arc<N>,
    /// 定时器表：用于决定自适应休眠周期；为空时零空转唤醒。
    timers: BTreeMap<TimerKind, InstantOf<C>>,
    /// 命令入口。
    rx: mpsc::Receiver<Command<C>>,
    /// 外部关闭触发器（watch 通道，安全可重入，绝不触发 oneshot `called after complete` panic）。
    shutdown_rx: watch::Receiver<bool>,
    /// 内部通知所有 worker 退出的关闭触发器。
    shutdown_tx: watch::Sender<bool>,
    /// 墙上时钟起点。
    wall: std::time::Instant,
    /// 与 `wall` 对应的 `InstantOf` 起点。
    base: InstantOf<C>,
    /// 对外发布状态镜像的 watch 发送端。
    view_tx: watch::Sender<View<C>>,
    /// 状态机已知最高应用水位。
    last_applied: LogIndex,
    /// 运行指标。
    metrics: CoreMetrics,
    /// 内存热日志缓存。
    log_cache: LogCache<C>,
}

impl<C, L, S, N> Core<C, L, S, N>
where
    C: PaxosTypeConfig,
    L: LogStore<C>,
    S: StateMachine<C>,
    S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
    N: Network<C>,
{
    /// 构造 `Core` 与可克隆的 [`CoreHandle`]。
    pub fn new(
        engine: Engine<C>,
        log: L,
        sm: S,
        net: N,
        api_channel_size: usize,
    ) -> (Self, CoreHandle<C>) {
        let (tx, rx) = mpsc::channel(api_channel_size.max(1));
        let base = engine.now;
        let cache_cap = usize::try_from(engine.config.max_uncommitted_suffix)
            .unwrap_or(8192)
            .max(1024);
        let metrics = CoreMetrics::default();
        let initial_view = View::of(&engine, 0, metrics);
        let (view_tx, view_rx) = watch::channel(initial_view);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let core = Self {
            engine,
            log: Some(log),
            sm: Some(sm),
            net: Arc::new(net),
            timers: BTreeMap::new(),
            rx,
            shutdown_rx,
            shutdown_tx,
            wall: std::time::Instant::now(),
            base,
            view_tx,
            last_applied: 0,
            metrics,
            log_cache: LogCache::new(cache_cap),
        };
        (core, CoreHandle { tx, view_rx })
    }

    /// 兼容旧 `oneshot::Receiver<()>` 关闭触发器：收到信号时转发给内部 `watch` 广播退出。
    #[must_use]
    pub fn with_shutdown(self, shutdown: oneshot::Receiver<()>) -> Self {
        let tx = self.shutdown_tx.clone();
        tokio::spawn(async move {
            let _ = shutdown.await;
            let _ = tx.send(true);
        });
        self
    }

    /// 装一个可共享的 `watch::Receiver<bool>` 关闭信号（推荐，供可克隆 `Paxos<C>` 门面使用）。
    #[must_use]
    pub fn with_shutdown_watch(mut self, shutdown_rx: watch::Receiver<bool>) -> Self {
        let tx = self.shutdown_tx.clone();
        let mut ext = shutdown_rx.clone();
        tokio::spawn(async move {
            if *ext.borrow() || ext.changed().await.is_ok() && *ext.borrow() {
                let _ = tx.send(true);
            }
        });
        self.shutdown_rx = shutdown_rx;
        self
    }

    /// 启动并发事件循环。
    #[allow(clippy::too_many_lines)]
    pub async fn run(mut self) {
        let mut inbound = match self.net.listen().await {
            Ok(l) => l,
            Err(e) => {
                self.engine.on_io_failure(e, &mut Vec::new());
                self.publish();
                let _ = self.shutdown_tx.send(true);
                return;
            }
        };

        let Some(log) = self.log.take() else {
            return;
        };
        let Some(sm) = self.sm.take() else {
            return;
        };
        let reader = log.reader();

        let (io_tx, mut io_rx) = mpsc::unbounded_channel::<WorkerEvent<C>>();
        let (log_tx, log_rx) = mpsc::channel::<LogJob<C>>(WORKER_QUEUE_CAPACITY);
        let (sm_tx, sm_rx) = mpsc::channel::<SmJob<C>>(WORKER_QUEUE_CAPACITY);
        let (durable_tx, durable_rx) = watch::channel(self.engine.state.last_index);
        let worker_shutdown = self.shutdown_tx.subscribe();

        spawn_log_worker(
            log,
            log_rx,
            io_tx.clone(),
            durable_tx,
            worker_shutdown.clone(),
        );
        spawn_sm_worker(
            sm,
            reader.clone(),
            sm_rx,
            io_tx.clone(),
            durable_rx.clone(),
            worker_shutdown.clone(),
        );

        let mut rt = RuntimeIo {
            net: Arc::clone(&self.net),
            reader,
            peers: BTreeMap::new(),
            log_tx,
            sm_tx,
            io_tx,
            durable_rx,
            shutdown: worker_shutdown,
        };

        // 启动时立刻跑一次 Tick，安装选举定时器。
        let now = self.engine.now;
        self.handle_event(Event::Tick { now }, &mut rt);
        if self.engine.is_fatal() {
            let _ = self.shutdown_tx.send(true);
            return;
        }

        loop {
            if *self.shutdown_rx.borrow() || self.engine.is_fatal() {
                break;
            }
            let poll_wait = self.next_poll_duration();
            tokio::select! {
                biased;
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        break;
                    }
                }
                io_ev = io_rx.recv() => {
                    let Some(first) = io_ev else { break };
                    self.handle_worker_event(first, &mut rt);
                    // 排空就绪的 I/O 完成事件，减少 select 切换开销。
                    let mut drained = 0usize;
                    while drained < MAX_DRAIN_BATCH {
                        match io_rx.try_recv() {
                            Ok(ev) => {
                                self.handle_worker_event(ev, &mut rt);
                                drained += 1;
                                if self.engine.is_fatal() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                cmd = self.rx.recv() => {
                    let Some(first) = cmd else { break };
                    self.on_command_batch(first, &mut rt);
                }
                got = inbound.recv() => match got {
                    Ok((from, msg)) => {
                        self.advance_clock_if_needed(&mut rt);
                        self.handle_event(Event::Recv { from, msg }, &mut rt);
                    }
                    Err(e) => {
                        self.engine.on_io_failure(e, &mut Vec::new());
                        self.publish();
                        break;
                    }
                },
                () = Self::sleep_opt(poll_wait) => {
                    self.advance_clock_if_needed(&mut rt);
                }
            }
        }
        // 广播关闭信号让全部 worker 任务优雅退出。
        let _ = self.shutdown_tx.send(true);
        self.publish();
    }

    /// 根据当前已注册的定时器自适应计算休眠间隔；无定时器时返回 `None`（零空转唤醒）。
    fn next_poll_duration(&self) -> Option<Duration> {
        if self.timers.is_empty() {
            return None;
        }
        let cfg = &self.engine.config;
        let mut best = Duration::from_millis(50);
        for kind in self.timers.keys() {
            let d = match kind {
                TimerKind::Heartbeat => cfg.heartbeat_interval / 2,
                TimerKind::Election => cfg.election_timeout_min / 4,
                TimerKind::Backoff => cfg.backoff.base,
                TimerKind::SnapshotTransfer => cfg.snapshot_transfer_timeout / 4,
            };
            if d < best {
                best = d;
            }
        }
        Some(best.clamp(Duration::from_millis(2), Duration::from_millis(50)))
    }

    async fn sleep_opt(d: Option<Duration>) {
        match d {
            Some(dur) => tokio::time::sleep(dur).await,
            None => std::future::pending().await,
        }
    }

    fn wall_now(&self) -> InstantOf<C> {
        self.base + self.wall.elapsed()
    }

    fn advance_clock_if_needed<R: openpaxos_types::LogReader<C>>(
        &mut self,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        let now = self.wall_now();
        if now > self.engine.now {
            self.engine.now = now;
            self.handle_event(Event::Tick { now }, rt);
        }
    }

    fn publish(&mut self) {
        let prev_leader = self.view_tx.borrow().leader;
        let next = View::of(&self.engine, self.last_applied, self.metrics);
        if next.leader != prev_leader {
            self.metrics.leader_changes_total += 1;
            tracing::info!(
                node_id = %self.engine.node_id,
                prev_leader = ?prev_leader,
                leader = ?next.leader,
                decided_idx = next.decided_idx,
                "openpaxos leader view changed"
            );
        }
        let view = View::of(&self.engine, self.last_applied, self.metrics);
        let _ = self.view_tx.send(view);
    }

    /// 排空入口队列并执行 Group Commit（写合并）与 `ReadIndex` 合并。
    fn on_command_batch<R: openpaxos_types::LogReader<C>>(
        &mut self,
        first: Command<C>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        let mut cmds = Vec::with_capacity(16);
        cmds.push(first);
        while cmds.len() < MAX_DRAIN_BATCH {
            match self.rx.try_recv() {
                Ok(c) => cmds.push(c),
                Err(_) => break,
            }
        }
        self.advance_clock_if_needed(rt);

        let mut proposes: Vec<ProposeRequest<C>> = Vec::new();
        let mut reads: Vec<Responder<ReadState<C>>> = Vec::new();

        for cmd in cmds {
            match cmd {
                Command::Propose {
                    entries,
                    when,
                    respond,
                } => {
                    if !reads.is_empty() {
                        self.flush_reads(&mut reads, rt);
                    }
                    proposes.push((entries, when, respond));
                }
                Command::ReadIndex { respond } => {
                    if !proposes.is_empty() {
                        self.flush_proposes(&mut proposes, rt);
                    }
                    reads.push(respond);
                }
                other => {
                    if !proposes.is_empty() {
                        self.flush_proposes(&mut proposes, rt);
                    }
                    if !reads.is_empty() {
                        self.flush_reads(&mut reads, rt);
                    }
                    self.dispatch_single_command(other, rt);
                }
            }
            if self.engine.is_fatal() {
                return;
            }
        }
        if !proposes.is_empty() {
            self.flush_proposes(&mut proposes, rt);
        }
        if !reads.is_empty() {
            self.flush_reads(&mut reads, rt);
        }
    }

    fn flush_proposes<R: openpaxos_types::LogReader<C>>(
        &mut self,
        proposes: &mut Vec<ProposeRequest<C>>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        let requests = core::mem::take(proposes);
        self.metrics.proposals_total += requests.len() as u64;
        self.metrics.propose_batches_total += 1;
        self.handle_event(Event::ProposeBatch { requests }, rt);
    }

    fn flush_reads<R: openpaxos_types::LogReader<C>>(
        &mut self,
        reads: &mut Vec<Responder<ReadState<C>>>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        let responds = core::mem::take(reads);
        self.metrics.reads_total += responds.len() as u64;
        self.metrics.read_batches_total += 1;
        self.handle_event(Event::ReadIndexBatch { responds }, rt);
    }

    fn dispatch_single_command<R: openpaxos_types::LogReader<C>>(
        &mut self,
        cmd: Command<C>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        match cmd {
            Command::ChangeMembership { goal, respond } => {
                self.handle_event(Event::ChangeMembership { goal, respond }, rt);
            }
            Command::TransferLeader { target, respond } => {
                self.handle_event(Event::TransferLeader { target, respond }, rt);
            }
            Command::Initialize { config, respond } => {
                self.handle_event(Event::Bootstrap { config, respond }, rt);
            }
            Command::BuildSnapshot => {
                if !self.engine.snapshot_in_progress && self.last_applied > 0 {
                    self.engine.snapshot_in_progress = true;
                    let _ = rt.sm_tx.try_send(SmJob::BuildSnapshot {
                        fallback_ballot: self.engine.state.promised,
                    });
                }
            }
            Command::Propose { .. } | Command::ReadIndex { .. } => {}
        }
    }

    fn handle_worker_event<R: openpaxos_types::LogReader<C>>(
        &mut self,
        ev: WorkerEvent<C>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        match ev {
            WorkerEvent::DeferredSend(msgs) => {
                for (to, msg) in msgs {
                    if !rt.send_nonblocking(to, msg) {
                        self.metrics.outbound_dropped_total += 1;
                    }
                }
            }
            WorkerEvent::WalStats {
                write_us,
                coalesced_ops,
            } => {
                self.metrics.wal_write_count += 1;
                self.metrics.wal_write_us_total =
                    self.metrics.wal_write_us_total.saturating_add(write_us);
                self.metrics.wal_coalesced_ops_total = self
                    .metrics
                    .wal_coalesced_ops_total
                    .saturating_add(coalesced_ops);
                tracing::debug!(
                    node_id = %self.engine.node_id,
                    wal_write_us = write_us,
                    coalesced_ops,
                    "wal write completed"
                );
            }
            WorkerEvent::IoFailure(err) => {
                tracing::error!(
                    node_id = %self.engine.node_id,
                    error = %err,
                    "openpaxos worker io failure"
                );
                let mut acts = Vec::new();
                self.engine.on_io_failure(err, &mut acts);
                self.execute_actions(acts, rt);
                self.publish();
            }
            WorkerEvent::Engine(ev) => {
                let ev = *ev;
                match &ev {
                    Event::LogWritten { result: Err(_), .. } => self.log_cache.invalidate(),
                    Event::Applied { upto, .. } => {
                        self.last_applied = self.last_applied.max(*upto);
                    }
                    Event::SnapshotBuilt {
                        meta,
                        result: Ok(()),
                        ..
                    } => {
                        self.metrics.snapshots_built += 1;
                        tracing::info!(
                            node_id = %self.engine.node_id,
                            last_index = meta.last_index,
                            snapshot_id = %meta.snapshot_id,
                            "snapshot built"
                        );
                    }
                    Event::SnapshotInstalled {
                        meta,
                        result: Ok(()),
                    } => {
                        self.last_applied = self.last_applied.max(meta.last_index);
                        self.metrics.snapshots_installed += 1;
                        self.log_cache.invalidate();
                        tracing::info!(
                            node_id = %self.engine.node_id,
                            last_index = meta.last_index,
                            snapshot_id = %meta.snapshot_id,
                            "snapshot installed"
                        );
                    }
                    _ => {}
                }
                self.handle_event(ev, rt);
            }
        }
    }

    fn handle_event<R: openpaxos_types::LogReader<C>>(
        &mut self,
        ev: Event<C>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        tracing::trace!(node_id = %self.engine.node_id, event = ?ev, "engine handle event");
        let acts = self.engine.handle(ev);
        self.publish();
        if tracing::enabled!(tracing::Level::TRACE) {
            for act in &acts {
                tracing::trace!(node_id = %self.engine.node_id, action = ?act, "engine action");
            }
        }
        self.execute_actions(acts, rt);
    }

    /// 非阻塞地派发引擎产出的全部动作到对应并发 worker。
    fn execute_actions<R: openpaxos_types::LogReader<C>>(
        &mut self,
        acts: Vec<Action<C>>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        // 安全约束（R7）：若本批包含 `Promised`/`Truncated`/`Bootstrapped` 日志写，
        // 后续紧跟的 `Net` 消息（如 `Promise`）必须挂到该日志写成功后才发送。
        let mut iter = acts.into_iter().peekable();
        while let Some(act) = iter.next() {
            match act {
                Action::Log(op) => {
                    self.log_cache.apply_batch(&op.batch);
                    let mut deferred_net = Vec::new();
                    if matches!(
                        op.io.purpose,
                        IoPurpose::Promised | IoPurpose::Truncated | IoPurpose::Bootstrapped
                    ) {
                        while let Some(Action::Net(_)) = iter.peek() {
                            if let Some(Action::Net(NetOp::Send { to, msg })) = iter.next() {
                                deferred_net.push((to, msg));
                            }
                        }
                    }
                    let fallback_state = self.fallback_log_state();
                    let _ = rt.log_tx.try_send(LogJob::Write(Box::new(LogWriteJob {
                        batch: op.batch,
                        io: op.io,
                        deferred_net,
                        fallback_state,
                    })));
                }
                Action::Purge(op) => {
                    self.log_cache.apply_batch(&openpaxos_types::LogBatch {
                        purge_upto: Some(op.upto),
                        ..Default::default()
                    });
                    let _ = rt.log_tx.try_send(LogJob::Purge { upto: op.upto });
                }
                Action::Net(NetOp::Send { to, msg }) => {
                    if matches!(msg, Message::InstallSnapshotChunk { .. }) {
                        self.metrics.snapshot_chunks_sent += 1;
                    }
                    if !rt.send_nonblocking(to, msg) {
                        self.metrics.outbound_dropped_total += 1;
                    }
                }
                Action::Sm(op) => self.dispatch_sm(op, rt),
                Action::Timer(op) => self.run_timer(&op),
                Action::Respond(op) => Self::respond(op),
            }
        }
    }

    fn dispatch_sm<R: openpaxos_types::LogReader<C>>(
        &mut self,
        op: SmOp<C>,
        rt: &mut RuntimeIo<C, N, R>,
    ) {
        match op {
            SmOp::Apply { upto } => {
                let _ = rt.sm_tx.try_send(SmJob::Apply {
                    upto,
                    first_index: self.engine.state.first_index,
                });
            }
            SmOp::BuildSnapshot => {
                let _ = rt.sm_tx.try_send(SmJob::BuildSnapshot {
                    fallback_ballot: self.engine.state.promised,
                });
            }
            SmOp::ReadSnapshot { to } => {
                let _ = rt.sm_tx.try_send(SmJob::ReadSnapshot {
                    to,
                    fallback_ballot: self.engine.state.promised,
                });
            }
            SmOp::InstallSnapshot { meta, data } => {
                let _ = rt.sm_tx.try_send(SmJob::InstallSnapshot { meta, data });
            }
            SmOp::ReadLogAndSend {
                to,
                from,
                upto,
                ballot,
                purpose,
            } => {
                // 热路径：先查内存热日志缓存，命中则零磁盘读直接投递 peer 队列！
                if let Some(entries) = self.log_cache.get_range(from, upto) {
                    self.metrics.log_cache_hits += 1;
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
                    if !rt.send_nonblocking(to, msg) {
                        self.metrics.outbound_dropped_total += 1;
                    }
                } else {
                    // 冷路径：落后 follower 追历史日志，交给后台任务异步读盘。
                    self.metrics.log_cache_misses += 1;
                    let peer_tx = rt.peer_sender(to);
                    spawn_cold_read(
                        rt.reader.clone(),
                        peer_tx,
                        rt.io_tx.clone(),
                        ColdReadRequest {
                            from,
                            upto,
                            ballot,
                            purpose,
                        },
                        rt.durable_rx.clone(),
                    );
                }
            }
        }
    }

    fn fallback_log_state(&self) -> LogState<C> {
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

    fn run_timer(&mut self, op: &TimerOp<C>) {
        match op {
            TimerOp::Reset { kind, deadline } => {
                self.timers.insert(*kind, *deadline);
            }
            TimerOp::Cancel { kind } => {
                self.timers.remove(kind);
            }
        }
    }

    fn respond(op: RespondOp<C>) {
        match op {
            RespondOp::Write { result, respond } => respond.send(Ok(result)),
            RespondOp::Read { state, respond } => respond.send(Ok(state)),
            RespondOp::Membership { index, respond } => {
                let _ = index;
                respond.send(Ok(()));
            }
        }
    }
}

/// 运行期 I/O 句柄集合（全部非阻塞通道，由 `Core::run` 持有）。
struct RuntimeIo<C: PaxosTypeConfig, N, R> {
    net: Arc<N>,
    reader: R,
    peers: BTreeMap<NodeIdOf<C>, PeerSender<C>>,
    log_tx: mpsc::Sender<LogJob<C>>,
    sm_tx: mpsc::Sender<SmJob<C>>,
    io_tx: mpsc::UnboundedSender<WorkerEvent<C>>,
    durable_rx: watch::Receiver<LogIndex>,
    shutdown: watch::Receiver<bool>,
}

impl<C, N, R> RuntimeIo<C, N, R>
where
    C: PaxosTypeConfig,
    N: Network<C>,
{
    fn peer_sender(&mut self, to: NodeIdOf<C>) -> PeerSender<C> {
        if let Some(tx) = self.peers.get(&to)
            && !tx.is_closed()
        {
            return tx.clone();
        }
        let (ctrl_tx, ctrl_rx) = mpsc::channel::<Message<C>>(PEER_CTRL_QUEUE_CAPACITY);
        let (data_tx, data_rx) = mpsc::channel::<Message<C>>(PEER_QUEUE_CAPACITY);
        spawn_peer_worker(
            Arc::clone(&self.net),
            to,
            ctrl_rx,
            data_rx,
            self.shutdown.clone(),
        );
        let sender = PeerSender { ctrl_tx, data_tx };
        self.peers.insert(to, sender.clone());
        sender
    }

    /// 100% 同步非阻塞投递：控制面优先于数据面，不克隆消息、不等待建连、队列满即丢（T1）。
    fn send_nonblocking(&mut self, to: NodeIdOf<C>, msg: Message<C>) -> bool {
        let tx = self.peer_sender(to);
        tx.try_send(msg)
    }
}
