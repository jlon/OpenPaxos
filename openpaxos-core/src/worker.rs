//! 异步 I/O 工作任务与内存热日志缓存。
//!
//! 职责拆分（SOLID）：
//! - [`LogCache`]：有界内存热缓存，让正常复制路径零磁盘读；
//! - [`spawn_log_worker`]：独占 `LogStore`，严格 FIFO 串行落盘，并将结果回灌主循环；
//! - [`spawn_sm_worker`]：独占 `StateMachine`，与共识并发 apply，并真正异步 `spawn` 快照构建与安装；
//! - [`spawn_peer_worker`]：每目标节点独立任务，内部异步建连与退避重连，绝不阻塞主循环。

use crate::io::{AppliedGap, SnapshotDecodeError};
use bincode::Options as _;
use openpaxos_engine::{Event, ReadPurpose};
use openpaxos_types::{
    IoError, LogBatch, LogIndex, LogIoId, LogReader, LogState, LogStore, Message, Network,
    NetworkClient, NodeIdOf, PaxosTypeConfig, Snapshot, SnapshotMeta, StateMachine, StoredEntry,
};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

/// 双车道 peer 发送句柄：控制面（心跳/选举/读探针）严格优先于数据面（日志复制/快照分片），
/// 既防止大快照阻塞心跳引发误选主，又保持全部日志复制消息严格 FIFO（T1）。
pub(crate) struct PeerSender<C: PaxosTypeConfig> {
    pub(crate) ctrl_tx: mpsc::Sender<Message<C>>,
    pub(crate) data_tx: mpsc::Sender<Message<C>>,
}

impl<C: PaxosTypeConfig> Clone for PeerSender<C> {
    fn clone(&self) -> Self {
        Self {
            ctrl_tx: self.ctrl_tx.clone(),
            data_tx: self.data_tx.clone(),
        }
    }
}

impl<C: PaxosTypeConfig> PeerSender<C> {
    pub(crate) fn is_closed(&self) -> bool {
        self.ctrl_tx.is_closed() || self.data_tx.is_closed()
    }

    pub(crate) fn try_send(&self, msg: Message<C>) -> bool {
        if is_control_message(&msg) {
            self.ctrl_tx.try_send(msg).is_ok()
        } else {
            self.data_tx.try_send(msg).is_ok()
        }
    }

    pub(crate) fn try_send_data(&self, msg: Message<C>) -> bool {
        self.data_tx.try_send(msg).is_ok()
    }
}

/// 判定消息是否属于控制面（延迟敏感、体积极小，且与数据面乱序不影响安全不变量 I1-I6）。
fn is_control_message<C: PaxosTypeConfig>(msg: &Message<C>) -> bool {
    matches!(
        msg,
        Message::Heartbeat { .. }
            | Message::HeartbeatAck { .. }
            | Message::PreVote { .. }
            | Message::PreVoteResp { .. }
            | Message::Prepare { .. }
            | Message::Promise { .. }
            | Message::TimeoutNow { .. }
            | Message::ReadProbe { .. }
            | Message::ReadProbeAck { .. }
    )
}

/// 快照反序列化安全上限（512 MiB），防止畸形网络载荷触发 OOM。
const MAX_SNAPSHOT_BYTES: u64 = 512 * 1024 * 1024;
/// 建连超时（只在 `PeerWorker` 内部生效，绝不阻塞 `Core` 主循环）。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 单次网络发送超时，防止僵死 TCP 连接无限挂住 peer writer。
const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// 回灌给 `Core` 主循环的内部 I/O 事件。
pub(crate) enum WorkerEvent<C: PaxosTypeConfig> {
    /// 引擎事件（装箱以缩小枚举体积，减少通道拷贝开销）。
    Engine(Box<Event<C>>),
    /// 落盘成功后才能发送的依赖网络消息（如 `Promise`）。
    DeferredSend(Vec<(NodeIdOf<C>, Message<C>)>),
    /// 一次物理 `LogStore::write`（含 fsync）的耗时与 WAL 合并批数指标。
    WalStats { write_us: u64, coalesced_ops: u64 },
    /// 不可归入具体引擎事件的结构性 I/O 错误。
    IoFailure(IoError),
}

/// 原子批写入任务载荷。
pub(crate) struct LogWriteJob<C: PaxosTypeConfig> {
    pub(crate) batch: LogBatch<C>,
    pub(crate) io: LogIoId<C>,
    pub(crate) deferred_net: Vec<(NodeIdOf<C>, Message<C>)>,
    pub(crate) fallback_state: LogState<C>,
}

/// 发往 `LogWorker` 的串行任务。
pub(crate) enum LogJob<C: PaxosTypeConfig> {
    /// 原子批写入（装箱避免拉大 `Purge` 变体）。
    Write(Box<LogWriteJob<C>>),
    /// 日志压缩。
    Purge { upto: LogIndex },
}

/// 冷路径磁盘读取参数。
#[derive(Clone, Copy)]
pub(crate) struct ColdReadRequest<C: PaxosTypeConfig> {
    pub(crate) from: LogIndex,
    pub(crate) upto: LogIndex,
    pub(crate) ballot: openpaxos_types::BallotOf<C>,
    pub(crate) purpose: ReadPurpose,
}

/// 发往 `SmWorker` 的状态机任务。
pub(crate) enum SmJob<C: PaxosTypeConfig> {
    /// 应用已决定日志到 `upto`。
    Apply {
        upto: LogIndex,
        first_index: LogIndex,
    },
    /// 异步构建快照（`build_snapshot` 的 `'static` future 在独立任务中跑，不阻塞后续 `Apply`）。
    BuildSnapshot {
        fallback_ballot: openpaxos_types::BallotOf<C>,
    },
    /// 读取已有快照用于转发给落后 peer。
    ReadSnapshot {
        to: NodeIdOf<C>,
        fallback_ballot: openpaxos_types::BallotOf<C>,
    },
    /// 异步解码并安装快照。
    InstallSnapshot {
        meta: SnapshotMeta<C>,
        data: Arc<[u8]>,
    },
}

/// 内存热日志缓存：保存最近写入的连续条目，让主路径复制直接零磁盘读命中。
pub(crate) struct LogCache<C: PaxosTypeConfig> {
    entries: VecDeque<StoredEntry<C>>,
    max_entries: usize,
}

impl<C: PaxosTypeConfig> LogCache<C> {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(max_entries.min(4096)),
            max_entries: max_entries.max(64),
        }
    }

    /// 随 `LogBatch` 同步维护缓存视图。
    pub(crate) fn apply_batch(&mut self, batch: &LogBatch<C>) {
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
                    // 重叠或回绕：清掉冲突尾部再写入。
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
                    // 出现跳跃：清空旧段，从新起点重新缓存。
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

    /// 写盘失败时清空缓存，下次复制回退到 `LogReader` 读取磁盘真相。
    pub(crate) fn invalidate(&mut self) {
        self.entries.clear();
    }

    /// 若 `[from, upto]` 完整命中缓存，直接切片返回，零磁盘 I/O。
    pub(crate) fn get_range(&self, from: LogIndex, upto: LogIndex) -> Option<Vec<StoredEntry<C>>> {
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

/// 判断后继日志写能否与当前批次安全合并为单次落盘（WAL Group Commit）。
///
/// 仅合并同一 `ballot` 下不含截断/压缩的连续 `Appended` / `Decided` 写，
/// 保持截断、压缩、投票承诺等状态转换屏障的严格边界。
fn can_coalesce_log<C: PaxosTypeConfig>(
    merged: &LogBatch<C>,
    base_io: &LogIoId<C>,
    next: &LogWriteJob<C>,
) -> bool {
    use openpaxos_types::IoPurpose;
    if merged.truncate_from.is_some()
        || merged.purge_upto.is_some()
        || next.batch.truncate_from.is_some()
        || next.batch.purge_upto.is_some()
    {
        return false;
    }
    if next.io.ballot != base_io.ballot {
        return false;
    }
    if !matches!(base_io.purpose, IoPurpose::Appended | IoPurpose::Decided)
        || !matches!(next.io.purpose, IoPurpose::Appended | IoPurpose::Decided)
    {
        return false;
    }
    if let (Some(prev_last), Some(next_first)) = (merged.entries.last(), next.batch.entries.first())
        && next_first.index != prev_last.index + 1
    {
        return false;
    }
    true
}

fn merge_log_batch<C: PaxosTypeConfig>(dst: &mut LogBatch<C>, src: LogBatch<C>) {
    dst.entries.extend(src.entries);
    if let Some(p) = src.promised {
        dst.promised = Some(dst.promised.map_or(p, |cur| cur.max(p)));
    }
    if let Some(a) = src.accepted_ballot {
        dst.accepted_ballot = Some(dst.accepted_ballot.map_or(a, |cur| cur.max(a)));
    }
    if let Some(d) = src.decided_idx {
        dst.decided_idx = Some(dst.decided_idx.map_or(d, |cur| cur.max(d)));
    }
}

/// 启动串行日志落盘任务（支持同 ballot 连续写与水位更新的 WAL Group Commit 合并）。
#[allow(clippy::too_many_lines)]
pub(crate) fn spawn_log_worker<C, L>(
    mut log: L,
    mut rx: mpsc::Receiver<LogJob<C>>,
    io_tx: mpsc::UnboundedSender<WorkerEvent<C>>,
    durable_tx: watch::Sender<LogIndex>,
    mut shutdown: watch::Receiver<bool>,
) where
    C: PaxosTypeConfig,
    L: LogStore<C>,
{
    tokio::spawn(async move {
        let mut pending: Option<LogJob<C>> = None;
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
                    job = rx.recv() => match job {
                        Some(j) => j,
                        None => break,
                    }
                }
            };
            match job {
                LogJob::Write(first) => {
                    let LogWriteJob {
                        mut batch,
                        io: first_io,
                        mut deferred_net,
                        fallback_state: first_fallback,
                    } = *first;
                    let mut completions = vec![(first_io, first_fallback)];

                    // 排空队列中可合并的连续写，将多次 fsync 合并为一次原子落盘。
                    while let Ok(next_job) = rx.try_recv() {
                        match next_job {
                            LogJob::Write(next)
                                if can_coalesce_log(&batch, &completions[0].0, &next) =>
                            {
                                let LogWriteJob {
                                    batch: next_batch,
                                    io: next_io,
                                    deferred_net: next_deferred,
                                    fallback_state: next_fallback,
                                } = *next;
                                merge_log_batch(&mut batch, next_batch);
                                deferred_net.extend(next_deferred);
                                completions.push((next_io, next_fallback));
                            }
                            other => {
                                pending = Some(other);
                                break;
                            }
                        }
                    }

                    let coalesced_ops = completions.len() as u64;
                    let t0 = std::time::Instant::now();
                    match log.write(batch).await {
                        Ok(state) => {
                            let write_us =
                                u64::try_from(t0.elapsed().as_micros()).unwrap_or(u64::MAX);
                            let _ = io_tx.send(WorkerEvent::WalStats {
                                write_us,
                                coalesced_ops,
                            });
                            let _ = durable_tx.send(state.last_index);
                            if !deferred_net.is_empty() {
                                let _ = io_tx.send(WorkerEvent::DeferredSend(deferred_net));
                            }
                            for (io, _) in completions {
                                let _ =
                                    io_tx.send(WorkerEvent::Engine(Box::new(Event::LogWritten {
                                        io,
                                        state: state.clone(),
                                        result: Ok(()),
                                    })));
                            }
                        }
                        Err(e) => {
                            let is_busy = matches!(e, IoError::Busy);
                            let err_msg = e.to_string();
                            let mut err_opt = Some(e);
                            for (io, fallback_state) in completions {
                                let result = Err(err_opt.take().unwrap_or_else(|| {
                                    if is_busy {
                                        IoError::Busy
                                    } else {
                                        IoError::Storage(err_msg.clone().into())
                                    }
                                }));
                                let _ =
                                    io_tx.send(WorkerEvent::Engine(Box::new(Event::LogWritten {
                                        io,
                                        state: fallback_state,
                                        result,
                                    })));
                            }
                        }
                    }
                }
                LogJob::Purge { upto } => {
                    let result = log
                        .write(LogBatch {
                            purge_upto: Some(upto),
                            ..LogBatch::default()
                        })
                        .await
                        .map(|_| ());
                    let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::LogPurged {
                        upto,
                        result,
                    })));
                }
            }
        }
    });
}

/// 启动状态机并发执行任务（支持 `Apply` 批合并与真正异步的 `BuildSnapshot`）。
#[allow(clippy::too_many_lines)]
pub(crate) fn spawn_sm_worker<C, S, R>(
    mut sm: S,
    reader: R,
    mut rx: mpsc::Receiver<SmJob<C>>,
    io_tx: mpsc::UnboundedSender<WorkerEvent<C>>,
    mut durable_rx: watch::Receiver<LogIndex>,
    mut shutdown: watch::Receiver<bool>,
) where
    C: PaxosTypeConfig,
    S: StateMachine<C>,
    S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
    R: LogReader<C>,
{
    tokio::spawn(async move {
        loop {
            let job = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                job = rx.recv() => match job {
                    Some(j) => j,
                    None => break,
                }
            };
            match job {
                SmJob::Apply {
                    mut upto,
                    mut first_index,
                } => {
                    // 合并队列中连续的 `Apply` 请求，一次性 apply 更大批次。
                    let mut deferred = None;
                    while let Ok(next) = rx.try_recv() {
                        match next {
                            SmJob::Apply {
                                upto: u2,
                                first_index: f2,
                            } => {
                                upto = upto.max(u2);
                                first_index = first_index.max(f2);
                            }
                            other => {
                                deferred = Some(other);
                                break;
                            }
                        }
                    }
                    run_apply(
                        &mut sm,
                        reader.clone(),
                        upto,
                        first_index,
                        &mut durable_rx,
                        &io_tx,
                    )
                    .await;
                    if let Some(other) = deferred {
                        run_sm_non_apply(&mut sm, other, &io_tx).await;
                    }
                }
                other => run_sm_non_apply(&mut sm, other, &io_tx).await,
            }
        }
    });
}

async fn run_apply<C, S, R>(
    sm: &mut S,
    reader: R,
    upto: LogIndex,
    first_index: LogIndex,
    durable_rx: &mut watch::Receiver<LogIndex>,
    io_tx: &mpsc::UnboundedSender<WorkerEvent<C>>,
) where
    C: PaxosTypeConfig,
    S: StateMachine<C>,
    R: LogReader<C>,
{
    let last_applied = match sm.applied_state().await {
        Ok(st) => st.last_applied,
        Err(e) => {
            let _ = io_tx.send(WorkerEvent::IoFailure(e));
            return;
        }
    };
    let gap_from = last_applied + 1;
    if gap_from < first_index {
        let _ = io_tx.send(WorkerEvent::IoFailure(IoError::Storage(Box::new(
            AppliedGap {
                last_applied,
                first_index,
            },
        ))));
        return;
    }
    if gap_from > upto {
        let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::Applied {
            upto: last_applied,
            results: Vec::new(),
        })));
        return;
    }
    // 等本地 `LogWorker` 把 `upto` 落盘后再读盘，避免从节点先确认时读到空洞。
    if *durable_rx.borrow() < upto && durable_rx.wait_for(|&idx| idx >= upto).await.is_err() {
        return;
    }
    match reader.entries(gap_from..upto + 1).await {
        Ok(entries) => {
            let reached = entries.last().map_or(last_applied, |e| e.index);
            match sm.apply(entries).await {
                Ok(results) => {
                    let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::Applied {
                        upto: reached,
                        results,
                    })));
                }
                Err(e) => {
                    let _ = io_tx.send(WorkerEvent::IoFailure(e));
                }
            }
        }
        Err(e) => {
            let _ = io_tx.send(WorkerEvent::IoFailure(e));
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn run_sm_non_apply<C, S>(
    sm: &mut S,
    job: SmJob<C>,
    io_tx: &mpsc::UnboundedSender<WorkerEvent<C>>,
) where
    C: PaxosTypeConfig,
    S: StateMachine<C>,
    S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
{
    match job {
        SmJob::Apply { .. } => {}
        SmJob::BuildSnapshot { fallback_ballot } => {
            // 真正利用 `+ 'static`：立刻取得不借用 `sm` 的 future，交给后台任务并发构建并在
            // `spawn_blocking` 中完成大快照序列化（带上限保护），`SmWorker` 随即继续执行下一批 `Apply`！
            let fut = sm.build_snapshot();
            let tx = io_tx.clone();
            tokio::spawn(async move {
                match fut.await {
                    Ok(snapshot) => {
                        let meta = snapshot.meta;
                        let data = snapshot.data;
                        let encoded = tokio::task::spawn_blocking(move || {
                            bincode::DefaultOptions::new()
                                .with_limit(MAX_SNAPSHOT_BYTES)
                                .serialize(&data)
                        })
                        .await;
                        match encoded {
                            Ok(Ok(bytes)) => {
                                let _ =
                                    tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotBuilt {
                                        meta,
                                        data: bytes.into(),
                                        result: Ok(()),
                                    })));
                            }
                            Ok(Err(e)) => {
                                let _ =
                                    tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotBuilt {
                                        meta,
                                        data: Vec::new().into(),
                                        result: Err(IoError::StateMachine(Box::new(
                                            SnapshotDecodeError(Arc::new(e)),
                                        ))),
                                    })));
                            }
                            Err(e) => {
                                let _ =
                                    tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotBuilt {
                                        meta,
                                        data: Vec::new().into(),
                                        result: Err(IoError::StateMachine(
                                            format!("snapshot encode task panicked: {e}").into(),
                                        )),
                                    })));
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotBuilt {
                            meta: SnapshotMeta {
                                last_index: 0,
                                last_ballot: fallback_ballot,
                                snapshot_id: String::new(),
                                config: None,
                            },
                            data: Vec::new().into(),
                            result: Err(e),
                        })));
                    }
                }
            });
        }
        SmJob::ReadSnapshot {
            to,
            fallback_ballot,
        } => match sm.current_snapshot().await {
            Ok(Some(snapshot)) => {
                // 把快照编码卸载到独立任务 + `spawn_blocking`，不阻塞 `SmWorker` 的正常 apply 循环。
                let tx = io_tx.clone();
                tokio::spawn(async move {
                    let meta = snapshot.meta;
                    let data = snapshot.data;
                    let encoded = tokio::task::spawn_blocking(move || {
                        bincode::DefaultOptions::new()
                            .with_limit(MAX_SNAPSHOT_BYTES)
                            .serialize(&data)
                    })
                    .await;
                    let payload = match encoded {
                        Ok(Ok(bytes)) => Some(bytes.into()),
                        _ => None,
                    };
                    let _ = tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotLoaded {
                        to,
                        meta,
                        data: payload,
                    })));
                });
            }
            Ok(None) => {
                let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotLoaded {
                    to,
                    meta: SnapshotMeta {
                        last_index: 0,
                        last_ballot: fallback_ballot,
                        snapshot_id: String::new(),
                        config: None,
                    },
                    data: None,
                })));
            }
            Err(e) => {
                let _ = io_tx.send(WorkerEvent::IoFailure(e));
            }
        },
        SmJob::InstallSnapshot { meta, data } => {
            // 将可能很重的大快照反序列化卸载到 `spawn_blocking`，避免阻塞 Tokio worker 线程。
            let decoded = tokio::task::spawn_blocking(move || {
                bincode::DefaultOptions::new()
                    .with_limit(MAX_SNAPSHOT_BYTES)
                    .deserialize::<S::SnapshotData>(&data)
            })
            .await;
            let payload = match decoded {
                Ok(Ok(d)) => d,
                Ok(Err(e)) => {
                    let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotInstalled {
                        meta,
                        result: Err(IoError::Storage(Box::new(SnapshotDecodeError(Arc::new(e))))),
                    })));
                    return;
                }
                Err(e) => {
                    let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotInstalled {
                        meta,
                        result: Err(IoError::Storage(
                            format!("snapshot decode task panicked: {e}").into(),
                        )),
                    })));
                    return;
                }
            };
            let snapshot = Snapshot {
                meta: meta.clone(),
                data: payload,
            };
            let result = sm.install_snapshot(snapshot).await;
            let _ = io_tx.send(WorkerEvent::Engine(Box::new(Event::SnapshotInstalled {
                meta,
                result,
            })));
        }
    }
}

/// 冷路径日志读取：缓存未命中时在后台任务读取磁盘并投递给目标 peer，绝不阻塞主循环。
pub(crate) fn spawn_cold_read<C, R>(
    reader: R,
    peer_tx: PeerSender<C>,
    io_tx: mpsc::UnboundedSender<WorkerEvent<C>>,
    req: ColdReadRequest<C>,
    mut durable_rx: watch::Receiver<LogIndex>,
) where
    C: PaxosTypeConfig,
    R: LogReader<C>,
{
    tokio::spawn(async move {
        let ColdReadRequest {
            from,
            upto,
            ballot,
            purpose,
        } = req;
        if *durable_rx.borrow() < upto && durable_rx.wait_for(|&idx| idx >= upto).await.is_err() {
            return;
        }
        match reader.entries(from..upto + 1).await {
            Ok(entries) => {
                if entries.is_empty() {
                    return;
                }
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
                let _ = peer_tx.try_send_data(msg);
            }
            Err(e) => {
                let _ = io_tx.send(WorkerEvent::IoFailure(e));
            }
        }
    });
}

/// 每目标 peer 的独立双车道发送任务：控制面（心跳/选举/读探针）严格优先，数据面严格 FIFO（T1）。
pub(crate) fn spawn_peer_worker<C, N>(
    net: Arc<N>,
    target: NodeIdOf<C>,
    mut ctrl_rx: mpsc::Receiver<Message<C>>,
    mut data_rx: mpsc::Receiver<Message<C>>,
    mut shutdown: watch::Receiver<bool>,
) where
    C: PaxosTypeConfig,
    N: Network<C>,
{
    tokio::spawn(async move {
        let mut client: Option<N::Client> = None;
        let mut backoff = Duration::from_millis(10);
        loop {
            let msg = tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                ctrl = ctrl_rx.recv() => match ctrl {
                    Some(m) => m,
                    None => break,
                },
                data = data_rx.recv() => match data {
                    Some(m) => m,
                    None => break,
                }
            };
            if client.is_none() {
                if let Ok(Ok(c)) = tokio::time::timeout(CONNECT_TIMEOUT, net.client(target)).await {
                    client = Some(c);
                    backoff = Duration::from_millis(10);
                } else {
                    // 建连失败：丢弃当前消息（T1 at-most-once，靠心跳重发）并退避。
                    tokio::select! {
                        () = tokio::time::sleep(backoff) => {}
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                break;
                            }
                        }
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(1));
                    continue;
                }
            }
            if let Some(c) = client.as_mut() {
                match tokio::time::timeout(SEND_TIMEOUT, c.send(msg)).await {
                    Ok(Ok(())) => {}
                    _ => {
                        // 发送失败或超时：断开连接，下次消息时重连。
                        client = None;
                    }
                }
            }
        }
    });
}
