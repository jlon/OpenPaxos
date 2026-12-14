//! `MultiPaxos<G, C>` 类型擦除、可自由克隆的多共识组宿主门面。

use crate::config::MultiConfig;
use crate::metrics::{GroupView, HostMetrics, HostMetricsSnapshot};
use crate::router::PeerRouter;
use crate::shard::{ShardIoEvent, ShardMsg, spawn_shard, spawn_shared_log_worker};
use crate::traits::{
    GroupId, MultiLogStore, MultiNetwork, MultiNetworkListener, MultiStateMachine,
};
use openpaxos_types::{
    ClientWriteError, ClusterConfig, CmdOf, Config, InitializeError, IoError, LogIndex, NodeIdOf,
    NodeOf, PaxosTypeConfig, ReadState, RespondError, RespondWhen, WriteResult,
};
use std::collections::{BTreeMap, HashMap};
use std::hash::Hasher;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, mpsc, oneshot, watch};

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_OP_TIMEOUT: Duration = Duration::from_secs(10);

/// `MultiPaxos` 宿主级错误（补充组不存在、超时与协议错误）。
#[derive(Debug)]
pub enum MultiError<G: GroupId, C: PaxosTypeConfig> {
    /// 目标共识组未在本节点注册。
    GroupNotFound(G),
    /// 协议层写/读错误。
    Client(ClientWriteError<C>),
    /// 宿主已关闭。
    Shutdown,
}

impl<G: GroupId, C: PaxosTypeConfig> std::fmt::Display for MultiError<G, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GroupNotFound(g) => write!(f, "consensus group {g} not found on this host"),
            Self::Client(e) => write!(f, "{e}"),
            Self::Shutdown => f.write_str("multi-paxos host is shut down"),
        }
    }
}

impl<G: GroupId, C: PaxosTypeConfig> std::error::Error for MultiError<G, C> {}

fn shard_index<G: GroupId>(group: G, num_shards: usize) -> usize {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    group.hash(&mut h);
    #[allow(clippy::cast_possible_truncation)]
    let idx = (h.finish() as usize) % num_shards;
    idx
}

struct MultiInner<G: GroupId, C: PaxosTypeConfig> {
    node_id: NodeIdOf<C>,
    shards: Vec<mpsc::Sender<ShardMsg<G, C>>>,
    views: RwLock<HashMap<G, watch::Receiver<GroupView<C>>>>,
    metrics: Arc<HostMetrics>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Drop for MultiInner<G, C> {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

/// 单进程托管任意数量共识组的多分片宿主句柄（类型擦除、可廉价 `Clone`）。
pub struct MultiPaxos<G: GroupId, C: PaxosTypeConfig> {
    inner: Arc<MultiInner<G, C>>,
}

impl<G: GroupId, C: PaxosTypeConfig> Clone for MultiPaxos<G, C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<G, C> MultiPaxos<G, C>
where
    G: GroupId,
    C: PaxosTypeConfig<Instant = Instant>,
{
    /// 启动一个 Multi-Paxos-Group 宿主节点。
    ///
    /// 启动固定数量 `config.num_shards` 个分片调度器、1 个节点级多路复用入站监听任务与共享出站路由器。
    ///
    /// # Errors
    /// 配置非法或 `net.listen()` 失败时返回 [`IoError`]。
    pub async fn start<L, S, N>(
        node_id: NodeIdOf<C>,
        config: MultiConfig,
        store: L,
        sm: S,
        net: N,
    ) -> Result<Self, IoError>
    where
        L: MultiLogStore<G, C>,
        S: MultiStateMachine<G, C>,
        N: MultiNetwork<G, C>,
    {
        config
            .validate()
            .map_err(|msg| IoError::Storage(msg.into()))?;

        let store = Arc::new(store);
        let sm = Arc::new(sm);
        let net = Arc::new(net);
        let metrics = Arc::new(HostMetrics::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let router = Arc::new(PeerRouter::new(
            Arc::clone(&net),
            config.peer_channel_cap,
            shutdown_rx.clone(),
            Arc::clone(&metrics),
        ));

        let (log_tx, log_rx) =
            mpsc::channel(config.shard_channel_cap.saturating_mul(config.num_shards));
        let mut shard_txs = Vec::with_capacity(config.num_shards);
        let mut shard_io_txs = Vec::with_capacity(config.num_shards);
        let mut tasks = Vec::with_capacity(config.num_shards + 2);

        for shard_idx in 0..config.num_shards {
            let (tx, rx) = mpsc::channel(config.shard_channel_cap);
            let (io_tx, io_rx) = mpsc::unbounded_channel::<ShardIoEvent<G, C>>();
            shard_io_txs.push(io_tx.clone());
            let handle = spawn_shard(
                shard_idx,
                node_id,
                config.clone(),
                Arc::clone(&store),
                Arc::clone(&sm),
                Arc::clone(&router),
                log_tx.clone(),
                rx,
                io_tx,
                io_rx,
                Arc::clone(&metrics),
                shutdown_rx.clone(),
            );
            shard_txs.push(tx);
            tasks.push(handle);
        }

        // 节点级共享跨分片/跨组 WAL 落盘任务：所有分片共享单次 `write_multi` + 单次 `fsync`。
        let log_task = spawn_shared_log_worker(
            Arc::clone(&store),
            Arc::clone(&router),
            log_rx,
            shard_io_txs,
            Arc::clone(&metrics),
            shutdown_rx.clone(),
        );
        tasks.push(log_task);

        // 节点级唯一多路复用入站监听任务：按 `shard_index(group)` 分发到对应分片。
        let mut listener = net.listen().await?;
        let inbound_shards = shard_txs.clone();
        let mut inbound_shutdown = shutdown_rx;
        let inbound_task = tokio::spawn(async move {
            let n = inbound_shards.len();
            loop {
                let item = tokio::select! {
                    biased;
                    _ = inbound_shutdown.changed() => {
                        if *inbound_shutdown.borrow() {
                            break;
                        }
                        continue;
                    }
                    r = listener.recv() => match r {
                        Ok(item) => item,
                        Err(_) => break,
                    }
                };
                let (from, group, msg) = item;
                let tx = &inbound_shards[shard_index(group, n)];
                let _ = tx.try_send(ShardMsg::Net { from, group, msg });
            }
        });
        tasks.push(inbound_task);

        Ok(Self {
            inner: Arc::new(MultiInner {
                node_id,
                shards: shard_txs,
                views: RwLock::new(HashMap::new()),
                metrics,
                shutdown_tx,
                tasks: Mutex::new(tasks),
            }),
        })
    }

    /// 本节点 id。
    #[must_use]
    pub fn node_id(&self) -> NodeIdOf<C> {
        self.inner.node_id
    }

    fn shard_for(&self, group: G) -> &mpsc::Sender<ShardMsg<G, C>> {
        &self.inner.shards[shard_index(group, self.inner.shards.len())]
    }

    /// 动态添加并恢复一个共识组（幂等：已存在直接返回）。
    ///
    /// # Errors
    /// 配置非法、存储/状态机恢复失败或宿主已停机时返回 [`IoError`]。
    pub async fn add_group(&self, group: G, config: Config) -> Result<(), IoError> {
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::AddGroup {
                group,
                config,
                reply: tx,
            })
            .await
            .map_err(|_| IoError::Storage("multi-paxos host shut down".into()))?;
        let view_rx = rx
            .await
            .map_err(|_| IoError::Storage("shard closed".into()))??;
        self.inner
            .views
            .write()
            .expect("views lock")
            .insert(group, view_rx);
        Ok(())
    }

    /// 动态添加并用成员表自举一个全新共识组。
    ///
    /// # Errors
    /// 组添加或自举失败时返回错误。
    pub async fn add_and_initialize_group(
        &self,
        group: G,
        config: Config,
        members: BTreeMap<NodeIdOf<C>, NodeOf<C>>,
    ) -> Result<LogIndex, InitializeError> {
        self.add_group(group, config)
            .await
            .map_err(|_| InitializeError::Shutdown)?;
        self.initialize_group(group, members).await
    }

    /// 对已添加的空组执行自举（读写多数派）。
    ///
    /// # Errors
    /// 组已初始化、成员表为空或宿主停机时返回 [`InitializeError`]。
    pub async fn initialize_group(
        &self,
        group: G,
        members: BTreeMap<NodeIdOf<C>, NodeOf<C>>,
    ) -> Result<LogIndex, InitializeError> {
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::Initialize {
                group,
                members,
                reply: tx,
            })
            .await
            .map_err(|_| InitializeError::Shutdown)?;
        rx.await.map_err(|_| InitializeError::Shutdown)?
    }

    /// 对已添加的空组执行自定义读写仲裁自举。
    ///
    /// # Errors
    /// 同 [`Self::initialize_group`]。
    pub async fn bootstrap_group(
        &self,
        group: G,
        config: ClusterConfig<C>,
    ) -> Result<LogIndex, InitializeError> {
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::Bootstrap {
                group,
                config,
                reply: tx,
            })
            .await
            .map_err(|_| InitializeError::Shutdown)?;
        rx.await.map_err(|_| InitializeError::Shutdown)?
    }

    /// 动态移除一个共识组并清理其本地存储/状态机数据。
    ///
    /// # Errors
    /// 底层清理失败或宿主已关闭时返回 [`IoError`]。
    pub async fn remove_group(&self, group: G) -> Result<(), IoError> {
        self.inner.views.write().expect("views lock").remove(&group);
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::RemoveGroup { group, reply: tx })
            .await
            .map_err(|_| IoError::Storage("multi-paxos host shut down".into()))?;
        rx.await
            .map_err(|_| IoError::Storage("shard closed".into()))?
    }

    /// 向指定共识组写入单条命令。
    ///
    /// # Errors
    /// 组不存在、非 leader、超时或宿主关闭时返回 [`MultiError`]。
    pub async fn client_write_one(
        &self,
        group: G,
        command: CmdOf<C>,
        when: RespondWhen,
    ) -> Result<WriteResult<C>, MultiError<G, C>> {
        self.client_write(group, vec![command], when).await
    }

    /// 向指定共识组写入一批命令（自动参与组内及跨组 Group Commit）。
    ///
    /// # Errors
    /// 同 [`Self::client_write_with_timeout`]。
    pub async fn client_write(
        &self,
        group: G,
        commands: Vec<CmdOf<C>>,
        when: RespondWhen,
    ) -> Result<WriteResult<C>, MultiError<G, C>> {
        self.client_write_with_timeout(group, commands, when, DEFAULT_OP_TIMEOUT)
            .await
    }

    /// 向指定共识组写入一批命令，指定超时时间。
    ///
    /// # Errors
    /// 组未注册返回 `GroupNotFound`，超时返回 `Client(Timeout)`，非 leader 返回 `Client(ForwardToLeader)`。
    pub async fn client_write_with_timeout(
        &self,
        group: G,
        commands: Vec<CmdOf<C>>,
        when: RespondWhen,
        timeout: Duration,
    ) -> Result<WriteResult<C>, MultiError<G, C>> {
        if !self.has_group(group) {
            return Err(MultiError::GroupNotFound(group));
        }
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::Propose {
                group,
                entries: commands,
                when,
                reply: tx,
            })
            .await
            .map_err(|_| MultiError::Shutdown)?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(r))) => Ok(r),
            Ok(Ok(Err(e))) => Err(MultiError::Client(e)),
            Ok(Err(_)) => Err(MultiError::Client(ClientWriteError::Respond(
                RespondError::Shutdown,
            ))),
            Err(_) => Err(MultiError::Client(ClientWriteError::Timeout)),
        }
    }

    /// 在指定共识组执行线性一致读。
    ///
    /// # Errors
    /// 同 [`Self::client_write_with_timeout`]。
    pub async fn read_index(&self, group: G) -> Result<ReadState<C>, MultiError<G, C>> {
        self.read_index_with_timeout(group, DEFAULT_OP_TIMEOUT)
            .await
    }

    /// 在指定共识组执行带超时的线性一致读。
    ///
    /// # Errors
    /// 同 [`Self::client_write_with_timeout`]。
    pub async fn read_index_with_timeout(
        &self,
        group: G,
        timeout: Duration,
    ) -> Result<ReadState<C>, MultiError<G, C>> {
        if !self.has_group(group) {
            return Err(MultiError::GroupNotFound(group));
        }
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::ReadIndex { group, reply: tx })
            .await
            .map_err(|_| MultiError::Shutdown)?;
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(r))) => Ok(r),
            Ok(Ok(Err(e))) => Err(MultiError::Client(e)),
            Ok(Err(_)) => Err(MultiError::Client(ClientWriteError::Respond(
                RespondError::Shutdown,
            ))),
            Err(_) => Err(MultiError::Client(ClientWriteError::Timeout)),
        }
    }

    /// 变更指定共识组成员。
    ///
    /// # Errors
    /// 同 [`Self::client_write`]。
    pub async fn change_membership(
        &self,
        group: G,
        goal: ClusterConfig<C>,
    ) -> Result<(), MultiError<G, C>> {
        if !self.has_group(group) {
            return Err(MultiError::GroupNotFound(group));
        }
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::ChangeMembership {
                group,
                goal,
                reply: tx,
            })
            .await
            .map_err(|_| MultiError::Shutdown)?;
        rx.await
            .map_err(|_| MultiError::Shutdown)?
            .map_err(MultiError::Client)
    }

    /// 将指定共识组的 leader 优雅转让给目标 voter。
    ///
    /// # Errors
    /// 同 [`Self::client_write`]。
    pub async fn transfer_leader(
        &self,
        group: G,
        target: NodeIdOf<C>,
    ) -> Result<(), MultiError<G, C>> {
        if !self.has_group(group) {
            return Err(MultiError::GroupNotFound(group));
        }
        let (tx, rx) = oneshot::channel();
        self.shard_for(group)
            .send(ShardMsg::TransferLeader {
                group,
                target,
                reply: tx,
            })
            .await
            .map_err(|_| MultiError::Shutdown)?;
        rx.await
            .map_err(|_| MultiError::Shutdown)?
            .map_err(MultiError::Client)
    }

    /// 主动唤醒一个处于休眠态的共识组（例如外部健康检查或故障切换探测）。
    pub async fn wake_group(&self, group: G) {
        let _ = self.shard_for(group).send(ShardMsg::Wake { group }).await;
    }

    /// 是否托管了指定组。
    #[must_use]
    pub fn has_group(&self, group: G) -> bool {
        self.inner
            .views
            .read()
            .expect("views lock")
            .contains_key(&group)
    }

    /// 当前托管的全部组 id 列表。
    #[must_use]
    pub fn groups(&self) -> Vec<G> {
        self.inner
            .views
            .read()
            .expect("views lock")
            .keys()
            .copied()
            .collect()
    }

    /// 无锁获取指定组的只读视图。
    #[must_use]
    pub fn group_view(&self, group: G) -> Option<GroupView<C>> {
        self.inner
            .views
            .read()
            .expect("views lock")
            .get(&group)
            .map(|rx| rx.borrow().clone())
    }

    /// 订阅指定组的状态变化（事件驱动等待选主或水位推进）。
    #[must_use]
    pub fn watch_group_view(&self, group: G) -> Option<watch::Receiver<GroupView<C>>> {
        self.inner
            .views
            .read()
            .expect("views lock")
            .get(&group)
            .cloned()
    }

    /// 无锁获取宿主机全局运行指标快照。
    #[must_use]
    pub fn metrics(&self) -> HostMetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    /// 幂等优雅停机，等待所有分片 worker 与监听任务退出。
    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
        let handles = std::mem::take(&mut *self.inner.tasks.lock().await);
        for mut h in handles {
            if tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut h)
                .await
                .is_err()
            {
                h.abort();
            }
        }
    }
}
