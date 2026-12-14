//! `OpenPaxos` 的使用者入口：一个类型擦除、可自由克隆的 [`Paxos<C>`] 结构体管理一个节点。
//!
//! 职责：
//! 1. **启动校验与恢复**：校验 [`Config::validate`]，先对齐 `LogStore::state()` 与
//!    `StateMachine::applied_state()`，再构造 `Engine` 与并发 `Core`。
//! 2. **类型擦除与可克隆**：`L`/`S`/`N` 在启动时移交后台并发任务，[`Paxos<C>`] 只保留
//!    单一类型参数 `C` 并实现 `Clone`，可直接放进 HTTP/gRPC handler 与业务服务状态。
//! 3. **真实超时与错误映射**：`RespondError::Dropped` 升级为
//!    [`ClientWriteError::ForwardToLeader`]；超时返回 [`ClientWriteError::Timeout`]。
//! 4. **幂等优雅关闭**：[`Paxos::shutdown`] 接受 `&self`，通过 `watch` 通道唤醒并等待任务退出。

#![deny(missing_docs)]

use openpaxos_core::{Command, Core, CoreHandle};
pub use openpaxos_core::{CoreMetrics, View};
use openpaxos_engine::Engine;
use openpaxos_types::{
    BothQuorums, ClientWriteError, ClusterConfig, CmdOf, Config, InitializeError, IoError,
    LogIndex, LogState, LogStore, Network, NodeIdOf, NodeOf, PaxosTypeConfig, QuorumRule,
    ReadState, RespondError, RespondWhen, Responder, StateMachine, WriteResult,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, watch};

/// 关闭时等待 core 收尾的最长时间。
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

struct PaxosInner<C: PaxosTypeConfig> {
    id: NodeIdOf<C>,
    handle: CoreHandle<C>,
    write_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl<C: PaxosTypeConfig> Drop for PaxosInner<C> {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
    }
}

/// 一个正在运行的节点句柄。
///
/// - **类型擦除**：只携带 `C: PaxosTypeConfig`，不被存储/状态机/网络具体类型污染。
/// - **可廉价克隆**：`Clone` 共享同一个底层节点，可自由跨任务、跨 handler 传递。
pub struct Paxos<C: PaxosTypeConfig> {
    inner: Arc<PaxosInner<C>>,
}

impl<C: PaxosTypeConfig> Clone for Paxos<C> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<C: PaxosTypeConfig> core::fmt::Debug for Paxos<C> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Paxos")
            .field("id", &self.inner.id)
            .field("view", &self.view())
            .finish()
    }
}

impl<C> Paxos<C>
where
    C: PaxosTypeConfig<Instant = std::time::Instant>,
{
    /// 恢复并启动一个使用系统单调时钟（`std::time::Instant`）的节点。
    ///
    /// # Errors
    /// 配置非法、日志或状态机恢复失败、或检测到 `AppliedGap` 时返回 [`IoError`]。
    pub async fn start<L, S, N>(
        id: NodeIdOf<C>,
        config: Config,
        log: L,
        sm: S,
        net: N,
    ) -> Result<Self, IoError>
    where
        L: LogStore<C>,
        S: StateMachine<C>,
        S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
        N: Network<C>,
    {
        Self::start_at(id, config, log, sm, net, std::time::Instant::now()).await
    }
}

impl<C: PaxosTypeConfig> Paxos<C> {
    /// 恢复并启动一个节点，显式指定时钟起点（自定义时钟或测试用）。
    ///
    /// # Errors
    /// 配置非法、`LogStore::state()` / `StateMachine::applied_state()` 失败、
    /// 或状态机落后于日志压缩水位时返回 [`IoError`]。
    #[allow(clippy::needless_pass_by_value)]
    pub async fn start_at<L, S, N>(
        id: NodeIdOf<C>,
        config: Config,
        mut log: L,
        mut sm: S,
        net: N,
        now: openpaxos_types::InstantOf<C>,
    ) -> Result<Self, IoError>
    where
        L: LogStore<C>,
        S: StateMachine<C>,
        S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
        N: Network<C>,
    {
        config
            .validate()
            .map_err(|msg| IoError::Storage(msg.into()))?;
        let state = log.state().await?;
        let applied = sm.applied_state().await?;
        let restored = openpaxos_engine::NodeState::restore_aligned(state, &applied)
            .map_err(|f| IoError::Storage(Box::new(f)))?;
        Ok(Self::start_restored(
            id, config, restored, log, sm, net, now,
        ))
    }

    /// 用已知的日志状态启动（测试或自定义恢复流程用）。
    ///
    /// # Panics
    /// 若 `config.validate()` 失败则 panic（生产路径请使用返回 `Result` 的 [`Self::start`] / [`Self::start_at`]）。
    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    pub fn start_with_state<L, S, N>(
        id: NodeIdOf<C>,
        config: Config,
        state: LogState<C>,
        log: L,
        sm: S,
        net: N,
        now: openpaxos_types::InstantOf<C>,
    ) -> Self
    where
        L: LogStore<C>,
        S: StateMachine<C>,
        S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
        N: Network<C>,
    {
        assert!(
            config.validate().is_ok(),
            "invalid openpaxos Config: {:?}",
            config.validate()
        );
        Self::start_restored(
            id,
            config,
            openpaxos_engine::NodeState::restore(state),
            log,
            sm,
            net,
            now,
        )
    }

    #[must_use]
    #[allow(clippy::needless_pass_by_value)]
    fn start_restored<L, S, N>(
        id: NodeIdOf<C>,
        config: Config,
        state: openpaxos_engine::NodeState<C>,
        log: L,
        sm: S,
        net: N,
        now: openpaxos_types::InstantOf<C>,
    ) -> Self
    where
        L: LogStore<C>,
        S: StateMachine<C>,
        S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned,
        N: Network<C>,
    {
        let priority = config.priority;
        let write_timeout = config.write_timeout;
        let api_channel_size = config.api_channel_size;
        let engine = Engine::new(id, config, state, now, priority);
        let (core, handle) = Core::new(engine, log, sm, net, api_channel_size);

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let core = core.with_shutdown_watch(shutdown_rx);
        let task = tokio::spawn(core.run());

        Self {
            inner: Arc::new(PaxosInner {
                id,
                handle,
                write_timeout,
                shutdown_tx,
                task: Mutex::new(Some(task)),
            }),
        }
    }

    /// 本节点 id。
    #[must_use]
    pub fn id(&self) -> NodeIdOf<C> {
        self.inner.id
    }

    /// 当前状态镜像与指标（无锁读取，不阻塞事件循环）。
    #[must_use]
    pub fn view(&self) -> View<C> {
        self.inner.handle.view()
    }

    /// 订阅节点状态变化（事件驱动等待选主/水位推进，无需轮询 sleep）。
    #[must_use]
    pub fn watch_view(&self) -> watch::Receiver<View<C>> {
        self.inner.handle.watch_view()
    }

    /// 当前累计运行指标快照。
    #[must_use]
    pub fn metrics(&self) -> CoreMetrics {
        self.view().metrics
    }

    /// 已知 leader 的 id。
    #[must_use]
    pub fn leader(&self) -> Option<NodeIdOf<C>> {
        self.view().leader
    }

    /// 本节点是否认为自己是可受理写的 leader。
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.view().accepting
    }

    fn map_response<T>(
        &self,
        res: Result<Result<T, RespondError>, tokio::sync::oneshot::error::RecvError>,
    ) -> Result<T, ClientWriteError<C>> {
        match res {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(RespondError::Dropped)) => Err(ClientWriteError::ForwardToLeader(self.leader())),
            Ok(Err(e)) => Err(ClientWriteError::Respond(e)),
            Err(_) => Err(ClientWriteError::Respond(RespondError::Shutdown)),
        }
    }

    /// 写单条命令（[`Self::client_write`] 的便捷封装）。
    ///
    /// # Errors
    /// 同 [`Self::client_write`]。
    pub async fn client_write_one(
        &self,
        command: CmdOf<C>,
        when: RespondWhen,
    ) -> Result<WriteResult<C>, ClientWriteError<C>> {
        self.client_write(vec![command], when).await
    }

    /// 写一批命令，使用配置中的 `Config::write_timeout` 作为超时上限。
    ///
    /// # Errors
    /// - [`ClientWriteError::ForwardToLeader`]：本节点不是 leader。
    /// - [`ClientWriteError::Timeout`]：**可能已经提交**，调用方需使用业务幂等键消解。
    /// - [`ClientWriteError::Respond`]：限流（`Busy`）、覆盖（`Overwritten`）、停机或 `Fatal`。
    pub async fn client_write(
        &self,
        commands: Vec<CmdOf<C>>,
        when: RespondWhen,
    ) -> Result<WriteResult<C>, ClientWriteError<C>> {
        self.client_write_with_timeout(commands, when, self.inner.write_timeout)
            .await
    }

    /// 写一批命令，指定本次请求的超时时间。
    ///
    /// # Errors
    /// 同 [`Self::client_write`]。
    pub async fn client_write_with_timeout(
        &self,
        commands: Vec<CmdOf<C>>,
        when: RespondWhen,
        timeout: Duration,
    ) -> Result<WriteResult<C>, ClientWriteError<C>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = Responder::new(move |r| {
            let _ = tx.send(r);
        });
        self.inner
            .handle
            .send(Command::Propose {
                entries: commands,
                when,
                respond,
            })
            .await
            .map_err(|_| ClientWriteError::Respond(RespondError::Shutdown))?;

        match tokio::time::timeout(timeout, rx).await {
            Ok(res) => self.map_response(res),
            Err(_) => Err(ClientWriteError::Timeout),
        }
    }

    /// 线性一致读，使用 `Config::write_timeout` 兜底超时。
    ///
    /// # Errors
    /// 非 leader 返回 `ForwardToLeader`，超时返回 `Timeout`，停机或致命故障返回 `Respond`。
    pub async fn read_index(&self) -> Result<ReadState<C>, ClientWriteError<C>> {
        self.read_index_with_timeout(self.inner.write_timeout).await
    }

    /// 线性一致读，指定本次请求的超时时间。
    ///
    /// # Errors
    /// 同 [`Self::read_index`]。
    pub async fn read_index_with_timeout(
        &self,
        timeout: Duration,
    ) -> Result<ReadState<C>, ClientWriteError<C>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = Responder::new(move |r| {
            let _ = tx.send(r);
        });
        self.inner
            .handle
            .send(Command::ReadIndex { respond })
            .await
            .map_err(|_| ClientWriteError::Respond(RespondError::Shutdown))?;

        match tokio::time::timeout(timeout, rx).await {
            Ok(res) => self.map_response(res),
            Err(_) => Err(ClientWriteError::Timeout),
        }
    }

    /// 成员变更（两阶段 joint consensus）。
    ///
    /// # Errors
    /// 非 leader、并发成员变更或节点停机时返回 [`ClientWriteError`]。
    pub async fn change_membership(
        &self,
        goal: ClusterConfig<C>,
    ) -> Result<(), ClientWriteError<C>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = Responder::new(move |r| {
            let _ = tx.send(r);
        });
        self.inner
            .handle
            .send(Command::ChangeMembership { goal, respond })
            .await
            .map_err(|_| ClientWriteError::Respond(RespondError::Shutdown))?;

        self.map_response(rx.await)
    }

    /// 主动将领导权优雅转让给指定的 voter 节点。
    ///
    /// # Errors
    /// 本节点不是 leader、目标不是 voter 或节点停机时返回 [`ClientWriteError`]。
    pub async fn transfer_leader(&self, target: NodeIdOf<C>) -> Result<(), ClientWriteError<C>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = Responder::new(move |r| {
            let _ = tx.send(r);
        });
        self.inner
            .handle
            .send(Command::TransferLeader { target, respond })
            .await
            .map_err(|_| ClientWriteError::Respond(RespondError::Shutdown))?;

        self.map_response(rx.await)
    }

    /// 主动触发一次后台异步快照构建。
    ///
    /// # Errors
    /// 节点已关闭时返回 `ClientWriteError::Respond(RespondError::Shutdown)`。
    pub async fn trigger_snapshot(&self) -> Result<(), ClientWriteError<C>> {
        self.inner
            .handle
            .send(Command::BuildSnapshot)
            .await
            .map_err(|_| ClientWriteError::Respond(RespondError::Shutdown))
    }

    /// 初始化一个空集群（读写均使用多数派）。
    ///
    /// # Errors
    /// 成员表为空、集群已初始化或节点已关闭时返回 [`InitializeError`]。
    pub async fn initialize(
        &self,
        members: std::collections::BTreeMap<NodeIdOf<C>, NodeOf<C>>,
    ) -> Result<LogIndex, InitializeError> {
        let ids: Vec<NodeIdOf<C>> = members.keys().copied().collect();
        let invalid = |_| InitializeError::EmptyConfig;
        let read =
            QuorumRule::Majority(openpaxos_types::Majority::new(ids.clone()).map_err(invalid)?);
        let write = QuorumRule::Majority(openpaxos_types::Majority::new(ids).map_err(invalid)?);
        let config =
            ClusterConfig::new(members, BothQuorums::Single { read, write }).map_err(invalid)?;
        self.bootstrap(config).await
    }

    /// 用完整配置自举（支持非对称读写仲裁）。
    ///
    /// # Errors
    /// 集群已初始化或节点已关闭时返回 [`InitializeError`]。
    pub async fn bootstrap(&self, config: ClusterConfig<C>) -> Result<LogIndex, InitializeError> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = Responder::new(move |r| {
            let _ = tx.send(r);
        });
        self.inner
            .handle
            .send(Command::Initialize { config, respond })
            .await
            .map_err(|_| InitializeError::Shutdown)?;

        match rx.await {
            Ok(result) => result,
            Err(_) => Err(InitializeError::Shutdown),
        }
    }

    /// 优雅关闭节点并等待后台循环退出（幂等，可通过任意克隆句柄调用）。
    pub async fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.send(true);
        let handle = self.inner.task.lock().await.take();
        if let Some(mut task) = handle
            && tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut task)
                .await
                .is_err()
        {
            task.abort();
        }
    }
}
