//! 端到端测试用的最小实现：内存日志、内存状态机、进程内网络。
#![allow(
    clippy::unused_async_trait_impl,
    clippy::must_use_candidate,
    clippy::missing_docs_in_private_items,
    clippy::len_without_is_empty,
    clippy::type_complexity,
    clippy::zero_sized_map_values, // `TestConfig::Node = ()`：成员表的 value 位确实是空的
    dead_code,
    missing_docs
)]
// 测试替身：trait 要求返回 future，实现里不必真的有 `.await`；辅助函数按需用到，
// 未被某个测试用到不等于死代码。

use openpaxos_types::{
    AppliedState, ClusterConfig, CmdOf, Config, Entry, IoError, LogBatch, LogIndex, LogIoId,
    LogReader, LogState, LogStore, Message, Network, NetworkClient, RespondWhen, Responder,
    Snapshot, SnapshotMeta, StoredEntry, WriteResult,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

openpaxos_types::declare_paxos_types! {
    pub TestConfig {
        NodeId = u64,
        Node = (),
        Cmd = u64,
        Instant = TestInstant,
    }
}

/// 毫秒计数器的模拟时钟。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct TestInstant(pub u64);

impl From<u64> for TestInstant {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl std::ops::Add<std::time::Duration> for TestInstant {
    type Output = Self;
    fn add(self, d: std::time::Duration) -> Self {
        Self(self.0 + u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

/// 内存日志。全部数据在一个 `Arc<Mutex<..>>` 里，多个节点可共享一份。
#[derive(Clone, Default)]
pub struct MemLog {
    inner: Arc<Mutex<MemLogInner>>,
}

#[derive(Default)]
struct MemLogInner {
    entries: BTreeMap<LogIndex, Entry<TestConfig>>,
    promised: openpaxos_types::BallotOf<TestConfig>,
    accepted_ballot: openpaxos_types::BallotOf<TestConfig>,
    accepted_idx: LogIndex,
    decided_idx: LogIndex,
    first_index: LogIndex,
    /// 已恢复出的最后一条配置。
    ///
    /// **必须有**：`NodeState::restore` 从 `LogState::last_config` 取初始成员，
    /// 这里恒为 `None` 会让引擎的 `committed_config.voters` 为空——
    /// 节点连自己的 voter 集合都不认识，选举必然凑不出 quorum（表现为「谁都不当 leader」）。
    last_config: Option<(LogIndex, ClusterConfig<TestConfig>)>,
}

impl MemLog {
    /// 用给定配置建一个「已恢复出成员」的日志。
    ///
    /// 真实系统里配置来自日志里的 `Entry::Config`；测试里直接种进去，
    /// 因为「第一条配置怎么进日志」是 `initialize` 的职责，不属于这里要验的东西。
    #[must_use]
    pub fn with_config(config: ClusterConfig<TestConfig>) -> Self {
        let log = Self::default();
        log.inner.lock().unwrap().last_config = Some((0, config));
        log
    }

    /// 模拟「索引 1 的配置已落盘、`decided_idx` 仍是 0」——自举后未选举就重启的磁盘状态。
    ///
    /// 这是 `initialize` 与 election 之间那个窗口的**唯一**可观测形式，必须能造出来：
    /// 否则「重启后还能不能当选」只能靠端到端时序碰运气。
    pub fn seed_config_at_one(&mut self, members: BTreeMap<u64, ()>) {
        let ids: Vec<u64> = members.keys().copied().collect();
        let rule = openpaxos_types::QuorumRule::Majority(
            openpaxos_types::Majority::new(ids).expect("至少一个 voter"),
        );
        let config = ClusterConfig::new(
            members,
            openpaxos_types::BothQuorums::Single {
                read: rule.clone(),
                write: rule,
            },
        )
        .expect("自洽配置");
        let mut g = self.inner.lock().unwrap();
        g.entries.insert(1, Entry::Config(config.clone()));
        g.last_config = Some((1, config));
        g.accepted_idx = 1;
        // `decided_idx` 保持 0：这正是自举不做决定留下的状态。
    }

    fn state_of(inner: &MemLogInner) -> LogState<TestConfig> {
        LogState {
            promised: inner.promised,
            accepted_ballot: inner.accepted_ballot,
            accepted_idx: inner.accepted_idx,
            decided_idx: inner.decided_idx,
            first_index: inner.first_index,
            last_index: inner.entries.keys().next_back().copied().unwrap_or(0),
            last_config: inner.last_config.clone(),
        }
    }
}

impl LogStore<TestConfig> for MemLog {
    type Reader = MemReader;

    async fn state(&mut self) -> Result<LogState<TestConfig>, IoError> {
        Ok(Self::state_of(&self.inner.lock().unwrap()))
    }

    fn reader(&self) -> Self::Reader {
        MemReader {
            inner: Arc::clone(&self.inner),
        }
    }

    async fn write(
        &mut self,
        batch: LogBatch<TestConfig>,
    ) -> Result<LogState<TestConfig>, IoError> {
        let mut g = self.inner.lock().unwrap();
        if let Some(upto) = batch.purge_upto {
            g.entries.retain(|i, _| *i > upto);
            g.first_index = upto + 1;
        }
        if let Some(from) = batch.truncate_from {
            g.entries.retain(|i, _| *i < from);
            if g.accepted_idx >= from {
                g.accepted_idx = from - 1;
            }
            if g.decided_idx >= from {
                g.decided_idx = from - 1;
            }
        }
        for e in batch.entries {
            if let Entry::Config(ref cfg) = e.entry {
                g.last_config = Some((e.index, cfg.clone()));
            }
            g.entries.insert(e.index, e.entry);
            if e.index > g.accepted_idx {
                g.accepted_idx = e.index;
            }
        }
        if let Some(b) = batch.promised {
            g.promised = b;
        }
        if let Some(b) = batch.accepted_ballot {
            g.accepted_ballot = b;
        }
        if let Some(d) = batch.decided_idx {
            g.decided_idx = d;
        }
        Ok(Self::state_of(&g))
    }
}

/// 读句柄。
#[derive(Clone)]
pub struct MemReader {
    inner: Arc<Mutex<MemLogInner>>,
}

impl LogReader<TestConfig> for MemReader {
    async fn entries(
        &self,
        range: std::ops::Range<LogIndex>,
    ) -> Result<Vec<StoredEntry<TestConfig>>, IoError> {
        let g = self.inner.lock().unwrap();
        if g.first_index > 0 && range.start < g.first_index {
            return Err(IoError::Storage(
                format!("purged before {}", g.first_index).into(),
            ));
        }
        let mut out = Vec::new();
        for i in range {
            let Some(e) = g.entries.get(&i) else { break };
            out.push(StoredEntry {
                index: i,
                entry: e.clone(),
            });
        }
        Ok(out)
    }
}

/// 内存状态机：把命令累加成和。共享一份即可观察多个节点的应用结果。
#[derive(Clone, Default)]
pub struct MemSm {
    inner: Arc<Mutex<SmInner>>,
}

#[derive(Default)]
struct SmInner {
    applied: Vec<StoredEntry<TestConfig>>,
    last_applied: LogIndex,
    snapshot: Option<Snapshot<TestConfig, Vec<StoredEntry<TestConfig>>>>,
}

impl MemSm {
    /// 已应用的值。
    pub fn values(&self) -> Vec<StoredEntry<TestConfig>> {
        self.inner.lock().unwrap().applied.clone()
    }
}

impl openpaxos_types::StateMachine<TestConfig> for MemSm {
    type SnapshotData = Vec<StoredEntry<TestConfig>>;

    async fn applied_state(&mut self) -> Result<AppliedState<TestConfig>, IoError> {
        let g = self.inner.lock().unwrap();
        Ok(AppliedState {
            last_applied: g.last_applied,
            last_snapshot: g.snapshot.as_ref().map(|s| s.meta.clone()),
        })
    }

    async fn apply(
        &mut self,
        entries: Vec<StoredEntry<TestConfig>>,
    ) -> Result<Vec<(LogIndex, openpaxos_types::CmdResultOf<TestConfig>)>, IoError> {
        let mut g = self.inner.lock().unwrap();
        for e in entries {
            if e.index > g.last_applied {
                g.last_applied = e.index;
                g.applied.push(e);
            }
        }
        Ok(Vec::new())
    }

    fn build_snapshot(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Snapshot<TestConfig, Self::SnapshotData>, IoError>>
    + Send
    + 'static {
        // 先把数据取出来，再返回一个不借用 `self` 的 future——契约要求的正是这一点。
        let snap = {
            let mut g = self.inner.lock().unwrap();
            let snap = Snapshot {
                meta: SnapshotMeta {
                    last_index: g.last_applied,
                    last_ballot: openpaxos_types::BallotOf::<TestConfig>::zero(),
                    snapshot_id: format!("snap-{}", g.last_applied),
                    config: None,
                },
                data: g.applied.clone(),
            };
            g.snapshot = Some(snap.clone());
            snap
        };
        async move { Ok(snap) }
    }

    async fn install_snapshot(
        &mut self,
        snapshot: Snapshot<TestConfig, Self::SnapshotData>,
    ) -> Result<(), IoError> {
        let mut g = self.inner.lock().unwrap();
        g.applied.clone_from(&snapshot.data);
        g.last_applied = snapshot.meta.last_index;
        g.snapshot = Some(snapshot);
        Ok(())
    }

    async fn current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TestConfig, Self::SnapshotData>>, IoError> {
        Ok(self.inner.lock().unwrap().snapshot.clone())
    }
}

/// 共享的「线」：所有节点看到同一个全局消息序列。
///
/// 每个节点的 [`MemNet`] 是这条线的一个视图（自带 `self_id`）。
/// 这与真实部署一致：`Network` 的实例属于某个节点（openraft 的
/// `RaftNetworkFactory` 也是在构造时就知道自己是谁），而线的物理形态是共享的。
#[derive(Clone, Default)]
pub struct MemWire {
    log: Arc<Mutex<Vec<(u64, u64, Message<TestConfig>)>>>,
    cursors: Arc<Mutex<BTreeMap<u64, usize>>>,
    isolated: Arc<Mutex<std::collections::BTreeSet<u64>>>,
}

impl MemWire {
    /// 隔离指定节点（发往或发自它的网络消息全部丢弃，用于模拟网络分区）。
    pub fn isolate(&self, id: u64) {
        self.isolated.lock().unwrap().insert(id);
    }

    /// 记录一条「A 发给 B」的消息。
    pub fn push(&self, from: u64, to: u64, msg: Message<TestConfig>) {
        let iso = self.isolated.lock().unwrap();
        if iso.contains(&from) || iso.contains(&to) {
            return;
        }
        drop(iso);
        self.log.lock().unwrap().push((from, to, msg));
    }

    /// 当前已发出的消息总数。
    pub fn len(&self) -> usize {
        self.log.lock().unwrap().len()
    }
}

/// 某个节点的网络视图。
#[derive(Clone)]
pub struct MemNet {
    wire: MemWire,
    self_id: u64,
}

impl MemNet {
    /// 为 `id` 建一个网络视图。
    pub fn new(wire: MemWire, id: u64) -> Self {
        Self { wire, self_id: id }
    }

    /// 本视图所属的节点 id。
    ///
    /// `OrderedTransport` 需要它来给检查器的链路打标签：把所有节点的消息合并到
    /// 同一个 src 标签下，不同节点的 `Prepare.round` 会互相干扰（一个节点的
    /// round=5 会让另一个节点的 round=2 看起来像倒退），产生假阳性。
    pub fn id(&self) -> u64 {
        self.self_id
    }

    /// 本地投递（测试用来伪造一条入站消息）。
    pub fn deliver(&self, to: u64, msg: Message<TestConfig>) {
        self.wire.push(self.self_id, to, msg);
    }
}

impl Network<TestConfig> for MemNet {
    type Client = MemClient;
    type Listener = MemListener;

    async fn client(&self, target: u64) -> Result<Self::Client, IoError> {
        Ok(MemClient {
            wire: self.wire.clone(),
            from: self.self_id,
            to: target,
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        Ok(MemListener {
            wire: self.wire.clone(),
            self_id: self.self_id,
        })
    }
}

/// 到单节点的 client。
pub struct MemClient {
    wire: MemWire,
    from: u64,
    to: u64,
}

impl NetworkClient<TestConfig> for MemClient {
    async fn send(&mut self, msg: Message<TestConfig>) -> Result<(), IoError> {
        self.wire.push(self.from, self.to, msg);
        Ok(())
    }
}

/// 入站流。
pub struct MemListener {
    wire: MemWire,
    self_id: u64,
}

impl openpaxos_types::NetworkListener<TestConfig> for MemListener {
    async fn recv(&mut self) -> Result<(u64, Message<TestConfig>), IoError> {
        loop {
            {
                let log = self.wire.log.lock().unwrap();
                let mut cur = self.wire.cursors.lock().unwrap();
                let start = *cur.get(&self.self_id).unwrap_or(&0);
                // 游标指向「已处理到线的哪个位置」，而不是「该节点收到几条」：
                // 线是共享的，跳过别人的消息也必须推进游标，否则每次 recv 都要重扫。
                if let Some(pos) = log[start..]
                    .iter()
                    .position(|(_, to, _)| *to == self.self_id)
                {
                    let (from, _, msg) = log[start + pos].clone();
                    *cur.entry(self.self_id).or_insert(0) = start + pos + 1;
                    return Ok((from, msg));
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

/// 构造三节点引擎。
pub fn engine(id: u64) -> openpaxos_engine::Engine<TestConfig> {
    let config = Config {
        election_timeout_min: std::time::Duration::from_millis(300),
        ..Config::default()
    };
    let cluster = cluster_of(3);
    let mut state = openpaxos_engine::NodeState {
        promised: openpaxos_types::Ballot::zero(),
        accepted_ballot: openpaxos_types::Ballot::zero(),
        accepted_idx: 0,
        decided_idx: 0,
        committed_config: cluster.clone(),
        effective_config: cluster,
        inflight_config: None,
        mode: openpaxos_engine::Mode::Follower,
        pending: openpaxos_engine::Pending::default(),
        last_config: None,
        synced_ballot: None,
        first_index: 1,
        last_index: 0,
    };
    state.first_index = 1;
    openpaxos_engine::Engine::new(id, config, state, TestInstant::default(), 0)
}

/// 构造 n 个节点的多数派配置。
///
/// `voters` 是 `BTreeMap<u64, ()>` 而不是 `BTreeSet`：`ClusterConfig.voters` 的
/// 元素类型是 `NodeOf<C>`（真实系统里是地址 + 连接池），这里只是恰好为 `()`。
/// clippy 的 zero-sized-map 警告对测试替身不成立。
#[allow(clippy::zero_sized_map_values)]
pub fn cluster_of(n: u64) -> ClusterConfig<TestConfig> {
    let mut voters = BTreeMap::new();
    for i in 1..=n {
        voters.insert(i, ());
    }
    let ids: std::collections::BTreeSet<u64> = voters.keys().copied().collect();
    let majority = openpaxos_types::Majority::new(ids).expect("voters is non-empty");
    let write = openpaxos_types::QuorumRule::Majority(majority);
    let read = write.clone();
    ClusterConfig::new(voters, openpaxos_types::BothQuorums::Single { read, write })
        .expect("a single-config quorum is always valid")
}

/// 一次写请求的应答。
pub fn write_responder() -> (
    Responder<WriteResult<TestConfig>>,
    tokio::sync::oneshot::Receiver<Result<WriteResult<TestConfig>, openpaxos_types::RespondError>>,
) {
    let (tx, rx) = tokio::sync::oneshot::channel();
    (
        Responder::new(move |r| {
            let _ = tx.send(r);
        }),
        rx,
    )
}

/// 便捷：提交一批写。
pub fn propose(
    entries: Vec<CmdOf<TestConfig>>,
) -> (
    openpaxos_engine::Event<TestConfig>,
    tokio::sync::oneshot::Receiver<Result<WriteResult<TestConfig>, openpaxos_types::RespondError>>,
) {
    let (respond, rx) = write_responder();
    (
        openpaxos_engine::Event::Propose {
            entries,
            when: RespondWhen::Applied,
            respond,
        },
        rx,
    )
}

/// 断言用：把一个引擎推成 leader（单节点自环）。
pub fn make_solo_leader(e: &mut openpaxos_engine::Engine<TestConfig>) {
    let acts = e.handle(openpaxos_engine::Event::Tick {
        now: TestInstant(10_000),
    });
    let ballot = e.state.promised;
    let _ = acts;
    let acts = e.handle(openpaxos_engine::Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: e.state.accepted_idx,
            purpose: openpaxos_types::IoPurpose::Promised,
        },
        state: LogState {
            promised: ballot,
            accepted_ballot: e.state.accepted_ballot,
            accepted_idx: e.state.accepted_idx,
            decided_idx: e.state.decided_idx,
            first_index: e.state.first_index,
            last_index: e.state.last_index,
            last_config: None,
        },
        result: Ok(()),
    });
    let _ = acts;
}
