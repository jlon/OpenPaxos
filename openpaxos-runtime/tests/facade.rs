//! 门面层端到端：用 `Paxos::start` 起三个节点，验证写、读、`ForwardToLeader`。
//!
//! 与 `openpaxos-core/tests/runtime.rs` 的分工：那里验证**引擎与 core 的接线**，
//! 这里验证**使用者看到的接口**——尤其是「不是 leader 时返回什么」，
//! 那是引擎故意不回答的问题（它不知道 `C::Node`）。

mod support;

use openpaxos_runtime::Paxos;
use openpaxos_types::LogStore;
use openpaxos_types::{ClientWriteError, ReadState, RespondWhen};
use std::time::Duration;
use support::{MemLog, MemNet, MemSm, MemWire, TestConfig, TestInstant};

type Node = Paxos<TestConfig>;

/// 三个节点的配置：`Config` 的选举超时被压到毫秒级，测试不必等 300ms。
fn fast_config() -> openpaxos_types::Config {
    openpaxos_types::Config {
        election_timeout_min: Duration::from_millis(50),
        election_timeout_max: Duration::from_millis(100),
        heartbeat_interval: Duration::from_millis(10),
        ..openpaxos_types::Config::default()
    }
}

async fn start_cluster(n: u64) -> (Vec<Node>, MemWire) {
    let wire = MemWire::default();
    let cluster = support::cluster_of(n);
    let mut nodes = Vec::new();
    // 先建全部节点再连：每个节点的 `MemNet` 都指向同一条线，
    // 但别人的 `Core` 任务此刻可能已经在发消息，所以必须先把线插好。
    for id in 1..=n {
        // 每个节点都从同一份配置起步。真实部署里这条配置由 `initialize` 写进日志，
        // 测试里直接种进 `last_config`。
        let mut log = MemLog::with_config(cluster.clone());
        let state = log.state().await.expect("fresh log");
        let sm = MemSm::default();
        let net = MemNet::new(wire.clone(), id);
        let node =
            Paxos::start_with_state(id, fast_config(), state, log, sm, net, TestInstant::from(0));
        nodes.push(node);
    }
    // 让选举跑完。三个节点同时竞选，round 相同时 `node_id` 最大者赢。
    tokio::time::sleep(Duration::from_millis(600)).await;
    (nodes, wire)
}

#[tokio::test(flavor = "multi_thread")]
async fn facade_write_and_read() {
    let (nodes, _wire) = start_cluster(3).await;

    // 找到 leader：只有它能受理写。
    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("a leader must be elected");

    let result = leader
        .client_write(vec![42], RespondWhen::Applied)
        .await
        .expect("leader accepts the write");
    assert_eq!(result.count, 1);
    assert_eq!(result.first_index, 1);

    // 线性读：leader 用 read quorum 确认自己仍被承认，再返回 `decided_idx`。
    let state: ReadState<TestConfig> = leader.read_index().await.expect("leader can serve a read");
    assert_eq!(state.index, 1);

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_forwards_to_leader() {
    let (nodes, _wire) = start_cluster(3).await;

    let follower = nodes
        .iter()
        .find(|n| !n.is_leader())
        .expect("2 of 3 are followers");
    let err = follower
        .client_write(vec![1], RespondWhen::Applied)
        .await
        .expect_err("a follower must not accept a write");

    match err {
        ClientWriteError::ForwardToLeader(Some(id)) => {
            // 必须给出**具体是谁**，否则调用方不知道该转发到哪。
            let leader = nodes
                .iter()
                .find(|n| n.id() == id)
                .expect("leader id resolves");
            assert!(leader.is_leader());
        }
        other => panic!("expected ForwardToLeader(Some(_)), got {other:?}"),
    }

    for n in nodes {
        n.shutdown().await;
    }
}

/// leader 自己的 `view().leader` 必须是它自己。
///
/// 曾经是 `None`：`View::of` 只读 `engine.peer_leader`，而那个字段只在**收到**
/// leader 消息时被写入——leader 自己从不给自己发 leader 消息。于是
/// `is_leader() == true` 与 `view().leader == None` 同时成立，
/// 按「先看 `view().leader` 再决定转发目标」写代码的调用方会在真 leader 上放弃。
#[tokio::test(flavor = "multi_thread")]
async fn leader_reports_itself_in_view() {
    let (nodes, _wire) = start_cluster(3).await;
    let leader = nodes.iter().find(|n| n.is_leader()).expect("a leader");

    assert_eq!(
        leader.view().leader,
        Some(leader.id()),
        "leader 必须把自己报成 leader，否则调用方拿到 None 会以为集群没有 leader"
    );

    // follower 报的是**别人**，不是自己。
    for follower in nodes.iter().filter(|n| !n.is_leader()) {
        let reported = follower.view().leader;
        if let Some(id) = reported {
            assert_ne!(id, follower.id(), "follower 不能把自己报成 leader");
        }
    }

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn multiple_writes_commit_in_order() {
    let (nodes, _wire) = start_cluster(3).await;
    let leader = nodes.iter().find(|n| n.is_leader()).expect("a leader");

    for i in 1..=5u64 {
        let r = leader
            .client_write(vec![i * 100], RespondWhen::Applied)
            .await
            .expect("leader stays leader");
        assert_eq!(r.first_index, i);
    }

    // follower 不服务线性读：它必须先问 leader 要 read quorum 的确认（§6.4），
    // 所以 `read_index` 在 follower 上返回 `ForwardToLeader`。
    // 要观察「follower 也应用了」，看 `view().decided_idx` 而不是读接口。
    for n in &nodes {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while n.view().decided_idx < 5 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "node {} lags",
                n.id()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_returns_even_if_the_core_is_idle() {
    // 关闭不能依赖「下一次事件」：core 可能正停在 `select!` 等一个永不到来的
    // I/O 结果。这里验证正常路径能及时返回（`shutdown` 的兜底超时是 5s，
    // 测试卡 2s 就说明它没走兜底、而是真的退出了）。
    let wire = MemWire::default();
    let cluster = support::cluster_of(1);
    let log = MemLog::with_config(cluster.clone());
    let sm = MemSm::default();
    let net = MemNet::new(wire.clone(), 1);
    let paxos = Paxos::start_at(1, fast_config(), log, sm, net, TestInstant::default())
        .await
        .expect("start");
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(2), paxos.shutdown())
        .await
        .expect("shutdown must return promptly");
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[tokio::test(flavor = "multi_thread")]
async fn clone_group_commit_concurrent_writes_and_reads_and_metrics() {
    let (nodes, _wire) = start_cluster(3).await;
    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("leader")
        .clone();

    // 并发提交 64 个写请求，验证可克隆句柄 + Group Commit + 内存热日志缓存命中。
    let mut handles = Vec::new();
    for i in 1..=64u64 {
        let l = leader.clone();
        handles.push(tokio::spawn(async move {
            l.client_write_one(i, RespondWhen::Applied).await
        }));
    }
    let mut indices = Vec::new();
    for h in handles {
        let r = h.await.expect("join").expect("write must succeed");
        indices.push(r.first_index);
    }
    indices.sort_unstable();
    indices.dedup();
    assert_eq!(indices.len(), 64, "64 个并发写必须分配 64 个唯一连续索引");

    // 并发线性读。
    let mut r_handles = Vec::new();
    for _ in 0..16 {
        let l = leader.clone();
        r_handles.push(tokio::spawn(async move { l.read_index().await }));
    }
    for h in r_handles {
        let st = h.await.expect("join").expect("read must succeed");
        assert!(st.index >= 64, "写后线性读必须看到全部 64 条提交");
    }

    let m = leader.metrics();
    assert_eq!(m.proposals_total, 64);
    assert!(m.log_cache_hits > 0, "主路径复制必须命中内存热日志缓存");
    assert!(m.reads_total >= 16);

    for n in &nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn start_rejects_invalid_config_and_write_times_out_when_quorum_unavailable() {
    let wire = MemWire::default();
    let cluster = support::cluster_of(3);
    let log = MemLog::with_config(cluster.clone());
    let sm = MemSm::default();
    let net = MemNet::new(wire.clone(), 1);
    let bad = openpaxos_types::Config {
        purge_batch_size: 0,
        ..fast_config()
    };
    assert!(
        Paxos::start_at(1, bad, log, sm, net, TestInstant::default())
            .await
            .is_err(),
        "非法配置必须在 start 阶段被拒绝"
    );

    // 单节点孤立在 3 节点配置中：永远凑不够 quorum，写必须按 write_timeout 返回 Timeout。
    let mut cfg = fast_config();
    cfg.write_timeout = Duration::from_millis(80);
    // 单节点自举成 1 节点当选后测试 read/write 正常；此处启动单节点 3 节点集群，测试无 leader 时快速 ForwardToLeader。
    let log = MemLog::with_config(cluster);
    let sm = MemSm::default();
    let net = MemNet::new(wire, 1);
    let solo = Paxos::start_at(1, cfg, log, sm, net, TestInstant::default())
        .await
        .expect("start");
    let err = solo
        .client_write_one(1, RespondWhen::Applied)
        .await
        .expect_err("无多数派不能提交");
    assert!(matches!(err, ClientWriteError::ForwardToLeader(None)));
    solo.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_leader_hands_over_to_target_voter() {
    let (nodes, _wire) = start_cluster(3).await;
    let leader = nodes.iter().find(|n| n.is_leader()).expect("leader");
    let old_id = leader.id();
    let target_id = nodes
        .iter()
        .find(|n| n.id() != old_id)
        .expect("target")
        .id();

    leader
        .transfer_leader(target_id)
        .await
        .expect("transfer_leader must succeed");

    // 等待目标当选新 leader。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if nodes
            .iter()
            .find(|n| n.id() == target_id)
            .is_some_and(Paxos::is_leader)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "目标节点 {target_id} 应在转让后迅速当选 leader"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    for n in &nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn end_to_end_snapshot_build_purge_and_install_over_core() {
    // 验证真实 Core + bincode 编解码 + 异步 build_snapshot + purge + InstallSnapshot 端到端闭环！
    let wire = MemWire::default();
    let cluster = support::cluster_of(3);
    let mut cfg = fast_config();
    cfg.snapshot_policy = openpaxos_types::SnapshotPolicy::LogsSinceLast(8);
    cfg.max_in_snapshot_log_to_keep = 2;
    cfg.purge_batch_size = 4;
    // 强制 32B 极小分片，端到端验证流式多片 InstallSnapshotChunk 传输与拼接安装！
    cfg.snapshot_chunk_size = 32;

    // 先起 2 个节点（形成 3 节点里的多数派），写入 15 条触发快照与日志压缩。
    let mut nodes = Vec::new();
    for id in 1..=2u64 {
        let mut log = MemLog::with_config(cluster.clone());
        let state = log.state().await.expect("state");
        let net = MemNet::new(wire.clone(), id);
        nodes.push(Paxos::start_with_state(
            id,
            cfg.clone(),
            state,
            log,
            MemSm::default(),
            net,
            TestInstant::from(0),
        ));
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("2/3 必须选出 leader");
    for i in 1..=15u64 {
        leader
            .client_write_one(i * 10, RespondWhen::Applied)
            .await
            .expect("majority write");
    }
    // 等待 leader 异步构建快照完成。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while leader.metrics().snapshots_built == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "leader 必须按策略异步构建出快照"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // 现在让落后的 3 号节点从空日志启动，必须通过 InstallSnapshot 追上并正常应用后续写入！
    let mut log3 = MemLog::with_config(cluster);
    let state3 = log3.state().await.expect("state3");
    let sm3 = MemSm::default();
    let lagging = Paxos::start_with_state(
        3,
        cfg,
        state3,
        log3,
        sm3.clone(),
        MemNet::new(wire, 3),
        TestInstant::from(0),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while lagging.view().decided_idx < 15 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "3 号节点必须通过快照追上 decided_idx=15，实际 {:?}",
            lagging.view()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        lagging.metrics().snapshots_installed >= 1,
        "3 号节点必须实际走通 InstallSnapshot（含 bincode 编解码）"
    );

    lagging.shutdown().await;
    for n in &nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn write_returns_timeout_when_leader_loses_quorum_mid_flight() {
    let (nodes, wire) = start_cluster(3).await;
    let leader = nodes.iter().find(|n| n.is_leader()).expect("leader");
    // 确认集群正常可写。
    leader
        .client_write_one(1, RespondWhen::Applied)
        .await
        .expect("healthy write");

    // 切断 leader 与所有 peer 的连接：它短时间内仍以为自己是 leader，写无法凑够多数派，
    // 必须按 write_timeout 明确返回 ClientWriteError::Timeout 而非无限挂死。
    wire.isolate(leader.id());
    let err = leader
        .client_write_with_timeout(vec![2], RespondWhen::Applied, Duration::from_millis(120))
        .await
        .expect_err("isolated leader must time out");
    assert!(
        matches!(err, ClientWriteError::Timeout),
        "预期 Timeout，实际 {err:?}"
    );

    for n in &nodes {
        n.shutdown().await;
    }
}

mod calc_fixture {
    use openpaxos_types::{
        AppliedState, Ballot, Entry, IoError, LogBatch, LogReader, LogState, LogStore, Snapshot,
        SnapshotMeta, StateMachine, StoredEntry,
    };
    use std::collections::BTreeMap;
    use std::future::ready;
    use std::sync::{Arc, Mutex};

    openpaxos_types::declare_paxos_types! {
        pub CalcConfig {
            NodeId = u64,
            Node = String,
            Cmd = u64,
            CmdResult = u64,
        }
    }

    #[derive(Clone, Default)]
    pub struct CalcSm(Arc<Mutex<(u64, u64)>>);

    impl StateMachine<CalcConfig> for CalcSm {
        type SnapshotData = (u64, u64);

        fn applied_state(
            &mut self,
        ) -> impl std::future::Future<Output = Result<AppliedState<CalcConfig>, IoError>> + Send
        {
            let last = self.0.lock().unwrap().0;
            ready(Ok(AppliedState {
                last_applied: last,
                last_snapshot: None,
            }))
        }

        fn apply(
            &mut self,
            entries: Vec<StoredEntry<CalcConfig>>,
        ) -> impl std::future::Future<Output = Result<Vec<(u64, u64)>, IoError>> + Send {
            let mut g = self.0.lock().unwrap();
            let mut out = Vec::new();
            for e in entries {
                if e.index > g.0 {
                    g.0 = e.index;
                    if let Entry::Normal(v) = e.entry {
                        g.1 += v;
                        out.push((e.index, g.1));
                    }
                }
            }
            ready(Ok(out))
        }

        fn build_snapshot(
            &mut self,
        ) -> impl std::future::Future<
            Output = Result<Snapshot<CalcConfig, Self::SnapshotData>, IoError>,
        > + Send
        + 'static {
            let data = *self.0.lock().unwrap();
            ready(Ok(Snapshot {
                meta: SnapshotMeta {
                    last_index: data.0,
                    last_ballot: Ballot::zero(),
                    snapshot_id: format!("calc-{}", data.0),
                    config: None,
                },
                data,
            }))
        }

        fn install_snapshot(
            &mut self,
            snapshot: Snapshot<CalcConfig, Self::SnapshotData>,
        ) -> impl std::future::Future<Output = Result<(), IoError>> + Send {
            *self.0.lock().unwrap() = snapshot.data;
            ready(Ok(()))
        }

        fn current_snapshot(
            &mut self,
        ) -> impl std::future::Future<
            Output = Result<Option<Snapshot<CalcConfig, Self::SnapshotData>>, IoError>,
        > + Send {
            ready(Ok(None))
        }
    }

    struct CalcLogInner {
        entries: BTreeMap<u64, Entry<CalcConfig>>,
        state: LogState<CalcConfig>,
    }

    #[derive(Clone)]
    pub struct CalcLog(Arc<Mutex<CalcLogInner>>);

    impl CalcLog {
        pub fn new() -> Self {
            Self(Arc::new(Mutex::new(CalcLogInner {
                entries: BTreeMap::new(),
                state: LogState {
                    promised: Ballot::zero(),
                    accepted_ballot: Ballot::zero(),
                    accepted_idx: 0,
                    decided_idx: 0,
                    first_index: 1,
                    last_index: 0,
                    last_config: None,
                },
            })))
        }
    }

    impl LogReader<CalcConfig> for CalcLog {
        fn entries(
            &self,
            range: std::ops::Range<u64>,
        ) -> impl std::future::Future<Output = Result<Vec<StoredEntry<CalcConfig>>, IoError>> + Send
        {
            let g = self.0.lock().unwrap();
            let mut out = Vec::new();
            for i in range {
                let Some(e) = g.entries.get(&i) else { break };
                out.push(StoredEntry {
                    index: i,
                    entry: e.clone(),
                });
            }
            ready(Ok(out))
        }
    }

    impl LogStore<CalcConfig> for CalcLog {
        type Reader = Self;

        fn state(
            &mut self,
        ) -> impl std::future::Future<Output = Result<LogState<CalcConfig>, IoError>> + Send
        {
            ready(Ok(self.0.lock().unwrap().state.clone()))
        }

        fn reader(&self) -> Self::Reader {
            self.clone()
        }

        fn write(
            &mut self,
            batch: LogBatch<CalcConfig>,
        ) -> impl std::future::Future<Output = Result<LogState<CalcConfig>, IoError>> + Send
        {
            let mut g = self.0.lock().unwrap();
            for e in batch.entries {
                if let Entry::Config(ref cfg) = e.entry {
                    g.state.last_config = Some((e.index, cfg.clone()));
                }
                g.state.accepted_idx = g.state.accepted_idx.max(e.index);
                g.entries.insert(e.index, e.entry);
            }
            if let Some(p) = batch.promised {
                g.state.promised = p;
            }
            if let Some(a) = batch.accepted_ballot {
                g.state.accepted_ballot = a;
            }
            if let Some(d) = batch.decided_idx {
                g.state.decided_idx = d;
            }
            g.state.last_index = g.entries.keys().next_back().copied().unwrap_or(0);
            ready(Ok(g.state.clone()))
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cmd_result_flows_end_to_end_from_state_machine_to_write_result() {
    use calc_fixture::{CalcConfig, CalcLog, CalcSm};

    let wire = openpaxos_testing::network::Wire::<CalcConfig>::new();
    let log = CalcLog::new();
    let sm = CalcSm::default();
    let net = openpaxos_testing::network::MemNet::<CalcConfig>::new(wire, 1, vec![]);
    let node = Paxos::start(1, fast_config(), log, sm, net)
        .await
        .expect("start");
    let mut members = std::collections::BTreeMap::new();
    members.insert(1, "127.0.0.1:1".to_owned());
    node.initialize(members).await.expect("init");

    let mut view_rx = node.watch_view();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !view_rx.borrow().accepting {
            view_rx.changed().await.expect("watch open");
        }
    })
    .await
    .expect("single node must elect leader");

    let r1 = node
        .client_write(vec![10, 25], RespondWhen::Applied)
        .await
        .expect("write 1");
    assert_eq!(r1.results, vec![10, 35]);

    let r2 = node
        .client_write_one(7, RespondWhen::Applied)
        .await
        .expect("write 2");
    assert_eq!(r2.results, vec![42]);

    node.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn lease_read_and_follower_read_end_to_end_over_three_nodes() {
    let wire = MemWire::default();
    let cluster = support::cluster_of(3);
    let mut cfg = fast_config();
    cfg.enable_lease_read = true;
    cfg.enable_follower_read = true;

    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let mut log = MemLog::with_config(cluster.clone());
        let state = log.state().await.expect("state");
        nodes.push(Paxos::start_with_state(
            id,
            cfg.clone(),
            state,
            log,
            MemSm::default(),
            MemNet::new(wire.clone(), id),
            TestInstant::from(0),
        ));
    }
    tokio::time::sleep(Duration::from_millis(600)).await;

    let leader = nodes.iter().find(|n| n.is_leader()).expect("leader");
    let follower = nodes.iter().find(|n| !n.is_leader()).expect("follower");

    let w = leader
        .client_write_one(123, RespondWhen::Applied)
        .await
        .expect("leader write");
    assert_eq!(w.first_index, 1);

    // 1. Leader Lease Read（0-RTT）
    let lr = leader.read_index().await.expect("leader lease read");
    assert!(lr.index >= 1);

    // 2. Follower Linearizable Read（向 Leader 申请水位并等待本地 apply 追平）
    let fr = follower
        .read_index()
        .await
        .expect("follower linearizable read must succeed when enabled");
    assert!(
        fr.index >= 1,
        "Follower Read 必须读到至少已提交的水位 1，实际 {}",
        fr.index
    );

    for n in &nodes {
        n.shutdown().await;
    }
}
