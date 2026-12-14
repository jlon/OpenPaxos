//! 真实异步 TCP 网络契约测试 + 三节点 TCP+WAL 集群端到端故障重启测试。

use kv_tcp::{PeerTable, TcpNet};
use openpaxos::prelude::*;
use openpaxos::testing::network::NetworkSuite;
use openpaxos_memstore::MemSm;
use openpaxos_walstore::{WalLog, WalOptions};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

declare_paxos_types! {
    TcpTest { NodeId = u64, Node = String, Cmd = (String, u64) }
}

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "openpaxos-kv-tcp-test-{tag}-{}-{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("mkdir");
        Self(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tcp_net_passes_full_network_suite() {
    let peers: PeerTable<TcpTest> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let suite = NetworkSuite::<TcpTest, TcpNet<TcpTest>, _>::new(
        |id| {
            let peers = Arc::clone(&peers);
            async move {
                TcpNet::<TcpTest>::bind(id, bind_zero, peers)
                    .await
                    .expect("bind tcp")
            }
        },
        vec![1, 2, 3],
        99,
    );
    suite.test_all().await;
}

fn collect_kv(sm: &MemSm<TcpTest>) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    for e in sm.applied() {
        if let Entry::Normal((k, v)) = e.entry {
            m.insert(k, v);
        }
    }
    m
}

async fn wait_leader(nodes: &[Paxos<TcpTest>]) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Some(pos) = nodes.iter().position(Paxos::is_leader) {
            return pos;
        }
        assert!(tokio::time::Instant::now() < deadline, "必须选出 leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn three_node_tcp_wal_cluster_survives_restart_and_converges() {
    let dir = TempDir::new("restart");
    let peers: PeerTable<TcpTest> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = Config {
        election_timeout_min: Duration::from_millis(100),
        election_timeout_max: Duration::from_millis(200),
        heartbeat_interval: Duration::from_millis(25),
        ..Config::default()
    };
    let wal_opts = WalOptions {
        sync_on_write: true,
        ..WalOptions::default()
    };

    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpNet::<TcpTest>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind"),
        );
    }
    let members: BTreeMap<u64, String> = nets
        .iter()
        .enumerate()
        .map(|(i, n)| ((i + 1) as u64, n.local_addr().to_string()))
        .collect();

    let mut nodes = Vec::new();
    let mut sms = Vec::new();
    for (i, net) in nets.into_iter().enumerate() {
        let id = (i + 1) as u64;
        let wal = WalLog::<TcpTest>::open_with_options(dir.0.join(format!("n{id}")), wal_opts)
            .expect("wal");
        let sm = MemSm::<TcpTest>::new();
        let node = Paxos::start(id, cfg.clone(), wal, sm.clone(), net)
            .await
            .expect("start");
        node.initialize(members.clone()).await.expect("init");
        sms.push(sm);
        nodes.push(node);
    }

    let leader_idx = wait_leader(&nodes).await;
    let leader = nodes[leader_idx].clone();

    // 写入前 10 条。
    for i in 1..=10u64 {
        leader
            .client_write_one((format!("k{i}"), i), RespondWhen::Applied)
            .await
            .expect("phase 1 write");
    }

    // 选一个 follower 下线模拟宕机。
    let victim_idx = (leader_idx + 1) % 3;
    let victim_id = nodes[victim_idx].id();
    let victim_addr = peers.read().unwrap()[&victim_id];
    nodes[victim_idx].shutdown().await;

    // 少数派掉线期间，多数派（2/3）必须继续正常提交 10 条！
    for i in 11..=20u64 {
        leader
            .client_write_one((format!("k{i}"), i), RespondWhen::Applied)
            .await
            .expect("phase 2 majority write");
    }

    // 从同一个 WAL 目录重启宕机节点（重新绑定原端口，确保其他节点能连回）。
    let restarted_wal =
        WalLog::<TcpTest>::open_with_options(dir.0.join(format!("n{victim_id}")), wal_opts)
            .expect("reopen wal");
    let restarted_sm = MemSm::<TcpTest>::new();
    let restarted_net = TcpNet::<TcpTest>::bind(victim_id, victim_addr, Arc::clone(&peers))
        .await
        .expect("rebind");
    let restarted = Paxos::start(
        victim_id,
        cfg,
        restarted_wal,
        restarted_sm.clone(),
        restarted_net,
    )
    .await
    .expect("restart node");
    nodes[victim_idx] = restarted;
    sms[victim_idx] = restarted_sm;

    let read = leader.read_index().await.expect("read_index");
    assert!(read.index >= 21, "至少包含 1 条配置 + 20 条写");

    // 重启节点必须从 WAL 恢复 + 通过 TCP 补齐缺失日志并收敛。
    for (i, n) in nodes.iter().enumerate() {
        let mut rx = n.watch_view();
        tokio::time::timeout(Duration::from_secs(4), async {
            while rx.borrow().decided_idx < read.index || sms[i].last_applied() < read.index {
                let _ = tokio::time::timeout(Duration::from_millis(50), rx.changed()).await;
            }
        })
        .await
        .expect("all nodes must converge after restart");
    }

    // 校验三个节点最终 KV 完全一致。
    let views: Vec<BTreeMap<String, u64>> = sms.iter().map(collect_kv).collect();
    assert_eq!(views[0].len(), 20);
    assert_eq!(views[0], views[1]);
    assert_eq!(views[1], views[2]);

    for n in &nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn tcp_net_rejects_mismatched_cluster_id() {
    let peers: PeerTable<TcpTest> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let net_a = TcpNet::<TcpTest>::bind_in_cluster(1, bind_zero, Arc::clone(&peers), 100)
        .await
        .expect("bind a");
    let net_b = TcpNet::<TcpTest>::bind_in_cluster(2, bind_zero, Arc::clone(&peers), 200)
        .await
        .expect("bind b");

    let mut listener_b = net_b.listen().await.expect("listen b");
    let mut client_a = net_a.client(2).await.expect("connect");
    let _ = client_a
        .send(Message::HeartbeatAck {
            ballot: Ballot::new(0, 1, 0, 1),
        })
        .await;

    // 集群 B 必须拒绝来自集群 A（cluster_id=100 != 200）的消息。
    assert!(
        tokio::time::timeout(Duration::from_millis(120), listener_b.recv())
            .await
            .is_err(),
        "不同 cluster_id 的入站连接必须在握手阶段被拒绝"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tcp_net_authenticated_hmac_challenge_response_allows_valid_and_rejects_wrong_psk() {
    let peers: PeerTable<TcpTest> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let secret = b"prod-cluster-psk-2026".to_vec();

    let server = TcpNet::<TcpTest>::bind_authenticated(
        1,
        bind_zero,
        Arc::clone(&peers),
        7,
        Some(secret.clone()),
    )
    .await
    .expect("bind server");
    let valid_peer =
        TcpNet::<TcpTest>::bind_authenticated(2, bind_zero, Arc::clone(&peers), 7, Some(secret))
            .await
            .expect("bind valid");
    let rogue_peer = TcpNet::<TcpTest>::bind_authenticated(
        3,
        bind_zero,
        Arc::clone(&peers),
        7,
        Some(b"wrong-secret-key".to_vec()),
    )
    .await
    .expect("bind rogue");

    let mut listener = server.listen().await.expect("listen");

    // 1. 错密钥节点必须被静默拒绝，不投递任何消息。
    let mut rogue_cli = rogue_peer.client(1).await.expect("rogue connect");
    let _ = rogue_cli
        .send(Message::HeartbeatAck {
            ballot: Ballot::new(0, 1, 0, 3),
        })
        .await;
    assert!(
        tokio::time::timeout(Duration::from_millis(120), listener.recv())
            .await
            .is_err(),
        "错密钥节点不得通过挑战-响应鉴权"
    );

    // 2. 合法密钥节点必须立刻通过鉴权并送达消息。
    let mut valid_cli = valid_peer.client(1).await.expect("valid connect");
    valid_cli
        .send(Message::HeartbeatAck {
            ballot: Ballot::new(0, 1, 0, 2),
        })
        .await
        .expect("send valid");
    let (from, msg) = tokio::time::timeout(Duration::from_secs(1), listener.recv())
        .await
        .expect("valid peer must deliver")
        .expect("recv");
    assert_eq!(from, 2);
    assert!(matches!(msg, Message::HeartbeatAck { .. }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn chaotic_tcp_wal_cluster_with_lease_and_follower_reads_is_linearizable() {
    use openpaxos::testing::linearizability::{HistoryEntry, KvOp, KvResult, check_linearizable};

    let dir = TempDir::new("jepsen-lite");
    let peers: PeerTable<TcpTest> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let cfg = Config {
        election_timeout_min: Duration::from_millis(150),
        election_timeout_max: Duration::from_millis(300),
        heartbeat_interval: Duration::from_millis(30),
        enable_lease_read: true,
        enable_follower_read: true,
        ..Config::default()
    };
    let wal_opts = WalOptions {
        sync_on_write: false,
        segment_size_bytes: 1024,
    };

    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpNet::<TcpTest>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind"),
        );
    }
    let members: BTreeMap<u64, String> = nets
        .iter()
        .enumerate()
        .map(|(i, n)| ((i + 1) as u64, n.local_addr().to_string()))
        .collect();

    let mut nodes = Vec::new();
    let mut sms = Vec::new();
    for (i, net) in nets.into_iter().enumerate() {
        let id = (i + 1) as u64;
        let wal = WalLog::<TcpTest>::open_with_options(dir.0.join(format!("n{id}")), wal_opts)
            .expect("wal");
        let sm = MemSm::<TcpTest>::new();
        let node = Paxos::start(id, cfg.clone(), wal, sm.clone(), net)
            .await
            .expect("start");
        node.initialize(members.clone()).await.expect("init");
        sms.push(sm);
        nodes.push(node);
    }

    let _ = wait_leader(&nodes).await;
    let origin = std::time::Instant::now();
    let history = Arc::new(std::sync::Mutex::new(Vec::<HistoryEntry>::new()));
    let keys = ["k0", "k1", "k2", "k3"];

    // 4 个并发写协程 + 4 个并发读协程（混合 Leader Lease Read 与 Follower Linearizable Read）
    // 同时在主线程穿插主动 Leader Transfer，检验完整并发历史严格线性一致！
    let mut workers = Vec::new();
    for (w, &key_name) in keys.iter().enumerate() {
        let nodes = nodes.clone();
        let history = Arc::clone(&history);
        let key = key_name.to_owned();
        workers.push(tokio::spawn(async move {
            for seq in 1..=8u64 {
                let val = (w as u64) * 100 + seq;
                let invoke = u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
                loop {
                    let target = nodes.iter().find(|n| n.is_leader()).unwrap_or(&nodes[0]);
                    if target
                        .client_write_one((key.clone(), val), RespondWhen::Applied)
                        .await
                        .is_ok()
                    {
                        let finish = u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        history.lock().unwrap().push(HistoryEntry {
                            invoke,
                            finish,
                            op: KvOp::Put {
                                key: key.clone(),
                                value: val,
                            },
                            result: KvResult::PutOk,
                        });
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }));
    }

    for &key_name in &keys {
        let nodes = nodes.clone();
        let sms = sms.clone();
        let history = Arc::clone(&history);
        let key = key_name.to_owned();
        workers.push(tokio::spawn(async move {
            for step in 0..10usize {
                let invoke = u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
                let idx = if step % 2 == 0 {
                    nodes.iter().position(Paxos::is_leader).unwrap_or(0)
                } else {
                    nodes.iter().position(|n| !n.is_leader()).unwrap_or(0)
                };
                if let Ok(rs) = nodes[idx].read_index().await {
                    while sms[idx].last_applied() < rs.index {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    let observed = collect_kv(&sms[idx]).get(&key).copied();
                    let finish = u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    history.lock().unwrap().push(HistoryEntry {
                        invoke,
                        finish,
                        op: KvOp::Get { key: key.clone() },
                        result: KvResult::Get(observed),
                    });
                }
            }
        }));
    }

    // 在读写并发高峰期主动触发一次优雅 Leader Transfer！
    tokio::time::sleep(Duration::from_millis(40)).await;
    if let Some(li) = nodes.iter().position(Paxos::is_leader) {
        let target_id = nodes[(li + 1) % 3].id();
        let _ = nodes[li].transfer_leader(target_id).await;
    }

    for w in workers {
        w.await.expect("worker join");
    }

    let recorded = history.lock().unwrap().clone();
    assert!(
        recorded.len() >= 40,
        "必须采集足够并发历史: {}",
        recorded.len()
    );
    check_linearizable(&recorded)
        .expect("真实 TCP+分段WAL+LeaseRead+FollowerRead+切主 历史必须严格线性一致");

    // 同时验证新增的生产可观测指标均有真实数据。
    let leader_idx = wait_leader(&nodes).await;
    let m = nodes[leader_idx].metrics();
    assert!(m.wal_write_count > 0 && m.wal_coalesced_ops_total >= m.wal_write_count);
    assert!(m.leader_changes_total >= 1);

    for n in &nodes {
        n.shutdown().await;
    }
}
