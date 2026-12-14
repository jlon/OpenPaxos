//! `OpenPaxos` 性能基准测试套件（建议 `cargo run --release -p openpaxos-bench`）。
//!
//! 覆盖四个维度的真实指标：
//! 1. 纯 `Engine::handle` 热路径吞吐与单步延迟（ns/op）。
//! 2. 3 节点内存集群：单客户端串行写 vs 64 并发 Group Commit 写（ops/s、P50/P99、批次比）。
//! 3. 3 节点内存集群：并发线性一致读 `read_index` QPS 与 P50/P99。
//! 4. 3 节点真实 TCP + 磁盘 WAL (`fsync`)：串行写 vs 64 并发 Group Commit 写（ops/s、加速比）。

use kv_tcp::{PeerTable, TcpNet};
use openpaxos::prelude::*;
use openpaxos::testing::network::{MemNet, Wire};
use openpaxos_engine::{Engine, Event, NodeState};
use openpaxos_memstore::{MemLog, MemSm};
use openpaxos_multi::adapters::{MemMultiSm, MultiPeerTable, TcpMultiNet, WalMultiLog};
use openpaxos_multi::{MultiConfig, MultiPaxos};
use openpaxos_walstore::{WalLog, WalOptions};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

declare_paxos_types! {
    BenchCfg { NodeId = u64, Node = String, Cmd = u64 }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn fast_config() -> Config {
    Config {
        election_timeout_min: Duration::from_millis(80),
        election_timeout_max: Duration::from_millis(160),
        heartbeat_interval: Duration::from_millis(20),
        ..Config::default()
    }
}

fn make_synced_leader_engine() -> (Engine<BenchCfg>, Ballot<u64>) {
    let mut voters = BTreeMap::new();
    for id in 1..=3u64 {
        voters.insert(id, format!("n{id}"));
    }
    let maj = QuorumRule::Majority(Majority::new([1, 2, 3]).unwrap());
    let cluster = ClusterConfig::new(
        voters,
        BothQuorums::Single {
            read: maj.clone(),
            write: maj,
        },
    )
    .unwrap();
    let state = NodeState::restore(LogState {
        promised: Ballot::zero(),
        accepted_ballot: Ballot::zero(),
        accepted_idx: 0,
        decided_idx: 0,
        first_index: 1,
        last_index: 0,
        last_config: Some((0, cluster)),
    });
    let mut eng = Engine::<BenchCfg>::new(1, fast_config(), state, Instant::now(), 0);
    let _ = eng.handle(Event::Tick {
        now: Instant::now() + Duration::from_secs(1),
    });
    // Pre-Vote 阶段：收到多数派 PreVoteResp 后进入正式 Prepare。
    let pre_ballot = Ballot::new(0, 1, 0, 1);
    for peer in [2u64, 3] {
        let _ = eng.handle(Event::Recv {
            from: peer,
            msg: Message::PreVoteResp {
                ballot: pre_ballot,
                granted: true,
            },
        });
    }
    let b = eng.state.promised;
    let empty_state = |ab| LogState {
        promised: b,
        accepted_ballot: ab,
        accepted_idx: 0,
        decided_idx: 0,
        first_index: 1,
        last_index: 0,
        last_config: None,
    };
    let _ = eng.handle(Event::LogWritten {
        io: LogIoId {
            ballot: b,
            upto: 0,
            purpose: IoPurpose::Promised,
        },
        state: empty_state(Ballot::zero()),
        result: Ok(()),
    });
    for peer in [2u64, 3] {
        let _ = eng.handle(Event::Recv {
            from: peer,
            msg: Message::Promise {
                ballot: b,
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
            },
        });
    }
    let _ = eng.handle(Event::LogWritten {
        io: LogIoId {
            ballot: b,
            upto: 0,
            purpose: IoPurpose::Adopted,
        },
        state: empty_state(b),
        result: Ok(()),
    });
    for peer in [2u64, 3] {
        let _ = eng.handle(Event::Recv {
            from: peer,
            msg: Message::Accepted { ballot: b, upto: 0 },
        });
    }
    assert!(matches!(eng.state.mode, openpaxos_engine::Mode::Leader(_)));
    (eng, b)
}

fn bench_pure_engine() {
    const N: u64 = 50_000;
    let (mut eng, b) = make_synced_leader_engine();
    let t0 = Instant::now();
    for i in 1..=N {
        let _ = eng.handle(Event::Propose {
            entries: vec![i],
            when: RespondWhen::Decided,
            respond: Responder::new(|_| {}),
        });
        let _ = eng.handle(Event::LogWritten {
            io: LogIoId {
                ballot: b,
                upto: i,
                purpose: IoPurpose::Appended,
            },
            state: LogState {
                promised: b,
                accepted_ballot: b,
                accepted_idx: i,
                decided_idx: i - 1,
                first_index: 1,
                last_index: i,
                last_config: None,
            },
            result: Ok(()),
        });
        let _ = eng.handle(Event::Recv {
            from: 2,
            msg: Message::Accepted { ballot: b, upto: i },
        });
        let _ = eng.handle(Event::LogWritten {
            io: LogIoId {
                ballot: b,
                upto: i,
                purpose: IoPurpose::Decided,
            },
            state: LogState {
                promised: b,
                accepted_ballot: b,
                accepted_idx: i,
                decided_idx: i,
                first_index: 1,
                last_index: i,
                last_config: None,
            },
            result: Ok(()),
        });
    }
    let elapsed = t0.elapsed();
    #[allow(clippy::cast_precision_loss)]
    let ops = (N as f64) / elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let ns_per_commit = (elapsed.as_nanos() as f64) / (N as f64);
    println!(
        "[1] Pure Engine (3-node full commit cycle, {N} commits): {ops:.0} commits/s | {ns_per_commit:.0} ns/commit ({:.0} ns/event)",
        ns_per_commit / 4.0
    );
}

async fn run_seq_writes(leader: &Paxos<BenchCfg>, count: u64, label: &str) -> f64 {
    let mut lats = Vec::with_capacity(usize::try_from(count).unwrap());
    let t0 = Instant::now();
    for i in 1..=count {
        let s = Instant::now();
        leader
            .client_write_one(i, RespondWhen::Applied)
            .await
            .expect("seq write");
        lats.push(s.elapsed());
    }
    let elapsed = t0.elapsed();
    lats.sort_unstable();
    #[allow(clippy::cast_precision_loss)]
    let ops = (count as f64) / elapsed.as_secs_f64();
    println!(
        "{label} (1 client, {count} ops): {ops:.0} ops/s | P50={:?} P99={:?}",
        percentile(&lats, 0.50),
        percentile(&lats, 0.99),
    );
    ops
}

async fn run_conc_writes(
    leader: &Paxos<BenchCfg>,
    clients: usize,
    per_client: u64,
    baseline_ops: f64,
    label: &str,
) {
    let before = leader.metrics();
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for c in 0..clients {
        let l = leader.clone();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(usize::try_from(per_client).unwrap());
            for j in 0..per_client {
                let s = Instant::now();
                l.client_write_one((c as u64) * 1000 + j, RespondWhen::Applied)
                    .await
                    .expect("conc write");
                lats.push(s.elapsed());
            }
            lats
        }));
    }
    let mut lats = Vec::with_capacity(clients * usize::try_from(per_client).unwrap());
    for h in handles {
        lats.extend(h.await.expect("join"));
    }
    let elapsed = t0.elapsed();
    let after = leader.metrics();
    lats.sort_unstable();
    let total = (clients as u64) * per_client;
    let batches = (after.propose_batches_total - before.propose_batches_total).max(1);
    #[allow(clippy::cast_precision_loss)]
    let ops = (total as f64) / elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let avg_batch = (total as f64) / (batches as f64);
    println!(
        "{label} ({clients} clients, {total} ops): {ops:.0} ops/s ({:.1}x) | avg_batch={avg_batch:.1} | cache_hits={} | P50={:?} P99={:?}",
        ops / baseline_ops,
        after.log_cache_hits - before.log_cache_hits,
        percentile(&lats, 0.50),
        percentile(&lats, 0.99),
    );
}

async fn run_conc_reads(leader: &Paxos<BenchCfg>, clients: usize, per_client: u64, label: &str) {
    let before = leader.metrics();
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(clients);
    for _ in 0..clients {
        let l = leader.clone();
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(usize::try_from(per_client).unwrap());
            for _ in 0..per_client {
                let s = Instant::now();
                l.read_index().await.expect("read_index");
                lats.push(s.elapsed());
            }
            lats
        }));
    }
    let mut lats = Vec::with_capacity(clients * usize::try_from(per_client).unwrap());
    for h in handles {
        lats.extend(h.await.expect("join"));
    }
    let elapsed = t0.elapsed();
    let after = leader.metrics();
    lats.sort_unstable();
    let total = (clients as u64) * per_client;
    let batches = (after.read_batches_total - before.read_batches_total).max(1);
    #[allow(clippy::cast_precision_loss)]
    let qps = (total as f64) / elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let avg_batch = (total as f64) / (batches as f64);
    println!(
        "{label} ({clients} clients, {total} reads): {qps:.0} QPS | avg_batch={avg_batch:.1} | P50={:?} P99={:?}",
        percentile(&lats, 0.50),
        percentile(&lats, 0.99),
    );
}

async fn wait_leader(nodes: &[Paxos<BenchCfg>]) -> Paxos<BenchCfg> {
    loop {
        if let Some(n) = nodes.iter().find(|n| n.is_leader()) {
            return n.clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn bench_mem_cluster() {
    let wire = Wire::<BenchCfg>::new();
    let members: BTreeMap<u64, String> = (1..=3u64).map(|id| (id, format!("mem-{id}"))).collect();
    let mut nodes = Vec::new();
    for id in 1..=3u64 {
        let peers: Vec<u64> = (1..=3u64).filter(|p| *p != id).collect();
        let node = Paxos::start(
            id,
            fast_config(),
            MemLog::<BenchCfg>::new(),
            MemSm::<BenchCfg>::new(),
            MemNet::<BenchCfg>::new(wire.clone(), id, peers),
        )
        .await
        .expect("start");
        node.initialize(members.clone()).await.expect("init");
        nodes.push(node);
    }

    let leader = wait_leader(&nodes).await;
    let seq_ops = run_seq_writes(&leader, 500, "[2a] 3-node Mem Sequential").await;
    run_conc_writes(&leader, 64, 50, seq_ops, "[2b] 3-node Mem Group Commit").await;
    run_conc_reads(&leader, 64, 50, "[3a] 3-node Mem ReadProbe ReadIndex").await;

    for n in &nodes {
        n.shutdown().await;
    }

    // 3b: 0-RTT Leader Lease Read（64 并发客户端 × 200 读 = 12,800 次线性读）
    let wire2 = Wire::<BenchCfg>::new();
    let mut lease_cfg = fast_config();
    lease_cfg.enable_lease_read = true;
    let mut lease_nodes = Vec::new();
    for id in 1..=3u64 {
        let peers: Vec<u64> = (1..=3u64).filter(|p| *p != id).collect();
        let node = Paxos::start(
            id,
            lease_cfg.clone(),
            MemLog::<BenchCfg>::new(),
            MemSm::<BenchCfg>::new(),
            MemNet::<BenchCfg>::new(wire2.clone(), id, peers),
        )
        .await
        .expect("start lease");
        node.initialize(members.clone()).await.expect("init");
        lease_nodes.push(node);
    }
    let lease_leader = wait_leader(&lease_nodes).await;
    // 先写 1 条并等 1 个心跳刷新多数派租约。
    lease_leader
        .client_write_one(1, RespondWhen::Applied)
        .await
        .expect("warmup");
    tokio::time::sleep(Duration::from_millis(40)).await;
    run_conc_reads(&lease_leader, 64, 200, "[3b] 3-node Mem 0-RTT Lease Read").await;
    for n in &lease_nodes {
        n.shutdown().await;
    }
}

async fn bench_tcp_wal_cluster() {
    let dir = std::env::temp_dir().join(format!("openpaxos-bench-tcp-wal-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("mkdir");

    let peers: PeerTable<BenchCfg> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpNet::<BenchCfg>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind"),
        );
    }
    let members: BTreeMap<u64, String> = nets
        .iter()
        .enumerate()
        .map(|(i, n)| ((i + 1) as u64, n.local_addr().to_string()))
        .collect();

    let wal_opts = WalOptions {
        sync_on_write: true,
        ..WalOptions::default()
    };
    let mut nodes = Vec::new();
    for (i, net) in nets.into_iter().enumerate() {
        let id = (i + 1) as u64;
        let wal = WalLog::<BenchCfg>::open_with_options(dir.join(format!("n{id}")), wal_opts)
            .expect("wal");
        let node = Paxos::start(id, fast_config(), wal, MemSm::<BenchCfg>::new(), net)
            .await
            .expect("start");
        node.initialize(members.clone()).await.expect("init");
        nodes.push(node);
    }

    let leader = wait_leader(&nodes).await;
    let seq_ops = run_seq_writes(&leader, 40, "[4a] 3-node TCP+WAL(fsync) Sequential").await;
    run_conc_writes(
        &leader,
        64,
        5,
        seq_ops,
        "[4b] 3-node TCP+WAL(fsync) Group Commit",
    )
    .await;

    for n in &nodes {
        n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[allow(clippy::too_many_lines)]
async fn bench_multi_group_tcp_wal() {
    const GROUPS: u64 = 64;
    const WRITES_PER_GROUP: u64 = 5;
    let dir = std::env::temp_dir().join(format!(
        "openpaxos-bench-multi-tcp-wal-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("mkdir");

    let peers: MultiPeerTable<BenchCfg> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpMultiNet::<u64, BenchCfg>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind"),
        );
    }
    let members: BTreeMap<u64, String> = nets
        .iter()
        .enumerate()
        .map(|(i, n)| ((i + 1) as u64, n.local_addr().to_string()))
        .collect();

    let host_cfg = MultiConfig {
        num_shards: 4,
        tick_interval: Duration::from_millis(20),
        enable_hibernation: false,
        ..MultiConfig::default()
    };
    let paxos_cfg = Config {
        election_timeout_min: Duration::from_millis(300),
        election_timeout_max: Duration::from_millis(600),
        heartbeat_interval: Duration::from_millis(60),
        ..Config::default()
    };

    let mut hosts = Vec::new();
    for (i, net) in nets.into_iter().enumerate() {
        let id = (i + 1) as u64;
        let wal = WalMultiLog::<u64, BenchCfg>::open(dir.join(format!("n{id}")), true)
            .expect("multi wal");
        let host = MultiPaxos::start(
            id,
            host_cfg.clone(),
            wal,
            MemMultiSm::<u64, BenchCfg>::new(),
            net,
        )
        .await
        .expect("start host");
        hosts.push(host);
    }
    for g in 1..=GROUPS {
        for h in &hosts {
            h.add_and_initialize_group(g, paxos_cfg.clone(), members.clone())
                .await
                .expect("init group");
        }
    }

    let mut leaders = Vec::with_capacity(usize::try_from(GROUPS).unwrap());
    for g in 1..=GROUPS {
        let li = loop {
            if let Some(pos) = hosts
                .iter()
                .position(|h| h.group_view(g).is_some_and(|v| v.accepting))
            {
                break pos;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        };
        leaders.push((g, hosts[li].clone()));
    }

    let before_batches: u64 = hosts.iter().map(|h| h.metrics().wal_batches_total).sum();
    let before_writes: u64 = hosts
        .iter()
        .map(|h| h.metrics().wal_group_writes_total)
        .sum();
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(leaders.len());
    for (g, leader) in leaders {
        handles.push(tokio::spawn(async move {
            let mut lats = Vec::with_capacity(usize::try_from(WRITES_PER_GROUP).unwrap());
            for j in 0..WRITES_PER_GROUP {
                let s = Instant::now();
                leader
                    .client_write_one(g, g * 100 + j, RespondWhen::Applied)
                    .await
                    .expect("multi write");
                lats.push(s.elapsed());
            }
            lats
        }));
    }
    let mut lats = Vec::new();
    for h in handles {
        lats.extend(h.await.expect("join"));
    }
    let elapsed = t0.elapsed();
    lats.sort_unstable();
    let after_batches: u64 = hosts.iter().map(|h| h.metrics().wal_batches_total).sum();
    let after_writes: u64 = hosts
        .iter()
        .map(|h| h.metrics().wal_group_writes_total)
        .sum();
    let total_ops = GROUPS * WRITES_PER_GROUP;
    let delta_batches = (after_batches - before_batches).max(1);
    let delta_writes = after_writes - before_writes;
    #[allow(clippy::cast_precision_loss)]
    let ops = (total_ops as f64) / elapsed.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let coalesce_ratio = (delta_writes as f64) / (delta_batches as f64);
    println!(
        "[5]  Multi-Paxos 64-Group TCP+WAL(fsync) (4 shards, {total_ops} ops): {ops:.0} ops/s | wal_coalesce={coalesce_ratio:.1}x | P50={:?} P99={:?}",
        percentile(&lats, 0.50),
        percentile(&lats, 0.99),
    );

    for h in &hosts {
        h.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    println!("=== OpenPaxos Industrial Benchmark Suite ===");
    bench_pure_engine();
    bench_mem_cluster().await;
    bench_tcp_wal_cluster().await;
    bench_multi_group_tcp_wal().await;
}
