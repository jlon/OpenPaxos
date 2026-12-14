//! GA-4 真实多操作系统进程 `SIGKILL` 混沌测试与高并发 Soak 线性一致性验证。
//!
//! 1. `real_os_processes_sigkill_restart_and_leader_failover_is_linearizable`：
//!    启动 3 个独立 OS 进程（`kv_node`，真实 TCP + HMAC 鉴权 + 真 `WalLog(fsync=true)`），
//!    并发执行 `PUT` + Leader Lease `GET` + Follower 线性 `GET`，先后对 Follower 与 Leader
//!    执行真实操作系统 `SIGKILL` 强杀并从同一 WAL 目录重启恢复，最终通过 Herlihy-Wing
//!    精确线性一致性检验与三进程状态全量收敛核验。
//! 2. `high_concurrency_soak_linearizability_snapshots_and_metrics`：
//!    320 并发操作 + 周期性自动快照与日志压缩 + 运行期 Leader 转让，
//!    校验线性一致性、零出站丢包、快照与 WAL 落盘指标均符合预期。

use kv_tcp::{PeerTable, TcpNet};
use openpaxos::prelude::*;
use openpaxos::testing::linearizability::{HistoryEntry, KvOp, KvResult, check_linearizable};
use openpaxos_memstore::MemSm;
use openpaxos_walstore::{WalLog, WalOptions};
use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener as StdTcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

declare_paxos_types! {
    SoakKv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("openpaxos-ga4-{tag}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn reserve_free_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

/// 管理 3 个真实 OS 子进程，确保任何 panic/提前返回时 `Drop` 无条件强杀清理子进程。
struct ProcessCluster {
    data_root: TempDir,
    peers_arg: String,
    rpc_ports: [u16; 3],
    psk: String,
    children: [Option<Child>; 3],
}

impl ProcessCluster {
    fn new(tag: &str) -> Self {
        let paxos_ports = [
            reserve_free_port(),
            reserve_free_port(),
            reserve_free_port(),
        ];
        let rpc_ports = [
            reserve_free_port(),
            reserve_free_port(),
            reserve_free_port(),
        ];
        let peers_arg = format!(
            "1=127.0.0.1:{},2=127.0.0.1:{},3=127.0.0.1:{}",
            paxos_ports[0], paxos_ports[1], paxos_ports[2]
        );
        Self {
            data_root: TempDir::new(tag),
            peers_arg,
            rpc_ports,
            psk: "ga4-chaos-cluster-psk-2026".to_string(),
            children: [None, None, None],
        }
    }

    fn spawn_node(&mut self, idx: usize, bootstrap: bool) {
        let id = (idx + 1) as u64;
        let wal_dir = self.data_root.path().join(format!("node-{id}"));
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kv_node"));
        cmd.arg("--id")
            .arg(id.to_string())
            .arg("--data-dir")
            .arg(&wal_dir)
            .arg("--peers")
            .arg(&self.peers_arg)
            .arg("--rpc-port")
            .arg(self.rpc_ports[idx].to_string())
            .arg("--cluster-id")
            .arg("42")
            .arg("--psk")
            .arg(&self.psk)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if bootstrap {
            cmd.arg("--bootstrap");
        }
        let child = cmd.spawn().expect("spawn kv_node child process");
        self.children[idx] = Some(child);
    }

    /// 发送真实操作系统 `SIGKILL` 立即强杀目标子进程并回收僵尸进程。
    fn sigkill_node(&mut self, idx: usize) {
        if let Some(mut child) = self.children[idx].take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    fn rpc_port(&self, idx: usize) -> u16 {
        self.rpc_ports[idx]
    }
}

impl Drop for ProcessCluster {
    fn drop(&mut self) {
        for slot in &mut self.children {
            if let Some(mut child) = slot.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

async fn rpc_call(port: u16, req: &str) -> Result<String, String> {
    let stream = tokio::time::timeout(
        Duration::from_secs(2),
        TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .map_err(|_| "connect timeout".to_string())?
    .map_err(|e| format!("connect err: {e}"))?;
    let (r, mut w) = stream.into_split();
    w.write_all(req.as_bytes())
        .await
        .map_err(|e| format!("write err: {e}"))?;
    w.write_all(b"\n")
        .await
        .map_err(|e| format!("write nl err: {e}"))?;
    w.flush().await.map_err(|e| format!("flush err: {e}"))?;

    let mut line = String::new();
    let mut br = BufReader::new(r);
    tokio::time::timeout(Duration::from_secs(5), br.read_line(&mut line))
        .await
        .map_err(|_| "rpc read timeout".to_string())?
        .map_err(|e| format!("read err: {e}"))?;
    Ok(line.trim().to_string())
}

async fn wait_rpc_ready(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(resp) = rpc_call(port, "STATUS").await
            && resp.starts_with("OK ")
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "kv_node rpc port {port} did not become ready"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_leader_idx(ports: &[u16; 3], alive: &[usize]) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        for &idx in alive {
            if let Ok(resp) = rpc_call(ports[idx], "STATUS").await
                && resp.contains("accepting=true")
            {
                return idx;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no leader elected among alive OS processes {alive:?}"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
}

async fn put_with_retry(
    ports: &[u16; 3],
    alive: &[usize],
    t0: Instant,
    key: &str,
    val: u64,
) -> HistoryEntry {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        for &idx in alive {
            let invoke = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if let Ok(resp) = rpc_call(ports[idx], &format!("PUT {key} {val}")).await
                && resp.starts_with("OK ")
            {
                let finish = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                return HistoryEntry {
                    invoke,
                    finish,
                    op: KvOp::Put {
                        key: key.to_string(),
                        value: val,
                    },
                    result: KvResult::PutOk,
                };
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "PUT {key}={val} failed to commit across alive nodes {alive:?}"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn get_from_node(port: u16, t0: Instant, key: &str) -> Option<HistoryEntry> {
    let invoke = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let resp = rpc_call(port, &format!("GET {key}")).await.ok()?;
    let body = resp.strip_prefix("OK ")?;
    let val_str = body.split_whitespace().next()?;
    let val = if val_str == "none" {
        None
    } else {
        Some(val_str.parse::<u64>().ok()?)
    };
    let finish = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    Some(HistoryEntry {
        invoke,
        finish,
        op: KvOp::Get {
            key: key.to_string(),
        },
        result: KvResult::Get(val),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn real_os_processes_sigkill_restart_and_leader_failover_is_linearizable() {
    let mut cluster = ProcessCluster::new("sigkill");
    for idx in 0..3 {
        cluster.spawn_node(idx, true);
    }
    for idx in 0..3 {
        wait_rpc_ready(cluster.rpc_port(idx)).await;
    }

    let ports = cluster.rpc_ports;
    let t0 = Instant::now();
    let mut history: Vec<HistoryEntry> = Vec::new();
    let leader0 = wait_leader_idx(&ports, &[0, 1, 2]).await;

    // 阶段 A：三进程稳态并发写 + Leader Lease 读 + Follower 线性读。
    for step in 1..=9u64 {
        let key = format!("k{}", step % 3);
        let follower = (leader0 + 1) % 3;
        let (put_ev, r_lead, r_fol) = tokio::join!(
            put_with_retry(&ports, &[0, 1, 2], t0, &key, step),
            get_from_node(ports[leader0], t0, &key),
            get_from_node(ports[follower], t0, &key),
        );
        history.push(put_ev);
        if let Some(ev) = r_lead {
            history.push(ev);
        }
        if let Some(ev) = r_fol {
            history.push(ev);
        }
    }

    // 阶段 B：对 Follower 执行真实 OS SIGKILL，存活 2/3 继续写，然后从同一 WAL 目录重启该进程。
    let dead_follower = (leader0 + 1) % 3;
    let survivors_b: Vec<usize> = (0..3).filter(|&i| i != dead_follower).collect();
    cluster.sigkill_node(dead_follower);

    for step in 10..=15u64 {
        let key = format!("k{}", step % 3);
        let ev = put_with_retry(&ports, &survivors_b, t0, &key, step).await;
        history.push(ev);
        if let Some(r) = get_from_node(ports[survivors_b[0]], t0, &key).await {
            history.push(r);
        }
    }

    // 重启被强杀的 Follower（不传 --bootstrap，完全从真磁盘 WAL 恢复并追赶增量日志）。
    cluster.spawn_node(dead_follower, false);
    wait_rpc_ready(ports[dead_follower]).await;
    let post_b = put_with_retry(&ports, &[0, 1, 2], t0, "k0", 16).await;
    history.push(post_b);

    // 等重启后的 Follower 追平最新水位，再杀当前 Leader，验证真实 Leader 强杀切换。
    let cur_leader = wait_leader_idx(&ports, &[0, 1, 2]).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let s_lead = rpc_call(ports[cur_leader], "STATUS")
            .await
            .unwrap_or_default();
        let s_fol = rpc_call(ports[dead_follower], "STATUS")
            .await
            .unwrap_or_default();
        let d_lead = s_lead
            .split_whitespace()
            .find_map(|p| p.strip_prefix("decided="))
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let d_fol = s_fol
            .split_whitespace()
            .find_map(|p| p.strip_prefix("decided="))
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        if d_lead > 0 && d_fol >= d_lead {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "restarted follower failed to catch up before leader SIGKILL"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    // 阶段 C：真实 OS SIGKILL 当前 Leader -> 剩余 2 进程自动选出新 Leader 并继续写读！
    let survivors_c: Vec<usize> = (0..3).filter(|&i| i != cur_leader).collect();
    cluster.sigkill_node(cur_leader);
    let new_leader = wait_leader_idx(&ports, &survivors_c).await;
    assert_ne!(new_leader, cur_leader);

    for step in 17..=22u64 {
        let key = format!("k{}", step % 3);
        let ev = put_with_retry(&ports, &survivors_c, t0, &key, step).await;
        history.push(ev);
        for &n in &survivors_c {
            if let Some(r) = get_from_node(ports[n], t0, &key).await {
                history.push(r);
            }
        }
    }

    // 重启被强杀的旧 Leader，验证全集群 3 进程最终状态完全收敛！
    cluster.spawn_node(cur_leader, false);
    wait_rpc_ready(ports[cur_leader]).await;

    let final_put = put_with_retry(&ports, &[0, 1, 2], t0, "k2", 99).await;
    history.push(final_put);
    for port in ports {
        if let Some(r) = get_from_node(port, t0, "k2").await {
            history.push(r);
        }
    }

    // 1. 严格 Herlihy-Wing 线性一致性数学检验！
    check_linearizable(&history).expect("multi-process SIGKILL history must be linearizable");

    // 2. 三个独立 OS 进程最终状态全量字节级一致！
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let d0 = rpc_call(ports[0], "DUMP").await.unwrap_or_default();
        let d1 = rpc_call(ports[1], "DUMP").await.unwrap_or_default();
        let d2 = rpc_call(ports[2], "DUMP").await.unwrap_or_default();
        if d0.starts_with("OK ") && d0 == d1 && d1 == d2 && d0.contains("k2=99") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "3 OS processes failed to converge: d0={d0:?} d1={d1:?} d2={d2:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 优雅关闭 3 个子进程（Drop 兜底也会清理）。
    for port in ports {
        let _ = rpc_call(port, "SHUTDOWN").await;
    }
}

fn collect_soak_kv(sm: &MemSm<SoakKv>) -> BTreeMap<String, u64> {
    let mut map = BTreeMap::new();
    for e in sm.applied() {
        if let Entry::Normal((k, v)) = e.entry {
            map.insert(k, v);
        }
    }
    map
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn high_concurrency_soak_linearizability_snapshots_and_metrics() {
    let dir = TempDir::new("soak");
    let peers: PeerTable<SoakKv> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let psk = b"soak-test-cluster-secret".to_vec();

    let cfg = Config {
        election_timeout_min: Duration::from_millis(160),
        election_timeout_max: Duration::from_millis(320),
        heartbeat_interval: Duration::from_millis(30),
        enable_lease_read: true,
        enable_follower_read: true,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(40),
        ..Config::default()
    };
    let wal_opts = WalOptions {
        sync_on_write: false,
        segment_size_bytes: 2048,
    };

    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpNet::<SoakKv>::bind_authenticated(
                id,
                bind_zero,
                Arc::clone(&peers),
                9,
                Some(psk.clone()),
            )
            .await
            .expect("bind"),
        );
    }
    let members: BTreeMap<u64, String> = (0..3usize)
        .map(|idx| ((idx + 1) as u64, nets[idx].local_addr().to_string()))
        .collect();

    let mut nodes = Vec::new();
    let mut sms = Vec::new();
    for (idx, net) in nets.into_iter().enumerate() {
        let id = (idx + 1) as u64;
        let wal = WalLog::<SoakKv>::open_with_options(dir.path().join(format!("n{id}")), wal_opts)
            .expect("open wal");
        let sm = MemSm::<SoakKv>::new();
        let node = Paxos::start(id, cfg.clone(), wal, sm.clone(), net)
            .await
            .expect("start");
        node.initialize(members.clone()).await.expect("init");
        nodes.push(node);
        sms.push(sm);
    }

    // 等选出初始 Leader。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let init_leader = loop {
        if let Some(pos) = nodes.iter().position(|n| n.view().accepting) {
            break pos;
        }
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let t0 = Instant::now();
    let history = Arc::new(Mutex::new(Vec::<HistoryEntry>::new()));

    // 8 个并发客户端各操作独立键（每键 40 次读写混合 = 320 并发操作），中途触发一次主动 Leader 转让。
    let mut handles = Vec::new();
    for worker in 0..8usize {
        let nodes = nodes.clone();
        let sms = sms.clone();
        let history = Arc::clone(&history);
        handles.push(tokio::spawn(async move {
            let key = format!("sk{worker}");
            for step in 1..=40u64 {
                if step % 2 == 1 {
                    let val = (worker as u64) * 1000 + step;
                    let invoke = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    let mut done = false;
                    for _ in 0..30 {
                        let Some(l) = nodes.iter().position(|n| n.view().accepting) else {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            continue;
                        };
                        if nodes[l]
                            .client_write_one((key.clone(), val), RespondWhen::Applied)
                            .await
                            .is_ok()
                        {
                            let finish = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            history.lock().unwrap().push(HistoryEntry {
                                invoke,
                                finish,
                                op: KvOp::Put {
                                    key: key.clone(),
                                    value: val,
                                },
                                result: KvResult::PutOk,
                            });
                            done = true;
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(15)).await;
                    }
                    assert!(done, "worker {worker} step {step} write failed");
                } else {
                    // 交替从 Leader（Lease Read）与 Follower（Follower Read）发起线性读。
                    let target = (worker + usize::try_from(step).unwrap_or(0)) % 3;
                    let invoke = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    if let Ok(rs) = nodes[target].read_index().await {
                        let mut rx = nodes[target].watch_view();
                        while sms[target].last_applied() < rs.index {
                            let _ =
                                tokio::time::timeout(Duration::from_millis(20), rx.changed()).await;
                        }
                        let val = collect_soak_kv(&sms[target]).get(&key).copied();
                        let finish = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                        history.lock().unwrap().push(HistoryEntry {
                            invoke,
                            finish,
                            op: KvOp::Get { key: key.clone() },
                            result: KvResult::Get(val),
                        });
                    }
                }
            }
        }));
    }

    // 并发写读进行到中途，触发一次运行期 Leader 转让！
    tokio::time::sleep(Duration::from_millis(80)).await;
    let transfer_target = ((init_leader + 1) % 3) as u64 + 1;
    let _ = nodes[init_leader].transfer_leader(transfer_target).await;

    for h in handles {
        h.await.expect("worker join");
    }

    let recorded = history.lock().unwrap().clone();
    assert!(
        recorded.len() >= 200,
        "expected >= 200 recorded linearizable ops, got {}",
        recorded.len()
    );
    check_linearizable(&recorded).expect("320-op concurrent soak history must be linearizable");

    // 校验所有节点收敛 + 快照/WAL/背压指标健康。
    let max_decided = nodes
        .iter()
        .map(|n| n.view().decided_idx)
        .max()
        .unwrap_or(0);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    for (i, n) in nodes.iter().enumerate() {
        let mut rx = n.watch_view();
        while sms[i].last_applied() < max_decided {
            assert!(
                tokio::time::Instant::now() < deadline,
                "soak converge timeout"
            );
            let _ = tokio::time::timeout(Duration::from_millis(30), rx.changed()).await;
        }
    }
    let kv0 = collect_soak_kv(&sms[0]);
    let kv1 = collect_soak_kv(&sms[1]);
    let kv2 = collect_soak_kv(&sms[2]);
    assert_eq!(kv0.len(), 8);
    assert_eq!(kv0, kv1);
    assert_eq!(kv1, kv2);

    let total_snaps: u64 = nodes.iter().map(|n| n.view().metrics.snapshots_built).sum();
    let total_wal: u64 = nodes.iter().map(|n| n.view().metrics.wal_write_count).sum();
    let total_drops: u64 = nodes
        .iter()
        .map(|n| n.view().metrics.outbound_dropped_total)
        .sum();
    assert!(total_snaps >= 1, "soak must trigger automatic snapshots");
    assert!(total_wal >= 10, "soak must record WAL writes");
    assert_eq!(total_drops, 0, "soak must have zero outbound drops");

    for n in &nodes {
        n.shutdown().await;
    }
}
