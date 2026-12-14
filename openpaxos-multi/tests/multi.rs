//! `openpaxos-multi` 集成测试：100 组高密度分片、空闲休眠零心跳、真实 TCP+跨组 WAL 落盘与重启、动态增删组。

use openpaxos_multi::adapters::{
    MemMultiLog, MemMultiNet, MemMultiSm, MultiPeerTable, MultiWire, TcpMultiNet, WalMultiLog,
};
use openpaxos_multi::{MultiConfig, MultiError, MultiPaxos};
use openpaxos_types::{Config, Entry, RespondWhen, declare_paxos_types};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

declare_paxos_types! {
    MultiKv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

fn fast_paxos_cfg() -> Config {
    Config {
        election_timeout_min: Duration::from_millis(80),
        election_timeout_max: Duration::from_millis(160),
        heartbeat_interval: Duration::from_millis(20),
        ..Config::default()
    }
}

async fn wait_group_leader(hosts: &[MultiPaxos<u64, MultiKv>], group: u64) -> usize {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(pos) = hosts
            .iter()
            .position(|h| h.group_view(group).is_some_and(|v| v.accepting))
        {
            return pos;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "group {group} 必须在 5s 内选出 leader"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hundred_groups_on_four_shards_elect_write_read_and_converge() {
    const GROUPS: u64 = 100;
    let wire = MultiWire::<u64, MultiKv>::new();
    let members: BTreeMap<u64, String> = (1..=3u64).map(|id| (id, format!("n{id}"))).collect();

    let host_cfg = MultiConfig {
        num_shards: 4,
        tick_interval: Duration::from_millis(15),
        enable_hibernation: false,
        ..MultiConfig::default()
    };

    let mut hosts = Vec::new();
    let mut sms = Vec::new();
    for id in 1..=3u64 {
        let log = MemMultiLog::<u64, MultiKv>::new();
        let sm = MemMultiSm::<u64, MultiKv>::new();
        let net = MemMultiNet::<u64, MultiKv>::new(wire.clone(), id);
        let host = MultiPaxos::start(id, host_cfg.clone(), log, sm.clone(), net)
            .await
            .expect("start host");
        sms.push(sm);
        hosts.push(host);
    }

    // 仅用 4 个分片 worker 承载 100 个独立共识组！
    for g in 1..=GROUPS {
        for h in &hosts {
            h.add_and_initialize_group(g, fast_paxos_cfg(), members.clone())
                .await
                .expect("add & init group");
        }
    }
    assert_eq!(hosts[0].metrics().total_groups, GROUPS);

    // 并发向全部 100 个组写入数据并做线性读。
    let mut tasks = Vec::new();
    for g in 1..=GROUPS {
        let leader_idx = wait_group_leader(&hosts, g).await;
        let leader = hosts[leader_idx].clone();
        tasks.push(tokio::spawn(async move {
            let r = leader
                .client_write_one(g, (format!("k-{g}"), g * 10), RespondWhen::Applied)
                .await
                .expect("write");
            let read = leader.read_index(g).await.expect("read_index");
            assert!(read.index >= r.first_index);
            r.first_index
        }));
    }

    let mut targets = Vec::new();
    for (i, t) in tasks.into_iter().enumerate() {
        targets.push(((i + 1) as u64, t.await.expect("join")));
    }

    // 校验全部 3 个节点 × 100 个组状态完全收敛一致！
    for (g, target_idx) in targets {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        while sms.iter().any(|sm| sm.last_applied(g) < target_idx) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "group {g} 必须全部节点收敛到 {target_idx}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let expected = (format!("k-{g}"), g * 10);
        for (nid, sm) in sms.iter().enumerate() {
            let found = sm
                .applied(g)
                .into_iter()
                .any(|e| matches!(e.entry, Entry::Normal(v) if v == expected));
            assert!(found, "node {} group {g} 缺少已提交值", nid + 1);
        }
    }

    // 确认跨组落盘确实发生了聚合（100 组共享批写）。
    let m = hosts[0].metrics();
    assert!(m.wal_batches_total > 0);
    assert!(
        m.wal_group_writes_total > m.wal_batches_total,
        "跨组 write_multi 必须合并多次组写入: writes={} batches={}",
        m.wal_group_writes_total,
        m.wal_batches_total
    );

    for h in &hosts {
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_hibernation_stops_heartbeats_and_wakes_instantly_on_write() {
    const GROUPS: u64 = 20;
    let wire = MultiWire::<u64, MultiKv>::new();
    let members: BTreeMap<u64, String> = (1..=3u64).map(|id| (id, format!("n{id}"))).collect();

    let host_cfg = MultiConfig {
        num_shards: 2,
        tick_interval: Duration::from_millis(15),
        enable_hibernation: true,
        hibernate_after_ticks: 8,
        ..MultiConfig::default()
    };

    let mut hosts = Vec::new();
    for id in 1..=3u64 {
        let host = MultiPaxos::start(
            id,
            host_cfg.clone(),
            MemMultiLog::<u64, MultiKv>::new(),
            MemMultiSm::<u64, MultiKv>::new(),
            MemMultiNet::<u64, MultiKv>::new(wire.clone(), id),
        )
        .await
        .expect("start");
        hosts.push(host);
    }

    for g in 1..=GROUPS {
        for h in &hosts {
            h.add_and_initialize_group(g, fast_paxos_cfg(), members.clone())
                .await
                .expect("init");
        }
    }

    // 等所有 20 个组选主并在静默后进入休眠态。
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if hosts
            .iter()
            .all(|h| h.metrics().hibernating_groups == GROUPS)
        {
            break;
        }
        let awake_g = (1..=GROUPS).find(|&g| {
            hosts
                .iter()
                .any(|h| h.group_view(g).is_some_and(|v| !v.hibernating))
        });
        assert!(
            tokio::time::Instant::now() < deadline,
            "所有稳态组必须进入休眠: {:?}, awake group {awake_g:?} views={:?}",
            hosts
                .iter()
                .map(|h| h.metrics().hibernating_groups)
                .collect::<Vec<_>>(),
            awake_g.map(|g| hosts.iter().map(|h| h.group_view(g)).collect::<Vec<_>>())
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // 静默窗口 300ms：休眠后绝不应再产生心跳风暴（0 条新增发送消息）！
    tokio::time::sleep(Duration::from_millis(40)).await;
    let sent_before: u64 = hosts.iter().map(|h| h.metrics().messages_sent).sum();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let sent_after: u64 = hosts.iter().map(|h| h.metrics().messages_sent).sum();
    assert_eq!(
        sent_before, sent_after,
        "休眠态 20 组在 300ms 内必须是零心跳（before={sent_before}, after={sent_after}）"
    );

    // 向休眠中的第 7 组发起写请求：必须瞬时唤醒并成功提交！
    let leader_idx = hosts
        .iter()
        .position(|h| h.group_view(7).is_some_and(|v| v.accepting))
        .expect("group 7 leader");
    let res = hosts[leader_idx]
        .client_write_one(7, ("wake".to_owned(), 777), RespondWhen::Applied)
        .await
        .expect("writing to hibernating group must wake and commit");
    assert!(res.first_index >= 2);
    assert!(
        !hosts[leader_idx].group_view(7).unwrap().hibernating,
        "写入后该组必须退出休眠态"
    );

    for h in &hosts {
        h.shutdown().await;
    }
}

static DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let p =
            std::env::temp_dir().join(format!("openpaxos-multi-{tag}-{}-{n}", std::process::id()));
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

async fn wait_group_has_val(sm: &MemMultiSm<u64, MultiKv>, group: u64, expected: (String, u64)) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sm
            .applied(group)
            .into_iter()
            .any(|e| matches!(e.entry, Entry::Normal(v) if v == expected))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "重启节点必须在 group {group} 追平 {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_group_wal_fsync_over_real_tcp_and_restart_recovery() {
    const GROUPS: u64 = 16;
    let dir = TempDir::new("tcp-wal");
    let peers: MultiPeerTable<MultiKv> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().unwrap();

    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpMultiNet::<u64, MultiKv>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind tcp"),
        );
    }
    let members: BTreeMap<u64, String> = nets
        .iter()
        .enumerate()
        .map(|(i, n)| ((i + 1) as u64, n.local_addr().to_string()))
        .collect();

    let host_cfg = MultiConfig {
        num_shards: 2,
        tick_interval: Duration::from_millis(20),
        enable_hibernation: false,
        ..MultiConfig::default()
    };

    let mut hosts = Vec::new();
    let mut sms = Vec::new();
    for (i, net) in nets.into_iter().enumerate() {
        let id = (i + 1) as u64;
        let wal = WalMultiLog::<u64, MultiKv>::open(dir.0.join(format!("n{id}")), true)
            .expect("open multi wal");
        let sm = MemMultiSm::<u64, MultiKv>::new();
        let host = MultiPaxos::start(id, host_cfg.clone(), wal, sm.clone(), net)
            .await
            .expect("start host");
        sms.push(sm);
        hosts.push(host);
    }

    // 真实磁盘 fsync 场景：16 组并发刷盘时单次 fsync 可达 15ms，选举超时设为 300..600ms 符合生产配置。
    let disk_paxos_cfg = || Config {
        election_timeout_min: Duration::from_millis(300),
        election_timeout_max: Duration::from_millis(600),
        heartbeat_interval: Duration::from_millis(60),
        ..Config::default()
    };

    for g in 1..=GROUPS {
        for h in &hosts {
            h.add_and_initialize_group(g, disk_paxos_cfg(), members.clone())
                .await
                .expect("init");
        }
    }

    // 并发写全部 16 组（走真实单 TCP 多路复用 + 真实跨组 fsync WAL）。
    let mut leaders = Vec::new();
    for g in 1..=GROUPS {
        leaders.push((g, wait_group_leader(&hosts, g).await));
    }
    let mut tasks = Vec::new();
    for &(g, li) in &leaders {
        let l = hosts[li].clone();
        tasks.push(tokio::spawn(async move {
            l.client_write_one(g, (format!("v1-{g}"), g), RespondWhen::Applied)
                .await
                .expect("v1 write")
        }));
    }
    for t in tasks {
        t.await.expect("join");
    }

    // 关闭 3 号节点，多数派继续在所有 16 个组提交第二批写。
    let node3_addr = peers.read().unwrap()[&3];
    hosts[2].shutdown().await;
    for g in 1..=GROUPS {
        let li = wait_group_leader(&hosts[0..2], g).await;
        hosts[li]
            .client_write_one(g, (format!("v2-{g}"), g + 100), RespondWhen::Applied)
            .await
            .expect("majority write while node3 down");
    }

    // 从同一个磁盘 multi.wal 重启 3 号节点并重新加载全部 16 组。
    let reborn_wal =
        WalMultiLog::<u64, MultiKv>::open(dir.0.join("n3"), true).expect("reopen wal3");
    let reborn_sm = MemMultiSm::<u64, MultiKv>::new();
    let reborn_net = TcpMultiNet::<u64, MultiKv>::bind(3, node3_addr, Arc::clone(&peers))
        .await
        .expect("rebind3");
    let reborn_host = MultiPaxos::start(3, host_cfg, reborn_wal, reborn_sm.clone(), reborn_net)
        .await
        .expect("restart host3");
    for g in 1..=GROUPS {
        reborn_host
            .add_group(g, disk_paxos_cfg())
            .await
            .expect("reload group from wal");
    }
    hosts[2] = reborn_host;
    sms[2] = reborn_sm;

    // 所有 16 组在重启节点上必须全部追平 v1 和 v2！
    for g in 1..=GROUPS {
        wait_group_has_val(&sms[2], g, (format!("v2-{g}"), g + 100)).await;
    }

    for h in &hosts {
        h.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dynamic_add_and_remove_group_lifecycle() {
    let wire = MultiWire::<u64, MultiKv>::new();
    let host = MultiPaxos::start(
        1,
        MultiConfig {
            num_shards: 2,
            ..MultiConfig::default()
        },
        MemMultiLog::<u64, MultiKv>::new(),
        MemMultiSm::<u64, MultiKv>::new(),
        MemMultiNet::<u64, MultiKv>::new(wire, 1),
    )
    .await
    .expect("start");

    let members = BTreeMap::from([(1u64, "n1".to_owned())]);
    host.add_and_initialize_group(999, fast_paxos_cfg(), members)
        .await
        .expect("add 999");
    let _ = wait_group_leader(std::slice::from_ref(&host), 999).await;
    host.client_write_one(999, ("dyn".to_owned(), 1), RespondWhen::Applied)
        .await
        .expect("write 999");
    assert_eq!(host.metrics().total_groups, 1);
    let prom = host.metrics().to_prometheus(1);
    assert!(prom.contains("openpaxos_multi_groups{node=\"1\"} 1"));
    assert!(prom.contains("# TYPE openpaxos_multi_wal_batches_total counter"));

    host.remove_group(999).await.expect("remove 999");
    assert!(!host.has_group(999));
    assert_eq!(host.metrics().total_groups, 0);
    let err = host
        .client_write_one(999, ("gone".to_owned(), 2), RespondWhen::Applied)
        .await
        .expect_err("removed group must fail");
    assert!(matches!(err, MultiError::GroupNotFound(999)));

    host.shutdown().await;
}
