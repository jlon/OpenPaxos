//! 三节点真实 TCP + 磁盘 WAL 持久化 KV 示例。
//!
//! 运行：`cargo run -p kv-tcp`

use kv_tcp::{PeerTable, TcpNet};
use openpaxos::prelude::*;
use openpaxos_memstore::MemSm;
use openpaxos_walstore::WalLog;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

declare_paxos_types! {
    TcpKv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

fn fast_config() -> Config {
    Config {
        election_timeout_min: Duration::from_millis(120),
        election_timeout_max: Duration::from_millis(240),
        heartbeat_interval: Duration::from_millis(30),
        ..Config::default()
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let base_dir =
        std::env::temp_dir().join(format!("openpaxos-kv-tcp-demo-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base_dir);
    std::fs::create_dir_all(&base_dir).expect("create demo dir");

    let peers: PeerTable<TcpKv> = Arc::new(RwLock::new(BTreeMap::new()));
    let bind_zero: SocketAddr = "127.0.0.1:0".parse().expect("addr");

    let mut nets = Vec::new();
    for id in 1..=3u64 {
        nets.push(
            TcpNet::<TcpKv>::bind(id, bind_zero, Arc::clone(&peers))
                .await
                .expect("bind tcp"),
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
        let wal = WalLog::<TcpKv>::open(base_dir.join(format!("node-{id}"))).expect("open wal");
        let sm = MemSm::<TcpKv>::new();
        let node = Paxos::start(id, fast_config(), wal, sm.clone(), net)
            .await
            .expect("start node");
        node.initialize(members.clone()).await.expect("init");
        sms.push(sm);
        nodes.push(node);
    }

    // 通过 watch_view 等待选主完成。
    let leader_idx = loop {
        if let Some(pos) = nodes.iter().position(Paxos::is_leader) {
            break pos;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let leader = nodes[leader_idx].clone();
    println!("TCP+WAL leader elected: node {}", leader.id());

    // 并发写入 12 条（走真实 TCP + fsync WAL + Group Commit）。
    let mut handles = Vec::new();
    for i in 1..=12u64 {
        let l = leader.clone();
        handles.push(tokio::spawn(async move {
            l.client_write_one((format!("k{}", i % 4), i), RespondWhen::Applied)
                .await
                .expect("write")
        }));
    }
    for h in handles {
        let r = h.await.expect("join");
        let _ = r.first_index;
    }

    let read = leader.read_index().await.expect("linearizable read");
    let m = leader.metrics();
    println!(
        "linearizable read_index={}, proposals={}, batches={}, log_cache_hits={}",
        read.index, m.proposals_total, m.propose_batches_total, m.log_cache_hits
    );

    // 等所有节点追平 decided_idx。
    let target = read.index;
    for n in &nodes {
        let mut rx = n.watch_view();
        tokio::time::timeout(Duration::from_secs(3), async {
            while rx.borrow().decided_idx < target {
                rx.changed().await.expect("watch");
            }
        })
        .await
        .expect("converge");
    }

    for (i, sm) in sms.iter().enumerate() {
        let mut kv = BTreeMap::new();
        for e in sm.applied() {
            if let Entry::Normal((k, v)) = e.entry {
                kv.insert(k, v);
            }
        }
        println!("node {} KV => {kv:?}", i + 1);
    }

    for n in &nodes {
        n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&base_dir);
}
