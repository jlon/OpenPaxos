//! 独立操作系统进程节点二进制：运行真实 `Paxos` + 真实 `TcpNet` + 真实分段 `WalLog(fsync)`，
//! 并通过本地换行分隔 TCP RPC 提供 `PUT` / `GET` / `STATUS` / `DUMP` / `SHUTDOWN`，
//! 供跨进程 `SIGKILL` 强杀重启混沌测试直接驱动。

use kv_tcp::{PeerTable, TcpNet};
use openpaxos::prelude::*;
use openpaxos_memstore::MemSm;
use openpaxos_walstore::{WalLog, WalOptions};
use std::collections::BTreeMap;
use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

declare_paxos_types! {
    NodeKv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

struct NodeArgs {
    id: u64,
    data_dir: PathBuf,
    peers: BTreeMap<u64, SocketAddr>,
    rpc_port: u16,
    cluster_id: u64,
    psk: Option<Vec<u8>>,
    bootstrap: bool,
}

fn parse_args() -> Result<NodeArgs, String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut id: Option<u64> = None;
    let mut data_dir: Option<PathBuf> = None;
    let mut peers: BTreeMap<u64, SocketAddr> = BTreeMap::new();
    let mut rpc_port: Option<u16> = None;
    let mut cluster_id = 1u64;
    let mut psk: Option<Vec<u8>> = None;
    let mut bootstrap = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--id" => {
                i += 1;
                id = Some(
                    args.get(i)
                        .ok_or("missing --id value")?
                        .parse()
                        .map_err(|e| format!("bad --id: {e}"))?,
                );
            }
            "--data-dir" => {
                i += 1;
                data_dir = Some(PathBuf::from(args.get(i).ok_or("missing --data-dir")?));
            }
            "--peers" => {
                i += 1;
                let spec = args.get(i).ok_or("missing --peers")?;
                for item in spec.split(',') {
                    let (nid_s, addr_s) = item
                        .split_once('=')
                        .ok_or_else(|| format!("bad peer spec: {item}"))?;
                    let nid: u64 = nid_s.parse().map_err(|e| format!("bad peer id: {e}"))?;
                    let addr: SocketAddr =
                        addr_s.parse().map_err(|e| format!("bad peer addr: {e}"))?;
                    peers.insert(nid, addr);
                }
            }
            "--rpc-port" => {
                i += 1;
                rpc_port = Some(
                    args.get(i)
                        .ok_or("missing --rpc-port")?
                        .parse()
                        .map_err(|e| format!("bad --rpc-port: {e}"))?,
                );
            }
            "--cluster-id" => {
                i += 1;
                cluster_id = args
                    .get(i)
                    .ok_or("missing --cluster-id")?
                    .parse()
                    .map_err(|e| format!("bad --cluster-id: {e}"))?;
            }
            "--psk" => {
                i += 1;
                psk = Some(args.get(i).ok_or("missing --psk")?.as_bytes().to_vec());
            }
            "--bootstrap" => {
                bootstrap = true;
            }
            other => return Err(format!("unknown flag: {other}")),
        }
        i += 1;
    }

    Ok(NodeArgs {
        id: id.ok_or("--id is required")?,
        data_dir: data_dir.ok_or("--data-dir is required")?,
        peers,
        rpc_port: rpc_port.ok_or("--rpc-port is required")?,
        cluster_id,
        psk,
        bootstrap,
    })
}

fn fold_kv(sm: &MemSm<NodeKv>) -> BTreeMap<String, u64> {
    let mut map = BTreeMap::new();
    for entry in sm.applied() {
        if let Entry::Normal((k, v)) = entry.entry {
            map.insert(k, v);
        }
    }
    map
}

async fn wait_applied(node: &Paxos<NodeKv>, sm: &MemSm<NodeKv>, target: u64) -> Result<(), String> {
    let mut rx = node.watch_view();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while sm.last_applied() < target {
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting applied {} -> {target}",
                sm.last_applied()
            ));
        }
        let _ = tokio::time::timeout(Duration::from_millis(20), rx.changed()).await;
    }
    Ok(())
}

async fn handle_rpc(
    stream: TcpStream,
    node: Paxos<NodeKv>,
    sm: MemSm<NodeKv>,
    shutdown_notify: Arc<Notify>,
) {
    let (r, mut w) = stream.into_split();
    let mut lines = BufReader::new(r).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }
        let resp = match parts[0] {
            "STATUS" => {
                let v = node.view();
                let leader = v
                    .leader
                    .map_or_else(|| "none".to_string(), |l| l.to_string());
                format!(
                    "OK accepting={} leader={} decided={} applied={} wal_writes={}\n",
                    v.accepting,
                    leader,
                    v.decided_idx,
                    sm.last_applied(),
                    v.metrics.wal_write_count
                )
            }
            "PUT" if parts.len() == 3 => {
                let key = parts[1].to_string();
                let Ok(val) = parts[2].parse::<u64>() else {
                    let _ = w.write_all(b"ERR bad value\n").await;
                    continue;
                };
                match node
                    .client_write_one((key, val), RespondWhen::Applied)
                    .await
                {
                    Ok(res) => format!("OK {}\n", res.first_index),
                    Err(ClientWriteError::ForwardToLeader(hint)) => {
                        let h = hint.map_or_else(|| "none".to_string(), |l| l.to_string());
                        format!("FORWARD {h}\n")
                    }
                    Err(e) => format!("ERR {e}\n"),
                }
            }
            "GET" if parts.len() == 2 => {
                let key = parts[1];
                match node.read_index().await {
                    Ok(rs) => match wait_applied(&node, &sm, rs.index).await {
                        Ok(()) => {
                            let kv = fold_kv(&sm);
                            let v = kv
                                .get(key)
                                .map_or_else(|| "none".to_string(), ToString::to_string);
                            format!("OK {v} {}\n", rs.index)
                        }
                        Err(e) => format!("ERR {e}\n"),
                    },
                    Err(ClientWriteError::ForwardToLeader(hint)) => {
                        let h = hint.map_or_else(|| "none".to_string(), |l| l.to_string());
                        format!("FORWARD {h}\n")
                    }
                    Err(e) => format!("ERR {e}\n"),
                }
            }
            "DUMP" => {
                let decided = node.view().decided_idx;
                let _ = wait_applied(&node, &sm, decided).await;
                let kv = fold_kv(&sm);
                let body = kv
                    .into_iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("OK {body}\n")
            }
            "SHUTDOWN" => {
                let _ = w.write_all(b"OK\n").await;
                let _ = w.flush().await;
                shutdown_notify.notify_one();
                return;
            }
            _ => "ERR unknown command\n".to_string(),
        };
        if w.write_all(resp.as_bytes()).await.is_err() || w.flush().await.is_err() {
            break;
        }
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args = match parse_args() {
        Ok(a) => a,
        Err(e) => {
            eprintln!("kv_node arg error: {e}");
            std::process::exit(2);
        }
    };
    let listen_addr = *args
        .peers
        .get(&args.id)
        .expect("self id must exist in --peers");
    let peer_table: PeerTable<NodeKv> = Arc::new(RwLock::new(args.peers.clone()));

    let net = TcpNet::<NodeKv>::bind_authenticated(
        args.id,
        listen_addr,
        Arc::clone(&peer_table),
        args.cluster_id,
        args.psk.clone(),
    )
    .await
    .expect("bind paxos tcp");

    let wal = WalLog::<NodeKv>::open_with_options(
        &args.data_dir,
        WalOptions {
            sync_on_write: true,
            segment_size_bytes: 4096,
        },
    )
    .expect("open wal");
    let sm = MemSm::<NodeKv>::new();

    let cfg = Config {
        election_timeout_min: Duration::from_millis(250),
        election_timeout_max: Duration::from_millis(500),
        heartbeat_interval: Duration::from_millis(50),
        enable_lease_read: true,
        enable_follower_read: true,
        ..Config::default()
    };

    let node = Paxos::start(args.id, cfg, wal, sm.clone(), net)
        .await
        .expect("start paxos");

    if args.bootstrap {
        let members: BTreeMap<u64, String> = args
            .peers
            .iter()
            .map(|(&id, addr)| (id, addr.to_string()))
            .collect();
        node.initialize(members).await.expect("initialize cluster");
    }

    let rpc_listener = TcpListener::bind(("127.0.0.1", args.rpc_port))
        .await
        .expect("bind rpc port");
    let shutdown_notify = Arc::new(Notify::new());

    loop {
        tokio::select! {
            biased;
            () = shutdown_notify.notified() => {
                node.shutdown().await;
                break;
            }
            accepted = rpc_listener.accept() => {
                let Ok((stream, _)) = accepted else { break };
                let _ = stream.set_nodelay(true);
                tokio::spawn(handle_rpc(
                    stream,
                    node.clone(),
                    sm.clone(),
                    Arc::clone(&shutdown_notify),
                ));
            }
        }
    }
}
