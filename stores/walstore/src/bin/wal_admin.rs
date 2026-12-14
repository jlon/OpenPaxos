//! `wal-admin`：`OpenPaxos` 分段 WAL 离线巡检与灾备配置恢复 CLI 工具。
//!
//! 用法：
//! - `wal-admin inspect <wal_dir>` — 只读校验 WAL 段完整性、水位与最新成员配置；
//! - `wal-admin force-single <wal_dir> <node_id> <addr>` — 永久多数派丢失时离线强制重置为单节点集群。

use openpaxos_types::{BothQuorums, ClusterConfig, Majority, QuorumRule, declare_paxos_types};
use openpaxos_walstore::WalLog;
use std::collections::BTreeMap;
use std::env;
use std::process::ExitCode;

declare_paxos_types! {
    AdminWalType { NodeId = u64, Node = String, Cmd = String }
}

fn usage() {
    eprintln!("Usage:");
    eprintln!("  wal-admin inspect <wal_dir>");
    eprintln!("  wal-admin force-single <wal_dir> <node_id> <addr>");
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        usage();
        return ExitCode::FAILURE;
    }

    match args[1].as_str() {
        "inspect" => match WalLog::<AdminWalType>::inspect(&args[2]) {
            Ok(info) => {
                println!("segments        : {:?}", info.segment_ids);
                println!("total_bytes     : {}", info.total_bytes);
                println!("frame_count     : {}", info.frame_count);
                println!("indexed_entries : {}", info.indexed_entries);
                println!("promised        : {:?}", info.state.promised);
                println!("accepted_ballot : {:?}", info.state.accepted_ballot);
                println!(
                    "index_range     : {}..={}",
                    info.state.first_index, info.state.last_index
                );
                println!("decided_idx     : {}", info.state.decided_idx);
                println!("last_config     : {:?}", info.state.last_config);
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("inspect failed: {e}");
                ExitCode::FAILURE
            }
        },
        "force-single" => {
            if args.len() != 5 {
                usage();
                return ExitCode::FAILURE;
            }
            let Ok(node_id) = args[3].parse::<u64>() else {
                eprintln!("invalid node_id: {}", args[3]);
                return ExitCode::FAILURE;
            };
            let addr = args[4].clone();
            let mut voters = BTreeMap::new();
            voters.insert(node_id, addr);
            let Ok(maj) = Majority::new(voters.keys().copied()) else {
                eprintln!("invalid voter set");
                return ExitCode::FAILURE;
            };
            let quorum = BothQuorums::Single {
                read: QuorumRule::Majority(maj.clone()),
                write: QuorumRule::Majority(maj),
            };
            let cfg = match ClusterConfig::<AdminWalType>::new(voters, quorum) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("invalid cluster config: {e}");
                    return ExitCode::FAILURE;
                }
            };
            match WalLog::<AdminWalType>::unsafe_force_config(&args[2], cfg) {
                Ok(state) => {
                    println!(
                        "forced single-node recovery succeeded: decided_idx={}, last_config={:?}",
                        state.decided_idx, state.last_config
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("force-single failed: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        other => {
            eprintln!("unknown subcommand: {other}");
            usage();
            ExitCode::FAILURE
        }
    }
}
