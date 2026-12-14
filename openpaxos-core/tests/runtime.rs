//! 端到端：真实 `Core`（tokio 任务 + 内存 store + 共享线）跑通三节点共识。
//!
//! 这些测试的价值在于**穿过 runtime**：engine 的单测只看到 `Action`，
//! 看不到「`Action::Log` 真的被 `LogStore::write` 执行了」、
//! 「`SmOp::Apply` 真的读到了条目」、「`Respond` 真的回到了客户端」。

#![allow(clippy::unused_async)]

mod support;

use openpaxos_core::{Command, Core};
use openpaxos_types::RespondWhen;
use support::{MemLog, MemNet, MemSm, MemWire, engine};

/// 起三个节点，返回句柄。
async fn cluster() -> Vec<(openpaxos_core::CoreHandle<support::TestConfig>, MemSm)> {
    let wire = MemWire::default();
    let mut out = Vec::new();
    for id in 1..=3u64 {
        let log = MemLog::default();
        let sm = MemSm::default();
        let net = MemNet::new(&wire, id);
        let (core, handle) = Core::new(engine(id), log, sm.clone(), net, 64);
        tokio::spawn(core.run());
        out.push((handle, sm));
    }
    out
}

/// 三节点集群：一次写在多数派持久化后返回，并且三个状态机都能应用到。
#[tokio::test(flavor = "multi_thread")]
async fn three_nodes_commit_a_write_and_apply_it() {
    let nodes = cluster().await;

    // 让节点 1 先当选（等选举超时）。
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;

    // 三个节点同时竞选，`Ballot` 按 `(round, priority, node_id)` 排序，
    // 所以 id 最大的节点赢。逐个试，直到有一个接受（这就是 `client_write`
    // 必须返回 `ForwardToLeader` 的原因）。
    let mut accepted = false;
    for (i, (handle, _)) in nodes.iter().enumerate() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let respond = openpaxos_types::Responder::new(move |r| {
            let _ = tx.send(r);
        });
        if handle
            .send(Command::Propose {
                entries: vec![7],
                when: RespondWhen::Applied,
                respond,
            })
            .await
            .is_err()
        {
            continue;
        }
        match tokio::time::timeout(std::time::Duration::from_secs(3), rx).await {
            Ok(Ok(Ok(r))) => {
                eprintln!("node {} accepted the write: {r:?}", i + 1);
                accepted = true;
                break;
            }
            Ok(Ok(Err(e))) => eprintln!("node {} rejected: {e:?}", i + 1),
            Ok(Err(e)) => eprintln!("node {} responder dropped: {e:?}", i + 1),
            Err(_) => eprintln!("node {} timed out", i + 1),
        }
    }
    assert!(
        accepted,
        "some node must be the leader and accept the write"
    );

    // 稍等 apply 传播到所有节点。
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    for (i, (_, sm)) in nodes.iter().enumerate() {
        eprintln!(
            "node {}: applied {} entries, sm entries {:?}",
            i + 1,
            sm.values().len(),
            sm.values()
        );
    }
    let applied: Vec<Vec<_>> = nodes.iter().map(|(_, sm)| sm.values()).collect();
    for (i, v) in applied.iter().enumerate() {
        assert_eq!(v.len(), 1, "node {} did not apply", i + 1);
        assert!(matches!(v[0].entry, openpaxos_types::Entry::Normal(7)));
    }

    // 校验 Prometheus 指标文本导出格式与标签转义。
    let prom = nodes[0].0.view().metrics.to_prometheus("node-\"1\"");
    assert!(prom.contains("# TYPE openpaxos_proposals_total counter"));
    assert!(prom.contains("openpaxos_proposals_total{node=\"node-\\\"1\\\"\"} "));
    assert!(prom.contains("openpaxos_wal_writes_total{node=\"node-\\\"1\\\"\"} "));
}
