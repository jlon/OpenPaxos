//! 空集群自举的端到端行为。
//!
//! 与 `facade.rs` 的区别：那里用 `MemLog::with_config` 把配置直接种进 `last_config`
//! （测试专用旁路）。这里走**真实部署唯一的路径**：空日志 → `initialize` → 选出 leader
//! → 写入 → 三节点收敛。这正是 `initialize` 存在的理由——自定义 `LogStore` 的使用者
//! 没有 `seed` 可用。

#![allow(clippy::zero_sized_map_values)] // 这个测试只关心成员集合，节点地址确实是 `()`。

mod support;

use openpaxos_runtime::Paxos;
use openpaxos_types::{InitializeError, LogIndex, LogStore, RespondWhen};
use std::collections::BTreeMap;
use std::time::Duration;
use support::{MemLog, MemNet, MemSm, MemWire, TestConfig, TestInstant};

type Node = Paxos<TestConfig>;

fn fast_config() -> openpaxos_types::Config {
    openpaxos_types::Config {
        election_timeout_min: Duration::from_millis(50),
        election_timeout_max: Duration::from_millis(100),
        heartbeat_interval: Duration::from_millis(10),
        ..openpaxos_types::Config::default()
    }
}

/// 三个节点各自用**空日志**启动（不种任何配置）。
async fn start_empty(n: u64) -> (Vec<Node>, MemWire) {
    let wire = MemWire::default();
    let mut nodes = Vec::new();
    for id in 1..=n {
        let mut log = MemLog::default();
        let state = log.state().await.expect("fresh log");
        let net = MemNet::new(wire.clone(), id);
        nodes.push(Paxos::start_with_state(
            id,
            fast_config(),
            state,
            log,
            MemSm::default(),
            net,
            TestInstant::from(0),
        ));
    }
    (nodes, wire)
}

/// `TestConfig::Node = ()`：这个测试不关心地址，只关心成员集合。
fn members(n: u64) -> BTreeMap<u64, ()> {
    (1..=n).map(|id| (id, ())).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn initialize_bootstraps_an_empty_cluster() {
    let (nodes, _wire) = start_empty(3).await;

    // 空日志没有 voter，谁都不该当选——`start_candidacy` 的守卫（`tick.rs` R18）。
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        nodes.iter().all(|n| !n.is_leader()),
        "空集群在 initialize 之前不该有 leader"
    );

    // 每个节点各自初始化同一份成员集合。真实部署里这是运维对每台机器的同一份配置。
    for n in &nodes {
        let index: LogIndex = n.initialize(members(3)).await.expect("空日志可以初始化");
        assert_eq!(index, 1, "配置写在索引 1");
    }

    // 选举：索引 1 的配置在第一次选举时被 decide，`committed_config` 随之填上。
    tokio::time::sleep(Duration::from_millis(800)).await;
    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("初始化后必须能选出 leader");

    let result = leader
        .client_write(vec![7], RespondWhen::Applied)
        .await
        .expect("leader 受理写");
    assert_eq!(result.first_index, 2, "索引 1 已被配置占用");

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn initialize_is_refused_once_the_log_is_not_empty() {
    let (nodes, _wire) = start_empty(1).await;
    nodes[0].initialize(members(1)).await.expect("第一次成功");

    // 已有日志：再写一条配置会与既有内容并存，而 `promote_committed_config`
    // 只在代次更大时提升——索引 1 上的新配置可能永远不生效。
    let err = nodes[0]
        .initialize(members(1))
        .await
        .expect_err("第二次必须被拒");
    assert_eq!(
        err,
        InitializeError::LogNotEmpty,
        "已有日志时报 LogNotEmpty，调用方才知道要清数据"
    );
    nodes.into_iter().next().unwrap().shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn initialize_rejects_a_config_that_excludes_this_node() {
    let (nodes, _wire) = start_empty(1).await;
    // 节点 1 只被告知 {2,3}：它永远当不上 leader，而调用方会以为初始化成功。
    // 必须明确失败，不能返回 `Ok`。
    let without_me: BTreeMap<u64, ()> =
        members(3).into_iter().filter(|&(id, ())| id != 1).collect();
    let err = nodes[0].initialize(without_me).await;
    assert_eq!(
        err.expect_err("配置里没有我时必须失败"),
        InitializeError::NotAMember,
        "这条永远重试不成功，必须与「稍后再试」区分开",
    );
    nodes.into_iter().next().unwrap().shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn initialize_works_on_a_single_node() {
    let (nodes, _wire) = start_empty(1).await;
    nodes[0].initialize(members(1)).await.expect("单节点自举");
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(nodes[0].is_leader(), "单节点初始化后应立刻当选");

    let result = nodes[0]
        .client_write(vec![1], RespondWhen::Applied)
        .await
        .expect("受理写");
    assert_eq!(result.first_index, 2);
    nodes.into_iter().next().unwrap().shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_normalizes_the_config_generation() {
    // 调用方给的 `config_id` 必须被忽略并归零：它是「配置代次」，由成员变更推进，
    // 自举是第 0 代。若照抄调用方的值，两个节点传 7 和 0 就成了**两份不同的配置**，
    // 而 `cluster.config_id` 参与过期包过滤——它们会互相丢弃对方的消息。
    let (nodes, _wire) = start_empty(2).await;

    let ids: Vec<u64> = vec![1, 2];
    let rule = openpaxos_types::QuorumRule::Majority(
        openpaxos_types::Majority::new(ids.clone()).expect("两个 voter"),
    );
    let quorum = openpaxos_types::BothQuorums::Single {
        read: rule.clone(),
        write: rule,
    };
    let voters: Vec<(u64, ())> = ids.iter().map(|id| (*id, ())).collect();

    let mut stale =
        openpaxos_types::ClusterConfig::new(voters.clone(), quorum.clone()).expect("自洽配置");
    stale.config_id = 7;
    assert_eq!(nodes[0].bootstrap(stale).await.expect("节点 0 自举"), 1);

    let fresh = openpaxos_types::ClusterConfig::new(voters, quorum).expect("自洽配置");
    assert_eq!(nodes[1].bootstrap(fresh).await.expect("节点 1 自举"), 1);

    tokio::time::sleep(Duration::from_millis(800)).await;
    let leaders: Vec<u64> = nodes
        .iter()
        .filter(|n| n.is_leader())
        .map(Paxos::id)
        .collect();
    assert_eq!(
        leaders.len(),
        1,
        "两份代次被归一化后必须收敛到一个 leader：{leaders:?}"
    );

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_leaves_the_config_undecided_until_an_election() {
    // 自举**不帮共识做决定**：`decided_idx` 必须停在 0，配置的生效靠第一次选举。
    // 若这里就推进到 1，两个节点用不同成员集合自举时会各自「决定」索引 1 上的
    // 不同值，而引擎看不到条目内容（D13），没有任何机制能发现这个分裂。
    let (nodes, _wire) = start_empty(3).await;
    nodes[0].initialize(members(3)).await.expect("自举");
    let view = nodes[0].view();
    assert_eq!(view.decided_idx, 0, "自举不得推进 decided_idx");
    assert_eq!(view.leader, None, "自举不产生 leader");

    // 但配置已经可用了：选举能凑出 quorum（`active_config` 回退到 `effective_config`）。
    tokio::time::sleep(Duration::from_millis(800)).await;
    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("自举后必须能选出 leader");
    // 选举把索引 1 decide 掉。
    assert!(leader.view().decided_idx >= 1, "选举应把配置决定出来");

    for n in nodes {
        n.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bootstrapped_node_survives_a_restart_before_any_election() {
    // 最脆弱的时刻：配置已落盘，但还没被 election decide 掉。
    // 重启时 `LogState.last_config = Some((1, cfg))`、`decided_idx = 0`，
    // 于是 `NodeState::restore` 把 `committed_config` 恢复成**空**、`effective_config` 恢复成 cfg。
    // `active_config()` 必须仍然给出 cfg，否则重启后的节点永远当不上 leader。
    let wire = MemWire::default();
    let mut log = MemLog::default();
    let state = log.state().await.expect("fresh log");
    let net = MemNet::new(wire.clone(), 1u64);
    let node = Paxos::start_with_state(
        1,
        fast_config(),
        state,
        log,
        MemSm::default(),
        net,
        TestInstant::from(0),
    );
    assert_eq!(node.initialize(members(1)).await.expect("自举"), 1);
    node.shutdown().await;

    // 同一个日志重建节点。`Paxos::start` 走 `restore_aligned`，也就是真实重启路径。
    let mut log = MemLog::default();
    // 模拟「索引 1 的配置已落盘、decided 仍是 0」——这是自举后重启时的真实磁盘状态。
    log.seed_config_at_one(members(1));
    let net = MemNet::new(wire, 1u64);
    let node = Paxos::start_at(
        1,
        fast_config(),
        log,
        MemSm::default(),
        net,
        TestInstant::from(0),
    )
    .await
    .expect("重启必须成功");

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert!(
        node.is_leader(),
        "自举后重启的节点必须仍能当选——active_config 回退到 effective_config"
    );
    node.shutdown().await;
}
