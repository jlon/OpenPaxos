//! 一个可运行的内存 KV 示例。
//!
//! # 跑起来
//!
//! ```text
//! cargo run -p kv-mem
//! ```
//!
//! 输出：选举结果、五次写的返回值、三个节点是否收敛到同一份状态。
//!
//! # 这份代码要说清的三个契约
//!
//! 1. **使用者只实现三个 trait**：`LogStore`、`StateMachine`、`Network`。这里用
//!    `openpaxos-memstore` 的参照实现省掉前两个，网络用 `openpaxos-testing` 的
//!    `MemNet`（按链路分队列），自定义代码不到 20 行。
//! 2. **`client_write` 返回时数据在本节点已经可见**（`RespondWhen::Applied` 等状态机真的
//!    应用完才应答）。但它**不是**「所有副本都已应用」——follower 的 `Decide` 与 `apply`
//!    各自异步。若业务要求「读到写」，只能读 leader 的状态机，或用 `read_index()`
//!    （它先探测 read quorum 再返回水位，见 `docs/DESIGN.md` §6.4）。
//! 3. **`Entry` 有三种**：`Normal`（业务命令，进状态机）、`Blank`（屏障）、`Config`（成员变更）。
//!    状态机必须能处理 `Blank` 与 `Config`——它们也占索引，跳过就会让 `last_applied` 落后。

use openpaxos::prelude::*;
use openpaxos::testing::network::{MemNet, Wire};
use openpaxos_memstore::{MemLog, MemSm};
use std::collections::BTreeMap;
use std::time::Duration;

// 命令是 `(键, 值)`；`CmdResult` 取默认的 `()`（这个示例不看业务回执）。
//
// `Node = String` 而不是 `()`：`Node` 是节点元信息，唯一用途是让使用者从 `ClusterConfig`
// 里拿到「怎么连那个节点」。`ForwardToLeader` 只给 id 不给地址（库不猜你的拓扑），
// 地址就存在这里。用 `()` 会让 clippy 报 `zero_sized_map_values`——这不是噪音，
// 它在提醒你：这个 map 的 value 位被浪费了，而它本来该装东西。
declare_paxos_types! {
    Kv { NodeId = u64, Node = String, Cmd = (String, u64) }
}

fn main() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime")
        .block_on(run());
}

async fn run() {
    let wire = Wire::<Kv>::new();

    let mut nodes = Vec::new();
    let mut logs = Vec::new();
    let mut sms = Vec::new();
    for id in 1..=3u64 {
        // 空日志启动。集群的初始成员由 `initialize` 写成索引 1 的 `Entry::Config`——
        // 这是配置**唯一**的来源（`DESIGN.md` §17 删掉了 `Message::ConfigChange`）。
        //
        // 这里刻意不用任何测试旁路（`MemLog::seed`）：自定义 `LogStore` 的使用者没有
        // 那种入口，`initialize` 就是他们唯一的自举方式。示例跑的必须是那条路。
        let log = MemLog::<Kv>::new();
        let sm = MemSm::<Kv>::new();
        let net = MemNet::<Kv>::new(wire.clone(), id, peers_of(id));
        let node = Paxos::start(id, config(), log.clone(), sm.clone(), net)
            .await
            .expect("start node");
        logs.push(log);
        sms.push(sm);
        nodes.push(node);
    }

    // 三台机器各自初始化同一份成员表——真实部署里这是运维分发的同一份配置。
    // 自举不走共识、不推进 `decided_idx`，所以此刻还没有 leader；选举会把它决定掉。
    let members: BTreeMap<u64, String> = (1..=3u64).map(|id| (id, addr(id))).collect();
    for node in &nodes {
        let index = node
            .initialize(members.clone())
            .await
            .expect("空集群可以自举");
        assert_eq!(index, 1, "配置写在索引 1");
    }

    tokio::time::sleep(Duration::from_millis(800)).await;
    let leader = nodes.iter().position(Paxos::is_leader).map(|i| i + 1);
    println!("leader = {leader:?}");
    let index = leader.expect("三节点集群必须选出 leader") - 1;

    for (key, value) in [("a", 1u64), ("b", 2), ("a", 3), ("c", 4), ("b", 5)] {
        let r = nodes[index]
            .client_write(vec![(key.to_owned(), value)], RespondWhen::Applied)
            .await
            .expect("leader must accept");
        println!(
            "put {key}={value} -> index {} count {}",
            r.first_index, r.count
        );
    }

    // 等 follower 追上——上面那条注释说的是「写后读」的边界，这里就是它的实证：
    // `Applied` 回执只覆盖 leader，follower 落后是常态且是设计选择
    // （要让所有人应用完才应答，可用性就绑在最慢的节点上）。
    let mut converged = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut lagging = false;
        for (i, (log, sm)) in logs.iter_mut().zip(sms.iter()).enumerate() {
            let st = log.state().await.expect("state");
            let applied = sm.last_applied();
            println!(
                "  poll: node {} decided={} applied={}",
                i + 1,
                st.decided_idx,
                applied
            );
            lagging |= applied < st.decided_idx;
        }
        if !lagging {
            converged = true;
            break;
        }
    }
    assert!(
        converged,
        "follower 在 2 秒内没有追上 leader 的 applied 水位"
    );

    let mut views = Vec::new();
    for (i, sm) in sms.iter().enumerate() {
        let mut view: BTreeMap<String, u64> = BTreeMap::new();
        for e in sm.applied() {
            if let Entry::Normal((k, v)) = &e.entry {
                view.insert(k.clone(), *v);
            }
        }
        println!("node {} => {view:?}", i + 1);
        views.push(view);
    }
    assert!(
        views.windows(2).all(|w| w[0] == w[1]),
        "三个节点的最终视图必须一致"
    );

    let mut decided = Vec::new();
    for mut log in logs {
        decided.push(log.state().await.expect("state").decided_idx);
    }
    println!("decided_idx = {decided:?}");
    assert!(
        decided.windows(2).all(|w| w[0] == w[1]),
        "三个节点的 decided_idx 必须一致"
    );

    for n in nodes {
        n.shutdown().await;
    }
}

fn config() -> Config {
    Config {
        election_timeout_min: Duration::from_millis(100),
        election_timeout_max: Duration::from_millis(200),
        heartbeat_interval: Duration::from_millis(20),
        ..Config::default()
    }
}

fn peers_of(me: u64) -> Vec<u64> {
    (1..=3u64).filter(|id| *id != me).collect()
}

/// 假想的监听地址。真实部署里这里会是一个 `SocketAddr` 或 gRPC endpoint。
fn addr(id: u64) -> String {
    format!("127.0.0.1:{}", 9000 + id)
}
