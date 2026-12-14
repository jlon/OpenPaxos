//! runtime 的网络契约：把真实集群跑在 [`OrderedTransport`] / [`DuplicatingTransport`] 上。
//!
//! # 为什么这两条必须用真实 `Core` 来验
//!
//! `openpaxos-core/tests/runtime.rs` 用的是「共享总线 + 游标」的内存网络，它天然保序
//! （一个 `Vec` 追加）。所以那条路径**永远不会**暴露 runtime 把动作乱序投递的问题。
//!
//! 但真实部署的传输是「每个目标一条 `mpsc` + 一个 writer 任务」（`core.rs` 的 `peers`）。
//! 这条路径上有两个真问题：
//!
//! 1. **保序**：`try_send` 满即丢、重连重建队列——丢是可以的，换序不行。
//! 2. **幂等**：连接断开后重发会让对端收到重复消息（T1 的 at-most-once）。
//!
//! 这里用包装过的传输把两点都变成可断言的测试。

mod support;

use openpaxos_runtime::Paxos;
use openpaxos_testing::network::{DuplicatingTransport, OrderedTransport, ProtocolOrder};
use openpaxos_types::{LogStore, RespondWhen};
use std::time::Duration;
use support::{MemLog, MemNet, MemSm, MemWire, TestConfig, TestInstant};

/// 毫秒级超时，测试不必等 300ms。
fn fast_config() -> openpaxos_types::Config {
    openpaxos_types::Config {
        election_timeout_min: Duration::from_millis(50),
        election_timeout_max: Duration::from_millis(100),
        heartbeat_interval: Duration::from_millis(10),
        ..openpaxos_types::Config::default()
    }
}

/// 起三个节点，`wrap` 把每个节点的 `MemNet` 包一层。
///
/// 返回 `(nodes, logs, sms)`：`logs`/`sms` 是句柄，用来在写完之后检查持久化结果
/// （`Paxos::start_with_state` 会把 `log`/`sm` 的所有权拿走，但两者内部都是 `Arc`）。
async fn start_cluster<F, N>(wrap: F) -> (Vec<Paxos<TestConfig>>, Vec<MemLog>, Vec<MemSm>)
where
    F: Fn(MemNet) -> N,
    N: openpaxos_types::Network<TestConfig>,
{
    let wire = MemWire::default();
    let cluster = support::cluster_of(3);
    let mut nodes = Vec::new();
    let mut logs = Vec::new();
    let mut sms = Vec::new();
    for id in 1..=3u64 {
        let mut log = MemLog::with_config(cluster.clone());
        let state = log.state().await.expect("fresh log");
        let sm = MemSm::default();
        let net = wrap(MemNet::new(wire.clone(), id));
        let node = Paxos::start_with_state(
            id,
            fast_config(),
            state,
            log.clone(),
            sm.clone(),
            net,
            TestInstant::from(0),
        );
        logs.push(log);
        sms.push(sm);
        nodes.push(node);
    }
    tokio::time::sleep(Duration::from_millis(600)).await;
    (nodes, logs, sms)
}

/// 保序：真实的 `Core` 把动作按引擎产生的顺序交给传输层。
///
/// 判据是 `ProtocolOrder` 从消息内容里读出的三个单调水位（见其文档）。它不依赖
/// 给消息加序号，所以验的正是 D6 拒绝 seq 之后 runtime 的真实形态。
#[tokio::test(flavor = "multi_thread")]
async fn the_runtime_hands_actions_to_the_transport_in_order() {
    let order = ProtocolOrder::<TestConfig>::new();
    let (nodes, _logs, _sms) = start_cluster(|net| {
        let me = net.id();
        OrderedTransport::new(net, me, order.clone())
    })
    .await;

    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("必须选出 leader");
    for i in 0..20u64 {
        leader
            .client_write(vec![i], RespondWhen::Applied)
            .await
            .expect("leader 必须受理");
    }

    order.assert_ordered();
    assert!(
        !order.is_empty(),
        "检查器一条消息都没看到，说明它根本没被调用（假阴性）"
    );
    assert!(
        order.link_count() >= 2,
        "至少该观察到两条链路，实际 {}",
        order.link_count()
    );

    for n in nodes {
        n.shutdown().await;
    }
}

/// 幂等：每条消息都发两遍，集群照样收敛。
///
/// 这直接覆盖 `DESIGN.md` §5.5 的幂等清单。若 `Prepare`/`AcceptSync`/`AcceptDecide`/
/// `Accepted`/`Decide` 有一个不幂等，重复投递会让 `decided_idx` 回退、`accepted_idx`
/// 抖动或状态机重复应用——三种都会在这里暴露。
#[tokio::test(flavor = "multi_thread")]
async fn duplicated_messages_do_not_change_the_outcome() {
    let (nodes, logs, sms) = start_cluster(DuplicatingTransport::<TestConfig, _>::new).await;

    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("必须选出 leader");
    let mut last = 0;
    for i in 0..10u64 {
        let r = leader
            .client_write(vec![i], RespondWhen::Applied)
            .await
            .expect("leader 必须受理");
        assert_eq!(
            r.first_index,
            last + 1,
            "索引必须严格连续，重复投递不得产生空洞或重号"
        );
        last = r.first_index;
    }

    // 水位必须一致：重复投递若让某些节点多推进/少推进，这里会不等。
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut decided = Vec::new();
    for log in logs {
        let mut log = log;
        decided.push(log.state().await.expect("state").decided_idx);
    }
    assert!(
        decided.windows(2).all(|w| w[0] == w[1]),
        "三个节点的 `decided_idx` 必须一致，实际 {decided:?}"
    );
    assert_eq!(decided[0], last, "已决定的索引必须等于写进去的条数");

    // 每个状态机的条目索引必须严格递增且无重复（`apply` 收到重复批次是允许的，
    // 但索引不得重复累加）。
    for sm in sms {
        let applied = sm.values();
        assert_eq!(
            applied.len() as u64,
            last,
            "每个节点都必须应用全部条目，不能重复也不能漏"
        );
        for (i, e) in applied.iter().enumerate() {
            assert_eq!(e.index, i as u64 + 1, "索引必须严格递增");
        }
    }

    for n in nodes {
        n.shutdown().await;
    }
}

/// 检查器必须真的看到足够多的消息，否则上面两个测试就是空跑。
///
/// 这条测试的独立价值：`ProtocolOrder` 的 `record` 只在 `OrderedClient::send` 里调用，
/// 一旦有人把 `OrderedTransport` 换成普通 `MemNet`（比如为了改测试跑快一点），
/// 「零违规」就变成了「零检查」，上面那条测试会静默地失去意义。
#[tokio::test(flavor = "multi_thread")]
async fn the_order_checker_actually_sees_the_traffic() {
    let order = ProtocolOrder::<TestConfig>::new();
    let (nodes, _logs, _sms) = start_cluster(|net| {
        let me = net.id();
        OrderedTransport::new(net, me, order.clone())
    })
    .await;

    let leader = nodes
        .iter()
        .find(|n| n.is_leader())
        .expect("必须选出 leader");
    leader
        .client_write(vec![1], RespondWhen::Applied)
        .await
        .expect("write");

    assert!(
        order.len() >= 10,
        "一次选举 + 一次写至少该产生十条以上消息，实际 {}",
        order.len()
    );
    assert_eq!(
        order.link_count(),
        6,
        "三节点全互联应有 3×2 条有向链路，实际 {}",
        order.link_count()
    );
    order.assert_ordered();

    for n in nodes {
        n.shutdown().await;
    }
}
