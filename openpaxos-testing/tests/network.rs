//! `NetworkSuite` 的自我验证，以及三个工具的用例。
//!
//! # 为什么套件本身要测
//!
//! 契约套件最容易犯的错是「太宽松」：断言写得不够，宽松的实现也能过，套件就变成了
//! 装饰品。M2 的 `StorageSuite` 就吃过这个亏（`docs/DESIGN.md` §10.3 R9）。
//!
//! 所以这里做两件事：
//! 1. 让 `MemNet` 通过 `NetworkSuite` —— 证明套件不会误报。
//! 2. 让一个**故意乱序**的实现跑同一个套件 —— 证明套件能抓住违规。
//!
//! 第 2 件事尤其重要：如果套件放它过，`messages_on_one_link_keep_their_order`
//! 就是一句毫无作用的断言。

// 测试替身里 trait 要求返回 future，但实现是同步的。
#![allow(clippy::unused_async_trait_impl)]

use openpaxos_testing::network::{DuplicatingClient, MemNet, NetworkSuite, Wire};
use openpaxos_types::{
    Ballot, IoError, Message, Network, NetworkClient, NetworkListener, NodeIdOf,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

/// 一条链路的待投递队列。
type LinkQueue = Arc<Mutex<BTreeMap<(u64, u64), VecDeque<Message<Cfg>>>>>;

openpaxos_types::declare_paxos_types! {
    Cfg { NodeId = u64, Node = (), Cmd = u64 }
}

fn ballot(node: u64) -> Ballot<NodeIdOf<Cfg>> {
    Ballot {
        config_id: 0,
        round: 1,
        priority: 0,
        node_id: node,
    }
}

fn ids() -> Vec<NodeIdOf<Cfg>> {
    vec![1, 2, 3]
}

fn peers_of(me: u64) -> Vec<u64> {
    ids().into_iter().filter(|id| *id != me).collect()
}

// ───────────────────────── ① 合格实现：必须通过 ─────────────────────────

#[tokio::test]
async fn the_memory_network_satisfies_the_contract() {
    let wire = Wire::<Cfg>::new();
    let make = |me: u64| {
        let wire = wire.clone();
        let peers = peers_of(me);
        async move { MemNet::<Cfg>::new(wire, me, peers) }
    };
    NetworkSuite::<Cfg, MemNet<Cfg>, _>::new(make, ids(), 99)
        .test_all()
        .await;
}

// ───────────────────────── ② 违规实现：必须被抓住 ─────────────────────────

/// 同一链路**倒序**投递。
///
/// 它在 `recv` 时把该链路攒下的所有消息一次性取出并反转——正好违反 T1。
/// 套件必须抓住它，否则保序断言就是假阳性。
#[derive(Clone, Default)]
struct ReorderingWire {
    links: LinkQueue,
}

impl ReorderingWire {
    fn push(&self, from: u64, to: u64, msg: Message<Cfg>) {
        self.links
            .lock()
            .expect("wire")
            .entry((from, to))
            .or_default()
            .push_back(msg);
    }

    fn drain_reversed(&self, from: u64, to: u64) -> Vec<Message<Cfg>> {
        let mut g = self.links.lock().expect("wire");
        let Some(q) = g.get_mut(&(from, to)) else {
            return Vec::new();
        };
        let mut v: Vec<Message<Cfg>> = q.drain(..).collect();
        v.reverse();
        v
    }
}

struct ReorderNet {
    wire: ReorderingWire,
    me: u64,
    peers: Vec<u64>,
}

impl Network<Cfg> for ReorderNet {
    type Client = ReorderClient;
    type Listener = ReorderListener;

    async fn client(&self, target: u64) -> Result<Self::Client, IoError> {
        Ok(ReorderClient {
            wire: self.wire.clone(),
            from: self.me,
            to: target,
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        Ok(ReorderListener {
            wire: self.wire.clone(),
            me: self.me,
            peers: self.peers.clone(),
            buf: VecDeque::new(),
        })
    }
}

struct ReorderClient {
    wire: ReorderingWire,
    from: u64,
    to: u64,
}

impl NetworkClient<Cfg> for ReorderClient {
    async fn send(&mut self, msg: Message<Cfg>) -> Result<(), IoError> {
        self.wire.push(self.from, self.to, msg);
        Ok(())
    }
}

struct ReorderListener {
    wire: ReorderingWire,
    me: u64,
    peers: Vec<u64>,
    buf: VecDeque<(u64, Message<Cfg>)>,
}

impl NetworkListener<Cfg> for ReorderListener {
    async fn recv(&mut self) -> Result<(u64, Message<Cfg>), IoError> {
        loop {
            if let Some(hit) = self.buf.pop_front() {
                return Ok(hit);
            }
            for from in self.peers.clone() {
                for msg in self.wire.drain_reversed(from, self.me) {
                    self.buf.push_back((from, msg));
                }
            }
            if self.buf.is_empty() {
                tokio::task::yield_now().await;
            }
        }
    }
}

#[tokio::test]
async fn the_suite_rejects_a_reordering_transport() {
    let wire = ReorderingWire::default();
    let make = move |me: u64| {
        let wire = wire.clone();
        let peers = peers_of(me);
        async move { ReorderNet { wire, me, peers } }
    };
    let suite = NetworkSuite::<Cfg, ReorderNet, _>::new(make, ids(), 99);
    let result = tokio::spawn(async move { suite.test_all().await }).await;
    let payload = result
        .expect_err("套件必须抓住「同一链路乱序」的实现，否则保序断言是假阳性")
        .into_panic();
    let msg = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_owned()))
        .unwrap_or_default();
    assert!(
        msg.contains("必须保序"),
        "失败信息必须指出保序被违反，实际：{msg}"
    );
}

// ───────────────────────── ③ 传输包装 ─────────────────────────

#[tokio::test]
async fn a_duplicating_client_sends_every_message_twice() {
    let wire = Wire::<Cfg>::new();
    let a = MemNet::<Cfg>::new(wire.clone(), 1, vec![2]);
    let b = MemNet::<Cfg>::new(wire.clone(), 2, vec![1]);
    let mut listener = b.listen().await.expect("listen");
    let mut dup = DuplicatingClient::<Cfg, _>::new(a.client(2).await.expect("client"));

    dup.send(Message::ReadProbe {
        ballot: ballot(1),
        round: 7,
    })
    .await
    .expect("send");

    let (_, m1) = listener.recv().await.expect("recv 1");
    let (_, m2) = listener.recv().await.expect("recv 2");
    assert_eq!(wire.pending(1, 2), 0);
    for m in [m1, m2] {
        let Message::ReadProbe { round, .. } = m else {
            panic!("只该收到 `ReadProbe`")
        };
        assert_eq!(round, 7, "两条必须是同一条消息的两份拷贝");
    }
}

#[tokio::test]
async fn a_cut_link_makes_the_next_send_fail() {
    let wire = Wire::<Cfg>::new();
    let a = MemNet::<Cfg>::new(wire.clone(), 1, vec![2]);
    // 2 必须在线，否则 `client` 会因为「不可达」而不是「链路被切断」失败。
    let _b = MemNet::<Cfg>::new(wire.clone(), 2, vec![1]);
    let mut client = a.client(2).await.expect("client");
    client
        .send(Message::ReadProbe {
            ballot: ballot(1),
            round: 1,
        })
        .await
        .expect("send before cut");

    wire.cut(1, 2);
    let err = client
        .send(Message::ReadProbe {
            ballot: ballot(1),
            round: 2,
        })
        .await
        .expect_err("cut 之后必须报错");
    assert!(
        matches!(err, IoError::Transport(_)),
        "断链必须是 `Transport`，实际 {err:?}"
    );

    // 单向：反方向不受影响（真实网络里两个方向是独立连接）。
    let mut reverse = MemNet::<Cfg>::new(wire.clone(), 2, vec![1])
        .client(1)
        .await
        .expect("client");
    reverse
        .send(Message::ReadProbe {
            ballot: ballot(2),
            round: 3,
        })
        .await
        .expect("反方向不该被影响");
}

// ───────────────────────── ④ 保序检查器本身必须能抓到乱序 ─────────────────────────

/// `ProtocolOrder` 必须能抓出「同一链路水位倒退」。
///
/// 这条测试的存在理由：`the_runtime_hands_actions_to_the_transport_in_order`
/// 断言「零违规」。如果检查器根本不检查（比如某个 match 分支写错了变体名），
/// 那条断言永远成立，等于没有测试。
#[test]
// 五组「故意坏掉」的输入必须各自被抓到。拆成五个 `#[test]` 会让
// 「检查器到底覆盖了几种倒退」这件事分散到五个名字里去，反而更难核对。
#[allow(clippy::too_many_lines)]
fn the_protocol_checker_catches_every_regression() {
    use openpaxos_testing::network::ProtocolOrder;

    // `Prepare.round` 倒退。
    let o = ProtocolOrder::<Cfg>::new();
    o.record(
        1,
        2,
        &Message::Prepare {
            ballot: Ballot {
                config_id: 0,
                round: 5,
                priority: 0,
                node_id: 1,
            },
            last: None,
        },
    );
    o.record(
        1,
        2,
        &Message::Prepare {
            ballot: Ballot {
                config_id: 0,
                round: 4,
                priority: 0,
                node_id: 1,
            },
            last: None,
        },
    );
    assert_eq!(
        o.violations().len(),
        1,
        "`Prepare.round` 倒退必须被抓出：{:?}",
        o.violations()
    );

    // 同一 ballot 的 `AcceptDecide.from` 倒退。
    let o = ProtocolOrder::<Cfg>::new();
    let b = Ballot {
        config_id: 0,
        round: 1,
        priority: 0,
        node_id: 1,
    };
    o.record(
        1,
        2,
        &Message::AcceptDecide {
            ballot: b,
            from: 20,
            entries: Vec::new(),
        },
    );
    o.record(
        1,
        2,
        &Message::AcceptDecide {
            ballot: b,
            from: 10,
            entries: Vec::new(),
        },
    );
    assert_eq!(
        o.violations().len(),
        1,
        "`AcceptDecide.from` 倒退必须被抓出"
    );

    // `Decide.upto` 倒退。
    let o = ProtocolOrder::<Cfg>::new();
    o.record(
        1,
        2,
        &Message::Decide {
            ballot: b,
            upto: 30,
        },
    );
    o.record(
        1,
        2,
        &Message::Decide {
            ballot: b,
            upto: 10,
        },
    );
    assert_eq!(o.violations().len(), 1, "`Decide.upto` 倒退必须被抓出");

    // 正常的单调序列不报错。
    let o = ProtocolOrder::<Cfg>::new();
    for upto in [1, 3, 7, 8] {
        o.record(1, 2, &Message::Decide { ballot: b, upto });
    }
    o.assert_ordered();
    assert_eq!(o.len(), 4);
    assert_eq!(o.link_count(), 1);

    // 不同链路互不干扰：1->2 的 round=9 不该让 3->2 的 round=1 看起来像倒退。
    let o = ProtocolOrder::<Cfg>::new();
    o.record(
        1,
        2,
        &Message::Prepare {
            ballot: Ballot {
                config_id: 0,
                round: 9,
                priority: 0,
                node_id: 1,
            },
            last: None,
        },
    );
    o.record(
        3,
        2,
        &Message::Prepare {
            ballot: Ballot {
                config_id: 0,
                round: 1,
                priority: 0,
                node_id: 3,
            },
            last: None,
        },
    );
    o.assert_ordered();
}
