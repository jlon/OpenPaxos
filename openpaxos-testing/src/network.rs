//! 网络契约套件，以及验证 **runtime 保序** 的三个测试工具。
//!
//! # 为什么网络契约必须能被执行
//!
//! `Network` 的契约只有两条，但两条都是正确性/活性的前提：
//!
//! 1. **同一 `(src, dst)` 链路保序**。乱序会让 follower 先看到 `AcceptDecide { from: 5 }`
//!    再看到 `AcceptSync`，于是它在旧后缀上接受新 ballot 的条目——直接违反 L3。
//!    UDP、以及「一个连接池里多路复用」的实现天然会乱序。
//! 2. **失败必须可观测**。`send` 返回 `Ok` 却在后台静默丢弃，runtime 就不会重建连接，
//!    `Progress::matched` 永远不推进，集群卡在 Sync 且**没有任何错误信息**。
//!
//! 这两条都写不进类型系统，只能靠跑。[`NetworkSuite`] 就是那套跑法。
//!
//! # 三个工具的分工
//!
//! | 工具 | 验证谁 | 怎么做 |
//! |---|---|---|
//! | [`NetworkSuite`] | 使用者的 `Network` 实现 | 发/收/保序/断链可观测 |
//! | [`OrderedTransport`] + [`ProtocolOrder`] | **runtime** 的保序 | 从消息内容读出单调水位，逐链路断言 |
//! | [`DuplicatingTransport`] | 引擎的幂等 | 每条消息发两遍，状态不得改变 |
//!
//! [`OrderedTransport`] 之所以存在的理由：正常传输不舍得乱序，所以「runtime 有没有
//! 保序」用正常传输测不出来——必须把顺序单独观察，而观察点只能放在**出站那一刻**
//! （入站顺序已由 `NetworkSuite` 保证；D6 拒绝 seq，消息里没有可用序号）。
//! 判据因此只能从协议字段反推：`Prepare.round`、`AcceptDecide.from`、`Decide.upto`。
//! 为什么不给消息加 seq：加一条只在测试里用的字段，会传染到生产线的序列化；而且
//! seq 只能证明「发送方按顺序发了」，证明不了「这个顺序符合协议语义」。

#![allow(missing_docs)]
// 这些实现是**测试替身**：trait 的返回值是 `impl Future`，而内存实现里没有真正的
// `.await`（所有操作都在 `Mutex` 后面同步完成）。
#![allow(clippy::unused_async_trait_impl)]

use openpaxos_types::{
    Ballot, IoError, LogIndex, Message, Network, NetworkClient, NetworkListener, NodeIdOf,
    PaxosTypeConfig,
};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

/// 网络契约套件。
///
/// ```text
/// let ids = [1u64, 2, 3];                       // 三个真实节点
/// NetworkSuite::<MyConfig, MemNet<MyConfig>, _>::new(make, ids, 99)  // 99 不存在
///     .test_all()
///     .await;
/// ```
///
/// `ids` 是**至少三个**互不相同的真实 id：套件需要一个发送方、两个接收方
/// （「链路之间不互相阻塞」必须有两个独立目标才能测）。`absent` 是一个**没有**
/// 人监听的 id，用来验证断链可观测。
///
/// 为什么要求调用方给 id 而不是内部 `NodeIdOf::<C>::from(1)`：`NodeIdOf<C>` 不一定
/// 能从 `u64` 构造（可能是 `String`、`SocketAddr`、带校验的 UUID），凭空造值的
/// bound 会传染给整个套件。
pub struct NetworkSuite<C: PaxosTypeConfig, N, Make> {
    make: Make,
    ids: [NodeIdOf<C>; 3],
    absent: NodeIdOf<C>,
    _marker: std::marker::PhantomData<fn() -> N>,
}

impl<C, N, Make, Fut> NetworkSuite<C, N, Make>
where
    C: PaxosTypeConfig,
    N: Network<C>,
    Make: Fn(NodeIdOf<C>) -> Fut,
    Fut: std::future::Future<Output = N>,
{
    /// 构造套件。
    ///
    /// # Panics
    /// `ids` 少于三个、或存在重复时 panic —— 这是用错了套件，不是运行时错误。
    pub fn new(make: Make, ids: Vec<NodeIdOf<C>>, absent: NodeIdOf<C>) -> Self {
        let ids: [NodeIdOf<C>; 3] = ids.try_into().unwrap_or_else(|v: Vec<NodeIdOf<C>>| {
            panic!("NetworkSuite 需要恰好 3 个节点 id，收到 {}", v.len())
        });
        assert!(
            ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2],
            "NetworkSuite 的三个节点 id 必须互不相同"
        );
        Self {
            make,
            ids,
            absent,
            _marker: std::marker::PhantomData,
        }
    }

    /// 发送方。
    fn src(&self) -> NodeIdOf<C> {
        self.ids[0]
    }

    /// 接收方 B。
    fn peer_b(&self) -> NodeIdOf<C> {
        self.ids[1]
    }

    /// 接收方 C。
    fn peer_c(&self) -> NodeIdOf<C> {
        self.ids[2]
    }

    /// 跑全部用例。
    pub async fn test_all(&self) {
        self.a_message_reaches_its_target().await;
        self.messages_on_one_link_keep_their_order().await;
        self.different_links_do_not_block_each_other().await;
        self.send_reports_a_broken_link().await;
    }

    /// 探针：只需编号，`node_id` 用发送方 id 填。
    fn probe(&self, round: u64) -> Message<C> {
        Message::ReadProbe {
            ballot: Ballot {
                config_id: 0,
                round: 1,
                priority: 0,
                node_id: self.src(),
            },
            round,
        }
    }

    /// 最基本的一条：发出去的消息能收到，来源正确。
    async fn a_message_reaches_its_target(&self) {
        let a = (self.make)(self.src()).await;
        let b = (self.make)(self.peer_b()).await;
        let mut listener = b.listen().await.expect("listen 必须成功");
        let mut client = a.client(self.peer_b()).await.expect("client 必须成功");
        client.send(self.probe(42)).await.expect("send 必须成功");

        let (from, msg) = listener.recv().await.expect("recv 必须成功");
        assert_eq!(from, self.src(), "来源必须是发送方 id，不能是别的");
        assert!(
            matches!(msg, Message::ReadProbe { round: 42, .. }),
            "内容必须原样到达，不能改写"
        );
    }

    /// 同一链路保序：先发的先到。
    ///
    /// 违反的后果不是「慢一点」：follower 会先看到 `AcceptDecide { from: 5 }` 再看到
    /// `AcceptSync`，于是在旧后缀上接受新 ballot 的条目（违 L3）。
    async fn messages_on_one_link_keep_their_order(&self) {
        const N: u64 = 64;
        let a = (self.make)(self.src()).await;
        let b = (self.make)(self.peer_b()).await;
        let mut listener = b.listen().await.expect("listen");
        let mut client = a.client(self.peer_b()).await.expect("client");

        for round in 0..N {
            client.send(self.probe(round)).await.expect("send");
        }
        for expect in 0..N {
            let (from, msg) = listener.recv().await.expect("recv");
            assert_eq!(from, self.src());
            let Message::ReadProbe { round, .. } = msg else {
                panic!("只发了 `ReadProbe`，收到别的说明网络在改写消息")
            };
            assert_eq!(
                round, expect,
                "同一链路必须保序：期望第 {expect} 条，收到第 {round} 条"
            );
        }
    }

    /// 链路之间不互相阻塞：慢链路不能拖住快链路。
    ///
    /// `core` 给每个目标一个独立队列与 writer 任务，正是为此。若实现把所有目标
    /// 塞进同一个队列，一条阻塞的连接会**队头阻塞**发往其他所有 peer 的消息。
    async fn different_links_do_not_block_each_other(&self) {
        let a = (self.make)(self.src()).await;
        let b = (self.make)(self.peer_b()).await;
        let c = (self.make)(self.peer_c()).await;
        let mut lb = b.listen().await.expect("listen b");
        let mut lc = c.listen().await.expect("listen c");
        let mut to_b = a.client(self.peer_b()).await.expect("client b");
        let mut to_c = a.client(self.peer_c()).await.expect("client c");

        for round in 0..8 {
            to_b.send(self.probe(100 + round)).await.expect("send b");
        }
        to_c.send(self.probe(999)).await.expect("send c");

        // 快链路必须立刻推进，不能等慢链路清空。
        let (_, msg) = lc.recv().await.expect("recv c");
        assert!(
            matches!(msg, Message::ReadProbe { round: 999, .. }),
            "快链路必须立刻推进"
        );

        for expect in 0..8 {
            let (_, msg) = lb.recv().await.expect("recv b");
            let Message::ReadProbe { round, .. } = msg else {
                panic!()
            };
            assert_eq!(round, 100 + expect);
        }
    }

    /// 断链必须可观测：`send` 返回 `Err`。
    ///
    /// 返回 `Ok` 却在后台静默丢弃是最糟的失败模式：runtime 不会重建连接，
    /// `matched` 永远不推进，集群卡在 Sync 且没有任何日志。
    async fn send_reports_a_broken_link(&self) {
        let a = (self.make)(self.src()).await;
        // 建连时就失败也是合法的可观测行为。
        let Ok(mut to_nowhere) = a.client(self.absent).await else {
            return;
        };
        for _ in 0..8 {
            if let Err(e) = to_nowhere.send(self.probe(1)).await {
                assert!(
                    matches!(e, IoError::Transport(_) | IoError::Busy),
                    "断链必须是 `Transport` 或 `Busy`，实际是 {e:?}"
                );
                return;
            }
        }
        panic!("连发 8 条到不存在的节点，`send` 一次都没有报错：失败不可观测");
    }
}

// ───────────────────────── 内存传输（示例与测试共用） ─────────────────────────

/// 一对有向链路的键。
type Link<C> = (NodeIdOf<C>, NodeIdOf<C>);

/// 一条链路的待投递队列。
type LinkQueue<C> = Arc<Mutex<BTreeMap<Link<C>, VecDeque<Message<C>>>>>;

/// 一组链路键（断链集合 / 在线集合共用）。
type LinkSet<C> = Arc<Mutex<std::collections::BTreeSet<Link<C>>>>;

/// 每对 `(src, dst)` 一个队列的内存线路。
///
/// 与 `openpaxos-core/tests/support.rs` 的 `MemWire` 不同：那个是**共享总线 + 游标**
/// （任何节点都能看到整条线），这个是**按链路分队列**——更接近真实网络，
/// 也让「链路之间互不阻塞」这条契约能被真实验证。
#[derive(Clone)]
pub struct Wire<C: PaxosTypeConfig> {
    links: LinkQueue<C>,
    broken: LinkSet<C>,
    /// 在这个线路上**存在**的节点。没有这个集合，`client(不存在的 id)` 无法失败，
    /// 「失败必须可观测」这条契约就没法验（真实网络里连不上主机会立刻报错）。
    live: Arc<Mutex<std::collections::BTreeSet<NodeIdOf<C>>>>,
}

impl<C: PaxosTypeConfig> Default for Wire<C> {
    fn default() -> Self {
        Self {
            links: Arc::default(),
            broken: Arc::default(),
            live: Arc::default(),
        }
    }
}

impl<C: PaxosTypeConfig> Wire<C> {
    /// 空线路。
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// 宣布 `id` 在线（[`MemNet::new`] 会自己调用它）。
    pub fn join(&self, id: NodeIdOf<C>) {
        self.live.lock().expect("wire").insert(id);
    }

    /// 宣布 `id` 离线。
    pub fn leave(&self, id: NodeIdOf<C>) {
        self.live.lock().expect("wire").remove(&id);
    }

    /// `id` 是否在线。
    #[must_use]
    pub fn is_live(&self, id: NodeIdOf<C>) -> bool {
        self.live.lock().expect("wire").contains(&id)
    }

    /// 断开 `from → to`（**单向**：真实网络里两个方向是独立的 TCP 连接）。
    pub fn cut(&self, from: NodeIdOf<C>, to: NodeIdOf<C>) {
        self.broken.lock().expect("wire").insert((from, to));
    }

    /// 恢复 `from → to`。**不清空队列**：连接恢复前已发出的消息仍然在途，
    /// 这正是 `DESIGN.md` §5.5 要求的 at-most-once 语义。
    pub fn heal(&self, from: NodeIdOf<C>, to: NodeIdOf<C>) {
        self.broken.lock().expect("wire").remove(&(from, to));
    }

    fn push(&self, from: NodeIdOf<C>, to: NodeIdOf<C>, msg: Message<C>) {
        self.links
            .lock()
            .expect("wire")
            .entry((from, to))
            .or_default()
            .push_back(msg);
    }

    fn pop(&self, from: NodeIdOf<C>, to: NodeIdOf<C>) -> Option<Message<C>> {
        self.links
            .lock()
            .expect("wire")
            .get_mut(&(from, to))
            .and_then(VecDeque::pop_front)
    }

    fn is_broken(&self, from: NodeIdOf<C>, to: NodeIdOf<C>) -> bool {
        self.broken.lock().expect("wire").contains(&(from, to))
    }

    /// 某条链路上还有多少条没被取走。
    #[must_use]
    pub fn pending(&self, from: NodeIdOf<C>, to: NodeIdOf<C>) -> usize {
        self.links
            .lock()
            .expect("wire")
            .get(&(from, to))
            .map_or(0, VecDeque::len)
    }
}

/// 内存网络：**某个节点**的视图。
#[derive(Clone)]
pub struct MemNet<C: PaxosTypeConfig> {
    wire: Wire<C>,
    me: NodeIdOf<C>,
    peers: Vec<NodeIdOf<C>>,
}

impl<C: PaxosTypeConfig> MemNet<C> {
    /// 为 `me` 建视图。`peers` 是可能给它发消息的来源集合（决定 `recv` 的轮转顺序）。
    #[must_use]
    pub fn new(wire: Wire<C>, me: NodeIdOf<C>, peers: Vec<NodeIdOf<C>>) -> Self {
        // 建视图即上线：这是内存传输对标「真实传输在 `bind`/`listen` 时被路由器知晓」。
        // 少了这一步，`client(不存在的 id)` 永远成功，`send` 永远返回 `Ok` 而消息沉底。
        wire.join(me);
        Self { wire, me, peers }
    }
}

impl<C: PaxosTypeConfig> Network<C> for MemNet<C> {
    type Client = MemClient<C>;
    type Listener = MemListener<C>;

    async fn client(&self, target: NodeIdOf<C>) -> Result<Self::Client, IoError> {
        if !self.wire.is_live(target) {
            return Err(IoError::Transport(
                format!("node {target} is not reachable").into(),
            ));
        }
        if self.wire.is_broken(self.me, target) {
            return Err(IoError::Transport("link is cut".into()));
        }
        Ok(MemClient {
            wire: self.wire.clone(),
            from: self.me,
            to: target,
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        Ok(MemListener {
            wire: self.wire.clone(),
            me: self.me,
            peers: self.peers.clone(),
            cursor: 0,
        })
    }
}

/// 到单个节点的发送端。
pub struct MemClient<C: PaxosTypeConfig> {
    wire: Wire<C>,
    from: NodeIdOf<C>,
    to: NodeIdOf<C>,
}

impl<C: PaxosTypeConfig> NetworkClient<C> for MemClient<C> {
    async fn send(&mut self, msg: Message<C>) -> Result<(), IoError> {
        if self.wire.is_broken(self.from, self.to) {
            return Err(IoError::Transport("link is cut".into()));
        }
        self.wire.push(self.from, self.to, msg);
        Ok(())
    }
}

/// 入站流：按 `peers` 轮转拉取。
pub struct MemListener<C: PaxosTypeConfig> {
    wire: Wire<C>,
    me: NodeIdOf<C>,
    peers: Vec<NodeIdOf<C>>,
    cursor: usize,
}

impl<C: PaxosTypeConfig> NetworkListener<C> for MemListener<C> {
    async fn recv(&mut self) -> Result<(NodeIdOf<C>, Message<C>), IoError> {
        loop {
            // 单节点集群的 `peers` 为空：没有别人会发消息给我，只有 `yield_now` 的轮空。
            // 不特判会在 `% 0` 与 `[0]` 上 panic——而单节点是最常见的起步形态
            // （示例、契约测试、follower 追赶都用它）。
            if self.peers.is_empty() {
                tokio::task::yield_now().await;
                continue;
            }
            // 轮转而不是固定顺序：固定按 `peers` 顺序拉会让前一个 peer 的积压
            // 完全挡住后面的 peer（真实实现的 `select!` 天然是「谁有数据取谁」）。
            for _ in 0..self.peers.len() {
                let from = self.peers[self.cursor % self.peers.len()];
                self.cursor = self.cursor.wrapping_add(1);
                if let Some(msg) = self.wire.pop(from, self.me) {
                    return Ok((from, msg));
                }
            }
            tokio::task::yield_now().await;
        }
    }
}

// ───────────────────────── 验证 runtime 保序与引擎幂等的工具 ─────────────────────────

/// 把每条消息**发两遍**的传输包装。
///
/// 用来验证 `DESIGN.md` §5.5 的幂等清单：重复投递 `Prepare`/`AcceptSync`/
/// `AcceptDecide`/`Accepted`/`Decide` 都不得改变引擎状态。测试跑完后断言
/// 「状态与未包装时逐字段相同」即可。
pub struct DuplicatingClient<C: PaxosTypeConfig, K: NetworkClient<C>> {
    inner: K,
    _marker: std::marker::PhantomData<fn() -> C>,
}

impl<C: PaxosTypeConfig, K: NetworkClient<C>> DuplicatingClient<C, K> {
    /// 包住一个 client。
    pub fn new(inner: K) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }

    /// 取出被包住的 client。
    pub fn into_inner(self) -> K {
        self.inner
    }
}

impl<C: PaxosTypeConfig, K: NetworkClient<C>> NetworkClient<C> for DuplicatingClient<C, K> {
    async fn send(&mut self, msg: Message<C>) -> Result<(), IoError> {
        self.inner.send(msg.clone()).await?;
        self.inner.send(msg).await
    }
}

// ───────────────────────── 协议层面的保序检查 ─────────────────────────

/// 一条链路上「只许单调增」的三个水位。
#[derive(Debug, Default)]
struct LinkWatermark<C: PaxosTypeConfig> {
    /// 竞选者自己的 `Prepare.round`：只有竞选失败后自增，绝不回退。
    prepare_round: u64,
    /// 每个 `ballot` 的 `AcceptDecide.from`：反映 leader 的复制进度，只增不减。
    accept_from: BTreeMap<Ballot<NodeIdOf<C>>, LogIndex>,
    /// `Decide.upto`。
    decided_upto: LogIndex,
}

/// 把整个 `Network` 的每条消息都发两遍。
///
/// 与 [`DuplicatingClient`] 的区别：那个要手工包 client，这个直接换掉 `Paxos::start`
/// 的 `net` 参数，整棵网络树上的出站消息都会翻倍——用来验「重复投递不改变状态」。
pub struct DuplicatingTransport<C: PaxosTypeConfig, N: Network<C>> {
    inner: N,
    _marker: std::marker::PhantomData<fn() -> C>,
}

impl<C: PaxosTypeConfig, N: Network<C>> DuplicatingTransport<C, N> {
    /// 包住一个网络。
    pub fn new(inner: N) -> Self {
        Self {
            inner,
            _marker: std::marker::PhantomData,
        }
    }
}

impl<C: PaxosTypeConfig, N: Network<C>> Network<C> for DuplicatingTransport<C, N> {
    type Client = DuplicatingClient<C, N::Client>;
    type Listener = N::Listener;

    async fn client(&self, target: NodeIdOf<C>) -> Result<Self::Client, IoError> {
        Ok(DuplicatingClient::new(self.inner.client(target).await?))
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        self.inner.listen().await
    }
}

/// 协议层面的保序检查器。
///
/// # 它验的是什么
///
/// `DESIGN.md` §5.5 T1 要求 runtime 把**同一目标**的动作按引擎产生的顺序交出去。
/// 但「引擎产生的顺序」对传输层不可见——除非从消息内容里读。
///
/// 三条可以从内容读出来的单调量，构成一个**不依赖任何内部状态**的判据：
///
/// | 单调量 | 来源 | 乱序的后果 |
/// |---|---|---|
/// | `Prepare.round` | 竞选者失败后自增 | 对端用更旧 ballot 覆盖 `promised`，把已投的票打回 |
/// | `AcceptDecide.from`（按 ballot） | leader 复制进度 | follower 先收 20..30 再收 10..20，中间留洞，只能重同步 |
/// | `Decide.upto` | 决定水位（I1：只增） | 先收 `Decide{30}` 再收 `Decide{10}`，第二次会被当过期丢弃 → 前 10 条永不 decide |
///
/// 三者任一倒退，就说明 runtime 把两条本该有序的消息换了位置。这是**内容判据**，
/// 所以不需要给消息加序号，也不需要改动 `Message<C>`（D6 拒绝的 seq 就是这么省掉的）。
///
/// # 为什么 `Accepted.upto` 不能当判据
///
/// 它**不是单调的**：follower 被新 leader 的 `AcceptSync` 截断到 `decided_idx` 时，
/// `accepted_idx` 会合法地下降（`DESIGN.md` §16.1 明确要求）。把它写成单调量会在
/// 每次 leader 换届时假阳性。`decided_idx` 才有 I1 保证只增。
///
/// # 为什么不用「`AcceptSync` 必须先于 `AcceptDecide`」
///
/// 那条**看起来更直接，但不可靠**：runtime 在队列满时会丢消息（T1 明确允许），
/// 丢掉 `AcceptSync` 后第一条 `AcceptDecide` 就"没有前驱"，判据立刻假阳性。
/// 单调水位不受丢包影响——丢了一条，后一条的水位照样更大。
#[derive(Clone)]
pub struct ProtocolOrder<C: PaxosTypeConfig> {
    marks: Arc<Mutex<BTreeMap<Link<C>, LinkWatermark<C>>>>,
    violations: Arc<Mutex<Vec<String>>>,
    /// 记录过的消息总数。没有它，「零违规」可能只是「一条都没检查」。
    total: Arc<Mutex<usize>>,
}

impl<C: PaxosTypeConfig> Default for ProtocolOrder<C> {
    fn default() -> Self {
        Self {
            marks: Arc::default(),
            violations: Arc::default(),
            total: Arc::default(),
        }
    }
}

impl<C: PaxosTypeConfig> ProtocolOrder<C> {
    /// 空检查器。
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// 记录一条出站消息并就地检查。
    pub fn record(&self, from: NodeIdOf<C>, to: NodeIdOf<C>, msg: &Message<C>) {
        *self.total.lock().expect("order") += 1;
        let mut marks = self.marks.lock().expect("order");
        let mark = marks.entry((from, to)).or_default();
        let mut bad = Vec::new();
        match msg {
            Message::Prepare { ballot, .. } => {
                if ballot.round < mark.prepare_round {
                    bad.push(format!(
                        "链路 {from}->{to}: `Prepare.round` 倒退 {} -> {}",
                        mark.prepare_round, ballot.round
                    ));
                } else {
                    mark.prepare_round = ballot.round;
                }
            }
            Message::AcceptDecide {
                ballot, from: at, ..
            } => match mark.accept_from.get(ballot) {
                Some(prev) if at < prev => bad.push(format!(
                    "链路 {from}->{to}: ballot {} 的 `AcceptDecide.from` 倒退 {prev} -> {at}",
                    ballot.round
                )),
                _ => {
                    mark.accept_from.insert(*ballot, *at);
                }
            },
            Message::Decide { upto, .. } => {
                if *upto < mark.decided_upto {
                    bad.push(format!(
                        "链路 {from}->{to}: `Decide.upto` 倒退 {} -> {upto}",
                        mark.decided_upto
                    ));
                } else {
                    mark.decided_upto = *upto;
                }
            }
            _ => {}
        }
        drop(marks);
        if !bad.is_empty() {
            self.violations.lock().expect("order").extend(bad);
        }
    }

    /// 到目前为止记录的违规（空 = 保序成立）。
    #[must_use]
    pub fn violations(&self) -> Vec<String> {
        self.violations.lock().expect("order").clone()
    }

    /// 断言没有违规。
    ///
    /// # Panics
    /// 有任何一条水位倒退时 panic，并列出全部违规。
    pub fn assert_ordered(&self) {
        let v = self.violations();
        assert!(
            v.is_empty(),
            "runtime 违反了同一链路保序（{} 处）：\n{}",
            v.len(),
            v.join("\n")
        );
    }

    /// 记录了多少**条消息**（用来证明检查器不是空跑）。
    #[must_use]
    pub fn len(&self) -> usize {
        *self.total.lock().expect("order")
    }

    /// 是否一条都没记录。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 涉及多少条链路。
    #[must_use]
    pub fn link_count(&self) -> usize {
        self.marks.lock().expect("order").len()
    }
}

/// 包住一个真实网络：**每条出站消息**都进 [`ProtocolOrder`]，其余原样转发。
///
/// 用它替换掉真实网络就能把「runtime 有没有保序」变成一个可断言的测试：
/// 集群跑起来、写几轮、然后 [`ProtocolOrder::assert_ordered`]。
/// 见 `stores/memstore/tests/ordering.rs`。
pub struct OrderedTransport<C: PaxosTypeConfig, N: Network<C>> {
    inner: N,
    me: NodeIdOf<C>,
    order: ProtocolOrder<C>,
}

impl<C: PaxosTypeConfig, N: Network<C>> OrderedTransport<C, N> {
    /// 包住 `inner`（`me` 是这个网络实例所属的节点）。
    pub fn new(inner: N, me: NodeIdOf<C>, order: ProtocolOrder<C>) -> Self {
        Self { inner, me, order }
    }

    /// 检查器（测试里取出来断言用）。
    pub fn order(&self) -> ProtocolOrder<C> {
        self.order.clone()
    }
}

impl<C: PaxosTypeConfig, N: Network<C>> Network<C> for OrderedTransport<C, N> {
    type Client = OrderedClient<C, N::Client>;
    type Listener = N::Listener;

    async fn client(&self, target: NodeIdOf<C>) -> Result<Self::Client, IoError> {
        let inner = self.inner.client(target).await?;
        Ok(OrderedClient {
            inner,
            from: self.me,
            to: target,
            order: self.order.clone(),
        })
    }

    async fn listen(&self) -> Result<Self::Listener, IoError> {
        self.inner.listen().await
    }
}

/// 带顺序检查的发送端。
pub struct OrderedClient<C: PaxosTypeConfig, K: NetworkClient<C>> {
    inner: K,
    from: NodeIdOf<C>,
    to: NodeIdOf<C>,
    order: ProtocolOrder<C>,
}

impl<C: PaxosTypeConfig, K: NetworkClient<C>> NetworkClient<C> for OrderedClient<C, K> {
    async fn send(&mut self, msg: Message<C>) -> Result<(), IoError> {
        // 记录的是**进入传输层时的顺序**，这正是 runtime 的责任边界：
        // 之后怎么排队、怎么重连都在传输层内部，与保序契约无关。
        self.order.record(self.from, self.to, &msg);
        self.inner.send(msg).await
    }
}
