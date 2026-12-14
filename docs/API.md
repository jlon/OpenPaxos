# OpenPaxos 接入 API 草案

> 这不是最终 API，是实现前用于自我审查的草案。所有签名都可以改；改动的判据是「使用者实际要写的代码量」与「是否泄漏内部概念」。

---

## 1. 使用者的最小工作

```rust
use openpaxos::*;

// ① 声明类型（一次）
declare_paxos_types! {
    pub TypeConfig;
    Cmd = KvCmd;
    CmdResult = Vec<u8>;
    NodeId = u64;
    Node = BasicNode;
}

// ② 实现三个 trait（这就是全部）
impl LogStore<TypeConfig> for MyLog { .. }
impl StateMachine<TypeConfig> for MySm { .. }
impl Network<TypeConfig> for MyNet { .. }

// ③ 装配并运行
let paxos = Paxos::<TypeConfig>::new(
    node_id,
    Config::default(),
    MyNet::new(),
    MyLog::open("./data")?,
    MySm::new(db),
).await?;

tokio::spawn(paxos.clone().run());

// ④ 用
let (index, ballot) = paxos.client_write(KvCmd::Put { k, v }).await?;
let v = sm_db.get(&k)?;                                 // 使用者直读自己的句柄（API.md §6.1）
paxos.change_membership(goal).await?;
```

对照 openraft：同样是「3 个 trait + 1 个宏 + `Raft::new`」，所以从 openraft 迁过来的心智成本接近零。差异只有两处且都有理由：
- `client_write` 返回 `(index, ballot)` 而非单个 `LogId`（DESIGN §4.1，Paxos 的版本是 ballot 不是 term）；
- `LogStore` 只有一个 `write(batch)` 而非 `append/truncate/purge/save_vote` 四方法（DESIGN D4）。

---

## 2. 类型系统

```rust
pub trait PaxosTypeConfig:
    Sized + Send + Sync + Debug + Clone + Copy + Default + Eq + PartialEq + 'static
{
    type Cmd: Cmd;                 // 业务命令，需 Clone + Debug + Send + Serialize(可选)
    type CmdResult: CmdResult;     // 业务回执
    type NodeId: NodeId;           // u64 或 String，需 Ord + Hash
    type Node: Node;               // 节点元信息（地址等）
    type Instant: Instant;         // Clock 的时间点
    type ErrorSource: ErrorSource; // 错误来源标注，便于定位
}
```

**六个约束 trait 都必须有 blanket impl，否则使用者根本用不了 `u64`**（骨架编译时发现的真缺陷）。Rust 的孤儿规则禁止在库外为自己的 crate 之外的类型实现库外 trait：使用者写 `impl PaxosTypeConfig for Kv { type NodeId = u64; }` 会得到

```text
error[E0277]: the trait bound `u64: NodeId` is not satisfied
help: this trait has no implementations, consider adding one
```

而「补一个 `impl NodeId for u64`」在使用者那边是**非法的**（`error[E0117]: only traits defined in the current crate can be implemented for primitive types`）。所以六个约束 trait 必须**只由 supertrait 的 bound 定义、并带 blanket impl**：

```rust
pub trait Cmd: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> Cmd for T {}

pub trait CmdResult: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> CmdResult for T {}

pub trait NodeId: Ord + Clone + Debug + Display + Hash + Send + Sync + 'static {}
impl<T: Ord + Clone + Debug + Display + Hash + Send + Sync + 'static> NodeId for T {}

pub trait Node: Eq + Clone + Debug + Send + Sync + 'static {}
impl<T: Eq + Clone + Debug + Send + Sync + 'static> Node for T {}

pub trait Instant: Copy + Ord + Send + Sync + 'static {}
impl<T: Copy + Ord + Send + Sync + 'static> Instant for T {}

pub trait ErrorSource: Clone + Debug + Send + Sync + 'static {}
impl<T: Clone + Debug + Send + Sync + 'static> ErrorSource for T {}
```

与 openraft 一致（`openraft/src/node.rs:48` 的 `impl<T> NodeId for T where ...`、`openraft/src/node.rs:62` 的 `impl<T> Node for T where ...`、`openraft/src/lib.rs:174` 的 `impl<T> AppData for T`）。**代价**：`type NodeId = u64` 与 `type NodeId = String` 都合法，写错类型（例如把 `Cmd` 填成 `NodeId`）不会在类型层面被抓住，只能靠 supertrait 的 bound（`Ord` vs `Clone`）部分拦住。这是 Rust 孤儿规则逼出来的取舍：想在库内固定类型体系又不让使用者写非法 impl，只能 blanket。

`Instant` 的 `Ord` 是必须的：`Tick` 的 deadline 比较、`TimerKind` 的 `deadline: C::Instant` 都要排序。`NodeId` 需要 `Display`：日志里打印 ballot 时不能要求使用者额外实现格式化（openraft 的 `NodeId` 同样要求 `Display`）。

有意的**缺省**（与 openraft 的差异及其理由）：

| openraft 有 | OpenPaxos | 理由 |
|---|---|---|
| `D: AppData` | `Cmd` | 命名按 Paxos 语义；无实质差异 |
| `Entry: RaftEntry` | 无（库定义 `Entry<C>`） | DESIGN D8 |
| `Membership: RaftMembership` | 无（库定义 `ClusterConfig`） | 成员模型要支持 learner/joint，开放泛型会泄漏大量内部接口；v0.1 用一种模型，若将来需要多种再泛型化 |
| `Payload: RaftPayload` | 无 | 直接用 `Vec<Cmd>` |
| `Responder<T>` | 无（具体的 `Responder`） | 回执种类只有 3 种（写/读/管理），不值得一个关联类型族 |
| `AsyncRuntime` | 无（只有 `Clock`） | DESIGN D7 |
| `SnapshotData` | 无（在 `StateMachine::SnapshotData`） | 同 openraft 0.10 的结论 |
| `LeaderId` / `Vote` | 无（`Ballot<N>` 只泛型化到 `NodeId`） | openraft 把 Vote 泛型化到 `RaftLeaderId` trait（`openraft/src/vote/vote.rs:18`）；Paxos 的 Ballot 只需 `NodeId` 一个具体类型即可破平局，泛型化到 trait 收益为负 |

`declare_paxos_types!` 支持部分指定，其余取默认：

```rust
declare_paxos_types! { pub TC; Cmd = String; }   // 其余全默认（NodeId=u64, Node=BasicNode）
```
实现方式：宏展开为 `impl PaxosTypeConfig for TC { type Cmd = String; type CmdResult = (); .. }`，未指定项写默认关联类型。用 `macro_rules!` 而非 proc-macro，避免多一个 crate 依赖（openraft 两者都有，因为它需要 `#[since]` 之类属性支持；我们不需要）。

---

## 3. 存储 trait

```rust
pub trait LogStore<C: PaxosTypeConfig>: Send + 'static {
    type Reader: LogReader<C>;

    fn state(&mut self) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
    fn reader(&self) -> Self::Reader;
    fn write(&mut self, batch: LogBatch<C>) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
}

pub trait LogReader<C: PaxosTypeConfig>: Clone + Send + 'static {
    fn entries(&self, range: Range<LogIndex>) -> impl Future<Output = Result<Vec<StoredEntry<C>>, IoError>> + Send;
}

pub struct LogState<C: PaxosTypeConfig> {
    pub promised: BallotOf<C>,
    pub accepted_ballot: BallotOf<C>,
    pub accepted_idx: LogIndex,
    pub decided_idx: LogIndex,
    pub first_index: LogIndex,        // 压缩后的日志下界
    pub last_index: LogIndex,
    /// 日志里最后一条 `Entry::Config`（含未 decide 的），按索引升序取最后一条。
    /// 引擎重启后靠它重建 effective_config；committed_config 仍需按 decided_idx 过滤（DESIGN §16.2）。
    pub last_config: Option<(LogIndex, ClusterConfig<C>)>,
}
```

`LogReader` **不提供快照读取**：快照属于状态机（DESIGN §7.1），日志层只存 entry。因此 `InstallSnapshot` 的数据来源是 `StateMachine::current_snapshot()`，不是日志存储。这一点很关键——把 `snapshot()` 放在 `LogReader` 上是最容易犯的错（openraft 的 `Snapshot` 也是由 `RaftStateMachine::get_current_snapshot` 提供，存日志层的只是 `SnapshotMeta`）。

为什么 `state()` 与 `write()` 都返回 `LogState`：`write` 的返回值让引擎无需额外往返就能校正缓存（DESIGN §7.1）。`first_index` 让引擎知道 `purge` 的实际下界，避免「以为在 0 实际已压到 1000」。

### 待定 1：`writer` 是否要独占

`write(&mut self)` 意味着单写者，由 core 唯一持有 `LogStore`。这是 DESIGN D4 的原子批所要求的（无内部锁）。若使用者想复用同一个 `Arc<Db>` 给多个 `Paxos` 实例（multi-group sharding），需要每实例一个 `LogStore` 包装，共享底层 `Db` 并各自串行。v0.1 不做 multi-group（见待定 4）。

---

## 4. 状态机 trait

```rust
pub trait StateMachine<C: PaxosTypeConfig>: Send + 'static {
    type SnapshotData: SnapshotData;

    fn applied_state(&mut self) -> impl Future<Output = Result<AppliedState<C>, IoError>> + Send;
    /// 返回 `(index, CmdResult)` 列表，引擎按索引区间精确回传给对应的 `WriteResult.results`。
    fn apply(&mut self, entries: Vec<StoredEntry<C>>) -> impl Future<Output = Result<Vec<(LogIndex, CmdResultOf<C>)>, IoError>> + Send;
    /// **注意 `+ 'static`**：见下方「为什么 `build_snapshot` 不能是 `async fn`」。
    fn build_snapshot(
        &mut self,
    ) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send + 'static;
    fn install_snapshot(&mut self, snap: Snapshot<C, Self::SnapshotData>) -> impl Future<Output = Result<(), IoError>> + Send;
    fn current_snapshot(&mut self) -> impl Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send;
}
```

**为什么 `build_snapshot` 不能是 `async fn`。** 它是全套 trait 里唯一带 `+ 'static` 的方法：引擎要让它**与 `apply` 并发**跑（`DESIGN.md` §7.1、R33），所以返回的 future 不能借用 `&mut self`。`async fn build_snapshot(&mut self)` 会被展开成借用 `self` 的 future，编译错误是：

```text
error[E0477]: the type `impl Future<Output = Result<Snapshot<Kv, u64>, IoError>>`
              does not fulfill the required lifetime
note: type must satisfy the static lifetime as required by this binding
```

正确写法是先把数据取完（进入一个作用域、拿到拥有所有权的值），再返回不借用的 future：

```rust
fn build_snapshot(
    &mut self,
) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send + 'static {
    // 1. 在作用域内把数据取出（锁在这里释放）。
    let (meta, data) = {
        let g = self.inner.read().expect("lock");
        (SnapshotMeta { .. }, g.applied.clone())
    };
    // 2. `ready(..)` 不借用任何东西。
    std::future::ready(Ok(Snapshot { meta, data }))
}
```

如果你的状态机真的无法在 `&mut self` 下取出一份独立快照（例如它必须边遍历边写），那就让 `apply` 返回 [`IoError::Busy`] 让引擎退避——**不要**把停顿变成静默超时。原文档漏写了这个 `+ 'static`，是外部实现者第一个会撞上的坑。
```

**`SnapshotData` 必须实现 serde。** 这是使用者最容易漏掉的一条约束：`Paxos::start` 与所有方法都要求 `S::SnapshotData: serde::Serialize + serde::de::DeserializeOwned`（因为快照要经过 `InstallSnapshot` 消息的 `Arc<[u8]>` 载荷）。不做 `serde` 会让整块 `impl` 的 bound 不满足，编译错误指向 `Paxos::start` 而不是 trait 定义——所以在这一节显式写出：

```rust
impl StateMachine<Kv> for MySm {
    type SnapshotData = Vec<u8>;   // 或用 serde 派生过的自定义类型
}
```

`openpaxos-types` 的 `serde` feature 是**默认开的**（`openpaxos` 门面 crate 里 `features = ["serde"]` 已固定）。如果你关掉它，`Snapshot<C, D>` 的序列化 impl 会一并消失，`Paxos` 也就无法编译——这不是可选项。

`apply` 只收 entries，不收快照。理由（DESIGN §7.1）：快照与日志压缩是两个不同介质的职责，而「装快照」与「装完再 apply 后续条目」之间的中间态由**引擎的 `Action` 顺序**保证不暴露给使用者：

```
Action::Sm { InstallSnapshot }  → SnapshotInstalled
Action::Sm { Apply { upto } }   → Applied        // 必在 SnapshotInstalled 之后
Action::Log { purge_upto }                       // 必在 Applied 之后
```

所以实现方只需实现「装快照后 `last_applied = snapshot.last_index`」这一条自洽契约，不必处理「同一批里既有快照又有条目」。这比把两者合成 `ApplyBatch` 更简单，也不会让 `LogStore` 被迫懂业务快照格式。

### 已废弃的备选（记录以实现时不再重提）

曾设计 `ApplyBatch { entries, snapshot: Option<..> }` 把两者合成一次调用，理由是「两步必须连续」。否决理由：连续性可以且应该由引擎的动作顺序保证（它本来就有这个权力），合成反而把原子性责任推给使用者，并迫使「装快照」与「写日志 purge」两者耦合。

---

## 5. 网络 trait

```rust
pub trait Network<C: PaxosTypeConfig>: Send + Sync + 'static {
    type Client: NetworkClient<C>;
    type Listener: NetworkListener<C>;

    // 建立（或复用）到目标节点的通道。
    fn client(&self, target: NodeIdOf<C>) -> impl Future<Output = Result<Self::Client, IoError>> + Send;

    // 取入站流。整个节点**只有一条**，返回第二个会让同一条消息被消费两遍。
    fn listen(&self) -> impl Future<Output = Result<Self::Listener, IoError>> + Send;
}

pub trait NetworkClient<C: PaxosTypeConfig>: Send + 'static {
    fn send(&mut self, msg: Message<C>) -> impl Future<Output = Result<(), IoError>> + Send;
}

pub trait NetworkListener<C: PaxosTypeConfig>: Send + 'static {
    // 取下一条消息，**连同来源 id**：引擎需要知道是谁发的（计数、回消息）。
    // 连接关闭时返回 `IoError::Transport`；返回 `Ok` 后再次调用必须给出下一条。
    fn recv(&mut self) -> impl Future<Output = Result<(NodeIdOf<C>, Message<C>), IoError>> + Send;
}
```

**`Network` 有三个关联项，不是两个。** 原文档只列了 `Client`，漏了 `Listener`——而 `recv` 返回的 `(NodeId, Message)` 元组正是「谁发来的」这个信息的唯一来源，少了它引擎无法回消息。`Recv` 必须给出**来源 id**而不是只有消息，因为 `Accepted`/`Promise` 要按 node 计数。

`send(&mut self)` + 单 client 单方向 = 「同一 peer 保序」在类型层面就无法违反（DESIGN §5.5 契约 T1 的落地手段）。若使用者想并发 send，必须自己加队列——但这会破坏 T1，所以**不给** `send(&self)`。

**快照数据怎么过网（修正一处类型错误）**：`Network` 只管消息，而 `InstallSnapshot` 必须携带状态机的快照 payload——`SnapshotData` 是 `StateMachine` 的关联类型，而 `Message<C>`/引擎都不该为此泛型化（D13）。原设计写成 `Network<C, SnapshotData = S::SnapshotData>`，但 `Network` trait 并没有那个关联类型。两种修法：

1. 给 `Network` 加 `type SnapshotData: SnapshotData;` —— 逼所有使用者写两次 `type SnapshotData`，且网络实现其实只是搬运 bytes。
2. ~~让快照走独立 trait `SnapshotSource`~~：**已废弃**。它原本的用途是「让传输实现知道该把 `dyn Any` downcast 回哪种具体类型」，但 `dyn Any` 进不了 `Serialize`（见下），payload 改为 `Arc<[u8]>` 后，传输实现不再需要知道快照类型，`SnapshotSource` 也就没有存在的理由——保留它等于留一个所有实现都必须写、却不影响任何行为的关联类型。

**终态**：`Network<C>` 与 `NetworkClient<C>` 不带任何快照相关的关联类型，`Message<C>` 也不带第二类型参数；`Engine<C>` 同理（D13）。

落到类型上：`Message<C>` **不带**快照 payload 的类型参数，`InstallSnapshot` 里装的是 `SnapshotMeta<C>` + `Arc<[u8]>`（DESIGN §5.1：`dyn Any` 不实现 `Serialize`，已实测编译失败）。快照的编解码只发生在 core 与 SM 之间；网络实现看到的就是 bytes，不需要知道 `S::SnapshotData` 是什么。这样 `Engine<C>` 与 `Message<C>` 都只有 `C` 一个泛型参数（D13）。

### 待定 3：`Message` 是否需要分层

`Message<C>` 会包含 `Prepare`/`Promise`/`AcceptSync`/`AcceptDecide`/`Accepted`/`Decide`/`NotAccepted`/`Heartbeat`/`InstallSnapshot`。**没有 `ConfigChange`**：配置只通过 `Entry::Config` 表达（DESIGN §17），消息层再开一条通道就等于制造两份必然漂移的真相。快照 payload 走 `Arc<[u8]>` 透传（见上），`Message` 没有第二类型参数。是否拆成 `paxos::Message` 与 `ble::Message`？倾向**不拆**：BLE 在 v0.1 里不是独立组件（用 Pre-Vote 而非 OmniPaxos 的 BLE，理由见 PROTOCOL §4.1），所以没有 `ble::Message`。

---

## 6. 门面

```rust
// 具体类型在启动时被擦除为单个 future：Paxos 不带 LS/SM 泛型。
pub struct Paxos<C: PaxosTypeConfig> { /* Arc<'static, PaxosInner<C>> */ }

impl<C: PaxosTypeConfig> Paxos<C> {
    pub async fn new<L, S, N>(
        id: NodeIdOf<C>,
        config: Config,
        network: N,
        log: L,
        sm: S,
        clock: impl Clock + 'static,
    ) -> Result<Self>
    where
        L: LogStore<C>,
        S: StateMachine<C>,
        N: Network<C>,
    { ... }
}
```

**为什么不用 `Paxos<C, SM>`**（openraft 的 `Raft<C, SM>` 做法）：openraft 需要 `SM` 泛型是因为它把 `sm_cmd_tx` 存在 `Raft` 结构体里（`openraft/src/raft/mod.rs:408`），而 `sm::Command<C, SM>` 的类型依赖 `SM`。我们能把 `LS`/`SM`/`N` **全部擦除**：`new` 里把 `core.run()` 装箱成 `PaxosInner::run` 字段，类型是 `Pin<Box<dyn Future<Output = ()> + Send + 'static>>`（**必须带 `Send`**，否则 `tokio::spawn(paxos.clone().run())` 编译不过；见 §6 的示例），`Paxos::run(self: Arc<Self>)` 只是 `await` 它。已用最小实验验证可行（含 `Arc<Self>` + `spawn` + 后续 `&self` 方法可调用）。

收益：使用者的业务代码只写 `Paxos<MyConfig>` 一个类型参数；`SnapshotData` 不污染 `Paxos` 签名；`metrics`/`ReadState` 等不依赖 SM。代价：多一次堆分配（每个节点一个 box，可忽略），且 `run()` 只能调一次（用 `Option` 取，二次调用返回错误）。

方法列表（与 `openpaxos-runtime/src/lib.rs` 逐字一致）：

`WriteResult<C> { first_index: LogIndex, count: u32, ballot: BallotOf<C> }`。返回值带 `ballot` 而非只带索引，因为 Paxos 的后缀可能被后来的 leader 重写；把 `(first_index, count, ballot)` 一起给使用者，他可以用它做「我的写是否还是最新」的判断。**这与 Raft 的 `LogId{term, index}` 同构**，所以迁移者不陌生，但语义必须写清：`ballot` 是接受轮次，不是任期。

```rust
impl<C: PaxosTypeConfig> Paxos<C> {
    // 系统单调时钟（Instant = std::time::Instant）的一行启动入口：校验 Config，对齐 log 与 sm 水位。
    pub async fn start<L, S, N>(
        id: NodeIdOf<C>, config: Config, log: L, sm: S, net: N,
    ) -> Result<Self, IoError>;

    // 显式指定时钟起点（自定义时钟或测试用）。
    pub async fn start_at<L, S, N>(
        id: NodeIdOf<C>, config: Config, log: L, sm: S, net: N, now: InstantOf<C>,
    ) -> Result<Self, IoError>;

    // 用已知日志状态启动（测试或自定义恢复用）。
    pub fn start_with_state<L, S, N>(
        id: NodeIdOf<C>, config: Config, state: LogState<C>, log: L, sm: S, net: N, now: InstantOf<C>,
    ) -> Self;

    pub fn id(&self) -> NodeIdOf<C>;
    pub fn view(&self) -> View<C>;                         // 无锁快照（含 metrics）
    pub fn watch_view(&self) -> watch::Receiver<View<C>>;  // 事件驱动订阅，无需轮询 sleep
    pub fn metrics(&self) -> CoreMetrics;                  // 累计运行指标
    pub fn leader(&self) -> Option<NodeIdOf<C>>;
    pub fn is_leader(&self) -> bool;                       // = view().accepting

    pub async fn client_write_one(&self, cmd: CmdOf<C>, when: RespondWhen) -> Result<WriteResult<C>, ClientWriteError<C>>;
    pub async fn client_write(&self, commands: Vec<CmdOf<C>>, when: RespondWhen) -> Result<WriteResult<C>, ClientWriteError<C>>;
    pub async fn client_write_with_timeout(&self, commands: Vec<CmdOf<C>>, when: RespondWhen, timeout: Duration) -> Result<WriteResult<C>, ClientWriteError<C>>;

    pub async fn read_index(&self) -> Result<ReadState<C>, ClientWriteError<C>>;
    pub async fn read_index_with_timeout(&self, timeout: Duration) -> Result<ReadState<C>, ClientWriteError<C>>;

    pub async fn change_membership(&self, goal: ClusterConfig<C>) -> Result<(), ClientWriteError<C>>;
    pub async fn transfer_leader(&self, target: NodeIdOf<C>) -> Result<(), ClientWriteError<C>>;
    pub async fn trigger_snapshot(&self) -> Result<(), ClientWriteError<C>>;

    pub async fn initialize(&self, members: BTreeMap<NodeIdOf<C>, NodeOf<C>>) -> Result<LogIndex, InitializeError>;
    pub async fn bootstrap(&self, config: ClusterConfig<C>) -> Result<LogIndex, InitializeError>;

    // 幂等优雅关闭（通过 watch 通道唤醒并等待退出，支持任意克隆句柄调用）。
    pub async fn shutdown(&self);
}
```

`Paxos<C>` 现已实现完全类型擦除与 `Clone`：`L`/`S`/`N` 在启动时移交后台并发 worker 任务，`Paxos<C>` 内部只持有 `Arc<PaxosInner<C>>`，可直接嵌入 Web/RPC handler 跨任务共享。


### 6.1 不做 `local_read`（重要设计取舍）

曾考虑提供 `Paxos::local_read(|sm| ...)`，但它在所有权上无法成立：状态机被 SM worker 独占（`&mut`），库无法在 worker 正在 `apply` 时把 `&SM` 借给另一个调用者，除非引入 `Arc<Mutex<_>>`（把锁的代价强加给所有人）或 `&dyn Any`（丑且不安全）。

**决定：不提供。** 使用者自己持有状态机的句柄（`Arc<Db>` 或 `Arc<Mutex<Cache>>`），`StateMachine` 实现就写在这个句柄之上：

```rust
struct KvSm { db: Arc<Db> }                 // 使用者自己也留着 db
impl StateMachine<TypeConfig> for KvSm { .. }

// 业务代码里直接读自己的 db，无需经过 Paxos
let v = paxos_db.get(&k)?;
```

库一侧只提供判断新旧的依据：`metrics().borrow_watched().last_applied`。使用者比较自己认为的写水位与 `last_applied`，就能实现「尽力一致读」（若不一致则走 `read_index`）。这条比提供一个语义模糊的 `local_read` 更诚实，也是 openraft 的实际做法（它不拥有状态机句柄）。

代价：使用者多持有一份句柄（通常是 `Arc` 克隆，零成本）。

---

## 7. Config

与 `openpaxos-types/src/runtime.rs:43` 逐字一致：

```rust
pub struct Config {
    pub election_timeout_min: Duration,   // 实际值在 [min, max) 内随机，避免同时超时
    pub election_timeout_max: Duration,
    pub heartbeat_interval: Duration,     // 必须显著小于 election_timeout_min
    pub max_payload_entries: u64,         // 单条 AcceptDecide 最多携带的条目数
    pub max_uncommitted_suffix: u64,      // accepted - decided 的上界，超过停止受理新写
    pub max_pending_requests: usize,      // pending 表上限（§5.6 的三道闸门之一）
    pub snapshot_policy: SnapshotPolicy,
    pub max_in_snapshot_log_to_keep: u64, // 快照后保留多少条日志
    pub snapshot_transfer_timeout: Duration, // 整份快照占住一条连接，超时后放开 snapshotting
    pub purge_batch_size: u64,
    pub enable_pre_vote: bool,
    pub enable_heartbeat: bool,
    pub write_timeout: Duration,          // `client_write`/`read_index` 默认超时（默认 10s）
    pub priority: u32,                    // 选主优先级（Ballot 破平局次键，默认 0）
    pub api_channel_size: usize,          // 入口 channel 容量（满则 send 侧 await，天然反压）
    pub backoff: Backoff,
}
```

**`sm_channel_size` 被删掉了**：草案里它与 `api_channel_size` 并列，但状态机侧不是一个 channel——`Core` 直接持有 `S`，`apply` 是 `await` 的（失败就用 `backoff` 重试），没有队列可言。留一个「看起来能调、实际无效」的字段比不留更糟。

**`cluster_name` 也被删掉了**：它从未被读取。区分集群要靠外部拓扑（地址、etcd 前缀），库内一个字符串既拦不住误连也帮不上排障。

**`snapshot_transfer_timeout` 的理由值得单说**：整份快照是一条消息（v0.1 不分块），它占住连接；对端不回 `Accepted` 时该 peer 的复制永久停摆，且连接内保序（T1）意味着后续消息也堵在后面。超时后引擎放开 `snapshotting` 标记，下一轮重新发。


字段集是 openraft `Config` 的子集，去掉：`quorum_loss_probe_interval`（Paxos 无 Raft 的 quorum-loss 检测语义）、`enable_elect`（Paxos 的选举由 timeout 直接驱动）、`removed_leader_step_down`（成员变更走 joint，不需要特殊 step-down）、`replication_lag_threshold`（v0.1 不做 lag-aware 复制）。

**待定 6**：`snapshot_chunk_size` 在 v0.1 是否需要分块传输？**已定：不需要**（所以 v0.1 的 `Config` 里**不放这个字段**，避免出现「配了不生效」的旋钮；M4 分块时再加）——快照整体传输（`InstallSnapshot` 一条消息）在 M2 实现，分块留到 M4，因为分块会引入「部分安装」状态，与 §4 待定 2 的原子性冲突。

---

## 8. 错误类型

```rust
/// 引擎完成 responder 时用的错误。**不带 `C`**，因此 `Responder<T>` 只需一个泛型参数。
pub enum RespondError {
    Dropped,                    // Responder 被 drop（引擎重启 / Paxos 被 drop / 条目被清理）
    Overwritten,                // 该批已被更高 ballot 覆盖，永不 decide
    Busy,                       // 入口限流：pending 表已达 max_pending_requests（DESIGN §5.6）
    Fatal(Fatal),               // 引擎进入不可恢复状态（不变式违反）
}

/// 面向使用者的错误：在上面三种之上再加「我不是 leader」与「超时」。
pub enum ClientWriteError<C: PaxosTypeConfig> {
    ForwardToLeader(Option<NodeIdOf<C>>),   // 非 leader，附带已知 leader
    Timeout,                                 // 未知是否成功（PROTOCOL §7）
    Respond(RespondError),                   // 由应答侧上来的 Overwritten / Dropped / Busy / Fatal
}

pub enum IoError {
    Transport(Box<dyn Error>),
    Storage(Box<dyn Error>),
    StateMachine(Box<dyn Error>),
    /// 临时不可用，**可重试**（DESIGN §7.3：`apply` 在出快照期间返回它，引擎退避后重试）。
    /// 与另外三个变体的区别是语义而非来源：它们表示「失败了」，它表示「现在不行，等一下」。
    Busy,
}

pub struct WriteResult<C: PaxosTypeConfig> { pub first_index: LogIndex, pub count: u32, pub ballot: BallotOf<C>, pub results: Vec<CmdResultOf<C>> }
pub struct ReadState<C: PaxosTypeConfig>  { pub index: LogIndex, pub ballot: BallotOf<C> }
```

**为什么错误要分两层**：`Responder` 存在引擎里，引擎不该知道 `C` 的节点类型（否则 `pending: BTreeMap<_, Responder<C, WriteResult>>` 会让引擎多一个泛型参数，与 D13 同类的错误）。`ForwardToLeader` 只能在**入口**产生（runtime 收到 `Propose` 时引擎已知道角色），不需要经过 responder；`Timeout` 由 runtime 的 deadline 产生（引擎不知道计时），也不需要。三层分工与 §6 的装箱方案一致。

`ClientWriteError::Timeout` 必须让使用者知道「可能已提交」——这是 Paxos 与 Raft 最大的语义差异（PROTOCOL §7），文档要把这条放在 `client_write` 的 rustdoc 第一段，而不是最后一段。

`Fatal` 的语义：引擎检测到不变式违反（如 `decided` 回退），进入 `Fatal` 后拒绝所有新请求，只允许读。这是 fail-stop 而非 fail-safe，因为静默继续可能造成更大损害。

`RespondError::Busy` 与 `IoError::Busy` **不是同一件事**，不要合并：前者是「入口限流，你被拒了，稍后重发即可」，出现在 `ClientWriteError::Respond` 里；后者是「存储/状态机暂时做不到，我会自己重试」，只出现在 `Event::*` 的 `result: Result<_, IoError>` 里、由引擎消化。合并会让调用方分不清「该退避重试」还是「该等引擎自己搞定」。

---

## 9. 使用者要写的代码量估算

| 实现 | 行数（估） | 参考 |
|---|---|---|
| memstore `LogStore` + `StateMachine` | ~400 | omnipaxos 的 `MemoryStorage` 约 300 行 |
| RocksDB `LogStore` + `StateMachine` | ~600 | openraft 的 `rocksstore` |
| HTTP/JSON `Network` | ~120 | openraft 的 `network-v1-http` |
| 一个 KV 业务状态机 | ~100 | |
| **合计（可跑通）** | **~800** | openraft 的 `raft-kv-memstore` 同级 |

如果实际实现超出这个量级 2 倍以上，说明 API 泄漏了内部概念，需要重新设计——这是本文档的验收标准。

---

## 10. 待定项汇总（实现前必须定）

| # | 问题 | 倾向 |
|---|---|---|
| 1 | `LogStore::write` 是否 `&mut self` 单写者 | 是（原子批要求无锁串行） |
| 2 | `StateMachine` 是否合并「装快照 + apply」 | **不合并**（§4：顺序由引擎 `Action` 保证） |
| 3 | `Message` 是否拆 paxos/ble | 不拆（v0.1 无独立 BLE） |
| 4 | 是否支持 multi-group（一个进程多 `Paxos` 共享 DB） | v0.1 不做 |
| 5 | `Paxos` 是否带第二个泛型参数 `SM` | **不带**：`new` 时把 `LS/SM/N` 全部擦除为 `Pin<Box<dyn Future<Output = ()> + Send + 'static>>`（§6，已用最小实验验证 `Sync` + `tokio::spawn`） |
| 6 | 快照是否分块 | v0.1 不分块（分块引入部分安装状态，与 DESIGN §16.1 的「安装后 accepted=decided=last」单批推进冲突）；`Config` 因此**不含** `snapshot_chunk_size` |
| 7 | `client_write_ff` 是否需要 | 需要（批量导入/日志复制场景） |
| 8 | `CmdResult` 是否必需（有些场景无回执） | 保留，默认 `()` |

---

## 11. 本节引用的其余类型（一次定义，避免散落）

前 10 节引用了若干辅助类型却从未给出定义。下面一次补齐；它们都是为了「让签名能读懂」，不是新能力。

```rust
// —— 位置与标识 ——
pub type LogIndex = u64;                 // 单调递增，0 = 空日志
pub struct LogIoId<C: PaxosTypeConfig> { // IO 版本号：让迟到的完成事件能被识别（DESIGN §6）
    pub ballot: BallotOf<C>,
    pub upto: LogIndex,
}

// —— 日志 ——
pub struct StoredEntry<C: PaxosTypeConfig> { pub index: LogIndex, pub entry: Entry<C> }
pub enum Entry<C: PaxosTypeConfig> {
    Normal(CmdOf<C>),
    Blank,                        // 屏障写
    Config(ClusterConfig<C>),
}

// —— 快照 ——
pub struct SnapshotMeta<C: PaxosTypeConfig> {
    pub last_index: LogIndex,
    pub last_ballot: BallotOf<C>,
    pub snapshot_id: String,      // 使用者定义的标识（文件名/对象键），引擎只比较相等
}
pub struct Snapshot<C: PaxosTypeConfig, D> { pub meta: SnapshotMeta<C>, pub data: D }
pub enum SnapshotPolicy {          // Config 用
    LogsSinceLast(u64),            // 自上次快照起累计这么多条就触发（默认）
    Never,                         // 手动触发（build_snapshot）
}

// —— 引擎动作的载荷（`openpaxos-engine/src/action.rs`）——
// 使用者不实现它们，但读它们能少踩坑：`LogOp::io` 的语义字段**必须**由引擎给出。
pub struct LogOp<C: PaxosTypeConfig> { pub batch: LogBatch<C>, pub io: LogIoId<C> }
pub struct PurgeOp<C: PaxosTypeConfig> { pub upto: LogIndex }
pub enum NetOp<C: PaxosTypeConfig> {
    Send { to: NodeIdOf<C>, msg: Message<C> },   // 每 peer 保序，无 SendMany（批量由 runtime 合并）
}
pub enum SmOp<C: PaxosTypeConfig> {
    Apply { upto: LogIndex },                    // 不带 responder：回执由引擎按索引单独发（§5.6）
    BuildSnapshot,                               // 按策略该压缩了 → 结果走 Event::SnapshotBuilt
    ReadSnapshot { to: NodeIdOf<C> },            // 该 peer 追不上了，取一份已有的 → Event::SnapshotLoaded
    ReadLogAndSend { to, from, upto, ballot, purpose: ReadPurpose },  // 引擎不读 payload（D13）
    InstallSnapshot { meta: SnapshotMeta<C>, data: Arc<[u8]> },
}
pub enum ReadPurpose { Adopt, Replicate }        // 前者可截断重写，后者只能追加
pub enum TimerKind { Election, Heartbeat, Backoff, SnapshotTransfer }
pub enum TimerOp<C> { Reset { kind: TimerKind, deadline: InstantOf<C> }, Cancel { kind: TimerKind } }
pub enum RespondOp<C> {                          // 三种载荷类型不同，必须是三个变体
    Write { result: WriteResult<C>, respond: Responder<WriteResult<C>> },
    Read { state: ReadState<C>, respond: Responder<ReadState<C>> },
    Membership { index: LogIndex, respond: Responder<()> },
}
pub enum Action<C> { Log(LogOp<C>), Purge(PurgeOp<C>), Net(NetOp<C>), Sm(SmOp<C>), Timer(TimerOp<C>), Respond(RespondOp<C>) }

// —— 错误 ——
pub enum QuorumError { EmptyRule, NoIntersection, IdsMismatch }
pub enum InitializeError { LogNotEmpty, NotAMember, EmptyConfig, Shutdown }
/// 引擎进入 fail-stop 的原因。与 `IoError` 的区别：`IoError` 是外部的、可重试的；
/// `Fatal` 是我们自己的不变式被打破，继续跑只会把错误放大。
pub enum Fatal { DecidedRegressed { from: LogIndex, to: LogIndex }, LogGap { first: LogIndex, last: LogIndex } }
```

`NodeMeta` 不是类型——`ClusterConfig<C>` 的两个字段是 `BTreeMap<NodeIdOf<C>, C::Node>`（节点元信息直接用使用者给的类型 `C::Node`，不额外包一层）。

三个 `type` 别名在此处一次定义，全文其余处直接用，避免到处都是 `<C as PaxosTypeConfig>::Xxx`：

```rust
pub type NodeIdOf<C> = <C as PaxosTypeConfig>::NodeId;
pub type CmdOf<C>    = <C as PaxosTypeConfig>::Cmd;
pub type NodeOf<C>   = <C as PaxosTypeConfig>::Node;
```

**`LinearizableReadError` 没有实现，定义已从本文删除。**草案里它是
`{ ForwardToLeader(Option<NodeIdOf<C>>), NoQuorum, Fatal(Fatal) }`，理由是「线性读不会可能已提交，没有 `Timeout` 的暧昧语义」。方向是对的，但要真正落地，引擎必须能区分「凑不齐 read quorum」与「我不是 leader」——当前实现把所有拒绝都归到 `RespondError::Dropped`（→ `ForwardToLeader`）。
留一个定义了但永远不会被 `read_index` 返回的枚举，比不留更糟：调用方会写出 `NoQuorum => ...` 的分支，而编译器永远不为它提供证据。`read_index` 现在返回 `ClientWriteError`；等引擎能区分这两种拒绝时再加这个类型（`DESIGN.md` §10.6 R30 的同类问题已有先例：错误类型必须表达真实可达的分支）。

`AppliedState<C>` **存在**，但只用于 `Paxos::new` 与恢复报告水位，运行期不参与任何判定：

```rust
pub struct AppliedState<C: PaxosTypeConfig> {
    pub last_applied: LogIndex,                      // 状态机已应用的最后一个索引
    pub last_snapshot: Option<SnapshotMeta<C>>,      // 状态机实际持有的快照（引擎靠它对齐两处水位）
}
```

它**没有** `cluster_config` 字段——这是与 openraft 的关键差异。openraft 让状态机回传成员配置（`RaftStateMachine::applied_state().membership`），我们把这个持有权收回引擎（§4.2.1），因为引擎必须**在 apply 之前**就能算 quorum，等状态机回传会晚一拍（apply 可能落后 decide 数百毫秒）。引擎运行期只从 `Event::Applied { upto }` 得知应用水位；`applied_state()` 只在启动时被调一次，用于校验「状态机水位与日志水位是否连续」（DESIGN §15 的恢复序列第 6 步）。若实现里出现「运行期靠 `applied_state()` 推进配置」，即为设计漂移。
