# OpenPaxos 架构设计

> 状态：v0.1 设计定稿（未实现）
> 目标读者：实现者、reviewer、接入方
> 配套文档：[PROTOCOL.md](PROTOCOL.md)（协议与安全论证）、[API.md](API.md)（trait 草案）

---

## 1. 定位

OpenPaxos 是一个 **Rust 共识库**，让使用者用「实现 3 个 trait + 声明 1 组类型」的方式，在自己的服务里获得一个可线性化的复制日志。

它提供的是**算法与运行时骨架**，不是服务器：

| 提供 | 不提供 |
|---|---|
| Paxos 状态机（纯逻辑，无 I/O） | 进程管理、CLI、配置文件解析 |
| 运行时骨架（单任务调度、批量、流水线） | 具体存储引擎（RocksDB/WAL 由用户或 memstore 提供） |
| 存储 / 网络 / 状态机三类抽象与契约 | RPC 框架、序列化格式（只提供 `serde` feature） |
| 集群成员变更（learner + joint 两阶段） | 多 raft group 的调度器（multi-group sharding） |
| 快照创建/安装/日志压缩 | 拜占庭容错 |
| 契约测试套件 + 确定性模拟器 | 跨机房 WAN 优化（Paxos 的 WAN 优化需要独立的 per-region quorum 设计，见 §12） |

一句话：**OpenPaxos 之于 Paxos，等于 openraft 之于 Raft**，但把「entry 语义」和「entry 元信息」收归库内（见 §5.3），把「runtime 泛型化」砍掉（见 §7.2）。

---

## 2. 为什么不是「又一个 Raft」

Raft 的日志规则是「leader 的日志即权威」；Paxos 的日志规则是「**多数派接受过的值才可能被决定，新 leader 必须先读回再覆盖**」。这带来 4 个结构性差异，直接决定架构：

1. **必须能"安全地覆盖日志"**。Raft 只在冲突时 truncate 未提交尾部；Paxos 的新 leader 在 Prepare 阶段要用收集到的最高 accepted ballot 的日志**重写自己**，再同步给所有人。所以存储层必须支持 `truncate + append + 更新 accepted_ballot` 的**原子批**，不能像 Raft 那样三个独立调用。
   证据：`omnipaxos/src/storage/internal_storage.rs:313` 的 `sync_log()` 把 `SetAcceptedRound / SetDecidedIndex / Trim / AppendOnPrefix / SetStopsign / SetSnapshot` 组装成一个 `write_atomically` 事务。

2. **每个节点要持久化 `promised` ballot，而不只是 vote**。并且「承诺」可以来自 Prepare，也可以来自被动观察（收到更高 ballot 的消息）。`promised` 单调不回退。

3. **提交判定依赖 write quorum 的 accepted，而 accepted 必须已持久化**。leader 可以不等自己落盘就广播；但 follower 只在**本地 durable 之后**才回 `Accepted`。
   证据：`omnipaxos/src/sequence_paxos/follower.rs:97-108`——`append_entries_and_get_accepted_idx()` 返回 flushed 索引后才 `reply_accepted`。

4. **允许 accepted 领先 decided（流水线）**，因此进度不是单一 `committed` 标量，而是多条 IO 通道的三段游标（见 §6）。

结论：直接复用 openraft 的 `RaftState`/`committed` 模型会立刻在「覆盖日志」和「流水线进度」两处破功。必须自建状态模型。

---

## 3. 分层与 crate 图

```
                ┌──────────────────────────────────────────┐
   使用者 ─────► │  openpaxos            (门面)              │
                │  Paxos<C> / Config / metrics / 宏         │
                └───────────────┬──────────────────────────┘
                                │
                ┌───────────────▼──────────────────────────┐
                │  openpaxos-core       (运行时)            │
                │  单任务调度器 / 批处理 / 复制流 / SM worker │
                └──────┬─────────────────────────┬─────────┘
                       │                         │
        ┌──────────────▼───────────┐   ┌─────────▼──────────────┐
        │ openpaxos-engine (纯逻辑) │   │ openpaxos-runtime      │
        │ Event → [Action]          │   │ Paxos 门面 / Clock / 通道│
        └──────────────┬───────────┘   └─────────┬──────────────┘
                       │                         │
                ┌──────▼─────────────────────────▼──────────┐
                │  openpaxos-types                          │
                │  TypeConfig / 3 个 trait / 消息 / Id / 仲裁 │
                └──────┬─────────────────────────┬──────────┘
                       │                         │
        ┌──────────────▼───────────┐   ┌─────────▼──────────────┐
        │ openpaxos-testing        │   │ stores/memstore        │
        │ 契约套件 / 确定性模拟器    │   │ examples/kv-mem        │
        └──────────────────────────┘   └────────────────────────┘
```

依赖方向严格单向，无环。**`openpaxos-engine` 的 Cargo.toml 不依赖 tokio / 任何 async runtime / 任何存储实现**——这是"引擎纯净"的编译期强制，而不是靠 code review 的纪律。

| crate | 职责 | 依赖 |
|---|---|---|
| `openpaxos-types` | `PaxosTypeConfig`、`LogStore`/`StateMachine`/`Network` trait、`Ballot<N>`/`LogIndex`/`Entry`/`Message`、quorum 集合 | serde(可选) |
| `openpaxos-engine` | `Engine<C>::handle(Event) -> Actions`、角色状态机、IO 进度、不变式校验 | 仅 types |
| `openpaxos-core` | 事件循环、`FuturesUnordered` 并发、批量、复制流、SM worker、重试 | types, engine |
| `openpaxos-runtime` | `Paxos<C>` 门面实现、`Clock`、通道 | types, engine, core |
| `openpaxos` | 只做重新导出与 crate 文档：`Paxos`、`Config`、`declare_paxos_types!`、prelude | types, engine, core, runtime |
| `openpaxos-testing` | `StorageSuite`/`NetworkSuite` 契约测试、`Sim` 确定性模拟器、故障注入 | types, memstore |
| `stores/memstore` | 参照实现，供测试与示例 | types |
| `examples/kv-mem` | 端到端可运行示例（`publish = false`） | 全部 |

**没有 `openpaxos-rt-tokio`**：D7 决定只留 `Clock` 抽象、不做 `AsyncRuntime` 泛型化，于是 tokio 只出现在 `openpaxos-core` 与 `openpaxos-runtime` 的 `[dependencies]` 里，不需要单独一个 crate 承载「tokio 版实现」。原设计图里的 `openpaxos-rt-tokio` 从未存在过，是实现期发现「只有一个 runtime，抽象它没有第二个实现来验证」后的删除（D7 的代价栏已写明）。

**`openpaxos` 是 7 个 crate 里唯一的纯门面**：它没有自己的逻辑，只重新导出 `openpaxos-runtime` 的 `Paxos` 与 `openpaxos-types` 的类型，让使用者 `cargo add openpaxos` 一行就够。这也是为什么所有内部 crate 都叫 `openpaxos-*`：导入路径永远只有一个入口。

为什么把 engine 单独成 crate（而不是像 openraft 那样放进同一个 crate 的 `pub(crate) mod`）：openraft 把 `Engine` 设为 `pub(crate)`（`openraft/src/lib.rs:47`），外部无法对引擎做纯逻辑测试，只能通过 `Raft` 门面。我们把它独立出来，代价是多一个 crate 与一个 `Event`/`Action` 公共 API 面，收益是**确定性模拟可以直接驱动引擎**（§9.3），且依赖图能强制纯净。

---

## 4. 核心状态模型

### 4.1 Ballot

```rust
/// 泛型参数是 `NodeId` 的具体类型（`u64` / `String` …），不是 `PaxosTypeConfig`。
pub struct Ballot<N> {
    pub config_id: u64,   // 配置代次（generation），不是成员集合的标识
    pub round: u64,       // 选举轮次，跨配置单调递增
    pub priority: u32,    // 运维可调的偏好（机房本地性），参与全序
    pub node_id: N,       // 打破平局：同一 round 内唯一确定一个 leader
}
pub type BallotOf<C> = Ballot<NodeIdOf<C>>;
```

**`node_id` 必须在 ballot 里，不能挪到消息头上**：若两个节点在同 `round`、同 `priority` 下各自发起 Prepare，它们的 ballot 必须可区分，否则二者都会自认 leader，同一个 ballot 下出现两份不同后缀，直接破坏 §4.3 的 L3。这也是 `Ballot` 必须泛型化的原因——`NodeId` 是 trait 而非类型（E0782），旧稿把它直接当字段类型写是编译不过的。

类型参数只加在 `NodeId` 上而不是整个 `PaxosTypeConfig`：`Ballot` 出现在 `LogState<C>`、`NodeState<C>`、`Message<C>` 里，这些已经有 `C`，所以 `BallotOf<C>` 处处成立；而 `openpaxos-types` 里 `Ballot` 单测可以只用 `Ballot<u64>`，不必造一个 `TypeConfig`。**全文其余处写的 `Ballot` 都是 `BallotOf<C>` 的简写**（`Leader { ballot: Ballot }`、`Sync { source: Ballot }` 等同理）。对照 openraft：它的 `Vote<LID>` / `LogId<NID>` 也是这么泛型化的（`openraft/src/vote/vote.rs:18`），而非泛型化到整个 `TypeConfig`。

`Ballot<N>: Default` 的语义是**零 ballot**：`config_id = 0, round = 0`，`round = 0` 被保留，任何真实选举的 `round >= 1`。因此零 ballot 严格小于一切真实 ballot，可以安全地表示「从未承诺 / 没有 accepted 后缀」（记忆点：`accepted_ballot == Ballot::default()` ⇔ `accepted_idx == decided_idx`）。这条要在 `impl Default` 的 rustdoc 里写死，并由 `debug_assert!(ballot.round >= 1)` 在发起选举处兜住。

**全序必须与 `Eq` 一致**：`Ord`/`PartialOrd` 比较 `(round, priority, node_id)`，`Eq`/`PartialEq` **也必须只比这三项**，因此**不能 `#[derive(Eq)]`**，必须手写 `impl PartialEq` 调用 `self.cmp(other) == Ordering::Equal`。

这不是洁癖：OmniPaxos 的 `Ballot` 就是反面教材——它 `#[derive(Eq, PartialEq)]` 包含 `config_id`，而 `impl Ord` 只比 `(n, priority, pid)`（`omnipaxos/src/ballot_leader_election.rs:26-60`），于是 `a == b` 可能为 `false` 而 `a.cmp(b) == Equal`，把这类值放进 `BTreeMap`/`BTreeSet`/`sort` + `binary_search` 会得到与直觉相反的行为。我们复刻它的**字段**，不复刻它的**缺陷**。

`config_id` 的语义要定死：它标识「配置代次」（每完成一次成员变更 +1），**不是成员集合的哈希**。所以 joint 期间 old/new 两侧共享同一个 `config_id`——否则跨侧消息会被当成过期消息丢掉，joint 永远推不进去。

**收包时的配置过滤必须读字段，不能用 `==`**（上一稿写成「做相等性过滤」，是错的）：`PartialEq for Ballot` 按 §上文只比 `(round, priority, node_id)`，`config_id` 被**有意**排除在 Eq 之外，所以 `a == b` 对一份来自旧配置的 ballot 依然返回 `true`，过滤等于没做。正确写法是显式比字段：

```rust
// 引擎收到 Recv 时的第一道闸：只接受当前配置代次或未来的消息
fn accept_config(&self, incoming: u64) -> bool {
    incoming >= self.committed_config.config_id   // 旧代次 → 丢弃；同代次或更新 → 继续
}
// 注意：更旧代次 + 更高 round 的消息同样要拒，否则一个被移出集群的旧 leader
// 能用更高的 round 把新配置打回 joint 之前。
```

`config_id` 因此**同时**承担两个角色：排序时不可见（不破坏 Eq/Ord 一致）、过滤时是主键（唯一的代次标识）。这两个角色不冲突，但必须分别实现——用 `Eq` 兼做过滤就会静默失效。由 `Sim` 用例 `stale_config_higher_round_rejected` 钉住：旧代次节点以更高 round 发 `Prepare`，断言新配置拒绝且 `promised` 不变。

`round` 用 `u64` 且**跨配置单调**（变更后不回零）。若变更后重置 round，新 ballot 可能 `Ord::Less` 于旧 `promised`，新配置将永远选不出 leader。

`Ord`/`PartialOrd`/`Eq` 的手写 impl 都带 `where N: Ord` 约束（`PartialEq` 借 `cmp` 实现，故 `N: Ord` 即可，不需要 `N: Eq`——但 `PaxosTypeConfig::NodeId` 本身已要求 `Ord`，所以使用者无感）。

`priority` 在字典序里是**次键**，语义必须说准：**`round` 是主键，round 更大的一方无条件赢**；`priority` 只在 `round` 相等时打破平局，`node_id` 再打破剩余平局。因此「调高 priority 就能抢 leader」是**错的**——priority 调高只影响「同一 round 内的竞争」，而两个节点恰好用同一个 `round` 发起 Prepare 在真实选举里几乎不可能（`round` 由各自单调递增的时间驱动）。这是**有意暴露的非安全特性**（同机房优先），文档必须这样写，否则运维会以为它能切主。

### 4.2 节点状态

```rust
struct NodeState<C: PaxosTypeConfig> {
    // ---- 持久化（与日志同一次原子写）----
    promised: BallotOf<C>,              // 我承诺不再 accept < promised
    accepted_ballot: BallotOf<C>,       // 我日志后缀 [decided+1, accepted] 的接受轮次
    // ↑ 以下全文所有裸 `Ballot` 都是 `BallotOf<C>` 的简写（§4.1 末段）
    accepted_idx: LogIndex,
    decided_idx: LogIndex,

    // ---- 仅内存，但必须能完整重建 ----
    committed_config: ClusterConfig<C>,         // 已 decide 的最后配置
    effective_config: ClusterConfig<C>,         // 已写入日志的最后配置（可能是 joint）
    inflight_config: Option<ClusterConfig<C>>,  // 已 propose 未写入日志的配置
    mode: Mode,
}
```

### 4.2.1 引擎**必须**持有成员配置（修正 D13 的边界）

D13 说「引擎不持有日志内容与快照数据」，这条曾被误读为「引擎也不持有配置」。**不行**：quorum 判定必须依赖配置，而 quorum 判定就是引擎的核心职责。

证据：openraft 的引擎状态里就放着 `membership_state: MembershipState{committed, effective}`（`openraft/src/raft_state/mod.rs:60`、`raft_state/membership_state/mod.rs:60-75` 的注释：「`committed` is the membership state machine」「`effective` is the last membership log, and thus plays the role of a log entry: the last seen membership, committed or not」），候选者与 quorum 用的都是 `effective()`（`engine/engine_impl.rs:141,163`）。

所以 D13 的准确表述是：**引擎不持有日志的 payload 字节与业务快照数据**；配置作为「日志的结构化元信息」是引擎状态的一部分，因为引擎自己就要写它、读它、用它算 quorum。

三个配置字段的职责不能混：

| 字段 | 含义 | 谁用它 |
|---|---|---|
| `committed_config` | 已 decide 的配置 | 计算 quorum 的**唯一**依据；对外报告成员 |
| `effective_config` | 已写入日志（decide 与未 decide 都算）的最后配置 | **只**用于判断 server state（我是不是 voter/learner/campaigner）与下一阶段预期；**不参与 quorum 判定** |
| `inflight_config` | 已受理但**还没写成 entry** 的配置 | 防止并发发起两次变更；不参与任何 quorum 计算 |

**为什么 `effective` 要与 `committed` 分开**：两者回答**不同问题**，混用就会自相矛盾（原稿把 `effective` 写成「joint 期间的实际 quorum」，正是本轮评审抓到的冲突）。

- `committed_config` 回答「哪群节点构成我的多数」→ **quorum 判定的唯一依据**。更新时机被 §16.2 钉死：只有本地 `decided_idx` 越过某个配置 entry 时才更新，且与 decide 在同一 handler 内完成，不等 apply。
- `effective_config` 回答「我在这套体系里是什么身份」→ 收到 `Entry::Config`（无论 decide 与否）就更新，用于 server state 与「下一份配置该走 joint 还是直接切」。

所以「joint 一旦 decide 必须立刻按 Joint 算 quorum」由 `committed_config` 自己满足，**不需要** `effective_config` 参与。openraft 的 `effective` 也只在 candidate / pre_candidate 处被读来算 membership（`openraft/src/engine/engine_impl.rs:141,163`），quorum 判定用的是 committed 一侧。

**follower 如何重建**：新 leader 的 `Sync` 消息携带 `suffix`，其中包含 `Entry::Config`，引擎在写入这些 entry 时**同步**更新 `effective_config`，不依赖状态机回传。启动恢复时 `LogState` 需额外带一个 `last_config: Option<(LogIndex, ClusterConfig<C>)>`（由 `LogStore` 在写入配置 entry 时维护，或在恢复时扫描），否则引擎重启后无法知道当前配置。**这一条是本轮评审发现的真实缺口**：原设计让 `AppliedState.cluster_config` 从状态机回传，但那要等 apply，而引擎需要立刻算 quorum。

**引擎不持有日志 payload，也不持有快照数据**（决策 D13）。它知道索引、ballot 与成员配置；日志字节由 core 通过 `Reader` 取，快照由状态机持有。这样做的两个硬理由：

1. 快照 payload 的数据类型是 `StateMachine::SnapshotData`（关联类型在 SM 而非 `TypeConfig`，§7.3），放进引擎会让 `Engine<C>` 额外泛型化一个与共识无关的类型；
2. Sim 要能廉价地构造/丢弃上千个引擎实例，引擎状态必须是百字节级而非千字节级（实测 `ClusterConfig<u64>` 128 B，见 §8；原稿写「几十字节级」是没实测的估计，已订正）。

快照水位由两处提供：IO 进度的 `snapshot` 通道（§6，表达「应存在/已提交/已完成」）与状态机的 `applied_state().last_snapshot`（表达「实际持有的快照」）。两者不相等就是待修复的中间态，由引擎在启动恢复时处理（§15 的恢复序列）。

`Mode` 把「角色 + 阶段」合成一个枚举，让非法组合不可表示（对比：OmniPaxos 用 `(Role, Phase)` 元组并在各处 `if self.state == (Role::Leader, Phase::Accept)` 判断，容易漏判）：

```rust
enum Mode<C: PaxosTypeConfig> {
    Follower,
    Leader(Leader<C>),   // `ballot`/`phase`/`progress`/`sync_up_to`/`promises`，见 §5.5.1
}
enum LeaderPhase<C: PaxosTypeConfig> {
    Recover,                       // 已承诺自己，等待 read quorum 的 Promise
    Sync { source: BallotOf<C> },  // 已选定权威日志，正在重写自身
    Accept,                        // 正常受理
}
```

### 4.3 单 accepted_ballot 而非 per-entry ballot

**决策**：整段 `[decided+1, accepted_idx]` 共用一个 `accepted_ballot`，不做 per-entry ballot。

安全性依赖一个必须每次新 leader 都执行的动作：在 Prepare 完成后，新 leader 用**自己选的 ballot** 重写整个未决定后缀（`Sync` 阶段），使「日志后缀的接受轮次」全局一致。

为什么安全（论证义务见 PROTOCOL.md §5）：任何已 decide 的 entry 已被 write quorum accept；Prepare 收集的 read quorum 与那个 write quorum 必相交，故至少一个 Promise 携带着覆盖该 entry 的后缀；leader 取**最高 accepted_ballot** 的那份后缀作为权威，因此不会丢已决定项。

代价：新 leader 上任要重写后缀。实测后缀通常只有几十~几千条（decided 滞后于 accepted），一次原子批即可。收益：状态从 `Vec<BallotOf<C>>` 降为一个 `BallotOf<C>`，`sync_log` 变成单事务，恢复路径只有一条。**OmniPaxos 用的正是这个模型**（`omnipaxos/src/util.rs:131-165` 只维护单一 `accepted_round` + `max_promise_sync`），且它已在生产案例中验证。

代价的另一面要诚实写明：如果 decided 严重滞后（例如 follower 全挂、只有 leader 单机），后缀会变长，重写成本上升。缓解：`max_uncommitted_suffix` 配置项，超过则 leader 停止受理新写（背压）而不是无限增长。

---

## 5. Engine / Runtime 契约

### 5.1 事件与动作

引擎是 **`fn handle(&mut self, ev: Event) -> Actions`** 的纯函数，无 `async`、无 `await`、无 `Arc<Mutex<_>>`。

```rust
// 引擎对快照 payload 的类型完全无感（D13）：消息里只带 meta + 不透明句柄，
// 由 runtime 在收发时装箱/拆箱。引擎因此只有 C 一个泛型参数。
enum Event<C: PaxosTypeConfig> {
    // 应用侧
    Propose { entries: Vec<CmdOf<C>>, when: RespondWhen, respond: Responder<WriteResult<C>> },
    // ↑ 只有写才有 when：读与成员变更的回执时点由协议本身唯一确定，不需要开关
    ReadIndex { respond: Responder<ReadState<C>> },   // 线性读的水位（read quorum 探测得到的 index + ballot）
    ChangeMembership { goal: ClusterConfig<C>, respond: Responder<()> },
    // 网络侧
    Recv { from: NodeIdOf<C>, msg: Message<C> },
    // 时间
    Tick { now: Instant },
    // I/O 完成（带版本号，见 §6）
    LogWritten { io: LogIoId, result: Result<(), IoError> },
    LogPurged { upto: LogIndex, result: Result<(), IoError> },
    SnapshotBuilt { meta: SnapshotMeta<C>, data: Arc<[u8]>, result: Result<(), IoError> },  // core 已把 SM 的快照序列化成 bytes
    SnapshotInstalled { meta: SnapshotMeta<C>, result: Result<(), IoError> },
    Applied { upto: LogIndex },
}

enum Action<C: PaxosTypeConfig> {
    Log(LogOp<C>),      // 一次原子写：entries / truncate_from / purge_upto / promised / accepted_ballot / decided_idx
    Net(NetOp<C>),      // Send { to, msg } | SendMany { to, msgs }   (每 peer 保序)
    Sm(SmOp<C>),        // Apply { upto } | BuildSnapshot | InstallSnapshot { meta, data: Arc<[u8]> }（不含 responder）
    Timer(TimerOp),     // Reset { kind, deadline } | Cancel { kind }
    Respond(RespondOp<C>), // 引擎从各自的 pending 里 take 出来交给 runtime（见 §5.6）
}

/// 回执三态：三种回执的**载荷类型不同**，必须是三个变体，不能塞进一个 `Responder<WriteResult>`。
enum RespondOp<C: PaxosTypeConfig> {
    Write { index: LogIndex, respond: Responder<WriteResult<C>> },  // 写（apply 之后，§5.6）
    Read  { state: ReadState<C>, respond: Responder<ReadState<C>> },  // 线性读（read quorum 探测完成后）
    Membership { index: LogIndex, respond: Responder<()> },      // 成员变更（目标配置 decide 之后）
}
```

**为什么 `Respond` 必须按载荷分变体（原稿的真实漏洞）**：原稿只写了 `Respond { index, respond: Responder<WriteResult> }` 一种形态，而 `Event::ReadIndex` 与 `Event::ChangeMembership` 各带一个**类型不同**的 responder。Rust 里一个 `BTreeMap<LogIndex, Responder<WriteResult>>` 装不下 `Responder<ReadState>`（`Responder<T>` 的类型参数参与类型同一性），若强行用 `Box<dyn Any>` 又要在完成时 downcast，等于把类型错误推到运行期。分三个变体后每一种都有唯一的静态类型，且 `pending` 也相应分成三张表（§5.6）——三张表的生命周期本来就不同：写要等 apply，读要等探测，成员变更要等配置 decide。

`Action` 分四类（对应 openraft `CommandKind::{Log, Network, StateMachine, Main, Respond}`，`openraft/src/engine/command_kind.rs:1-16`），运行时按类并发、类内串行。

### 5.1.1 线上消息 `Message<C>`（原稿全文引用却从未定义）

```rust
enum Message<C: PaxosTypeConfig> {
    // —— 选举与恢复（§4.3 的 Prepare 阶段）——
    Prepare     { ballot: BallotOf<C>, last: Option<(LogIndex, BallotOf<C>)> },  // last = 我的 (accepted_idx, accepted_ballot)
    Promise     { ballot: BallotOf<C>, accepted_ballot: BallotOf<C>,
                  accepted_idx: LogIndex, decided_idx: LogIndex },
    // —— 同步（新 leader 用自己 ballot 重写未决定后缀）——
    AcceptSync  { ballot: BallotOf<C>, source: BallotOf<C> },  // 只发元信息，不带 payload
    FetchLog    { ballot: BallotOf<C>, from: LogIndex, upto: LogIndex },   // 索取 [from, upto]
    LogSuffix   { ballot: BallotOf<C>, from: LogIndex, entries: Vec<StoredEntry<C>> },
    // —— 受理与确认 ——
    AcceptDecide { ballot: BallotOf<C>, from: LogIndex, entries: Vec<StoredEntry<C>> },
    Accepted    { ballot: BallotOf<C>, upto: LogIndex },       // 我已 durable 到 upto（L2）
    Decide      { ballot: BallotOf<C>, upto: LogIndex },       // 你可以把 decided_idx 推进到 upto
    // —— 追赶 ——
    InstallSnapshot { meta: SnapshotMeta<C>, data: Arc<[u8]> },
    NotAccepted { ballot: BallotOf<C>, reason: NotAcceptedReason },
    Heartbeat   { ballot: BallotOf<C>, commit: LogIndex },   // 仅在 leader 空闲且无复制任务时发，见 §17
}
enum NotAcceptedReason { StaleSnapshot, BallotTooLow }
```

**`Heartbeat` 为什么存在却又说「心跳与复制同通道」**（原稿两处打架）：正常情况下复制流本身就是心跳（`AcceptDecide`/`Accepted` 的往返已足以让 follower 重置 `election_timeout`）。但 leader 在「所有 follower 都已同步、无新写」时会完全静默，此时必须有东西维持领导权，故保留 `Heartbeat { ballot, commit }`——它**只**在这种空闲窗口发送，且**不**承载日志。两条规则合起来才是完整的：`Heartbeat` 不是独立的心跳机制，是空闲期的补位。§17 的决策表与此一致。

与 openraft 的 Raft 消息对照（可读性检查，不是形式化映射）：`Prepare`↔`VoteReq`、`Promise`↔`VoteResp`、`AcceptSync`+`AcceptDecide`↔`AppendEntries`（拆成两条是因为 Sync 要让 follower 先「重写」再「追加」，语义不同）、`Accepted`↔`AppendEntriesResp`、`Decide`↔`AppendEntries` 的 `leader_commit`（拆出来是因为 Paxos 的 decide 是独立推进，不搭在复制里）。

**为什么 `AcceptDecide` 内嵌 `entries` 而不是只给索引**：follower 可能缺这段前缀（新加入 / 长期落后），只给索引它无从取数；内嵌后 leader 一次给出「从 `from` 开始的这批」，follower 自行判断哪部分与本地重合（按 `§5.5` 的幂等表去重）。这也是 monomorphic `LogStore::entries(range)` 唯一的读者——runtime 替引擎取。

**`Prepare` 带 `last` 的理由**：follower 可以在不回读日志的情况下答复「我的后缀到你哪」，减少一次 IO 往返（OmniPaxos 的 `Promise` 同样携带 `accepted_idx`）。

#### 为什么 `Promise` 要带 `accepted_ballot` 与 `decided_idx`

`accepted_idx` 本身**不足以**选出权威后缀：新 leader 必须知道对方那截后缀是**哪个 ballot** 接受的，否则无法判断「谁的后缀更权威」。判据是 `max` 在 `(accepted_ballot, accepted_idx)` 上的字典序——ballot 高的胜出，同 ballot 才比长度。

`decided_idx` 是**安全必需**（不是优化）：新 leader 必须继承所有已 decide 的前缀（T2），而这件事只有对方能告诉自己。缺了它，一个刚上任的 leader 会从自己的 `decided_idx` 起重写后缀，抹掉别的节点已经 decide 的值。

对照 OmniPaxos（`refs/omnipaxos/omnipaxos/src/sequence_paxos/follower.rs:34-40`）：它的 `Promise` 带 `n_accepted`、`decided_idx`、`accepted_idx`、`log_sync` 四样，比我们多一个 `log_sync`。

#### 为什么 `Promise` 不带 `log_sync`，但新 leader 仍要搬运 accepted 后缀

OmniPaxos 的 `LogSync { suffix, sync_idx, decided_snapshot, stopsign }`（`refs/omnipaxos/omnipaxos/src/sequence_paxos/mod.rs:405-435`）把 follower 的整个 accepted 后缀塞进 `Promise` 一起发出。本库不在 `Promise` 里带后缀，但**仍然要搬运 accepted 后缀**，只是改成由 leader 主动索取：

```
Prepare → (每个 voter) Promise { accepted_ballot, accepted_idx, decided_idx }
leader 选 best = argmax{ (accepted_ballot, accepted_idx) }，b_max = best.accepted_ballot
若 best.accepted_idx > 我的 decided_idx:
    FetchLog { from: 我的 decided_idx + 1, upto: best.accepted_idx } → best
    LogSuffix { from, entries } → Action::Log { truncate_from: from, append: entries }
accepted_ballot := 我自己的 ballot；accepted_idx := best.accepted_idx
decided_idx := max(我的 decided_idx, max{ Promise.decided_idx })
→ 进入 Accept
```

**为什么必须搬运 accepted 后缀（一条被否决的简化方案）**：我一度打算「丢弃未决定后缀，只继承 decided 前缀」，理由听起来很干净——Paxos 里 accepted 不保证 decided。**这是错的**，反例：

> leader `L₀` 在 ballot `b₀` 下让写 quorum `W` 持久化 `k → v`（此时 `k` 已被选出），但 `L₀` 在发出 `Decide` **之前**崩溃（或 `Decide` 全部丢失）。集群里唯一知道 `decided_idx = k` 的节点随之消失。新 leader `L₁` 收集 read quorum `R`，`R ∩ W ≠ ∅` 取到 `j`——`j` 的 `accepted_idx >= k`，但 `decided_idx < k`。若 `L₁` 只取 `max{decided_idx}`，它会认为 `k` 未决定，从而在 `k` 处写入新值，**抹掉已选出的 `v`**（违反 T1/T2）。

所以新 leader 必须继承「accepted 后缀」，而不仅是 decided 前缀。这也解释了 `Prepare` 为什么带 `last = (accepted_idx, accepted_ballot)`：`argmax` 需要它，只靠长度不够。

**为什么改成 leader 主动索取，而不是塞进 `Promise`**：D13 要求引擎不读写日志 payload。若 `Promise` 携带后缀，follower 的引擎就必须为了回一条消息去读自己的日志——那是 `async` I/O，会把引擎变成 `async fn`，确定性模拟随之退化成「模拟一个 async 运行时」。改成 `FetchLog` 后，读日志由 runtime 执行（`Action::ReadLogAndSend`），引擎全程只做 `Action` 的编排，仍然对 payload 无感。

**代价**：leader 上任多一次往返（`FetchLog`/`LogSuffix`），只在选举路径上发生一次，不在写路径上。

**与 `AcceptSync` 的分工**：`AcceptSync` 只做「截断 + 设 accepted_ballot」，不携带 payload。要装的内容全部走 `AcceptDecide`。消息因此保持小而纯——引擎不需要读日志就能构造任何一条消息。

**快照 payload 怎么在不泛型化引擎的前提下过手**：引擎侧只认 `SnapshotMeta<C>`，payload 是**不透明字节** `Arc<[u8]>`（引擎只透传、不解析）。

为什么不是 `dyn Any`：`#[derive(Serialize)] enum Message { InstallSnapshot { data: Arc<dyn Any + Send + Sync> } }` **编译不过**（`Arc<dyn Any>` 不实现 `Serialize`；已实测 `error[E0277]`）。可选路子只有「改由 runtime 序列化」或「统一成字节」。v0.1 取 **`Arc<[u8]>`**：

- `Message::InstallSnapshot { meta, data: Arc<[u8]> }`（已实测 `Arc<[u8]>` 在 `serde` 的 `rc` feature 下可序列化；`Arc<Vec<u8>>` 亦可）。用 `Arc` 是因为同一份快照要发给多个落后的 follower，克隆指针而非深拷贝 GB 级 payload。
- 引擎与 `Message<C>` 因此仍只有 `C` 一个泛型参数（D13）。
- 代价：快照**经过两次**编码（SM 序列化成 bytes 一次，网络把 bytes 包进消息又一次；第二次通常只是 frame 拷贝）。换来的是「线上格式与 SM 类型解耦」——这恰好也让「不同 SM 实现共用同一套网络实现」成立。
- 快照字节的编解码因此**只发生在 core 与 SM 之间**（`StateMachine::SnapshotData` 需 `Serialize + DeserializeOwned`，serde feature 下）；引擎两侧看到的都是同一份 bytes，不会有第二种表示。

反方向（`build_snapshot` 产出）同理：core 把 `Snapshot<C, S::SnapshotData>` 序列化成 bytes 后再交给引擎。

### 5.2 `Actions` 是返回值而非回调

引擎返回 `SmallVec<[Action; 4]>`。理由：单次事件通常产生 1~3 个动作；用回调需要 `&mut dyn FnMut` 且难以在测试里断言顺序。

**但 `Action` 不能整体 `assert_eq!`**（评审 P1 #12，正确）：`Action::Respond` 里装的是 `Responder`，含 `oneshot::Sender`，既不 `PartialEq` 也不该被比较。断言必须**先投影再比较**：

```rust
// openpaxos-engine/tests/support/actions.rs
fn shape<C: PaxosTypeConfig>(a: &Action<C>) -> String
// "Log{append:3,ballot:1}" / "Net{to:2,AcceptDecide{idx:5}}" / "Respond{index:5}"
assert_eq!(shapes(&actions), ["Net{...}", "Log{...}"]);  // 顺序也在比较范围里

// responder 单独验：按 index 从 actions 里 take 出来，await 并断言结果
let (actions, responder) = split_respond(actions, LogIndex(5));
assert_eq!(responder.await, Ok(WriteResult { first_index: LogIndex(5), count: 1, ballot }));
```

（`split_respond(actions, idx)` 而非 `split_respond(actions)`：一次 `handle` 可能产出多条 `Action::Respond`，只有 `idx` 能定位到「这一次写」的回执。签名里的 `WriteResult` 与 `Event::Propose` 的回执类型一致。）

`shape()` 是测试支持代码（`tests/support/`），不进核心 crate。这是本设计里唯一一处「测试便利性逼迫 API 形状」的地方，必须写在文档里，否则实现者会以为 `Action: PartialEq` 是可达的。

### 5.3 Entry 由库定义（与 openraft 的关键差异）

```rust
enum Entry<C: PaxosTypeConfig> {
    Normal(C::Cmd),
    Blank,                       // 屏障写，用于 read-index 与批量对齐
    Config(ClusterConfig<C>),    // 配置变更
}
```
磁盘上存的是「内容 + 位置」。位置只有 `index` 一项，ballot 不逐条存（理由见下）：

```rust
/// 日志里的一条记录。与 `Entry` 的区别是「带位置」，`Entry` 是纯内容。
pub struct StoredEntry<C: PaxosTypeConfig> {
    pub index: LogIndex,
    pub entry: Entry<C>,
    // 注意：**不带 ballot**。§4.3 的「后缀共用一个 accepted_ballot」正是为了让
    // 这一层不需要 per-entry ballot —— 它存在 `LogState::accepted_ballot` 里。
    // 早期草稿写「带 index 与 ballot」，与 §4.3 的单 ballot 模型矛盾，已删。
}
```

`StoredEntry` **不携带 per-entry ballot**：整段 `[decided+1, accepted_idx]` 共用一个 `accepted_ballot`（§4.3），把它放进每条 entry 就退化成 OmniPaxos 的 per-entry round 模型，§4.3 的「降为一个 `Ballot`、`sync_log` 单事务」两个收益会一起消失。上面这句话是本轮自查抓到的自相矛盾：原稿刚在 §4.3 论证「不要 per-entry ballot」，又在 §5.3 说存进日志的形态带 ballot。

openraft 让用户实现 `RaftEntry` trait（`openraft/src/type_config.rs` 的 `Entry: RaftEntry`），因为它需要支持「用户自定义 entry 元信息」。我们**不做**这个扩展点，理由：

- Paxos 的 entry 必须携带 accepted 元信息，用户自定义会打破 §4.3 的不变式；
- 成员变更要以 entry 形式写入日志，配置类型必须被引擎理解；
- 少一个泛型参数、少一层 trait 分派，`Entry<C>` 是具体枚举，`match` 可穷尽。

代价：无法在 entry 上附加业务元信息（如 trace id）。缓解：`Cmd` 自身可包含任意字段，追踪信息放在 `Cmd` 里即可。这是有意的 YAGNI 取舍。

### 5.4 Runtime 的职责边界

Runtime **不含任何共识判断**，只做四件事：

1. 把 `Action::Log` 交给 `LogStore`，用**单写者**保证串行（Paxos 的写必须串行，理由同 openraft `openraft/src/storage/v2/raft_log_storage.rs:27-33`：`vote` 与 `append` 也必须串行）。
2. 把 `Action::Net` 投进对应 peer 的 FIFO 队列，**保证 `(src,dst)` 保序**（见 §5.5）。
3. 把 `Action::Sm` 交给状态机 worker。
4. 维护定时器，到点投 `Tick`。

它**不**做：重试决策（由引擎在 `Tick` 里决定是否重发）、quorum 判断、日志冲突处理。

### 5.5 传输保序契约（去掉 sequence number）

OmniPaxos 的每条 `AcceptSync`/`AcceptDecide`/`Accepted`/`Decide` 都带 `SequenceNumber { session, counter }`，follower 用 `check_sequence_num()` 丢弃乱序消息并等重传（`omnipaxos/src/sequence_paxos/follower.rs:88-110`）。这是为了容忍 UDP/乱序传输。

**OpenPaxos v0.1 不引入 seq**，改为一条明确的契约：

> **传输契约 T1**：对任意 `(src, dst)`，**在同一条活连接内**，消息按发送顺序投递、不重排；连接断开后**投递语义退化为 at-most-once**（可能丢、可能重复）。

这句限定词不是辩解，是必须写死的边界：TCP/QUIC 的 stream 保证的是「连接存续期间的有序可靠投递」，连接一断，在途消息必然丢失——任何声称「传输层保证不丢」的设计都是在撒谎。

由 runtime 实施：每个 peer 一个 `mpsc`，一个 writer 任务；`NetOp` 只入队。于是：

- 无需 seq 缓冲、无需重传逻辑、无需 `MessageStatus` 状态机；
- 引擎少一个状态维度，「AcceptSync 必先于同 ballot 的 AcceptDecide」这条不变式由**发送顺序 + 收件人集合**共同保证（§5.5.1），两者在引擎里都可断言（`Action` 顺序即发送顺序）；
- 收益是真实减少约 200 行状态与一整类边界 bug。

**代价与义务（必须一起写进协议层）**：既然连接断开后消息可能丢、可能重复，**每条消息都必须在「同一 ballot 下重复投递」时幂等**。逐条列出（这是实现者必须满足的清单，不是可选优化）：

| 消息 | 重复投递的行为 | 幂等怎么做 |
|---|---|---|
| `Prepare` | 只需回同样的 `Promise` | `promised` 已是该 ballot 时不重写日志，只重发缓存的 `Promise`（OmniPaxos 的 `cached_promise_message`，`omnipaxos/src/sequence_paxos/follower.rs:8`） |
| `AcceptSync` | 用同一份后缀覆盖本地后缀 | 覆盖是幂等的（相同输入 → 相同输出） |
| `AcceptDecide` | 同样的 append | 按索引去重：`idx <= accepted_idx` 且 ballot 相同的部分跳过 |
| `Accepted` | 重复的 ack | 幂等（只推进 quorum 计数） |
| `Decide` | 同样的 `decided_idx` | 单调推进，`max` 即可 |

**重连后的重发顺序**：连接恢复后，runtime 先重发「当前阶段的重发集合」（由引擎在 `Tick` 里给出：`Recover` 阶段的 `Prepare`、`Sync` 阶段的 `AcceptSync`、`Accept` 阶段未 ack 的 `AcceptDecide`），且**必须在这个集合内保序**（先 `AcceptSync` 后 `AcceptDecide`），这与 T1 的连接内保序是同一套保证。

**重发谁来做，不是 runtime 而是引擎**（实现时纠正的一处）：`Action::Net` 是单向的，runtime 没有「当前阶段该重发什么」的知识；若让它重发，就必须把 `Mode`/`LeaderPhase` 复制一份到 runtime，两处状态迟早分叉。正确的切分是：**引擎在 `Tick` 里产出重发集合**，runtime 只负责投递。于是三个阶段的到点行为分别是：

| 阶段 | 到点动作 | 为什么不能是别的 |
|---|---|---|
| `Follower` 且选举超时 | `start_candidacy` → 新 ballot 的 `Prepare` | 唯一能打破「没人当 leader」的动作 |
| `Leader(Recover)` 且选举超时 | **重发同一 ballot 的 `Prepare`**（`tick.rs::on_recover_tick`） | 候选者不能再自增 ballot（会无限拉锯），也**不能发 `Heartbeat`**——它还不是 leader，claim 领导权会让 follower 错认权威 |
| `Leader(Sync/Accept)` 且心跳到点 | `Heartbeat` + `retry_replication` | 空闲期唯一能证明存活的信号 |

第一版实现只写了第一行与第三行，漏了第二行：`Recover` 阶段落到 `on_leader_tick`，`Prepare` 一旦因断连丢失，候选者就永久停在 `Recover`——它不再触发选举超时（已处于 `Mode::Leader`），也永远凑不出 read quorum，**整个集群在该节点上死锁**。这是实现阶段抓到的活性缺陷，纯读文档看不出来（文档原稿只说「由引擎在 `Tick` 里给出」，没写 `Recover` 该给什么）。`Sim` 场景 `recovering_candidate_retries_prepare_instead_of_deadlocking` 钉住这条。

演进路径：若将来要支持 datagram，加 `Seq{session,counter}` 并复用 OmniPaxos 的 `MessageStatus::{Expected, Unexpected, Obsolete}` 三态判定即可，不改其余部分。

**这条契约必须被测试**：`openpaxos-testing` 提供 `OrderedTransport` 断言器（连接内乱序即失败）与 `DuplicatingTransport`（每条消息发两遍，断言幂等清单成立）。

### 5.5.1 `AcceptDecide` 的收件人必须限于「已按本 ballot 同步完成」的 voter

这是评审指出的 P0：若 leader 在 `Sync` 阶段就把 `AcceptDecide` 发给一个尚未 promise `b_new` 的 voter，那个 voter 会在**旧 ballot 的后缀**上接受 `b_new`，而它的 `accepted_ballot` 此时是旧的。这直接破坏 L3（同一 ballot 的后缀来自同一个 leader 的同一次 Sync）。

**规则（可断言）**：

```rust
/// 每个 peer 一份复制进度。**只在 `Leader { progress }` 里存在**（follower 不需要它）。
/// 完整字段（骨架 `docs/evidence/type_skeleton.rs` 同名）：
struct Progress<C: PaxosTypeConfig> {
    // ① 复制位置
    matched: LogIndex,          // 已确认该 peer 持有到的最高索引（收到 Accepted 才推进）
    next_index: LogIndex,       // 下一条要发给它的索引；`next_index < first_index` ⇒ 转快照追赶
    snapshotting: bool,         // 正在给它发快照（此期间只发 InstallSnapshot）

    // ② 本 ballot 的同步闸门（§5.5.1 的核心）
    synced_ballot: Option<BallotOf<C>>,

    // ③ self 专用的 durability 双游标（PROTOCOL §3.2b / I4b）
    self_submitted: LogIndex,   // 我已提交给 LogStore 的最高索引（**尚未**确认落盘）
    self_durable: LogIndex,     // 我已确认落盘的索引（`LogWritten` 推进）
}

/// 本次 Sync 的目标水位。放在 `Leader` 上而非 `Progress` 里（它是全局的一个数）。
struct Leader<C: PaxosTypeConfig> {
    ballot: BallotOf<C>,
    phase: LeaderPhase<C>,
    progress: BTreeMap<NodeIdOf<C>, Progress<C>>,
    sync_up_to: LogIndex,
}
```

`Progress` 必须整表挂在 leader 上，不能是 `NodeState` 的散字段：

```rust
Leader(Leader<C>),   // 见 §5.5.1 的完整字段定义
```

理由：§5.5.1 的断言 `self.progress[to].synced_ballot == Some(self.ballot)` 需要按 `to` 查；同步/追赶是**逐 peer** 的状态，写成 `NodeState` 的单个字段只能表达「某一个 peer」。

**为什么没有独立的 `Candidate` 变体（第二轮实现时纠正）**：竞选者与 `Leader(Recover)` 是**同一个状态**——同一个 ballot、同一份已收承诺、同样不能受理写。原稿把它们拆成 `Candidate { ballot, grants }` 与 `Leader` 两个变体，直接后果是「收到 `Promise` 该写进哪张表」变成两套代码：`Candidate` 只有 `grants: IdSet`（够判多数，但**不含选权威后缀所需的 accepted_ballot/accepted_idx**），而选权威后缀恰恰是竞选的核心动作。合并后只有一个写入点，`Recover` 阶段即竞选，达到 read quorum 就切 `Sync`。**这是测试抓出来的设计缺陷，不是重构偏好。**

**`matched` 而非 `match_idx`**（术语统一）：`matched` 是「已确认对方持有的最高索引」，`next_index = matched + 1` 在无快照追赶时成立，但快照期间会故意脱开（先跳到 `snapshot.last_index + 1`），所以两个字段都要存，不能互相推导。

**`self_durable` 不是冗余**：`matched[me]` 也表示「我落盘到哪」，但 `Progress` 表里 self 这一项必须存在——否则 `write quorum` 计数要特殊处理「自己算不算」。PROTOCOL §3.2b 的反例（leader 崩在 `AcceptDecide` 广播前）正是因为原设计把「本地接受」当成「本地持久」，I4b 用 `self_submitted` / `self_durable` 两个游标把这件事显式化：**只有 `self_durable >= idx` 才把自己计入 write quorum**（`LogWritten` 到来时推进 `self_durable`）。

- 置位时机**只有一个**：收到该 peer 针对 `AcceptSync` 的 `Accepted{ n == current_ballot }`。Promise 不够——promise 只说明它不会再投低 ballot，没说明它的后缀已与本 leader 一致；
- `AcceptDecide` 的收件人集合 = `{ p in voters | p.synced_ballot == Some(b) }`；
- `AcceptSync` 是**唯一**可以对「未完成 Sync」的 peer 发的复制消息（它本身就是同步动作）；
- 收到的 `Accepted{ n != current_ballot }` 一律丢弃，**既不计 write quorum 也不置 `synced_ballot`**（否则就是「用旧 ballot 的 ack 计新 ballot 的票」）。

引擎断言：每次产出 `Action::Net{AcceptDecide}` 时，`debug_assert!(self.progress[to].synced_ballot == Some(self.ballot))`。

**follower 侧「我该给谁回 `Accepted`」必须记在状态里，不能读 `accepted_idx`**（实现时抓到的两个 bug）：

1. **单槽覆盖**：第一版用 `awaiting_append: Option<(to, ballot, upto)>` 记住「这一批要 ack 给谁」。连续两次 `AcceptSync` 会覆盖前一个待回执 → ack 永久丢失 → leader 的 `synced_ballot` 永不置位 → 该节点被永久排除在 quorum 外。改成 `peer_leader: Option<(NodeIdOf<C>, BallotOf<C>)>`（记住「当前跟随的 leader 与 ballot」，而不是「某个待发的包」），配 `fn ack_target(&self, ballot) -> Option<NodeIdOf<C>>` 只在 ballot 匹配时返回。
2. **ack 读错水位**：`Accepted{upto}` 的 `upto` 曾经读 `state.accepted_idx`，而它已被后续 `AcceptDecide` **乐观推进**（先写内存、等落盘）。那会把还没落盘的内容 ack 成已持久，直接违反 L2b。正确来源是 `LogIoId` 自带的批尾索引（`Appended`）与 `state.decided_idx`（`Truncated`）——**I/O 事件的载荷说落盘到哪就是哪**，状态字段随时可能是乐观值。`Sim` 场景 `no_accept_decide_before_sync` 把这条变成可执行检查，而不是文档承诺。

**`Sync → Accept` 的切换阈值（原稿只说「置位」，没说何时可以离开 `Sync`，是活性缺口）**：

```rust
// 可进入 Accept 的条件（在接到 LogWritten / Accepted 后评估）
fn can_enter_accept(&self) -> bool {
    let synced: IdSet<C> = self.progress.iter()
        .filter(|(_, p)| p.synced_ballot == Some(self.ballot) && p.matched >= self.sync_up_to)
        .map(|(id, _)| id.clone()).collect();
    // 把自己按 self_durable 计入，其余 peer 按 synced 计入
    self.committed_config.quorum
        .is_write_quorum(synced.iter().chain(iter::once(&self.node_id)))
        && self.progress[&self.node_id].self_durable >= self.sync_up_to
}
```

即：**write quorum 已完成 Sync（且自身已落盘）就进 `Accept`**，而不是「全部 voter 都同步」。后者会让一个死节点永久卡住新 leader 上任（活性丧失），而前者已经保证「任何后续决定都能被 write quorum 记住」。其余未同步的 peer 留在后台继续追赶：它们的 `AcceptDecide` 由 §5.5.1 的收件人集合自动排除，等它们各自的 `synced_ballot` 置位后才开始收。

`sync_up_to` 是本次 Sync 的目标水位（新 leader 选定权威后缀后的 `accepted_idx`）。用一个显式字段而非「比较两次 accepted_idx」是因为后者在 `Accept` 阶段仍会前进，会误判。`Sim` 场景 `enter_accept_on_write_quorum_synced` 与 `sync_waits_for_all_is_not_required`（后者用一个永不响应的 peer 验证仍能进 `Accept`）钉住这条。

---

### 5.6 一次写的完整生命周期

这条链路必须一次写清，否则实现者会在「什么时候应答客户端」上做出与语义冲突的选择：

```
client_write(cmd)
  → Event::Propose{entries, when, respond}
      引擎把整批存入 writes: BTreeMap<LogIndex, PendingWrite>（键 = 最后一条索引）
      // 键是 entries.last() 的索引：批内几条在同一原子写里连续落盘，最后落定即整批落定
      若 when == Never，则不建表项（client_write_ff 走这条）
  → Action::Log{batch: append + accepted_ballot}   // leader 本地写
  → Action::Net{AcceptDecide → 已同步的 voter}     // 收件人集合见 §5.5.1
  → Event::LogWritten{io}                          // 自身落盘后，才把自己计入 write quorum
  → Event::Recv{Accepted{idx}} × write quorum
  → decide(idx) → Action::Log{decided_idx}         // 先持久 committed
      ├─ when == Decided：等 Event::LogWritten{decided_idx} 到达后才是 Action::Respond(Write{index})
      └─ when == Applied：继续 ↓
  → Action::Sm{Apply{upto: idx}}                   // 不带 responder
  → Event::Applied{upto} → Action::Respond(Write{index, respond}) × k
      // 引擎对 writes.range(..=upto) 的每个元素各出一条
```

**三条 `pending` 表，生命周期各不相同**（原稿只有一条，装不下三种载荷；`Responder<T>` 的 `T` 参与类型同一性，实测 `BTreeMap<u64, Responder<WriteResult>>` 无法 `insert` 一个 `Responder<ReadState>`）：

| 表 | 键 | 建表于 | 完成于 | 上界 |
|---|---|---|---|---|
| `writes: BTreeMap<LogIndex, PendingWrite<C>>` | 该批最后一条 index | `Propose{when == Applied}` | `Applied{upto}` | `max_pending_requests` |
| `decided_pending: BTreeMap<LogIndex, PendingWrite<C>>` | 同上 | `Propose{when == Decided}` | `LogWritten{decided_idx}`（**不是** decide 时） | 同上 |
| `reads: BTreeMap<u64 /*探测轮次 */, PendingRead<C>>` | 发起时的 ballot/round | `ReadIndex` | read quorum 的 `Promise` 到齐 | 同上 |
| `membership: Option<PendingMembership<C>>` | 无（同时只允许一次变更） | `ChangeMembership` | 目标配置 entry 被 decide | 1，由 `inflight_config` 保证 |

`membership` 是 `Option` 而非 map：joint 期间不允许发起第二次变更（§16.2 的 `inflight_config` 已经在挡），所以用类型表达「至多一个」，比 map 少一类「重复 key」的非法状态。

**responder 的归属已定（原 P1 缺陷）**：`responder` **不进状态机**，由引擎持有：

```rust
struct PendingWrite<C: PaxosTypeConfig> {
    first_index: LogIndex,   // 显式存：批的尾部可能被后续 leader 截断，`last - first + 1` 不再可靠
    count: u32,
    respond: Responder<WriteResult<C>>,
}
struct PendingRead<C: PaxosTypeConfig> {
    at: ReadState<C>,        // 探测发起时的 (index, ballot)；回执把它原样交回
    respond: Responder<ReadState<C>>,
}
struct PendingMembership<C: PaxosTypeConfig> {
    index: LogIndex,         // 变更 entry 的索引：truncate / 换 ballot 时靠它定位并回错
    goal: ClusterConfig<C>,  // 目标配置：entry 被 decide 时用它决定「是否已达成目标」
    respond: Responder<()>,
}
// writes: BTreeMap<LogIndex /* 该批最后一条索引 */, PendingWrite<C>>
```

键取该次 `Propose` 的**最后一条**索引：一次 `Propose` 的 entries 在同一原子写里连续落盘、共用同一个 ballot，所以最后一条落定即整批落定；而 `Applied{upto}` 之后只需取 `pending.range(..=upto)` 的全部元素，天然按批次粒度应答。`WriteResult.ballot` 取**应答时刻的 `accepted_ballot`**——单 accepted_ballot 模型下，本批若仍在日志里，其 ballot 就是这个值（§4.3）；若已被更高 ballot 覆盖，则该批已不在 `pending` 里，早以 `Err(RespondError::Overwritten)` 应答。三条理由：

1. 一个 `apply` 批次可能含多个 `client_write` 的 entry，若 responder 只作为批次参数传入状态机，则**一个**回执通道无法路由到**多个**发起者；
2. 若状态机完成 responder，`Event::Applied → Action::Respond` 这一步就重复了，且 `apply` 的契约会变成「必须记得调 responder」——openraft 正是因此产生「不调则客户端永久挂起」的坑；
3. 引擎必须知道「这个 index 的 responder 是谁」才能做去重与过期清理（如条目被覆盖时回 `Err(RespondError::Overwritten)`）。

**四条清理路径必须全部写死**（原稿只写了第一条，其余三条会让 responder 一直躺到 `Paxos` 被 drop，既泄漏内存也违反 `max_pending_requests`）：

| 触发 | 扫哪张表 | 条件 | 回什么 |
|---|---|---|---|
| `truncate_from = f` | `writes` / `decided_pending` | `index >= f` | `Err(Overwritten)` |
| 同上 | `membership` | `p.index >= f` | `Err(Overwritten)` |
| 同上 | `reads` | `p.at.ballot < self.ballot` 且探测已不可能凑齐 | `Err(Overwritten)` |
| step-down / 见到更高 ballot | `reads` / `membership` | 全部（探测与变更都绑定在旧 ballot 上，新 leader 不认） | `Err(Overwritten)` |
| `Paxos` drop | 全部 | 全部 | `Drop` 自动 `Err(Dropped)` |

`reads` 不能用「索引」定位（线性读没有条目），所以它的失效判据是**ballot**：`ReadIndex` 在旧 ballot 下的探测即使凑齐也不再可信（新 leader 可能已决定更多值），必须在看到更高 ballot 时立即回 `Overwritten` 而不是傻等 `max_pending_requests` 打满。

三张表都会随流水线深度增长，需要有界：`writes.len() + reads.len() + membership.is_some() as usize > max_pending_requests` 时，`Propose` / `ReadIndex` / `ChangeMembership` 一律拒绝，而不是无界堆积。**拒绝怎么表达要分清两处**：入口侧（runtime 收到 `Event::Propose` 且已满）直接回 `Err(ClientWriteError::Respond(RespondError::Busy))`；引擎内部（`Responder` 已经建好）用 `Responder::send(Err(RespondError::Busy))`。`IoError::Busy` **只**用于 `apply`/`build_snapshot` 这类「状态机暂时做不到」的场景，不要与入口拒绝混用——两者一个是存储层的可重试状态，一个是入口的限流信号，合并会让调用方分不清该重试还是该退避。用一个合并阈值而非三个独立阈值：它们竞争的是同一份内存（每个 responder 一个 oneshot + 一份元数据），分开配三个数只会在其中一个打满时让总内存悄悄翻三倍。

**`RespondWhen` 取代「两个不同的 API」**（原 `WriteOption::CommitOnly` 与事件模型对不上，P2 #24）：

```rust
pub enum RespondWhen { Applied, Decided, Never }
```

`Event::Propose` 携带 `when: RespondWhen`：

- `Applied`（默认）：`pending` 存到 `Applied{upto}` 到达才完成——保证写后读；
- `Decided`：**不早于 `decided_idx` 落盘**。`decide(idx)` 的 handler 只把 responder 挪进 `decided_pending: BTreeMap<LogIndex, PendingWrite<C>>`，等 `Event::LogWritten{io}` 确认这次 `LogBatch{decided_idx}` 已持久后才 `Action::Respond`。**原稿写「decide 同一 handler 里立刻完成」是违反 T2 的**：T2 要求「`decided_idx` 持久化后才应答」（PROTOCOL §3.5），若崩溃后 `decided_idx` 回退，客户端却已拿到 `Ok`，使用者会认为某个值已决定而集群可能重新决定另一个值。`Action` 的顺序（先 `Log` 后 `Respond`）只是**发出顺序**，不是**完成顺序**——真正保证顺序的是「回执建立在 `LogWritten` 事件上」。
  这一条也顺便消掉了「Decided 已应答、随后被 truncate」的担心：I5 保证 `truncate_from > decided_idx`，所以已 decide 的条目不可能被截断；真正的风险只在「decided_idx 还没落盘就回 Ok」，现在没有了。`Sim` 场景 `decided_respond_after_durable`、`crash_before_decided_flush_no_false_ok`。
- `Never`：`client_write_ff` 的语义，连 `pending` 都不建。

三者用**一个枚举**表达，而不是「`client_write` / `client_write_ff` / `WriteOption`」三套 API：它们的差别只有「何时完成 responder」，不该表现为三个不同的事件形状。

**决策 D12：应答发生在 apply 之后，不是 decide 之后。**

- 若在 decide 就应答，随后立刻 `read` 另一节点可能还看不到这次写（apply 落后），使用者的「写后读」语义破裂。Raft 的实现（openraft）也在 apply 阶段才 `respond`（`openraft/src/storage/v2/raft_state_machine.rs` 的 `apply` 契约要求必须调用 responder），我们保持一致。
- 代价：写延迟包含一次 apply 往返（本地状态机，通常微秒级）。想跳过时用 `client_write_ff`（不挂 responder）或 `Paxos::write_with(cmd, RespondWhen::Decided)`（decide 即返回，使用者自担读己之写）。
- 因此 `ClientWriteError::Timeout` 的语义收紧为：**未知是否 applied**，而 `Ok` 的语义是**已 applied 且可被后续线性读看到**。

状态机 worker 与主任务之间只有一条 channel，但 **`Apply` 不携带 responder**（§5.6：responder 存在引擎的 `pending` 里）。worker panic 只影响 apply 进度，`pending` 中的 responder 仍在引擎手上，因此不会因 worker 崩溃而误报成功或失败——引擎会看到 apply 停滞并继续重试，直到使用者自己的 deadline 到期。这也意味着 `Responder` **必须**是「引擎 drop 它时报错」的类型（`oneshot::Sender` 天然如此），否则引擎重启或 `Paxos` 被 drop 时客户端会永久挂起。

## 6. IO 进度：三游标模型

这是从 openraft 学到的最有价值的一处（`openraft/src/raft_state/io_state.rs:1-45`）：每条 IO 通道维护 `accepted → submitted → flushed` 三个游标，不变式 `flushed <= submitted <= accepted`。

OpenPaxos 的 4 条通道：

| 通道 | accepted | submitted | flushed | 用途 |
|---|---|---|---|---|
| `log` | 引擎已决定要写的最大 `(ballot, index)` | 已交给存储 | 存储确认持久 | 决定 `AcceptSync`/重写何时可发 |
| `apply` | 已可 apply 的 `decided_idx` | 已交给 SM worker | SM 确认 apply | 决定 read/快照水位 |
| `snapshot` | 应存在的快照水位 | 已提交构建/安装 | 已完成 | 决定 `purge` 下界；**先 Sm 后 Log**（§7.1） |
| `purge` | 可清理的 index | 已交给存储 | 已清理 | 决定日志下界 |

### 6.4 线性读的语义

线性读**不写日志**：leader 向 read quorum 发一轮 `Prepare`（借用竞选用的同一个消息类型与同一个 `round` 计数器，不复用 `promised`），收集到足够 `Promise` 即证明「我仍是当前 leader，且我的 `decided_idx` 覆盖此前所有已 decide 的写」，然后回 `ReadState { index: decided_idx, ballot }`。

**为什么返回 `(index, ballot)` 而不是裸 `LogIndex`**：调用方拿到水位后要读状态机，而这次的 `ballot` 决定了「在这期间如果换了 leader，我的读是否还线性一致」。Paxos 的后缀可能被重写，水位单独一个数字无法表达它属于哪一轮。

**为什么读错误没有 `Timeout`**：读要么在探测成功后返回确定的水位，要么明确失败（不是 leader、凑不够票）。它不会出现「可能已提交」的暧昧状态——那是写才有的问题（`PROTOCOL.md` §7）。这也是 `LinearizableReadError` 曾经想独立的理由；当前实现把所有拒绝都归到 `RespondError::Dropped`，区分不出来，故 `read_index` 返回 `ClientWriteError`（`API.md` §6 已记录这个已知粗糙点）。

**为什么不做 lease 读**：需要时钟同步假设（`PROTOCOL.md` §5 明确列为不做）。设备本地时钟漂移会在没有任何错误信号的情况下给出陈旧读——这比多一次往返昂贵得多。

为什么必须三游标而不是一个 bool：Paxos 允许 `accepted_idx` 远超 `decided_idx`（流水线），也允许 leader 在本地未落盘时广播。若只有「已完成」一个概念，就无法回答「当 `LogWritten{io}` 回来时，这个确认对应哪一次写」——所以返回值必须带版本：

```rust
struct LogIoId<C: PaxosTypeConfig> { ballot: BallotOf<C>, upto: LogIndex }
```
引擎只在 `io == log.accepted`（或至少 `io.upto <= log.submitted.upto` 且 ballot 匹配）时推进 `flushed`；过期确认被显式丢弃而不是误会成"最新状态已持久"。openraft 用 `IOId{vote, log_id}` 解决同一问题。

**关键安全规则（必须写进 PROTOCOL.md 并在代码里断言）**：

- follower 的 `Accepted` 只能在 `log.flushed >= accepted_idx` **且** `ballot == accepted_ballot` 时发出；
- leader 广播 `AcceptDecide` 只需 `log.submitted >= idx`（不要求自身 flushed）——广播早于落盘是安全的，因为广播覆盖**全部** voter；
- **但 leader 不得把自身计入 write quorum，直到自身 `log.flushed >= idx`**。这一条不是保守，是安全性必需，否则会丢已 decide 值（反例见 PROTOCOL.md §3.2b）；
- `truncate_from` 永不低于 `decided_idx + 1`。

第 3 条决定了 `Progress` 必须区分「self accepted (submitted)」与「self accepted & durable」，不能用一个 `self_idx` 字段应付。

---

## 7. 三类外部 trait

### 7.1 存储：原子批 + 独立 reader

```rust
pub trait LogStore<C: PaxosTypeConfig>: Send + 'static {
    type Reader: LogReader<C>;

    fn state(&mut self) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
    fn reader(&self) -> Self::Reader;

    /// 一次原子写。要么全成功，要么全失败且无副作用。
    fn write(&mut self, batch: LogBatch<C>) -> impl Future<Output = Result<LogState<C>, IoError>> + Send;
}

pub struct LogBatch<C: PaxosTypeConfig> {
    pub promised: Option<BallotOf<C>>,
    pub accepted_ballot: Option<BallotOf<C>>,
    pub truncate_from: Option<LogIndex>,
    pub entries: Vec<StoredEntry<C>>,
    pub decided_idx: Option<LogIndex>,
    pub purge_upto: Option<LogIndex>,
}
```

**快照不在 `LogBatch` 里。** 快照归属于状态机（`StateMachine::{build,install,get}_snapshot`），日志存储只负责「把 `purged_upto` 之前的日志删掉」。这两件事必须分开，因为它们是两个不同的持久化介质与生命周期：

- 若把快照写进 `LogBatch`，就要求 `LogStore` 能存业务快照，而业务快照的序列化格式只有 `StateMachine` 知道；
- 若把 purge 交给状态机，则状态机要懂日志布局，反向泄漏。

顺序由引擎保证：**先 `Action::Sm { InstallSnapshot }` → 收到 `SnapshotInstalled` → 才发 `Action::Log { purge_upto }`**。若中途崩溃，重启时 `purged_upto < snapshot.last_index` 只是多留了几条日志，`StorageSuite` 会断言这是合法状态（不是错误）。反之（先 purge 后装快照）会永久丢数据，必须在引擎里用 `Action` 顺序硬性约束，不能靠实现方自觉。这与 openraft 的结论一致：它的 `RaftStateMachine::install_snapshot` 与 `RaftLogStorage::purge` 是分开的，purge 在快照持久化之后进行（`openraft/src/storage/v2/raft_log_storage.rs:225-226` 的注释：安装的快照超过 last log entry 时，purge 到快照的 last log id）。

**为什么是原子批而不是 openraft 式的 `append/truncate/purge/save_vote` 四个方法**：Paxos 的 `sync` 语义要求「截断后缀 + 追加新后缀 + 更新 accepted_ballot + 推进 decided」是一个不可分割的转换。分成四次调用时，任何一次崩溃都留下一个**协议无法定义**的中间态（例如后缀已截断但 ballot 未更新 → 重启后会把旧 ballot 的后缀当成新 ballot 的）。用单批 + 实现方的 `write_atomically`（memstore 用一个 `RwLock` 包裹的状态机，RocksDB 用 `WriteBatch`，WAL 用一条记录）就从根本上消除这类中间态。证据：`omnipaxos/src/storage/mod.rs:126` 的 `Storage::write_atomically(Vec<StorageOp<T>>)` 就是这个形状，`internal_storage.rs:313-370` 是它的使用者。

`Reader` 独立成关联类型、可 `clone`：复制流需要并发读日志（每个 peer 一个 reader），而写只有一个所有者。这是 openraft 的设计（`type LogReader: RaftLogReader<C>`），保留。

**可见性契约（单写者 + 多读者）**：`reader()` 的句柄与 `write(&mut self)` 可以在不同任务里并发持有（复制流每个 peer 一个 reader）。必须写明的只有一句：**`entries(range)` 在任何时刻只能看到某个完整的 `write` 批之后的状态**，不允许读到「截断已生效但追加尚未可见」的中间态。memstore 用一个 `RwLock` 包住整份状态即可自然满足；RocksDB 必须把每个 `LogBatch` 写进同一个 `WriteBatch`，并让 reader 用同一个 snapshot。这条不是建议，是 `StorageSuite` 用「并发 reader 持续 `entries()` + 单写者狂写」的测试会验证的契约。

`write` 返回 `LogState`（`{ promised, accepted_ballot, accepted_idx, decided_idx, first_index, last_index }`）而不是 `()`：引擎用它校正缓存，省一次 `state()` 往返。注意 `LogState` **不含** `snapshot_meta`——快照元信息由状态机的 `applied_state()` 提供，两处各管一件事。

### 7.2 网络：单向消息，不是 RPC

```rust
pub trait Network<C: PaxosTypeConfig>: Send + Sync + 'static {
    type Client: NetworkClient<C>;
    fn client(&self, target: NodeIdOf<C>) -> impl Future<Output = Result<Self::Client, IoError>> + Send;
}

pub trait NetworkClient<C: PaxosTypeConfig>: Send + 'static {
    fn send(&mut self, msg: Message<C>) -> impl Future<Output = Result<(), IoError>> + Send;
}
```

**为什么不是 openraft 的 RPC 抽象**：openraft 的 `RaftNetworkV2`（`openraft/src/network/v2/network.rs:149`）有 `append_entries`、`vote`、`pre_vote`、`full_snapshot`、`transfer_leader` 五个方法，因为 Raft 的每次交互都是请求-响应。Paxos 的 `AcceptDecide → Accepted`、`Decide`、`Promise` 都是**单向通知**，没有一一对应的响应。硬套 RPC 会逼出「请求 id + 待答表」这一层没人需要的东西。单向 `send` + 传输契约 T1 才是 Paxos 的自然形状。

代价：用户要实现"发送失败怎么办"（重连）。设计上是 `send` 返回 `Err` → runtime 关闭该 client 并周期重连，引擎侧靠 `Tick` 重发（Prepare/AcceptSync 是幂等的，`AcceptDecide` 由 leader 的 `progress` 决定是否重发，`Decide` 可重复发）。

### 7.3 状态机

```rust
pub trait StateMachine<C: PaxosTypeConfig>: Send + 'static {
    type SnapshotData: SnapshotData;   // Clone + Send + Sync + 'static（+ serde feature 开启时 Serialize + DeserializeOwned）

    fn applied_state(&mut self) -> impl Future<Output = Result<AppliedState<C>, IoError>> + Send;
    /// 不带 responder：客户端应答由引擎在 Applied 之后按 index 完成（见 §5.6）。
    fn apply(&mut self, entries: Vec<StoredEntry<C>>) -> impl Future<Output = Result<(), IoError>> + Send;
    fn build_snapshot(&mut self) -> impl Future<Output = Result<Snapshot<C, Self::SnapshotData>, IoError>> + Send;
    fn install_snapshot(&mut self, snapshot: Snapshot<C, Self::SnapshotData>) -> impl Future<Output = Result<(), IoError>> + Send;
    fn current_snapshot(&mut self) -> impl Future<Output = Result<Option<Snapshot<C, Self::SnapshotData>>, IoError>> + Send;
}

/// 状态机对外的应用水位。**不含 cluster_config**（§4.2.1：配置由引擎持有，
/// 状态机回传配置的路径已删除；SM 若想在业务侧看到配置，它自己从 `apply` 的
/// `Entry::Config` 里记即可）。
pub struct AppliedState<C: PaxosTypeConfig> {
    pub last_applied: LogIndex,
    pub last_snapshot: Option<SnapshotMeta<C>>,
}
```

契约（写进 trait 文档，并由 `StorageSuite` 校验）：
- `apply` 收到的 entries 索引连续、严格递增，且 `entries[0].index == applied_state().last_applied + 1`（除非是新装快照后的第一段）；
- 每条 entry 必须：执行 `Cmd`，并在**同一原子批**内把 `last_applied` 推进到 `entries.last().index`；若为 `Entry::Config` 则更新配置——但引擎**不依赖**这里的配置更新（§4.2.1），SM 里的配置只用于 `applied_state().cluster_config` 的对外报告；
- `apply` **不**接触任何 responder（原设计「SM 必须调 respond」已废弃：那是 openraft 的「不调则客户端永久挂起」漏洞来源）；
- `apply` 可能被重复调用（崩溃重放），`Cmd` 需幂等或由 `last_applied` 去重；`apply` 返回 `Err(IoError::Busy)` 时引擎**重试 apply**（见下），不是停止 apply；
- `install_snapshot` 必须原子替换整个状态（或写到 `last_applied == snapshot.last_index` 处可恢复），且此后 `applied_state().last_applied == snapshot.last_index`；
- `build_snapshot` / `install_snapshot` 与 `apply` 共享同一 `&mut self`，因此天然互斥，实现方不需要额外锁。

**`build_snapshot` / `install_snapshot` 绝不阻塞 apply（P2 修正）**：`&mut self` 的独占意味着一次 8GB 快照序列化期间无法 apply，decide 会滞后、写入停顿、甚至因心跳不发而触发选主。所以：

`&mut self` 互斥**不能**解决这个问题，只会把停顿变成静默超时。正确的形状是把快照序列化从 `&mut self` 的借用期里摘出去：`build_snapshot` **立刻返回**一个不借用 `self` 的 future（快照数据必须 `'static`），实现方在内部克隆 `Arc<Inner>` 后即可放手；`&mut self` 只在「取 `Arc` 与水位」的一瞬间被持有。

实现方若无法并发（内部无 MVCC 读视图），**必须**由 `apply` 返回 `Err(IoError::Busy)` 表示「正在出快照」；引擎把 `Busy` 当成一次可重试的 IO 失败，按 `Config::backoff` 退避后**重试 apply**，而不是暂停 apply、也不是停止发起快照。这样「谁阻塞谁」的责任落在被 `StorageSuite`（边建快照边 apply 的用例）验证的一侧，而不是靠引擎的状态机兜。

快照数据是状态机的一部分（openraft 0.10 把 `SnapshotData` 从 `TypeConfig` 移到 `RaftStateMachine`，我们直接采用）：
```rust
impl StateMachine for MySm { type SnapshotData = MySnapshot; }
```
不放进 `PaxosTypeConfig`，因为它与状态机实现强绑定，放进去会迫使所有使用者写 `PhantomData`。

---

### 7.4 跟随者追赶（catch-up / catch-up snapshot）

这是最容易漏掉且最难事后补的一条路径：**leader 不能让一个落后的 follower 从头逐条复制**。两个必须支持的情形：

1. follower 的新 leader 任期后重启，`accepted_idx` 远落后于 leader；
2. learner 刚加入（D9 的 catch-up 阶段），本地为空。

**机制**：leader 在 `Sync` 完成后对每个 follower 只发 `AcceptSync { sync_idx, suffix }`，其中 `suffix` 从 `min(follower.accepted_idx, leader.decided_idx)` 开始——**不能**从 `decided+1` 开始，否则 leader 会把 follower 已接受但未决定的后缀当成「需要学习的」而重复发送（无害但浪费），更糟的是若从 follower 之后开始，中间会留洞。OmniPaxos 的做法在这里是正确的且值得照抄：`create_log_sync(common_prefix_idx, other_logs_decided_idx)` 按 `other_logs_decided_idx` 决定是否附快照（`omnipaxos/src/sequence_paxos/mod.rs:405-435`）。

**当 `sync_idx < leader.first_index` 时（leader 已压缩，无法提供完整后缀）**：必须走快照路径，而不是报错：

```
Action::Net{ Send { to, msg: InstallSnapshot { meta, data: Arc<[u8]> } } }
→ follower 先做前置检查（§16.4）：if last < decided_idx { 回 NotAccepted{ StaleSnapshot } ; 结束 }
→ follower: Action::Sm { InstallSnapshot } → SnapshotInstalled
→ follower: Action::Log { truncate_from: Some(last+1), decided_idx: Some(last), accepted_ballot: Some(leader_ballot) }
     // decided_idx 只能单向推进：因已检查 last >= decided_idx，此处 Some(last) 不会下调
→ follower 回 Accepted{last} → 此后走正常 AcceptSync
```

leader 收到 `NotAccepted{ StaleSnapshot }` 时**不允许重发同一份快照**：它说明该 follower 的 `decided_idx` 已超过 leader 手上的快照水位（典型成因：follower 曾是 leader 并已 decide 更多），此时改为读取 follower 的 decided 水位并走普通 `AcceptSync`。

关键点：**快照传输是由 leader 的复制进度驱动的，而不是由 follower 的请求驱动的**。这要求 leader 的 `Progress` 记录每个 follower 的 `next_index` 与“是否需要快照”标志，当 `next_index < leader.first_index` 时自动切换。

**必须避免的陷阱**：不要在 `InstallSnapshot` 期间并行发送 `AcceptDecide`。follower 安装快照后会丢弃本地后缀，此时到达的 `AcceptDecide` 会被当成「未知 ballot」而拒绝，白白浪费一轮。正确做法是：一旦决定给某 follower 发快照，就把该 follower 的复制状态设为 `Snapshotting`，暂不发普通消息；直到 `Accepted` 回来才恢复。

**v0.1 不分块，代价写在明处**：整份快照作为**一条** `InstallSnapshot` 消息发送。若快照 8GB、链路 100MB/s，这条消息会占住该 peer 的连接 ~80s，期间无法发送 `AcceptDecide`（T1 是连接内保序）。v0.1 接受这个代价，理由：分块需要额外的 `SnapshotChunk`/`ChunkAck` 两条消息、断点续传状态与内存水位管理，是独立的一块工作量；而 v0.1 的目标是**正确性可证**，不是吞吐。缓解手段已够用：追赶只发生在 follower 落后超过 `leader.first_index` 时，多副本场景下其余 voter 不受影响；`Config::snapshot_transfer_timeout` 兜住卡死。分块列为 M4 的独立条目，接口预留为「同一条消息带 `offset`/`done` 两个字段」——但这需要 `Message` 版本协商，v0.1 不做。

**测试**：`Sim` 场景 `catch_up_from_scratch`（空状态机加入）、`catch_up_across_compaction`（leader 已 purge，follower 落后 1000 条）——后者必须验证走的是快照路径而非报错。

---

## 8. 仲裁（Quorum）

Paxos 与 Raft 最容易被误解的一处：**读 quorum 与写 quorum 可以不一样，也可以由不同种类的规则定义**，唯一要求是「任取一个读 quorum 与任取一个写 quorum 必相交」（Q1，PROTOCOL §2）。Raft 把这个自由度收窄成「读写都是多数派」，所以从 Raft 过来的人常以为读写的规则必须相同——本节的 API 就是为保留这个自由度设计的。

### 8.1 类型形状

三层，**每一层只解决一个问题**：

```rust
/// ① 单条规则：只描述**一侧**（读或写），因此没有 Joint 变体。
pub enum QuorumRule<N> {
    Majority(Majority<N>),
    Explicit(Explicit<N>),
}

/// 多数派：`|ids ∩ voters| > n/2`。`voters` 必须是完整的 voter 集合，
/// 否则「多数」没有定义（构造期由 `ClusterConfig::validate` 交叉校验）。
pub struct Majority<N> { voters: BTreeSet<N> }

/// 阈值：`|ids ∩ self.ids| >= quorum_size`。同 openraft `ThresholdQuorumSet` 的形状
/// （`membership/src/quorum/threshold_quorum_set.rs:53-59`：`ids: Arc<BTreeSet<ID>>, quorum_size: NonZeroU64`）。
pub struct Explicit<N> { ids: BTreeSet<N>, quorum_size: u64 }

/// ② 成对：一份配置 = read 规则 + write 规则。**Joint 在这一层，不在 ① 里**。
pub enum BothQuorums<N> {                       // N = NodeId 具体类型
    Single { read: QuorumRule<N>, write: QuorumRule<N> },
    Joint  { old: Box<BothQuorums<N>>, new: Box<BothQuorums<N>> },
}

/// ③ 一份完整成员配置：voters / learners / 规则（PROTOCOL §5.0）。
pub struct ClusterConfig<C: PaxosTypeConfig> {
    pub voters:   BTreeMap<NodeIdOf<C>, C::Node>,
    pub learners: BTreeMap<NodeIdOf<C>, C::Node>,
    pub quorum:   BothQuorums<NodeIdOf<C>>,
}
```

`N` 是 `NodeId` 的**具体类型**（`u64` / `String`），不是 trait：理由与 `Ballot<N>` 相同（§4.1，`NodeId` 是 trait，直接当字段类型会 `error[E0782]`）。

### 8.2 为什么 `Joint` 在 ② 不在 ①

joint 的语义是「同时处于两份**完整配置**下」，而「一份配置」是 read+write **一对**规则。把 `Joint` 塞进 `QuorumRule` 会立刻产生两个说不清的问题：

1. 它的两个子项是 `BothQuorums` 还是 `QuorumRule`？前者让 `QuorumRule` 递归回 `BothQuorums`，后者表达不出「old 的读」与「old 的写」不同；
2. `BothQuorums::is_read_quorum` 里对 `Joint` 变体根本不该被调用——一条只描述「读」的规则无法回答「写」的问题。

放到 ② 之后，`QuorumRule` 只有 2 个变体、每个都只描述一侧，`Joint` 的两个子项天然是 `BothQuorums`，类型上就没有第二种解释。

### 8.3 为什么必须枚举、不能用 trait object

已实测 `error[E0038]`：若把 `QuorumSet` 设计成 `Clone + Eq` 的 trait 并用 `Box<dyn QuorumSet>`，编译器直接拒绝——`Clone` 要求 `Self: Sized`，故该 trait **不是 dyn compatible**（`the trait QuorumSet is not dyn compatible ... because it uses Self as a type parameter`）。三条可选路：

1. 去掉 `Clone`/`Eq` supertrait，改用 `Arc<dyn QuorumSet>` + 手写 `PartialEq`——但 `ClusterConfig: Eq` 需要它，且 `Arc` 比较只能按指针，`Eq` 语义失真；
2. 加 `fn clone_box(&self) -> Box<dyn QuorumSet>` 的克隆对象模式——多一个手工方法，`Eq` 仍无解；
3. **枚举 + Box**（采纳）。`Box` 断开递归，递归类型合法；`QuorumRule<N>` 的尺寸 = 各变体最大值。

`Joint` 是**两个具名字段** `old`/`new` 而非 `Vec`：joint 永远两层，`Vec` 会允许「三路 joint」这种无协议依据的状态；具名字段还让 `old`/`new` 的角色在类型上固定（`Vec[0]`/`Vec[1]` 只能靠注释）。joint 期间不允许再发起变更，由 `inflight_config` 挡住。

参照 openraft：它的 `Joint<T>` 是 `parts: Vec<T>`（`membership/src/quorum/joint.rs:55-57`），**泛型而非 trait object**，正是因为 `QuorumSet` 有 `Clone`/`Eq` 约束；我们的 `Joint` 收窄成固定两个 `Box<BothQuorums<N>>`，换来「三路 joint」不可表示。

### 8.4 判定语义（最易写错的一处）

```rust
impl<N: Ord + Clone + Debug + Send + Sync + 'static> BothQuorums<N> {
    fn is_read_quorum<'a>(&self, ids: impl IntoIterator<Item=&'a N> + Clone) -> bool {
        match self {
            Self::Single { read, .. } => read.is_quorum(ids),
            // Joint：**同一个** ids 集合必须同时满足两侧，用 `&&` 而不是 `||`
            Self::Joint { old, new }  => old.is_read_quorum(ids.clone()) && new.is_read_quorum(ids),
        }
    }
    fn is_write_quorum<'a>(&self, ids: impl IntoIterator<Item=&'a N> + Clone) -> bool {
        match self {
            Self::Single { write, .. } => write.is_quorum(ids),
            Self::Joint { old, new }   => old.is_write_quorum(ids.clone()) && new.is_write_quorum(ids),
        }
    }
}
```

`ids: impl IntoIterator + Clone` 不是随手写的：`&&` 要把同一个集合喂给两侧，而迭代器只能用一次，所以必须可克隆（实际传 `&BTreeSet<N>`，克隆是指针级）。

**`&&` 是安全性要求，不是风格**：`||` 等于取 union，joint 期间任一侧单独成 quorum 就能决定值，两阶段的意义直接消失。这条由 `Sim` 用例 `joint_no_union` 与 `PROTOCOL §2` 的反例共同钉住。

### 8.5 单侧规则的内部分发

`BothQuorums::Single` 的两侧可能是**不同种类**（`Majority` vs `Explicit`），所以 `QuorumRule` 上还需要一层分发：

```rust
impl<N: Ord + Clone + Debug + Send + Sync + 'static> QuorumRule<N> {
    fn is_quorum<'a>(&self, ids: impl IntoIterator<Item=&'a N>) -> bool {
        match self { Self::Majority(m) => m.is_quorum(ids), Self::Explicit(e) => e.is_quorum(ids) }
    }
    fn intersects_with(&self, other: &QuorumRule<N>) -> Option<bool> {
        match (self, other) {
            (Self::Majority(a), Self::Majority(b)) => a.intersects_with(b),
            (Self::Explicit(a), Self::Explicit(b)) => a.intersects_with(b),
            // 跨种类：v0.1 不做跨种类证明，返回 `None`（fail-closed），构造期被拒。
            _ => None,
        }
    }
    // 转发到具体规则。**不能漏**：`BothQuorums::validate` 要在未知变体上调它，
    // 而 `QuorumRule` 不是 trait 对象；枚举上少了转发会直接编译失败（骨架验证时发现）。
    fn validate(&self) -> Result<(), QuorumError> {
        match self { Self::Majority(m) => m.validate(), Self::Explicit(e) => e.validate() }
    }
}
```

跨种类退回 `None` 是**有意的保守**：`Majority(n)` 的 quorum 是「任意 n/2+1 个 voter」，要证明它与 `Explicit{q,size}` 的每个 quorum 都相交，等价于证明 `q + (n/2+1) > n`。v0.1 先不算——`Single { read: Majority, write: Majority }` 已覆盖绝大多数用法，跨种类在 M3 补证明比现在写错一个 `Some(true)` 划算。

### 8.6 读写分离不需要新类型

`BothQuorums::Single { read: Explicit(voters, 2), write: Explicit(voters, 4) }` 就是「2 读 4 写」（n=5 时 `2+4>5` 保证相交）。这正是原稿 `Explicit { read, write }` 想表达的东西，只是换成「一种规则 + 一个成对容器」，而不是「一种规则里塞两个集合」。原稿的形状与单一 `is_quorum` 接口根本对不上——一个 `bool` 无法同时回答读与写两个问题——这是本轮修掉的真错误。

### 8.7 为什么没有 `Flexible { read_size, write_size }`

OmniPaxos 用这种「两个数字」形状（`omnipaxos/src/util.rs:419-462` 的 `FlexibleQuorum { read_quorum_size, write_quorum_size }`，`is_prepare_quorum`/`is_accept_quorum` 只数个数）。它只有在「quorum 取自均匀随机子集」时才是安全的；一旦使用者需要**任意具体集合**（例如按机架选），两个数字就无法表达相交约束——`read_size=2, write_size=2, n=5` 时可选出 `R={1,2}`、`W={3,4}`，不相交。我们不给用户一个无法验证的保证，故直接不提供，改提供可验证的 `Explicit`。这是有意缩窄 API，不是遗漏。

### 8.8 构造期校验（fail fast，绝不留到运行期）

1. **每个** `BothQuorums::Single` 内部：`read.intersects_with(write)` 必须 `Some(true)`，否则 `Err(QuorumError::NoIntersection)`。`Joint` 不直接做这个检查——两侧各自递归检查即可。
   `Majority` 的相交性可静态证明（`2*(n/2+1) > n`，直接返回 `Some(true)`，不必枚举子集）；`Explicit` 的判据是 `read.quorum_size + write.quorum_size > |R ∪ W|`——**充要条件**，且两侧 id 集合不同时依然成立。

推导：`Explicit(ids, k)` 的每个 quorum 都是 `ids` 的 `k` 元子集。存在不相交的 `A ⊆ R`（`|A| >= rs`）与 `B ⊆ W`（`|B| >= ws`），当且仅当能把 `rs + ws` 个互不相同的元素放进 `R ∪ W`，即 `rs + ws <= |R ∪ W|`。已用暴力枚举验证（5 元素全集、多组 R/W/rs/ws，0 反例）。

**这一条原稿写错了两次**：先写 `> |ids|`（只用一侧大小，两侧不同时不成立），再写「不同集合时退回 `None`」——后者会让 §8.8-2 允许的「`Explicit` 只取 voter 子集」这种**合法用法在构造期被无条件拒绝**（骨架测试 `explicit_ids_may_be_a_subset_but_not_a_superset` 第一次跑就失败，`Err(NoIntersection)`）。两者的矛盾是真实的：8.8-2 说子集合法，8.8-1 说不同集合就拒。
2. **`ClusterConfig::validate` 必须交叉校验「规则里的 id 集合」与「配置的 voters 集合」**：`Majority<N> { voters }` 的 `voters` 必须**恰好等于** `config.voters.keys()`，`Explicit<N> { ids }` 的 `ids` 必须是 `voters.keys()` 的子集（允许更小，用于「只让部分 voter 参与某侧」），否则 `Err(QuorumError::IdsMismatch)`。`Joint { old, new }` 递归校验两侧。
   **校验顺序有意义**：先 `validate_against(voters)`（引用的 id 是否合法），再 `validate()`（相交性）。反过来会把「引用了不存在的节点」误报成 `NoIntersection`，掩盖真正的错误——这是骨架测试第一次跑就撞上的。

   **为什么必须有这条**（骨架编译后发现的缺口）：原设计只在注释里承诺「构造期交叉校验」，`validate()` 实际只查了 `voters ∩ learners == ∅` 与规则自身的非空性。少了这条，使用者可以构造 `ClusterConfig { voters: {1,2,3,4,5}, quorum: Majority { voters: {1,2,3} } }`——`Majority` 按 3 个算多数，实际写 quorum 只要 2 个节点，与「5 个 voter 的多数派是 3」不符，**安全性直接失效**。这类错误必须在构造期拒绝，运行期发现已经晚了。
3. 配置变更时 `old.supports_direct_transition_to(new)`：四个**交叉**组合（`old.read×new.write`、`old.write×new.read`、`new.read×old.write`、`new.write×old.read`）都 `Some(true)` 才允许**直接切换**，否则**强制**走 joint 两阶段。证据：`openraft/membership/src/config/joint_config.rs` 的 `supports_direct_transition_to`（同为四组合交叉判定）。
   **这一条是可选优化而非安全前提**：直接切换省一轮，joint 覆盖它；证不出来就走 joint，永远安全。
4. 与 Raft 的心智差异：Raft 只需 `read = write = 多数派`；Paxos 允许读写的**大小与成员都不同**，只需相交。文档要显眼说明——看到 `BothQuorums::Single { read: Majority, write: Majority }` 不要以为读写被绑死了，它们是两个独立字段。

### 8.9 已由编译器验证

**证据已入库**：`docs/evidence/type_skeleton.rs`（文档里全部 `struct`/`enum`/`trait` 的可编译骨架）与 `docs/evidence/type_skeleton_tests.rs`（7 个语义断言）。按文件头的命令即可复现，`rustc 1.99.1` 下 `cargo test` 全绿。纪律：**改文档里的类型形状先改骨架，编译过再改文档**。

`NodeId = u64` 时实测尺寸：`Ballot<u64>` 32 B、`Explicit<u64>` 32 B、`QuorumRule<u64>` 40 B、`BothQuorums<u64>` 80 B（`Joint` 变体是两个 `Box`，尺寸不超 `Single`，没把它撑大）、`ClusterConfig<u64>` 128 B。

断言：① 只有 `config_id` 不同的两个 `Ballot` 相等且 `cmp == Equal`；② 零 ballot 严格小于一切真实 ballot；③ joint 的 `R` 只满足 old、`W` 只满足 new 时两者都**不是** joint quorum（钉住 `&&`）；④ 各取一半 `{1,3}` 也不算 quorum。

编译器还逼出三条文档原先漏写的约束：

- `QuorumSet: Send + Sync` 要求 `BTreeSet<Self::Id>: Sync`，故 `type Id` 的 bound 必须是 `Ord + Clone + Debug + Send + Sync`。只写 `Send` 直接 `error[E0277]: N cannot be shared between threads safely`。
- `QuorumRule` 必须转发 `validate`（见 8.5 注释），否则 `BothQuorums::validate` 调不到它。
- `ClusterConfig` / `Entry` / `StoredEntry` 的 `PartialEq`/`Eq`/`Debug` **必须手写**，bound 只加在 `C::Node` / `CmdOf<C>` 上，不能 `#[derive]`（derive 会要求 `C: Eq` 一类无谓条件，而 `PaxosTypeConfig` 不保证 `C::Node: Eq`）；更不能把 `C::Node: Eq` 塞进 `PaxosTypeConfig` 的 supertrait——那会强迫「HTTP 地址 + 连接池」这类结构体实现 `Eq`。

---

## 9. 测试架构

分四层，前三层在 CI 常跑，第四层手动/夜间。

### 9.1 L1：引擎表驱动测试（无 runtime、无 async）

因为引擎是纯函数，测试就是：
```rust
let mut e = Engine::new(cfg);
let acts = e.handle(Event::Recv { from: 2, msg: Message::Promise{..} });
// Action 含 Responder（不可 Eq），必须先投影成字符串再比较（§5.2）
assert_eq!(shapes(&acts), ["Net{to:2,Promise}", "Log{promised:1,append:3}"]);
```
覆盖：ballot 单调、承诺拒绝、Prepare/Sync/Accept/Decide 各阶段迁移、过期消息丢弃、配置切换、快照触发。

### 9.2 L2：契约套件 `openpaxos-testing`

- `StorageSuite::test_all()` — 对 `LogStore + StateMachine` 组合验：原子批不产生中间态（每个 case 用**崩溃注入点**：在 `write` 的任意子步骤后模拟断电，重启后断言 `LogState` 属于合法集合）、日志连续无洞、`truncate_from <= decided_idx` 被拒（`== decided_idx + 1` 必须被接受，§16.3）、重复 apply 幂等、`apply` 返回 `Busy` 时重试成功、快照安装后 `applied_state` 一致。
  依据：openraft 有同形状的 `testing/log/Suite` + `ApplicationSuite`（`openraft/src/testing/mod.rs:1-12`，`openraft/src/testing/log/suite.rs`），说明这套契约能被独立 crate 复用。
- `NetworkSuite` — 断言 `(src,dst)` 保序、失败可观测、重连语义。
- `OrderedTransport` — 一个会**故意乱序**的传输，用来验证 runtime 的保序实现，而不是验证引擎。

### 9.3 L3：确定性模拟器 `Sim`

单线程、种子化、可控时钟：`Sim::run(seed, scenario)` 驱动 `openpaxos-core`（把 `Clock` 换成 `SimClock`、`Network` 换成内存图、`LogStore` 换成可注入崩溃的 memstore），可复现地重放任何失败。

每次运行断言的不变式（对应 PROTOCOL.md §6）：
- I1：已决定前缀永不变（`decided[i]` 一旦有值，后续任何节点的 `decided[i]` 相同）；
- I2：不存在两个不同 ballot 决定同一 index 的不同值；
- I3：`flushed <= submitted <= accepted` 在四条通道上恒成立；
- I4：任何节点发出的 `Accepted{idx}` 在本地已 durable；
- I5：`truncate_from > decided_idx`。

故障注入矩阵：分区（对称/非对称）、节点崩溃后重启（保留/丢弃未落盘部分）、消息延迟抖动、时钟跳变、leader 在 Sync 阶段崩溃、快照安装中途崩溃、配置变更中途崩溃。

**为什么这层能做成确定性**：core 是单任务 + `FuturesUnordered` + 注入的 `Clock`（§10），没有真实线程与真实时间，所以「同一个种子跑出同一个事件序列」。这是选择单任务模型的最大回报。

### 9.4 L4：多进程回归（夜间）

3/5 节点真进程 + 真 TCP，跑 `examples/kv-http`，做 kill -9 / SIGSTOP 分区，验证真实 runtime 的保序与重连。

---

## 10. 运行时并发模型

> **实现期修正（必读）**：本节原方案「core 持有 `FuturesUnordered`，把 I/O future 存进去」
> **无法编译**。`LogStore::write(&mut self)` 返回的 future 借用 `&mut LOG`，而 `LOG` 就在
> `Core` 里；把它存进 `Core` 自己的容器等于让 `&mut self` 逃逸出方法，实测报
> `error[E0521]: borrowed data escapes outside of method`（最小复现：
> `struct Core { store: St, futs: Vec<Pin<Box<dyn Future + Send>>> }` +
> `fn pump(&mut self) { self.futs.push(Box::pin(self.store.write())); }`）。
>
> **修正后的模型：引擎单写者 + 每类 I/O 各自独立任务。** 与本节下面三条不变量完全一致
> （引擎单写者 / 日志写串行 / 每 peer 保序），代价是每次 I/O 一次 `spawn` 与一次 channel
> 往返——openraft 也这么做（`refs/openraft/openraft/src/core/raft_core.rs` 里 5 处
> `C::spawn`，含 `ReplicationCore` 与 `SnapshotTransmitter`）。
>
> **还有一个必须记住的约束**：I/O 完成事件不能靠「core 直接递归调 `dispatch`」回灌。
> `dispatch → execute → run_log → dispatch` 是递归的 `async fn`，编译器报
> `error[E0391]: cycle detected when computing layout of
> MaybeUninit<{async fn body of dispatch()}>`——`async fn` 的状态机大小在编译期就要算出来，
> 自引用等于要求无限大的类型。`Box::pin` 绕不过去（只是把无限类型挪进堆）。
> **解法：`Core` 持一个 `VecDeque<Event<C>>`，`dispatch` 迭代消费**，`run_log` 等把事件
> `push_back` 进队列而不是递归调用。附带收益：一次 `dispatch` 产生的后续事件按 FIFO
> 处理完才回到 `select!`，I/O 完成不会插队。

原方案（保留以说明取舍）：**单任务 + `FuturesUnordered`**，不用 `tokio::spawn` 派生子任务：

```
        ┌─────────────────────────────────────────────┐
        │ core task                                   │
        │  loop {                                     │
        │    select! {                                │
        │      ev   = ingress.recv()      => engine.handle(ev)   │
        │      done = inflight.next()     => engine.handle(done) │
        │      _    = clock.sleep_until(t)=> engine.handle(Tick) │
        │    }                                        │
        │    for a in actions { schedule(a) -> inflight / queue }│
        │    publish(metrics)                         │
        │  }                                          │
        └─────────────────────────────────────────────┘
             │            │              │
        log write    net send×N     sm apply      (都是 inflight future，按类并发、类内串行)
```

- 所有 I/O 都是 `inflight` 里的 future，完成即作为 `Event` 回灌引擎；**引擎从不 `await`**。
- 类内串行由「同一时刻每类最多 1 个 in-flight」保证（`Log` 类自然串行；`Net` 类按 peer 串行）。
- 无需锁：引擎独占在 core task 里。
- 无需 `Spawner` trait：整个系统只有一个 task，由使用者 `rt.block_on(paxos.run())` 启动。

与 openraft 的差异：openraft 用多个子 loop（`openraft/src/core/raft_core.rs` 里 4 处 `loop {`）+ 状态机独立任务 + `tokio::spawn` 的复制任务，因为要支持多 executor。OpenPaxos 放弃 executor 泛型化（§11 决策 D7），换来确定性模拟与更少的同步原语。

代价（诚实记录）：单核驱动，极端吞吐下不如多线程 pipeline；某个 peer 的 send 若长期 pending 会占用 `FuturesUnordered` 的一个槽位（不影响其他 future 被 poll）。若将来需要，把 `Net` 类 future 移到独立 task 即可，接口不变。

### 10.1 实现期抓到的四个运行时缺陷（都已修）

这四条**只能在写 runtime 时发现**，纯读引擎代码或协议文档都看不出来。它们是「引擎正确 ≠ 系统正确」的证据。

**R1：`Action::Log` 缺 `LogIoId`，runtime 只能猜 purpose。**
`LogOp` 原本只有 `batch: LogBatch`，而 `Event::LogWritten` 需要 `purpose`。猜不出来的原因是**字段组合不唯一**：「截断到 `decided_idx`」（`AcceptSync`，`Truncated`）与「采用权威后缀」（`LogSuffix`，`Adopted`）都可能只是一个 `truncate_from: Some(x)`，但落盘后的动作完全不同——前者只回 `Accepted`，后者还要把 `decided_idx` 推到 `max_decided` 并尝试 `enter_accept`。让 runtime 推断等于把协议语义复制一份到没有 `promises`、没有 `LeaderPhase` 的地方。
**修法**：`LogOp` 增加 `io: LogIoId<C>`，`LogIoId` 本来就带 `purpose`，于是「这次写为什么发生」由引擎显式声明，runtime 只搬运。

**R2：apply 的读取起点不能是 `first_index`。**
第一版 `run_sm` 写 `let range = self.engine.state.first_index..upto + 1`。`first_index` 是「日志里最老的可用索引」（恢复时为 1，purge 后更大），**不是 `last_applied`**。后果是每批 apply 都把历史重读一遍；更糟的是日志被 purge 之后 `first_index` 会越过 `last_applied`，读出的区间直接为空，状态机永远收不到数据，而 `Event::Applied { upto }` 仍然被回灌——**引擎以为应用了，实际什么都没发生**。
**修法**：起点向状态机要——`self.sm.applied_state().await.last_applied + 1`，再与 `first_index` 取 `max`。引擎不持有 `last_applied`（它属于 `AppliedState`），所以这个查询只能在 core 做。

**R3：`Event::Applied` 必须回灌**实际读到的**水位。**
配合 R2 的修复，还有一个更隐蔽的错误：原来直接回 `upto`。日志被 purge 出空洞时 `entries` 会在缺口处停下，回 `upto` 等于告诉引擎「状态机已经看到那些条目」，于是 `when == Applied` 的写以「数据已应用」为由应答（**违 T2**）。
**修法**：`let reached = entries.last().map_or(last_applied, |e| e.index);` 再回灌 `reached`。

**R4：恢复只能有一个入口，且不能把初始配置覆盖成空。**
`Core::run` 第一版启动时又读了一次 `LogStore::state()` 并整体覆盖引擎状态。这在测试里表现为「三个节点谁都不当 leader」——因为 `MemLog` 的 `last_config` 是 `None`，`NodeState::restore` 把 `committed_config.voters` 清空，节点连自己的 voter 集合都不认识，选举永远凑不出 quorum。
**修法**：`Core::run` 不再读日志状态；恢复规则收进 `NodeState::restore(state)` 一处，由 `Paxos::start` 调用。顺带定死一条：日志里没有配置条目时，恢复出的是**空投票集**——它凑不出任何 quorum，节点只能靠外部灌入配置（`initialize`）才可能当选。**绝不能凭空造一个自己说了算的集群。**

### 10.1b 第二轮 runtime 评审抓到的三条（含我自己修复时引入的两条）

**R5：一条慢连接能停摆整个节点。**
`send` 原本用 `tx.send(..).await`。每 peer 队列容量 256，对端慢或 writer 卡住时它会阻塞——而它在 core 循环里被 await：心跳停发（别人选新 leader）、入站消息与定时器不再被轮询、**发往其他 peer 的消息也一起排队**（队头阻塞）。
**修法**：`try_send`，满即丢（`Ok(()) | Err(Full(_)) => return`）。丢包是对的：T1 已声明传输层 at-most-once，靠 `Tick` 里的 `retry_replication` 与 `on_recover_tick` 补偿。同时给日志写与建连各加 `IO_TIMEOUT`（10s，超时按 `Busy` 处理而非 `Fatal`）——磁盘挂起与 SYN 黑洞同样能停摆 core。

**R6：日志写失败后不能继续发「我落盘了」的消息。**
`execute` 原本逐条执行不检查结果。同一批 `Action` 里的 `Net` 常常是 `AcceptDecide`/`AcceptSync` 这类**声明**（「我按这个 ballot 持久化了，你也照做」）。磁盘没写成功却先把消息发出去，等于让对方在一个本地并不存在的后缀上接受值（违 L2b/I4b）；`Busy` 更明确——它不是「写了但慢」，是「没写」。
**修法**：`execute` 返回 `bool`，`run_log` 返回「是否写成」，`dispatch` 在 `false` 时 `break` 丢弃本批剩余动作。

**R7：`apply` 的起点不能 clamp。**
`let from = (last_applied + 1).max(first_index);` 看着像是「防御性编程」，实际是**伪造**：`first_index > last_applied + 1` 意味着 `(last_applied, first_index)` 这段已被 purge 而状态机从没应用过。clamp 之后状态机会静默跳过它们，而下一行仍回灌 `Applied { upto: reached }`，等于对引擎谎称「这段已应用」——已决定的值在状态机里凭空消失（违 T2）。
**修法**：检出即报 `IoError::Storage(AppliedGap { last_applied, first_index })` 停机。唯一的正解是从 leader 装快照（M2），在那之前必须停，不能假装前进。

**R8：`InstallSnapshot` 必须携带**发送方**的 ballot。**
`meta.last_ballot` 是**造这份快照的那个 leader** 的 ballot。新 leader 上任后经常转发旧检查点，此时 `meta.last_ballot << promised`。用 `meta.last_ballot` 做新鲜度判断会把合法快照全拒掉——落后 follower 永远追不上（活性死锁，这是我第一版修复引入的真 bug）。反过来完全不判也不行：分区里的旧 leader 能用「`last_index` 恰好够大」的快照覆盖新 leader 已让人接受的后缀。
**修法**：消息加 `ballot` 字段（发送方当前 ballot），判据是 `meta.last_index < decided_idx || ballot < promised`。第二条用了发送方身份，第一条用了本地水位——两者都不依赖 `meta.last_ballot`。
**配套的第二个坑**：`PendingSnapshot.leader` 原本取 `eng.state.leader_ballot()`，而它只在 `Mode::Leader` 下有值——收到快照的一律是 follower，于是 `leader` 恒为 `None`，`snapshot_installed` 永不发 `Accepted`，真 leader 的 `synced_ballot` 永不置位，节点卡在 `Sync` 直到下次选举。改为取**发送方**的 ballot。

### 10.2 `Instant` 不能凭空造「现在」

`Instant` 曾经想加 `fn epoch() -> Self`，让所有 `T: From<u64>` 自动实现，这样 `Engine::new` 不必传 `now`。**这个方案在默认关联类型上直接破产**：`std::time::Instant` 既没有 `From<u64>` 也没有 `Default`，doctest 报
`error[E0277]: the trait bound std::time::Instant: Instant is not satisfied`。
结论：**`now` 必须由调用方给**（`Paxos::start(.., now)`），库不猜用户时钟的当前值。core 则用「构造时的 `base` + 墙钟经过的时间」推算后续时刻——`InstantOf` 只有 `Add<Duration>`、没有 `Sub`，所以「距 deadline 还有多久」这个问题 core 根本算不出来，只能让引擎自己比较 deadline（core 每 5ms 推进一次 `Tick`）。

### 10.3 M2 实现期新增（测试基础设施）

**R9：契约套件不能跑在测试替身上。**
`openpaxos-core/tests/support.rs` 的 `MemLog` 是**故意宽松**的替身：purge 后 `entries()` 返回空（而不是报错）、`truncate_from` 不校验 `decided_idx` 就下调 `decided_idx`。拿 `StorageSuite` 去跑它只会「证明宽松实现也能通过宽松断言」——套件的价值就没了。所以参照实现单独放在 `stores/memstore`：`RwLock` 包住整份状态、先校验后生效、purged 区间读成错误、purge 不得超过 `decided_idx`。`StorageSuite` 跑的是它（`stores/memstore/tests/contract.rs`），替身保持宽松。
**第二个教训**：套件自己写错了两处断言，被 memstore 的严格校验抓出来——`purge_hides_the_prefix` 与 `reading_below_first_index_is_an_error` 都在 `decided_idx = 0` 时就 purge 到 3，而契约要求 purge 只能到已 decide 的位置。套件与实现互相纠错，这正是 L2 层的意义。

**R10：`Sim` 必须自己充当 runtime，包括执行 `Action::Respond`。**
第一版 `Sim` 里 `Action::Respond(_) => {}`，于是 `propose`/`read` 永远拿不到结果（`write` 恒返回 `None`）。引擎只**产出**回执动作，执行它的是 runtime——`Sim` 就是这里的 runtime。
**第二个必须知道的点**：回执不是提议那一刻就有的。`RespondWhen::Decided` 要等 decide，`Applied` 还要等状态机吃掉它，都需要网络往返。所以 `Sim::propose` 必须先 `execute(acts)` 再**推进轮次直到槽里有值**（`await_slot`，上限 `max_rounds() = 1000`），否则「写成功」这条路径永远测不到。

**R11：`ClusterConfig::voters` 不是装饰。**
引擎的 `is_voter` 判的是 `committed_config.voters` 这张 id→Node 表（`openpaxos-types/src/membership.rs:95`），**不是** quorum 规则里的 id 集合。`Sim` 最初图省事把 `voters` 留空（因为 `NodeOf<C>` 可能是带连接池的大结构、凭空造不出来），结果 `ClusterConfig::new` 直接返回 `QuorumError::EmptyRule`；就算绕过它，节点也不会把自己算进 quorum。修法：要求 `NodeOf<C>: Default`，用 `Default::default()` 占位。

**R12：`Sim` 的验收数据。**
10k 种子 × 5 节点 × 20% 丢包 + 1..3 轮随机延迟 + 定时器抖动：**4.83 秒**跑完（release），9992 个种子选出 leader、9722 个种子写成功，不变式 I1/I2/I3/I5 零违反。这条测试标了 `#[ignore]`：
```text
cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
```
debug 下慢几十倍，所以不进默认循环；但这意味着**CI 必须单独跑它**，否则最重的那层验证等于没做。

### 10.4 M3 实现期新增（成员变更）

M3 的四个缺陷**全部是测试逼出来的**，写代码时它们看起来都像对的。这是本项目最重要的一条方法论证据：`joint` 这种「两阶段 + 两侧都要满足」的规则，靠读代码判断对错是不可靠的。

**R13：`joint` 期间绝不能给成员变更回 `Overwritten`。**
`complete_membership` 的第一版判 `committed_config.config_id() >= goal.config_id()`，而 joint 的代次**就是**目标代次（阶梯只 +1），于是 joint 一被 decide 就回 `Ok`——比「永久挂起」更糟，因为它对调用方撒谎。正确判据是两条：**必须已经离开 joint**（`quorum` 不再是 `Joint`）**且**代次达到目标。

**R14：`joint` 被 decide 后必须立刻给新成员建 `progress` 条目。**
`progress` 表是 `start_candidacy` 按**当时代配置**的 `all_ids()` 建的。joint 的 voters 包含新成员，但表里没有它们 → `replicate_to` 对不存在的条目静默返回 → 新成员永远收不到日志 → 「新 voter 都追平」恒为假 → 集群**永久停在 joint**（双 quorum，读写都要两侧多数派，但新成员没有日志，写永远凑不够）。修法：`maybe_finish_joint` 在判追平**之前**先 `ensure_progress_for_voters()` 并逐个 `replicate_to`。

**R15：`joint → final` 的 voters 通常完全相同，早退判据不能只看 voters。**
joint 的 `voters` 是 `old ∪ new`，final 的 `voters` 也是 `old ∪ new`（只是 `quorum` 从两份规则变成一份）。第一版写的是 `if final_config.voters == committed_config.voters { return; }` —— 于是第二阶段永远不发动。判据必须是**整份配置**相等。

**R16：配置代次跃迁会让 leader 的 ballot 瞬间变成「旧代次」，必须就地重绑。**
`recv` 的过期包过滤是 `b.config_id < committed_config.config_id()` 就丢弃并回 `NotAccepted`。leader 的 ballot 是竞选时按当时代次造的；`promote_committed_config` 把 `committed_config` 提到新代次后，它发来的 `Accepted`/`AcceptSync`/`Heartbeat` **全部被对端丢弃**，`matched` 停止推进，集群在成员变更完成的那一刻失去活性。
修法**不是**放宽过滤（会让被移出集群的旧 leader 重新有效），也**不是**重新竞选（白丢一轮可用性），而是就地给当前 ballot 换 `config_id`：`Ballot` 的 `Ord`/`Eq` 刻意忽略 `config_id`（§4.1），所以换代次**不改变任何排序关系**，安全性一分未动。`promised` 与 `accepted_ballot` 同步抬高代次。

**R17：自己被移出配置时必须立刻退位。**
leader 继续坐镇但它的一票已不算数（`is_write_quorum` 只统计 `voter_ids()`），新配置下凑不够多数派，**集群再也提交不了任何写**。判据只能看 `committed_config.is_voter(&self.node_id)`：joint 期间 voters = old ∪ new 仍含我，所以不会在变更中途误退。

**R18：不在配置里的节点不得竞选——这是活性死锁的直接原因。**
只让 leader 退位（R17）不够：被移出的节点仍是 follower、选举超时照常触发，它会发 `Prepare`；`Prepare` 只看 ballot 代次，新配置的 voter 会正常回 `Promise`——这个已经在集群外的节点「当选」了。但 `can_enter_accept` 要求自己的 `progress` 条目已落盘，而 `progress` 是按 `committed_config.all_ids()` 建的、里头没有它，于是它永远进不了 `Accept`，**没人受理写**。修法：`start_candidacy` 开头判 `all_ids().contains(&self.node_id)`（用 `all_ids` 而非 `voter_ids`，learner 也不该竞选）。

**R19：`maybe_finish_joint` 需要三个触发点，缺一个就停顿。**
- `advance_decided` 末尾：joint 刚被 decide 的那一刻。
- `on_accepted` 末尾：`Accepted` 是「新 voter 后缀到了 upto」的**唯一证据**；且此时 `try_advance_decided` 可能因没有新决定而直接返回，根本不会走到 `advance_decided`。
- `on_leader_tick` 末尾：客户端停止写时 `decided_idx` 不再推进，心跳是唯一无条件周期的钩子。

**R20：`write_round_robin` 的轮询不能靠 `Option::take`。**
`let cmd = entry.take()?;` 取走后再 `entry = cmd` 是死代码 —— 第二轮 `entry` 是 `Some`，但 `cmd.take()?` 在第一次就把它取空了，实际只试一个节点。修法是按下标绕一圈（`ids[(start + offset) % len]`），并在成功后把游标移到下一个。

**R21：引擎单测直接赋值 `state.committed_config` 会掩盖 R16。**
测试若手改 `committed_config`，就绕过了 `promote_committed_config` 里的重绑逻辑，缺陷 4 完全不可见，测试还会「通过」。成员变更的测试必须走真实事件路径：`Event::Recv { msg: Message::Decide { .. } }`，并预先设 `state.accepted_ballot = ballot`（`on_decide` 有 `if accepted_ballot != ballot { return; }` 的前置检查）。

### 10.5 M4 实现期新增（网络契约与保序）

**R22：`MemNet::client(target)` 必须拒绝不存在的目标，否则「失败可观测」无法被测试。**
第一版只检查链路是否被 `cut`，目标节点根本不存在时仍返回 `Ok`，消息压进一个没人读的队列沉底。断言 `连发 8 条到不存在的节点，'send' 一次都没有报错：失败不可观测` 就是它暴露的。修法：`Wire` 增加 `live` 集合，`MemNet::new` 时 `join`（对应真实传输在 bind/listen 时被路由器知晓），`client()` 先判 `!is_live(target)` → `IoError::Transport`。
理由：`NetworkSuite` 要断言的「失败可观测」是 T1 契约（at-most-once 而非「假装成功」）的唯一可测形式。允许静默丢弃的实现会让调用方永远等不到 `ForwardToLeader`，把传输层错误伪装成活性问题。

**R23：`OrderedTransport` 的判据必须是「从消息内容读出的单调量」，不能用 seq。**
可用判据只有三个：`Prepare.round`（竞选失败才自增）、`AcceptDecide.from`（按 `ballot` 分组，leader 复制进度）、`Decide.upto`（I1 保证只增）。
**`Accepted.upto` 必须排除**：follower 被新 leader 的 `AcceptSync` 截断到 `decided_idx` 时 `accepted_idx` 会合法下降（§16.1），写进判据会在每次换届假阳性。
也不用「`AcceptSync` 必须先于 `AcceptDecide`」：runtime 队列满会丢消息（T1 允许丢弃），丢了前驱会让判据立刻假阳性；单调水位不受丢包影响。
这条与 D6（拒绝 seq）互锁：正因为没有 seq，保序检查只能从协议字段反推，也正因此它验的是协议语义而不是传输层的自证。

**R24：契约套件自己也要被测试，尤其是「它能不能抓到违规」。**
`NetworkSuite` 的四个用例都是 `assert!`，若断言写松了，宽松实现照样过。为此写了一个故意**倒序投递**的 `ReorderNet`，断言 `NetworkSuite::test_all()` 必须 panic 且信息含「必须保序」。同理 `ProtocolOrder` 用五组手工构造的水位倒退断言 `violations().len() == 1`。
依据：M2 的 `StorageSuite` 已经有这条教训（R9），网络套件的风险同样存在且更隐蔽——保序断言是一条「零违规」断言，写错方向就会永远成立。

**R25：`NetworkSuite` 需要一个「活性感知」的参照实现，而不是「只要不 cut 就算通」。**
`MemNet` 的 `Wire` 同时维护 `links`（消息队列）与 `live`（已 join 的节点）两张表，语义不同：前者是链路状态（可 `cut`/`heal`），后者是节点存在性（`join`/`leave`）。合并成一张表会让 `a_cut_link_makes_the_next_send_fail` 里的「反方向不该被影响」断言失去意义（断链与节点消失必须可区分）。

**R26：检查器必须记录「它到底看到了多少消息」，否则零违规等于零检查。**
`the_order_checker_actually_sees_the_traffic` 断言 `order.len() >= 10` 且 `link_count() == 6`（三节点全互联的有向链路数）。没有这条，任何人把 `OrderedTransport` 换回裸 `MemNet`（比如为了跑快一点），保序测试会静默通过。这是「测试的测试」，成本一行，收益是把假阴性变成编译期之外的显式失败。

---

### 10.6 M5 实现期新增（空集群自举）

`initialize` 在 §12 的表格里被列为「空集群的唯一入口」，但设计阶段只写了签名没写语义。落地时暴露出三个必须定死的点，全部有实测证据。

**R27：quorum 与成员判定必须走 `active_config()`，不是 `committed_config`。**
问题是硬的：`start_candidacy` 要求自己出现在 `committed_config.all_ids()` 里（R18，否则被移出的节点会「当选」），而空集群的 `committed_config` 是空的——按 openraft 的做法只 append 配置、不推进 `decided_idx`，这个节点**永远当不上 leader**，`initialize` 成功但集群永久不可用。
裁决来自 openraft 自己的实现：`RaftState::membership_state` 有两个成员，`committed` 与 `effective`，后者的文档原文是「the last membership log, and thus plays the role of a log entry: the last seen membership, committed or not」，而 `MembershipState` 的注释直接写「**Voting and quorum checks use only the effective membership**」（`refs/openraft/src/raft_state/membership_state/mod.rs`）；`engine_impl.rs:141`（`new_candidate`）与 `:163`（`new_pre_candidate`）都取 `effective()` 建 quorum tracker。
因此：

```rust
pub(crate) fn active_config(&self) -> &ClusterConfig<C> {
    if self.committed_config.voters.is_empty() { &self.effective_config } else { &self.committed_config }
}
```

**判据「空 voter 集」是可靠的**，因为 `ClusterConfig::with_learners` 拒绝空 voter 集（`QuorumError::EmptyRule`）：空 ⟺ 「还没有任何配置被决定」。
替换范围是全部 30 处 quorum/voter/all_ids 判定（`read_index.rs` 4 处、`prepare.rs` 5 处、`tick.rs` 4 处、`accept.rs` 2 处、`engine.rs` 2 处）。**不能替换**的五处，每处都有反例：`promote_committed_config` 自身的代次比较（用 `effective` 会让配置无法提升）、`membership.rs` 的 joint 构造来源（必须基于已决定的真相）、`note_config_entries`/`forget_config_from` 的状态维护、`recv.rs:26` 的过期代次过滤（用 `effective` 会放行旧代次消息）、`engine.rs:426` 的「被移出时退位」判据（joint 期间 voters 含 old，用它退位会误伤）。

**R28：自举必须不推进 `decided_idx`。**
两条路都被否掉：
- 本地直接置 `decided_idx = 1`：两个节点用不同成员集合自举时，各自在索引 1 上「决定」了不同的值。引擎看不到条目内容（D13），**没有任何机制能发现这个分裂**，静默永久分裂。
- 只 append、不 decide（照抄 openraft）：撞上 R27 的死锁。
采用「append + `effective_config` 生效 + 等第一次选举把它 decide 掉」。代价是自举不是「原子生效」，收益是分裂可被 Paxos 自己收敛——索引 1 上只有一条配置能赢得多数派。

**R29：`IoPurpose::Bootstrapped` 不能复用 `Appended`。**
`Appended` 的回执是「推进 `self_durable` → 可能触发 `try_advance_decided`」，而自举时 `progress` 表还不存在、也不该有任何 quorum 计算；复用它会在 `on_appended_durable` 里走到 `ack_target` 与 `try_advance_decided`（两者都假定 leader 已建立）。独立 purpose 的 handler 只做一件事：把索引 1 告诉调用方。同理**不能复用 `Decided`**——那会推进 `decided_idx`，正是 R28 禁止的。
`rollback` 必须把 `Bootstrapped` 与 `Truncated`/`Adopted`/`Decided` 归为一组（都是整份水位回滚），并且**必须一并回滚 `effective_config`**：只回 `last_config` 会让内存保留一个从未落盘的配置，而它在启动窗口里正是 `active_config()` 的依据——回滚后它还在，节点会为一个不存在的成员集合竞选。

**R30：自举的错误类型必须与 `ClientWriteError` 分开，而 `Responder` 的错误参数必须能变。**
`ForwardToLeader` / `Timeout` 在自举时是不可能的（没有 leader 可去，也没有「可能已提交」的模糊地带），硬塞进去会逼调用方为死分支写代码。新增 `InitializeError { LogNotEmpty, NotAMember, EmptyConfig, Shutdown }`。
三个变体的区分是**运维语义**而不是形式完整：`LogNotEmpty` 重试无用（要清数据），`NotAMember` 改配置即可修好，`EmptyConfig` 是调用方 bug。合并成 `Busy` 会让三种完全不同的处置变成同一个。
`Responder<T>` 原本把错误写死为 `RespondError`，为它加第二个类型参数时踩到两条 Rust 约束：
1. `impl<T, E: Unsent> Drop for Responder<T, E>` 报 `error[E0367]: Drop impl requires 'E: Unsent' but the struct it is implemented for does not` —— **`Drop` 不能带结构体没有的约束**。解法是把 `unsent: fn() -> E` 存进字段，`Drop` 无 bound。
2. `send` 若与 `new` 同在 `E: Unsent` 的 impl 块，则 `Responder<_, InitializeError>` 在 `InitializeError` 未实现 `Unsent` 时连 `send` 都调不到（`error[E0599]`）。必须给 `send` 单独一个 `impl<T, E>`。
默认参数 `E = RespondError` 保证 14 处既有 `Responder::new` 调用点零改动。

**R31：joint 已写入日志但未 decide 时也必须拒绝新的成员变更。**
原判据只查 `committed_config` 是不是 joint。反例：joint 写进日志、还没 decide 时 `committed_config` 仍是旧配置，于是第二次变更被放行，两条 joint 同时在途，`last_config` 被后一条覆盖，前一次变更永久卡住。openraft 用 `MembershipState::ensure_committed()` 挡住（`next_membership` 首行）。
判据改为 `effective_config` **或** `committed_config` 任一为 joint 就拒绝。
这条测试第一版是**假阳性**：goal 与旧配置相同时 `joint_transition` 因「没有变化」早退 `None`，拒绝来自另一条分支。构造负向测试必须确认命中目标分支——把 guard 临时删掉后测试必须 FAIL，这是唯一的判据。

**R32：leader 必须把自己报成 leader，`View::leader` 不能只读 `peer_leader`。**
`View::of` 原先只取 `engine.peer_leader`，而该字段只在**收到** `AcceptSync`/`AcceptDecide` 时写入——leader 从不给自己发 leader 消息，所以 leader 自身上 `is_leader() == true` 与 `view().leader == None` 同时成立。按「先读 `view().leader`，为 `None` 就放弃转发」写代码的调用方，会在真 leader 上拿到 `None`。修法：`accepting` 为真时 `leader = Some(engine.node_id)`。
测试 `leader_reports_itself_in_view`（`openpaxos-runtime/tests/facade.rs`）先被确认能 FAIL（`left: None, right: Some(3)`）再被修好——这个缺陷在没有该测试时对所有既有测试都是不可见的。

**R33：`build_snapshot` 必须返回 `+ 'static` 的 future，因此不能写成 `async fn`。**
引擎要让建快照**与 `apply` 并发**（快照可能耗时几百毫秒，阻塞 apply 会拖死写入延迟）。`async fn build_snapshot(&mut self)` 展开出的 future 借用 `&mut self`，无法并发，编译报 `error[E0477]: the type 'impl Future<Output = Result<Snapshot<Kv, u64>, IoError>>' does not fulfill the required lifetime / note: type must satisfy the static lifetime`。所以它必须是显式 `fn ... -> impl Future<...> + Send + 'static`，实现方在函数体内先把数据取出到拥有所有权的局部变量，再 `std::future::ready(..)`。
原 `docs/API.md` §4 的类型签名漏了 `+ 'static`，导致外部实现者照抄 `async fn` 时立刻撞坑——这个错误在库内部是发现不了的（`stores/memstore` 是手写的，不是照文档写的）。**这是「文档必须逐字等于 trait 定义」的第 7 次验证**（前六次见 R1、R5、R12、R19、R24、R29）。

---

## 11. 关键决策表

| # | 决策 | 备选 | 理由（证据） | 代价 |
|---|---|---|---|---|
| D1 | Engine 与 Runtime 分离，Engine 为纯函数 | 单一 `async` 主循环（早期 openraft / 多数教学实现） | 引擎可无 I/O 测试；确定性模拟只需替换 runtime（`openraft/src/docs/components/engine-runtime.md`） | 多一层 `Event`/`Action` 定义与转换 |
| D2 | Engine 独立成 crate | 同 crate 内 `pub(crate) mod`（openraft 做法） | 用 Cargo 依赖图强制"引擎不碰 I/O"，编译期而非纪律 | 多一个 crate |
| D3 | 单 `accepted_ballot` + 新 leader 重写后缀 | per-entry ballot（经典 Multi-Paxos） | 状态极简、`sync` 单事务；OmniPaxos 生产验证（`omnipaxos/src/util.rs:131`、`internal_storage.rs:313`） | 新 leader 上任需重写未决定后缀；长后缀需背压 |
| D4 | 存储用**原子批** `write(LogBatch)` | 四个独立方法（openraft `append/truncate/purge/save_vote`） | Paxos 的 sync 必须原子，否则崩溃留下未定义中间态 | 用户实现 `write_atomically` 的负担略高 |
| D5 | 网络是单向 `send`，不是 RPC | openraft `RaftNetworkV2` 五方法 RPC | Paxos 消息无请求-响应配对，RPC 会引入无用的请求表 | 用户自行处理重连 |
| D6 | 无 sequence number，改由传输契约 T1 保序 | 每条消息带 `Seq{session,counter}`（OmniPaxos） | 少一整类乱序边界与重传状态机；TCP/QUIC 天然满足 | 不支持 datagram；演进路径需加 seq |
| D7 | 不做 `AsyncRuntime` 泛型化，只留 `Clock` | openraft 的 `AsyncRuntime` + 4 个 rt crate | 只有 1 个 task，泛型化收益不抵成本；模拟器靠注入 Clock 即可 | 不支持 monoio 等 thread-per-core |
| D8 | `Entry` 由库定义 | 用户实现 `RaftEntry`（openraft） | Paxos entry 需携带 accepted 元信息，用户自定义会破不变式 | 不能在 entry 上加业务元信息（放进 Cmd） |
| D9 | 成员变更用 learner + joint 两阶段 | StopSign 停旧集群再起新实例（OmniPaxos） | 变更期间可继续写；不需要用户重启实例 | 需要 learner 角色与 catch-up 复制，复杂度更高 |
| D10 | 三游标 IO 进度 | 单一 `committed` 标量 | 流水线下 `accepted > decided`，必须能表达"已提交未落盘" | 4 条通道 × 3 游标的状态维护 |
| D11 | 线性读用 read-quorum 探测 | BLE 心跳直接当 lease | 读 quorum 可与写 quorum 配置不同，且 BLE 状态不属于引擎；探测带 `promised` 才能证明"我仍是最新" | 多一次往返（M2 才做；M1 只提供本地读） |
| D12 | `client_write` 在 **apply 后**应答 | decide 即应答（更快） | 保证写后读；与 openraft 的 `apply` 回执契约一致 | 写延迟含一次状态机往返；需要 `client_write_ff` / `RespondWhen::Decided` 逃生门 |
| D13 | 引擎不持有日志 **payload 与快照数据**，但**持有成员配置**（§4.2.1） | 引擎内 `LogCache` + `Snapshot<C>` / 引擎连配置也不持有（原写法，会算不出 quorum） | 快照类型归 SM，放进引擎会引入无关泛型；Sim 要能廉价复制引擎；而 quorum 判定是引擎的核心职责，配置必须在内 | 日志读取多一次 `Reader` 调用（已有批量接口，成本可忽略）；配置需在 `LogStore::write` 时同步维护 `last_config` 才能重启重建 |

---

## 12. 自审：可能的反对意见

1. **「D3 单 accepted_ballot 会导致新 leader 必须重写 suffix，吞吐抖动」**——真实。缓解：`max_uncommitted_suffix` 背压 + Sync 阶段批量写（一次原子批写完整个后缀）。若将来测出抖动不可接受，可迁移到 per-entry ballot，但那是 `LogBatch` 与 `state` 的局部改动，不动 Engine/Runtime 分层。这条已写进 §4.3，不隐藏。

2. **「D6 去掉 seq 是不是偷懒」**——不是省事，是把它变成一个**可测试的 runtime 契约**：契约被 `OrderedTransport` 与 `NetworkSuite` 覆盖，若违反则测试失败，而不会在生产里变成一条难以复现的数据损坏。同时保留明确演进路径。

3. **「D8 收窄 Entry 会限制使用者」**——会。但 openraft 放开 `RaftEntry` 的动机（用户自定义 entry 元信息、兼容历史日志格式）在 Paxos 场景下由 `Cmd` 完全覆盖。若真有需求，加一个 `Entry::Opaque(Bytes)` 变体即可，不需要泛型化。

4. **「learner + joint 是否过度设计」**——不是。没有 learner，新节点上线会直接参与 quorum 而拖慢提交；没有 joint，配置变更期间存在两个不相交 quorum 的窗口，直接违反安全性。这两项是**正确性必需**，不是特性。

5. **「crate 拆几个」——已定为 7 个可发布 crate**（§3 的表）：`openpaxos`（门面）/ `types` / `engine` / `core` / `runtime` / `testing` / `memstore`，再加一个非发布目录 `examples/*`。拆分的唯一硬收益是 D2：`openpaxos-engine` 的依赖列表里只有 `-types`，于是「引擎不碰 I/O」由 Cargo 强制而非 code review。其余拆分（`runtime`、`testing`、`memstore`）是「使用者不该被迫依赖 tokio / 测试工具 / 内存实现」的自然结果。原文的「四个 crate」「6 个」「`rt-tokio`」都是实现前的笔误，已统一到实际结构。

6. **未验证的假设**（必须由 POC 验证，不能当成结论）：
   - 单任务 `FuturesUnordered` 在 5 节点、批量 128 条、1KB payload 下能达到 >50k writes/s。openraft 宣称单写 33k、批量 5.6M（README），但那是 Raft 路径，Paxos 多一次 Prepare/Sync。**M2 必须实测**，不实测就不写进 README。
   - 「suffix 通常很短」依赖于 decided 及时推进。需在 Sim 与真实负载下测后缀长度分布。

---

## 13. 里程碑与验收标准

| 里程碑 | 内容 | 可验证的完成标准 |
|---|---|---|
| **M0** 骨架 | workspace 骨架：`openpaxos-types` / `openpaxos-engine` / `openpaxos-core` / `openpaxos-runtime` / `openpaxos`（门面）五个 crate（`testing`/`memstore` 随 M2 加入，总共 7 个，见 §3）；`types` 全部类型、`Config` 默认值、`declare_paxos_types!` | `cargo test --workspace` 通过（含 doctest）；`cargo doc` 无 warning；`--no-default-features` 可编译；`openpaxos-engine` 的 `Cargo.toml` 里 `[dependencies]` 只有 `openpaxos-types` |
| **M1** 单配置共识 | engine 全状态机、core 单任务运行时、memstore、`examples/kv-mem` 单机 + 3 节点 | 3 节点进程内跑通 propose/decide；kill leader 后 5s 内选出新 leader 且不丢已 decide 数据；L1 测试覆盖每个 handler |
| **M2** 健壮性 | 快照、日志压缩、`StorageSuite`、`Sim`（分区/崩溃）、read-index | Sim 跑 10k 种子 × 5 节点 × 20% 丢包无不变式违反；`cargo test` 中 Sim 部分 <60s |
| **M3** 成员变更 | learner、catch-up、joint 两阶段、`change_membership` | Sim 中 3→5、5→3、替换 leader、变更中途崩溃全部通过；变更期间写不停顿（无超过 election_timeout 的写入失败） |
| **M4** 生产化 | metrics/tracing、真 TCP 网络实现、`examples/kv-http`、benchmark、`no_std` 探测 | 单写/批量吞吐实测并写入 README；`cargo deny` 通过；4 小时 soak 无内存增长 |

**M1 之前不写 README 的性能数字**，不写"生产可用"。

---

## 14. 文件树（落地骨架）

```
openpaxos/
├── Cargo.toml                       # [workspace] resolver=3
├── rust-toolchain.toml              # channel = stable, MSRV 1.85
├── deny.toml
├── docs/{DESIGN,PROTOCOL,API}.md
├── openpaxos-types/
│   └── src/
│       ├── lib.rs
│       ├── type_config.rs           # PaxosTypeConfig, declare_paxos_types!
│       ├── id.rs                    # LogIndex, Ballot<N>, LogIoId, Term
│       ├── entry.rs                 # Entry, StoredEntry, LogBatch, LogState
│       ├── message.rs               # Message 全枚举 + serde
│       ├── quorum/{mod,majority,explicit,joint}.rs   # 无 flexible（§8 已否决）
│       ├── trait_{log_store,state_machine,network}.rs
│       └── primitives/{clock,watch,responder}.rs
├── openpaxos-engine/
│   └── src/
│       ├── lib.rs
│       ├── engine.rs                # Engine::handle
│       ├── event.rs  action.rs
│       ├── state/{mod,node,progress,log_cache}.rs
│       ├── mode.rs
│       └── handler/{propose,prepare,accept,io_done,bootstrap,membership,read_index,recv,snapshot,tick}.rs
│       └── state/{mod,progress}.rs
├── openpaxos-core/
│   └── src/{lib.rs,core.rs,io.rs}
├── openpaxos-runtime/src/lib.rs       # Paxos 门面实现
├── openpaxos/src/lib.rs               # 只有重新导出与 crate 文档
├── openpaxos-testing/
│   └── src/{lib.rs,storage.rs,network.rs,sim.rs}
├── stores/memstore/src/lib.rs
└── examples/kv-mem/                   # kv-http 仍是待办
```

单元测试位置遵守项目准则：**只放在各 crate 的 `tests/` 或模块内 `#[cfg(test)] mod`，不写进核心实现文件**。`openpaxos-engine/tests/` 按 handler 分文件。

---

## 15. 启动与崩溃恢复（不可留给实现者自由发挥）

这是设计里最容易出错的环节，因为「已 applied 但 decided 标记未落盘」是**正常且合法**的中间态：`Action::Log{decided_idx}` 与 `Action::Sm{Apply}` 是两类独立动作（§5.1），后者不等待前者 flush。

启动序列必须严格按下列顺序，且每步都有断言：

```
1. log_state   = LogStore::state()          // { promised, accepted_ballot, accepted_idx, decided_idx, first_index, last_index }
2. applied     = StateMachine::applied_state()  // { last_applied, last_snapshot, cluster_config }
3. 断言恒等式 I6：applied.last_applied <= max(accepted_idx, last_snapshot)
4. decided_idx := max(log_state.decided_idx, applied.last_applied, last_snapshot)
5. 若 decided_idx > log_state.decided_idx → Action::Log{ decided_idx }   // 把落后标记追上，此刻才算干净
6. 若 log_state.first_index > applied.last_applied + 1
      → 日志下界越过了状态机的连续点：数据缺口，拒绝启动（返回 Fatal）
      // 原写法附带的 `last_snapshot < applied.last_applied` 是冗余的：last_snapshot 已计入
      // applied.last_applied（装快照使两者相等），该子句恒假，等于没有检查。
7. accepted_idx := max(log_state.accepted_idx, applied.last_applied)
8. 若 accepted_idx > decided_idx → 进入 Follower 并把 (decided_idx, accepted_idx] 视为待同步后缀
9. 否则进入 Follower，等待 Prepare/Sync
```

三条必须写进代码断言的理由：

- **I6（`applied ⊆ decided`）**：apply 只可能发生在 decide 之后（`Action::Sm` 只在 decide 后生成），因此反向不成立就是逻辑错误或存储损坏。崩溃后 `decided` 标记可能落后于 apply，但绝不可能超前。
- **步骤 5 的必要性**：若不补齐，引擎会认为自己还能重新 decide `[log.decided, applied.last_applied]` 这段——对一个已经 apply 到业务状态机的区间做第二次 decide，若值相同则只是浪费，若值不同则是静默的数据不一致。补齐是幂等且零成本的。
- **步骤 6 的必要性**：`first_index` 已推进到 `applied+2` 之外意味着 `purge_upto` 在快照持久化之前就被执行了——这是 §7.1 明确禁止的顺序。此时唯一正确的行为是拒绝启动，而不是猜一个空状态机（那会永久丢数据）。openraft 的 `StorageHelper::get_initial_state` 处理同一种矛盾（`openraft/src/storage/v2/raft_log_storage.rs:76` 的注释：last persistent snapshot 领先时把它装上），我们的差异只是把决定权交回引擎并允许直接失败。

**这条序列必须在 `StorageSuite` 里被逐一断言**：套件提供 `crash_and_restart()`，它保存当前 `LogStore + StateMachine` 并丢弃内存态，然后用上表逐步验证。这样任何实现方都不必自己推理崩溃语义。

## 16. 未决问题（实现前必须定）

1. ~~`Responder` 的形态~~ **已定**：用具体类型 `Responder<T> { tx: oneshot::Sender<Result<T, RespondError>> }`，不做 `type Responder<T>: Responder<C,T>` 关联类型。理由：回执只有三种 `WriteResult` / `ReadState` / `()`，关联类型带来的是样板而非灵活性；且 Sim 需要直接构造与 `take` 出 responder 单独 await（它含 `oneshot::Sender`，不能 `Eq`，见 §5.2 —— 早期版本误写「让 `assert_eq!` 成为可能」，已修正）。`Drop` 必须发 `Err(RespondError::Dropped)`（`Responder` 只用 `C`-无关的 `RespondError`，理由见 API §8）——openraft 的坑（不调 responder 则客户端永久挂起）由此在类型层面消除。
2. ~~`LogCache` 的边界~~ **已定（D13）**：引擎不持有日志 payload 字节与业务快照数据；但**持有成员配置**（§4.2.1），因为它要算 quorum。
3. ~~快照与日志压缩的交互~~ **已定但有修正**（§16.1）。
4. ~~`Config` 是否要 `clap` feature~~ **已定**：不做，YAGNI。

### 16.1 快照安装不得下调 `decided_idx`（P0 修正）

原设计写「丢弃 `(snapshot.last_index, accepted_idx]` 后缀并置 `decided_idx = snapshot.last_index`」，这在 `decided_idx > snapshot.last_index` 时**会丢掉已 decide 的值**。这是真实漏洞，必须修。

**规则**：

1. 收到 `InstallSnapshot { last_index }` 时，若 `last_index < decided_idx` → **拒绝**（`Fatal` 或忽略该快照，不发 `Accepted`）。理由：快照比本地已 decide 的前缀短，它就不可能是权威的；接受它等于把 decided 往回拨。
2. 若 `decided_idx <= last_index < accepted_idx` → 接受快照，截断 `(last_index, accepted_idx]`，置 `accepted_idx = last_index`。
3. 若 `last_index >= accepted_idx` → 全盘接受，`accepted_idx = decided_idx = last_index`。

拒绝条件不是「保守」，而是不变式 `decided_idx <= accepted_idx` 的硬要求：若接受 `last_index < decided_idx`，我们会同时得到 `accepted_idx = last_index < decided_idx`，直接违反 I3。

> **I10（修正）**：安装快照必须满足 `snapshot.last_index >= decided_idx`，否则拒绝。安装后 `accepted_idx = decided_idx = snapshot.last_index`、`accepted_ballot = leader_ballot`，随后由 `AcceptSync` 重同步。

配套证据：OmniPaxos 的 `update_decided_idx_and_get_accepted_idx`（`omnipaxos/src/sequence_paxos/follower.rs:142-158`）就是拒绝 decided 回退的形状（`if new_decided_idx <= self.internal_storage.get_decided_idx() { return None; }`）；我们要求更严：**断言 + Fatal**，而不是静默忽略。

`Sim` 场景：`install_stale_snapshot`（decided=100、快照 last=50，断言被拒且 decided 不变）、`install_snapshot_equals_decided`（边界）、`install_snapshot_ahead`（正常）。

### 16.2 配置生效点（P0 修正）

必须定死「quorum 规则何时切换」，否则 joint 的安全论证不成立：

| 阶段 | 用什么规则 | 依据 |
|---|---|---|
| 配置 entry 已 propose 但未写入日志 | `committed_config` | `inflight_config` 不参与 quorum |
| 配置 entry 已写入日志（本地 accepted）但未 decide | `committed_config` | 未 decide 的配置不得影响 quorum 判定，否则会得到「新配置 quorum 决定、旧配置节点不知情」的值 |
| 配置 entry 被 decide，内容是 joint | **`Joint{old, new}`** | 一旦 decide 就必须立刻切换，不能等 apply |
| 新配置 entry 被 decide | `new` | 同上 |

「被 decide」的定义：本地 `decided_idx >= config_entry.index`。引擎在推进 `decided_idx` 的同一个 handler 里同步更新 `committed_config` 与 `effective_config`，**不等状态机回传**（§4.2.1 的 `last_config` 就是为此存在的）。

follower 一侧：接受 `Entry::Config` 时只更新 `effective_config`（用于 server state 与下一阶段的预期），**不**更新 `committed_config`。

### 16.3 `truncate_from` 的合法边界（修正写反的条件）

合法：`truncate_from >= decided_idx + 1`（可以等于 `decided_idx+1`，即截断整个未决定后缀）。
非法：`truncate_from <= decided_idx`。原 §9.2 写的「`truncate_from <= decided+1` 被拒」把合法边界拒掉了，已修正。


---

### 16.4 §7.4 快照路径与 §16.1 的冲突（本轮最后发现，必须记下）

§7.4 写「`Action::Log { decided_idx: Some(last) }`」把 follower 的 decided 推到快照水位，§16.1 写「`snapshot.last_index < decided_idx` 就拒绝」。两者只有在 **`last >= decided_idx`** 时才自洽——正是 §16.1 的拒绝条件。所以 §7.4 的步骤序列必须补一句前置检查：

```
收到 InstallSnapshot{ last } 时：
  if last < decided_idx { 回 NotAccepted{ reason: StaleSnapshot } ; return }   // 不装、不改日志
```

`NotAccepted` 加一个 `reason` 字段（`StaleSnapshot` / `BallotTooLow`），leader 收到 `StaleSnapshot` 时把该 follower 标记为「decided 已超越我给的快照 → 改用普通 AcceptSync」。没有这个 reason，leader 无法区分「follower 拒绝是因为我 ballot 低」还是「我的快照太旧」，会陷入重发同一份快照的死循环。

## 17. 剩余 P2 项的决定（本轮一并关闭，不留「实现时再说」）

| 项 | 决定 | 理由 |
|---|---|---|
| 选举定时器语义 | 只有 `Prepare`/`Promise`/`AcceptSync`/`AcceptDecide`/`Accepted`/`Decide`/`Heartbeat` **任一**入站消息重置 `election_timeout`；`NotAccepted` 与 `InstallSnapshot` **不**重置 | 前者表示「有人比我 ballot 高」，重置能避免无谓自增；后者不代表 leader 活着的证据（分区节点也能收到旧 leader 的快照）。心跳与复制**同通道**（复制流本身就是心跳），不设独立心跳消息——`Heartbeat` 保留只用于 leader 空闲且无同步任务时的保活 |
| `priority` 是否触发 step-down | **不**。高 priority 节点上线不会让现任 leader 主动退位，只在自己发起 Prepare 时因 ballot 更高而赢 | 主动退位需要额外一轮选举，期间不可写；而且「因运维改配置就掉 leader」在生产里是事故而不是特性。要平滑切主用 `transfer_leader`（M4） |
| 追赶路径的完整协议 | 已写明（§7.4）：`Progress.next_index < leader.first_index` ⇒ 转 `Snapshotting` 状态，只发 `InstallSnapshot`，`Accepted` 回来才恢复普通复制 | 原文只说「要支持」是缺口，补在 §7.4 |
| `build_snapshot` 阻塞 apply | 契约与 `Busy` 拒绝路径已写明（§7.3） | 见 §7.3 |
| 背压 | 三个独立闸门：`max_pending_requests`（`Propose` 的 respond 积压 → `Err(Busy)`）、`max_uncommitted_suffix`（accepted - decided → 停止受理新写）、`api_channel_size`（入口 mpsc 满 → `send` 侧 await，天然反压） | 原文只覆盖第二个；三者对应三种不同的积压来源（客户端、协议、传输），缺一不可 |
| `Message::ConfigChange` | **删除**。配置只通过 `Entry::Config` 表达 | 两套表示必然漂移：一条在消息里、一条在日志里，谁来保证它们一致？没有第二条通道就没有不一致 |
| `Explicit` quorum | M3 才实现（`Majority`/`Joint` 先行） | 成员变更必须 `Joint`，`Majority` 覆盖绝大多数部署；`Explicit` 是「按机架定制」的少数场景，先不写就没成本 |
| `Config` 的未实现字段 | 全部删除，等有实现再回来加字段 | YAGNI：一个读不到、改不了、文档里还存在的字段，只会让使用者以为它有用 |
