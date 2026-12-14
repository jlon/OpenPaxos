# OpenPaxos 协议与安全论证

本文是 [DESIGN.md](DESIGN.md) 的配套：把「为什么某些做法安全、某些不能做」写成可被逐条反驳的论证，并把每条论证对应到实现里必须被断言的不变式与测试。

所有论证假定：**read quorum 与 write quorum 必然相交**（§2 给出构造期校验）。非拜占庭模型：节点只会崩溃/停滞/分区，不会撒谎。

---

## 1. 术语

| 符号 | 含义 |
|---|---|
| `promised_i` | 节点 i 持久化的承诺 ballot，单调不回退 |
| `acc_ballot_i` | 节点 i 日志后缀 `[decided_i+1, acc_idx_i]` 的接受轮次 |
| `acc_idx_i` | 节点 i 已持久化接受的最大索引 |
| `D` | 已决定的索引集合，`D = [0, decided]` 为前缀 |
| `W` | write quorum，`R` | read quorum |

---

## 2. 前置条件：仲裁相交

**要求 Q1**：∀ 配置 `c`，`c.read` 与 `c.write` 中任意两个集合相交非空。

这不是可选优化。Paxos 的第 1 阶段只需接触 read quorum，第 2 阶段只需 write quorum ack；如果二者可以不相交，新 leader 可能在一个完全没有见过已 decide 值的集合上取得承诺，进而覆盖已 decide 的日志。

**逐条说明三种 `QuorumRule` 为什么满足 Q1**（Q1 施加在 `BothQuorums { read, write }` 这一对上，见 DESIGN §8）：

- `Majority(n)`：读与写都是 `floor(n/2)+1`，任意两个子集必相交——因为 `2·(floor(n/2)+1) > n`。**可静态证明**，故 `intersects_with` 直接返回 `Some(true)`，不必枚举子集。
- `Explicit { ids, quorum_size }`：同一 `ids` 上的两条规则相交 ⟺ `read.quorum_size + write.quorum_size > |ids|`。这个条件是**充要**的：取最小的两个子集（各 `quorum_size` 个），它们不相交要求 `|ids| >= rw + ww`。`validate()` 直接判这个不等式；`ids` 不同则退化为 `None`（证不出 → fail-closed 拒绝）。
- `Joint(old, new)`：`is_read_quorum(ids) = old.is_read_quorum(ids) && new.is_read_quorum(ids)`，写同理。设 `R` 是 joint 的 read quorum，则 `R` **同时**是 `old` 与 `new` 的 read quorum；设 `W` 是 joint 的 write quorum，则 `W` 同时是 `old` 与 `new` 的 write quorum。取 `old` 套用 Q1：`R` 是 old 的 read quorum、`W` 是 old 的 write quorum ⇒ `R ∩ W ≠ ∅`。∎
  **这条成立只因为实现用 `&&`**：若误写成 `||`，`R` 可能只满足 `old`、`W` 只满足 `new`，此时 `R = old.read`、`W = new.write` 完全可以不相交，joint 的安全性立刻消失。所以 `&&` 不是风格选择，是上面这段证明的**前提**，必须由 `QuorumSuite` 的 `joint_no_union` 用例钉住（构造 `R` 只满足 old、`W` 只满足 new，断言二者都不是 joint quorum）。

**`Flexible{read_size, write_size}` 这个形状不进 API**。OmniPaxos 用两个数字表达它（`omnipaxos/src/util.rs:419` 的 `FlexibleQuorum { read_quorum_size, write_quorum_size }`），但两个数字只约束**基数**、不约束**成员**：`read_size=2, write_size=2, n=5` 时完全可能选出 `R={1,2}`、`W={3,4}`，二者不相交，安全的证明基础直接消失。要表达「小读集 + 大写集」的诉求，用 `Explicit` 把成员写死即可——同样的效果，且可静态校验。

**测试**：`openpaxos-testing` 的 `QuorumSuite` 对 `Majority/Explicit/Joint` 跑 `validate()`；对恶意配置（如 n=5，`read = Explicit({1,2}, 1)`、`write = Explicit({3,4}, 1)`，两者 `ids` 不同且交集为空）断言 `validate()` 返回 `Err` 而不是 `Ok`。这个用例专门守 `intersects_with` 的 `None` 分支：**证不出相交就必须拒绝**，不允许默认通过。

---

## 3. 安全性论证

### 3.1 引理 L1（承诺单调）

若节点 i 持久化了 `promised_i = b`，则此后 i 发出的任何 `Promise` 的 ballot `b' >= b`，且 i 不会对 `ballot < b` 的消息回 `Accepted`。

**依据**：`promised` 只通过三条路径更新，且三条都先落盘再对外表现：

1. 收到更高 ballot 的 `Prepare` 并决定接受（`omnipaxos/src/sequence_paxos/follower.rs:16-23`：先 `flush_batch()` 刷掉未落盘的后缀，再 `set_promise(prep.n)`，因为旧后缀的接受轮次低于新承诺，若不刷掉就会在重启后变成「已承诺较高的同时保留旧 ballot 后缀」的矛盾状态）；
2. 自己当选 leader 时把自己置为 `promised = 自己的 ballot`（`omnipaxos/src/sequence_paxos/leader.rs:28`）；
3. 观察到更高 ballot 的消息（`NotAccepted`、`Promise` 等）——**这条是最容易漏的**。openraft 用 `Notification::HigherVote` 统一处理（`openraft/src/core/notification.rs`），OmniPaxos 在 `update_leader()`（`omnipaxos/src/ballot_leader_election.rs:238-244`）把 `max(heartbeat_replies.ballot)` 提到 `self.leader` 上。

注意 OmniPaxos 的第 3 条只更新**选举用**的 leader 视图，不落盘 `promised`；这与它「BLE 与 Paxos 分离」的架构一致，但代价是：如果一个节点只通过心跳看到更高 ballot（从未收到 Prepare），它的 `promised` 仍是旧的——这在 OmniPaxos 里安全（因为 Prepare 阶段会重新承诺），但意味着「`promised` 单调」是**持久字段的单调**，而不是「节点观察到的最高 ballot 单调」。实现时必须区分这两个概念，否则会写出「把选举观察写入 promised」的错误优化（它无害但也无用，却会引入额外的写放大）。

**实现断言**：
```rust
// 只在【写入 LogBatch 的 promised】处断言，不要拿选举阶段的观察值来断言。
debug_assert!(batch.promised.is_none() || batch.promised.unwrap() >= self.state.promised);
```

### 3.2 引理 L2（Accepted 蕴含持久）

节点 i 发送 `Accepted{n: b, idx: k}` 时，`[decided_i+1, k]` 的后缀已持久化且 `acc_ballot_i == b`。

**依据**：三段游标（DESIGN §6）中，`Accepted` 的发送条件被硬编码为 `log.flushed.upto >= k && acc_ballot_i == b`。

**为什么必须**：leader 一旦收到 write quorum 的 `Accepted{k}` 就 decide `k`。若某个 ack 来自未落盘的内存状态，该节点崩溃重启后后缀消失，已 decide 的值在任意 read quorum 上可能不可见 → 被后来的 leader 覆盖。

**测试**：`Sim` 的崩溃注入在 `write` 的 future 返回**之前**丢弃状态（模拟「已回 ack 但未落盘」的镜像场景：只在协议层违规时才可能发生），断言 L2 被违反时不变式 I2 触发。

> 本引理与 §3.2b 是同一枚硬币的两面：L2 约束 follower（未落盘不得 ack），L2b 约束 leader（未落盘不得自算一票）。两者都失效时不会立刻出错，只会在「恰好在 decide 后崩塌」时丢数据，因此必须用注入测试而非 code review 保证。

### 3.2b 引理 L2b（leader 未落盘时不得计入 write quorum）

leader `L` 广播 `AcceptDecide{k}` 后，即使已收到其他 voter 的 `Accepted{k}` 达到 `write-1`，也**不得**把自身计入 write quorum 来 decide，除非 `L.log.flushed >= k`。

**反例（说明为何这不是保守，而是必需）**：n=3，`W = {L, F1}`。

1. `L` 在内存中接受了 `k → v`，`LogBatch` 尚未落盘，立即广播 `AcceptDecide`。
2. `F1` 已幂等接受并**落盘** `k → v, acc_ballot = b`，回 `Accepted{k}`。
3. `L` 把自身算作 write quorum 的一员 → decide `k` → 应答客户端。
4. `L` 掉电重启，内存后缀全丢（它确实从未落盘）。此时持久状态：`F1` 有 `k→v`，`L`、`F2` 无。
5. `L` 以 `round = b+1` 发起 Prepare。read quorum 取 `R = {L, F2}`（合法，`R` 是 2 个）。
6. `R` 中无人携带 `k→v`（`F1` 不在 `R` 里）→ `L` 得到 `acc_ballot = default`，于是自由地在 `k` 处提出新值 → **覆盖已 decide 的 `v`**。

定理 T1 的证明依赖「W 中每个节点已持久」，此反例直接违反该前提。因此：

> **I4b**：leader 对自身进度的记账必须区分 `self.submitted`（决定能否广播）与 `self.flushed`（决定能否计入 quorum），二者不可合并。

实现：`Progress` 持有 `self_submitted: LogIndex` 与 `self_durable: LogIndex` 两个字段，`is_chosen(idx)` 用 `self_durable`。OmniPaxos 在 `LeaderState::set_accepted_idx(self.pid, metadata.accepted_idx)` 之前先走 `append_entry_with_batching()`，其返回的 `AcceptedMetaData` 来自**已写入**的存储（`omnipaxos/src/sequence_paxos/leader.rs:110-122`），因此它恰好避开了这个反例；我们必须在文档与断言里把这个隐式依赖显式化。

**测试**：`Sim` 场景 `leader_crash_before_flush`——在 `Action::Log` 的 future 完成前丢弃 leader 状态（模拟掉电），断言即便已收到 `write-1` 个 `Accepted`，也不得 decide；且重启后已 decide 前缀不变。

### 3.3 引理 L3（Sync 之后后缀轮次一致）

新 leader 在 Prepare 收到 read quorum 的 Promise 后，按 `(accepted_ballot, accepted_idx)` 的字典序选出最权威的那个节点 `j`（ballot 高者胜，同 ballot 才比长度），把自身的 accepted 后缀改写成 `j` 的后缀，并把 `acc_ballot` 设为**自己的 ballot** `b_new`，随后才进入 Accept 阶段。

`j` 的后缀怎么过来：leader 先比 `j.accepted_idx` 与自己的 `decided_idx`，若 `j.accepted_idx > 我的 decided_idx` 则发 `FetchLog { from: 我的 decided_idx + 1, upto: j.accepted_idx }`，`j` 回 `LogSuffix { from, entries }`，leader 用一次原子写 `LogBatch { truncate_from: from, append: entries, accepted_ballot: b_new }` 落地。`decided_idx` 取 `max(自身, max{Promise.decided_idx})`（T2）。

**为什么必须搬 accepted 后缀而不是只搬 decided 前缀**（这条曾被我写错）：设 leader `L₀` 在 `b₀` 下让写 quorum `W` 持久化 `k → v`（值已被选出），随后在发出 `Decide` 前崩溃，且 `Decide` 全部丢失。此时 `W` 中节点的 `accepted_idx >= k` 但 `decided_idx < k`，而唯一知道 `decided_idx = k` 的 `L₀` 已消失。若新 leader 只取 `max{decided_idx}`，就会认为 `k` 未决定并在 `k` 处写入新值，抹掉已选出的 `v`——直接违反 T1。因此权威日志必须取 accepted 层，`argmax` 也必须比较 `(accepted_ballot, accepted_idx)` 而不只是长度。

**结论**：进入 Accept 阶段后，leader 的后缀 `[decided+1, acc_idx]` 与 `acc_ballot = b_new` 一致；follower 只在 `accsync` 之后把 `acc_ballot` 设为 `b_new`。因此任意时刻「同一 ballot 下的后缀」在参与者之间是一致的。

**依据（含差异）**：`omnipaxos/src/sequence_paxos/leader.rs:257-280` 的 `handle_majority_promises()` 做同样的转换（`sync_log` → 追加 buffered proposals → `Phase::Accept` → 对每个已 promise 的 follower `send_accsync`）。差异在于它把后缀塞进 `Promise` 的 `log_sync` 一起带回，我们用 `FetchLog`/`LogSuffix` 单独索取——因为 D13 规定引擎不读日志 payload，读取只能由 runtime 执行（`Action::Sm::ReadLogAndSend`）。

### 3.4 定理 T1（已决定值不被覆盖）

设 index `k` 已 decide，值 `v`。之后任意新 leader `L` 上任，其权威后缀必包含 `k → v`。

**证明**：`k` 被 decide ⇒ 存在 write quorum `W` 中每个节点持久化了 `k → v` 且 `acc_ballot >= b_k`。`L` 收集 read quorum `R`，由 Q1 得 `R ∩ W ≠ ∅`，取节点 `j ∈ R ∩ W`。`j` 的 Promise 携带 `acc_ballot_j >= b_k` 且后缀覆盖 `k`（L2 ⇒ 持久）。`L` 取 `b_max = max(...) >= b_k`。若存在更大 ballot 的后缀，则它也覆盖 `k`（归纳：任何 ballot `> b_k` 的后缀只能由某个见过 `b_k` 后缀的 leader 产生，且 §3.3 保证不存在「同一 ballot 的后缀不一致」）。故 `L` 的权威后缀 `k → v`。∎

**实现断言**（`Sim` 每次 decide 后检查）：
```
I1: 对任意 i < decided，node.decided[i] 一旦有值则永不变
I2: 不存在两个节点对同一 index 决定不同值
```

### 3.5 定理 T2（Decide 后不丢）

设 leader `L` 在 ballot `b` 下 decide 了 `k`。任何后续 leader 的 `decided_idx >= k`。

**证明**：decide 意味着 write quorum 持久化了 `k`（L2）。`L` 也把 `decided_idx = k` 持久化后才对客户端应答（DESIGN §5.1 的 `Action::Log { decided_idx }` 与 `Respond` 的顺序：先 Log 后 Respond，由 `Action` 顺序保证，且 core 串行执行同类动作）。新 leader 上任时通过 Prepare 收集 `decided_idx`，取 `max`（`LeaderState::get_max_decided_idx()`，`omnipaxos/src/util.rs:174`），故不会把 `decided_idx` 降到 `k` 以下。∎

**注意一个易错点**：`decided_idx` 只能由 leader 在收到 write quorum 的 `Accepted` 后推进；follower 收到 `Decide` 才推进。若 follower 自行"猜测"推进，会破坏 T2 的「先持久再应答」链条。

---

## 4. 活性论证（以及它的边界）

### 4.1 选举

- **无 lease**：任何节点在 `election_timeout` 内未收到 leader 的心跳/复制消息，即自增 `round` 发起 Prepare。
- **Pre-Vote**（M2 引入）：先发 `PrepareProbe`，只有拿到 read quorum 的「我比你更可能成功」才真正持久化 `promised`。这避免了「分区节点反复自增 round 把健康 leader 顶掉」的经典问题。
  依据：openraft 的 Pre-Vote（`openraft/src/docs/protocol/pre_vote`）解决同一问题；OmniPaxos 的 BLE 用 `happy`/`check_takeover` 达到同一目的（`omnipaxos/src/ballot_leader_election.rs:236-270`）。
- **不做 lease**：LEASE 读需要时钟同步假设。v0.1 不引入未验证的时钟假设；read-index 走 quorum 探测（DESIGN D11）。

### 4.2 活性的真实边界（必须写进文档）

- **FLP**：异步模型下无法保证终止。我们的活性依赖「最终有一个节点在 election_timeout 内不被打断」这一部分同步假设。
- **单一 priority 冲突**：若两节点 priority 相同且同时超时，靠 `node_id` 打破平局；这会带来最多一轮的重试，不会活锁（每轮 ballot 严格递增）。
- **leader 在 Sync 阶段崩溃**：新 leader 会再次 Prepare，重新选权威后缀。已 decide 的数据不丢（T1），但该轮接受但未 decide 的数据可能丢失——这是 Paxos 的正常语义，必须在 API 文档里写清：**`Propose` 返回成功 = 已 applied（因而已 decide）；超时/错误 = 未知**——按 D12，回执在 apply 之后发出（DESIGN §5.6），所以成功比「已 decide」更强，不是更弱。
- **网络分区下的双 leader**：两个 ballot 不同的 leader 可以并存，但只有 ballot 更高者能推进 accept（follower 拒绝低 ballot 的 `AcceptSync`/`AcceptDecide` 并回 `NotAccepted`）。两者都不会破坏安全，但都可能无法 decide（写 quorum 不足）。这是正确的行为，不是 bug。

---

## 5. 配置变更

### 5.0 `ClusterConfig` 的形状（原稿只提名字，从未定义）

```rust
/// 一份成员集合：谁是 voter、谁是 learner。**不含 quorum 规则**——规则在 `BothQuorums` 里。
pub struct ClusterConfig<C: PaxosTypeConfig> {
    voters:   BTreeMap<NodeIdOf<C>, C::Node>,   // 参与 quorum 的全部节点
    learners: BTreeMap<NodeIdOf<C>, C::Node>,   // 只收日志、不投票、不计入任何 quorum
    quorum:   BothQuorums<NodeIdOf<C>>,         // 读/写规则（DESIGN §8）
}
```

泛型参数是 `C` 而不是 `N`：节点元信息要存使用者的 `C::Node`（地址等），只写 `N` 存不下；`NodeIdOf<C>` 与 `BothQuorums<NodeIdOf<C>>` 均可由 `C` 导出。**没有 `NodeMeta` 这个类型**——元信息直接用 `C::Node`，不额外包一层。

**`PartialEq`/`Eq`/`Debug` 必须手写，不能 `#[derive]`**（骨架编译时发现）：`#[derive]` 会给 `ClusterConfig<C>` 加上不必要的 `C: Eq` 约束，而真正需要的是 `C::Node: Eq`——`PaxosTypeConfig` 并不保证 `C::Node: Eq`（地址类型完全可能不实现 `Eq`）。正确形状只把 bound 加在真正需要的那一项上：

```rust
impl<C: PaxosTypeConfig> PartialEq for ClusterConfig<C> where C::Node: PartialEq { .. }
impl<C: PaxosTypeConfig> Eq        for ClusterConfig<C> where C::Node: Eq {}
impl<C: PaxosTypeConfig> Debug     for ClusterConfig<C> where C::Node: Debug { .. }
```

`Entry<C>` / `StoredEntry<C>` 同理（额外要 `CmdOf<C>: PartialEq`）。若把 `C::Node: Eq` 塞进 `PaxosTypeConfig` 的 supertrait，使用者就被迫给「HTTP 地址 + 连接池」这类结构体实现 `Eq`——那是不该有的要求。

**必须把「voter 集合」与「规则」分开存**：规则（`Majority(n)`）里的 `n` 若从 voter 集合现算，joint 期间两侧就得用各自的 `n`，而 `Joint` 的两个子项已经是完整的 `BothQuorums`，此处无需再存 `n`。分开的好处是 `change_membership` 的入参可以只有 voter/learner 集合，规则沿用旧配置（最常见的运维动作），需要改规则时才显式给 `quorum`。

**learner 不属于任何 quorum**：`Majority(n)` 的 `ids()` 只含 voter（`learners` 不参与 `n` 的计算）。这一条必须在 `ClusterConfig::validate()` 里断言（`learners ∩ voters == ∅`），否则一个节点既在 voter 集合里又被当 learner 处理，`n` 与 quorum 判定就会悄悄漂移。

### 5.1 两阶段流程

采用 **learner + joint 两阶段**（DESIGN D9），流程：

```
cfg_old  --propose Config{joint(old,new)}-->  joint 决定
         --新节点作为 learner 追日志-->        catch-up 到 decided
         --propose Config{new}-->              new 决定
```

**安全论证**：

1. joint 期间，任何 quorum 都必须是「**同时**是 `old` 的 quorum 与 `new` 的 quorum」的节点集合，即「两个配置的联合多数」；因此新旧两侧的已 decide 值都不会丢。**严格说这不是 T1 的直接套用**：T1 依赖 Q1（同一配置内 read×write 相交），而 joint 的 Q1 成立依赖「同一个 ids 集合同时满足两侧」这一 `&&` 实现约束（§2 第 3 条已给出证明与反例）。写成「同 T1，只是 quorum 变大」会掩盖这个依赖，故此处显式指出。
2. 直接切换（跳过 joint）只在 `supports_direct_transition_to()` 双向证明相交时允许（`openraft/membership/src/config/joint_config.rs:264`）。否则**必须**走 joint——这条是 fail-closed 的：证明不出来就不许直接切。
3. learner 不参与 quorum，因此 catch-up 期间不影响可用性；但它必须收日志，所以复制流要覆盖 learner 集合。

**为什么不学 OmniPaxos 的 StopSign**：StopSign 要求「配置变更 = 停旧集群 + 用户自己启动新实例 + 用户保证新节点已有状态」。这把手动运维步骤变成了正确性前提，一旦运维漏步就是数据丢失。我们提供 API 级的 `change_membership`，把这段自动化。

**代价**：多一个 learner 角色、catch-up 复制、joint 双 quorum 判断。这是为正确性付的合理成本。

**测试**：`Sim` 场景 `reconfig_mid_crash`——在 joint 已 propose 但未 decide、在 new 已 propose 但未 decide、在 catch-up 中途分别崩溃，断言不丢已 decide 值且最终收敛到新配置。

---

## 6. 实现必须断言的不变式清单

代码里以 `debug_assert!` + `Sim` 检查双重实施：

| ID | 不变式 | 位置 |
|---|---|---|
| I1 | 已决定前缀单调，值不变 | Engine `decide` 路径；Sim 每步 |
| I2 | 同一 index 不出现两个不同决定值 | Sim 每步 |
| I3 | 四通道 `flushed <= submitted <= accepted` | `IoProgress::validate()`；Sim 每步 |
| I4 | 发出的 `Accepted{idx}` 本地已 durable 且 ballot 匹配 | Engine 发送路径 |
| I4b | leader 未落盘时不得把自己计入 write quorum | `Progress::is_chosen` 用 `self_durable`；Sim `leader_crash_before_flush` |
| I5 | `truncate_from > decided_idx` | `LogBatch::validate()` |
| I6 | `promised` 单调 | Engine 处理 Prepare/观察路径 |
| I7 | 日志连续无洞：`last_index - first_index + 1 == count` | `LogStore::write` 返回前；`StorageSuite` |
| I8 | 每个 `Propose` 的回执恰好一次 | `Responder` 类型保证（消费型） |
| I9 | joint 期间 quorum 判定必须**同一个 ids 集合**同时满足 old 与 new（`&&`，不是 `||`） | `Joint::is_read_quorum` / `is_write_quorum`；Sim `joint_no_union` |
| I10 | 安装快照必须 `snapshot.last_index >= decided_idx`，否则拒绝；安装后 `accepted_idx = decided_idx = last_index` | Engine 收 `InstallSnapshot` 路径；Sim `install_stale_snapshot` |
| I11 | `applied.last_applied <= decided_idx`（apply 不可能超过 decide） | 启动恢复步骤 3（DESIGN §15）；Engine `Applied` 处理 |
| I12 | 崩溃后 `decided_idx` 取值为 `max(log.decided_idx, applied.last_applied, last_snapshot)`，不允许更小 | 启动恢复步骤 4-5；`StorageSuite::crash_and_restart` |
| I13 | `first_index > applied.last_applied + 1` 且无覆盖快照 → 拒绝启动 | 启动恢复步骤 6 |
| I14 | 发送 `AcceptDecide` 前，该 peer 必须已在本 ballot 完成 Sync（`synced_ballot == Some(current)`） | Engine 复制路径（DESIGN §5.5.1）；Sim `no_accept_decide_before_sync` |

---

## 7. 与 Raft 的语义差异表（给使用者的迁移手册）

| 场景 | Raft | OpenPaxos | 使用者要注意什么 |
|---|---|---|---|
| `Propose` 返回错误 | entry 一定未提交 | **可能已提交**（应答丢失/超时） | 必须用业务幂等键，不能靠错误码判断 |
| leader 变更 | 新 leader 日志必最新 | 新 leader 需 Prepare 后才能受理写 | 变更期间写入会短暂失败/阻塞，`Config` 可调超时 |
| 读 | `read_index` / lease | `read_index`（M2）/ 本地读（可能陈旧） | 本地读必须显式标注非线化 |
| 日志顺序 | leader 追加 | 新 leader 重写未决定后缀 | 不要假设"我写入的 index 一定不变"；用返回的 `(index, ballot)` 作为版本 |
| 成员变更 | joint 或单步 | learner + joint | 新节点上线前需 catch-up，`change_membership` 是异步的 |
| 空集群 | 需 `initialize` | 需 `initialize`/`bootstrap`：只写索引 1 的配置，**不 decide**（`DESIGN.md` §10.6 R28），生效靠第一次选举 | 与 openraft 的差别：它 append 后不 decide 也不会死锁（opt-in membership），本库的 `start_candidacy` 要求 `committed_config` 含自己，故 quorum 判定必须走 `active_config()`（§10.6 R27） |

---

## 8. 待办验证（不能当成已结论）

1. **T1 的归纳步骤**依赖「不存在同一 ballot 下的后缀分歧」——这由 §3.3 保证，但需要两个条件同时成立：(a) `AcceptSync` 先于同 ballot 的 `AcceptDecide` 到达（传输契约 T1 的连接内保序）；(b) `AcceptDecide` 只发给已在本 ballot 完成 Sync 的 voter（DESIGN §5.5.1）。缺 (a) 需补 seq number（DESIGN D6 的演进路径）；缺 (b) 即使保序也会让未同步的 voter 在旧后缀上接受新 ballot。**必须由 `NetworkSuite` + `Sim` 的 `no_accept_decide_before_sync` 共同覆盖**。
2. ~~`install_snapshot` 与本地 `accepted_idx > snapshot.last_index` 的交互尚未定论~~ **已定（DESIGN §16.1）**：`snapshot.last_index < decided_idx` 时**拒绝**快照（否则会把 decided 往回拨、破坏 I3）；`decided_idx <= last_index` 时接受并截断本地后缀，`accepted_ballot` 改为新 leader 的 ballot，由 `AcceptSync` 重同步。
3. `Flexible` quorum 在 5 节点、`read=2, write=2` 下是否在实践中可用（相交性依赖具体集合）。**已定：不提供裸数字 API**。构造只接受 `Majority(n)` 或 `Explicit { ids, quorum_size }`（`BothQuorums` 成对持有读写两条），后者由 `validate()` 判 `read.quorum_size + write.quorum_size > |ids|`；`Flexible{n}` 这种形态不进 API（它无法被静态校验，写了就是给用户埋坑）。
