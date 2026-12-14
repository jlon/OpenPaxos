//! `Sim`：单线程、种子化、可控时钟的确定性模拟器。
//!
//! # 它检查什么
//!
//! 引擎的 47 个单测覆盖「某一条消息进来后应该产出什么动作」。它们**证明不了**
//! 多节点交错下不变式仍成立——那需要把节点的日志、网络、时钟都放进一个可控的
//! 世界里跑完整的协议。这就是 `Sim`（`docs/DESIGN.md` §9.3，L3 层）。
//!
//! 检查的不变式（`docs/PROTOCOL.md` §2）：
//!
//! - **I1**：已 decide 的前缀永不变更。
//! - **I2**：同一个索引不会被两个 ballot 分别决定出不同的值。
//! - **I3**：`decided_idx <= accepted_idx <= last_index`（每个节点、任意时刻）。
//! - **I5**：任何 `truncate_from` 都 `> decided_idx`。
//!
//! # 为什么是「驱动引擎」而不是「驱动 core」
//!
//! `Core` 里有 `tokio::select!`、真实墙钟与 `spawn`。把它放进模拟器，确定性与速度
//! 都会丢掉（`docs/DESIGN.md` §3 的「确定性模拟可以直接驱动引擎」）。`Sim` 因此
//! 直接调 [`Engine::handle`]，自己扮演 `core` 的角色：执行 `Action::Log`、投递
//! 网络消息、推进时钟。

use openpaxos_engine::{Action, Engine, Event, NetOp, SmOp};
use openpaxos_types::{
    Ballot, BallotOf, ClusterConfig, CmdOf, InstantOf, LogBatch, LogIndex, Majority, Message,
    NodeIdOf, PaxosTypeConfig, QuorumRule, ReadState, RespondWhen, Responder, SnapshotMeta,
    StoredEntry, WriteResult,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Debug;

/// 一个节点的内存替身：日志就是 `BTreeMap`，状态机只记账。
pub struct SimNode<C: PaxosTypeConfig> {
    /// 引擎。
    pub engine: Engine<C>,
    /// 已持久化的日志条目（`index -> entry`）。
    pub log: BTreeMap<LogIndex, StoredEntry<C>>,
    /// 真正落盘的持久化状态（只在 `LogStore::write` 成功时更新，重启时以此为准）。
    pub persisted: openpaxos_types::LogState<C>,
    /// 持久化过的最大 `promised`（验证 I6：跨重启单调不减）。
    pub max_promised: BallotOf<C>,
    /// 最近一份已建好的快照（用于 `ReadSnapshot` 转发）。
    pub snapshot: Option<(SnapshotMeta<C>, std::sync::Arc<[u8]>)>,
    /// 已应用到的索引。
    pub applied: LogIndex,
    /// 每个索引上**曾经**被 decide 的值：`(index -> (ballot, entry))`。
    ///
    /// 用来查 I1/I2：同一个索引若出现两个不同 `entry`，共识就破了。
    pub decided_history: BTreeMap<LogIndex, (BallotOf<C>, StoredEntry<C>)>,
}

/// 确定性模拟器。
pub struct Sim<C: PaxosTypeConfig> {
    /// 种子（`seed()` 可查，便于复现失败）。
    seed: u64,
    rng: Rng,
    nodes: BTreeMap<NodeIdOf<C>, SimNode<C>>,
    /// 全集群已决定的全局真理账本：`index -> entry`（验证 I2 跨节点一致性）。
    global_decided: BTreeMap<LogIndex, openpaxos_types::Entry<C>>,
    /// 在途消息。序号保证同一到达时刻的消息顺序也是确定的。
    in_flight: VecDeque<InFlight<C>>,
    /// 单向分区：`(from, to)` 在集合里则该方向丢包。
    partition: BTreeSet<(NodeIdOf<C>, NodeIdOf<C>)>,
    /// 消息丢失率（0..=100，百分比）。
    drop_percent: u32,
    /// 消息重复率（0..=100，百分比）。
    dup_percent: u32,
    /// 当前模拟时刻（毫秒）。
    now: u64,
    /// 消息序号。
    seq: u64,
    /// 已恢复的节点数（用于统计）。
    restarts: u64,
    /// 下一次给哪个节点发命令。
    next_client: NodeIdOf<C>,
}

/// 一条在途消息：何时到达、序号、目标、来源、内容。
///
/// 用一个具名结构而不是五元组：`VecDeque<(u64, u64, N, N, Message<C>)>` 读不出字段含义，
/// 也无法在不看构造处的情况下判断哪个 `u64` 是时刻哪个是序号。
type InFlight<C> = (u64, u64, NodeIdOf<C>, NodeIdOf<C>, Message<C>);

/// 一个极小的 xorshift64*：确定性、无依赖、分布够用。
#[derive(Debug, Clone)]
pub struct Rng {
    state: u64,
}

impl Rng {
    /// 种子化。
    #[must_use]
    pub fn new(seed: u64) -> Self {
        // 种子里全是 0 会让 xorshift 卡死在 0。
        Self { state: seed | 1 }
    }

    /// 下一个 64 位。
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// `0..n`（`n == 0` 时返回 0）。
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }

    /// `true` 的概率为 `percent`%。
    pub fn chance(&mut self, percent: u32) -> bool {
        percent != 0 && self.below(100) < u64::from(percent)
    }
}

/// 一个跨回调传递的单槽定长邮箱：`Responder` 的回调是 `Fn`，只能往里写。
struct Slot<T>(std::sync::Arc<std::sync::Mutex<Option<Result<T, openpaxos_types::RespondError>>>>);

impl<T> Default for Slot<T> {
    fn default() -> Self {
        Self(std::sync::Arc::new(std::sync::Mutex::new(None)))
    }
}

/// 模拟结果。
#[derive(Debug, Clone, Default)]
pub struct SimReport {
    /// 跑了多少轮。
    pub steps: u64,
    /// 有多少个索引被 decide。
    pub decided: u64,
    /// 有多少次重启。
    pub restarts: u64,
    /// 有多少条消息丢失。
    pub dropped: u64,
}

impl<C> Sim<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Clone + Debug + PartialEq,
    NodeIdOf<C>: Ord + Debug + openpaxos_types::Empty,
    InstantOf<C>: From<u64>,
{
    /// 构造：`ids` 是全部 voter，`seed` 决定一切随机。
    #[must_use]
    pub fn new(ids: &[NodeIdOf<C>], seed: u64) -> Self
    where
        openpaxos_types::NodeOf<C>: Default,
    {
        // `ClusterConfig::voters` 必须是完整的 id→Node 映射：引擎的 `is_voter` 判的是
        // **这张表**（`openpaxos-types/src/membership.rs:95`），不是 quorum 规则里的集合。
        // 留空会让节点连自己发出的消息都不认作 voter；`ClusterConfig::new` 也会直接拒掉
        // 空 voters（`QuorumError::EmptyRule`）。模拟器不管网络地址，所以用 `Default` 占位。
        let voters: BTreeMap<NodeIdOf<C>, openpaxos_types::NodeOf<C>> = ids
            .iter()
            .map(|id| (*id, openpaxos_types::NodeOf::<C>::default()))
            .collect();
        let rule = QuorumRule::Majority(
            Majority::new(ids.iter().copied()).expect("sim 至少需要一个 voter"),
        );
        let members = ClusterConfig::new(
            voters,
            openpaxos_types::BothQuorums::Single {
                read: rule.clone(),
                write: rule,
            },
        )
        .expect("quorum 规则必须通过校验");
        let mut nodes = BTreeMap::new();
        for id in ids {
            nodes.insert(*id, SimNode::new(*id, members.clone()));
        }
        let next_client = ids[0];
        Self {
            seed,
            rng: Rng::new(seed),
            nodes,
            global_decided: BTreeMap::new(),
            in_flight: VecDeque::new(),
            partition: BTreeSet::new(),
            drop_percent: 0,
            dup_percent: 0,
            now: 0,
            seq: 0,
            restarts: 0,
            next_client,
        }
    }

    /// 构造带自定义运行时参数与可选 learner 的模拟器。
    #[must_use]
    pub fn with_config_and_learners(
        voters_ids: &[NodeIdOf<C>],
        learner_ids: &[NodeIdOf<C>],
        config: &openpaxos_types::Config,
        seed: u64,
    ) -> Self
    where
        openpaxos_types::NodeOf<C>: Default,
    {
        let voters: BTreeMap<NodeIdOf<C>, openpaxos_types::NodeOf<C>> = voters_ids
            .iter()
            .map(|id| (*id, openpaxos_types::NodeOf::<C>::default()))
            .collect();
        let learners: BTreeMap<NodeIdOf<C>, openpaxos_types::NodeOf<C>> = learner_ids
            .iter()
            .map(|id| (*id, openpaxos_types::NodeOf::<C>::default()))
            .collect();
        let rule = QuorumRule::Majority(
            Majority::new(voters_ids.iter().copied()).expect("sim 至少需要一个 voter"),
        );
        let members = ClusterConfig::with_learners(
            voters,
            learners,
            openpaxos_types::BothQuorums::Single {
                read: rule.clone(),
                write: rule,
            },
        )
        .expect("quorum 规则必须通过校验");
        let mut nodes = BTreeMap::new();
        for id in voters_ids.iter().chain(learner_ids.iter()) {
            nodes.insert(
                *id,
                SimNode::with_config(*id, members.clone(), config.clone()),
            );
        }
        let next_client = voters_ids[0];
        Self {
            seed,
            rng: Rng::new(seed),
            nodes,
            global_decided: BTreeMap::new(),
            in_flight: VecDeque::new(),
            partition: BTreeSet::new(),
            drop_percent: 0,
            dup_percent: 0,
            now: 0,
            seq: 0,
            restarts: 0,
            next_client,
        }
    }

    /// 本模拟使用的种子（失败复现用）。
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// 消息丢失率（百分比）。
    #[must_use]
    pub fn with_drop_percent(mut self, percent: u32) -> Self {
        self.drop_percent = percent.min(100);
        self
    }

    /// 消息重复率（百分比）。
    #[must_use]
    pub fn with_dup_percent(mut self, percent: u32) -> Self {
        self.dup_percent = percent.min(100);
        self
    }

    /// 全集群已决定的条目数（经全局一致性校验）。
    #[must_use]
    pub fn global_decided_len(&self) -> usize {
        self.global_decided.len()
    }

    /// 异步提交一批写（不等待回执，用于测试并发流水线与多 leader 冲突）。
    pub fn submit_write(&mut self, id: &NodeIdOf<C>, entry: CmdOf<C>) {
        let (_, respond) = Self::capture_write();
        let Some(node) = self.nodes.get_mut(id) else {
            return;
        };
        let acts = node.engine.handle(Event::Propose {
            entries: vec![entry],
            when: RespondWhen::Applied,
            respond,
        });
        let mut report = SimReport::default();
        self.execute(*id, acts, &mut report);
    }

    /// 节点数。
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// 是否没有节点。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// 当前时刻。
    #[must_use]
    pub fn now(&self) -> u64 {
        self.now
    }

    /// 某节点的引擎。
    #[must_use]
    pub fn engine(&self, id: &NodeIdOf<C>) -> Option<&Engine<C>> {
        self.nodes.get(id).map(|n| &n.engine)
    }

    /// 做过多少次重启。
    #[must_use]
    pub fn restarts(&self) -> u64 {
        self.restarts
    }

    /// 推进若干轮。
    ///
    /// 每轮：推进时钟 → 让每个节点处理到期定时器 → 从在途队列取到期消息投递。
    pub fn step(&mut self, rounds: u64) -> SimReport {
        let mut report = SimReport::default();
        for _ in 0..rounds {
            self.now += 10;
            report.steps += 1;
            // 定时器：把 `Tick` 投给每个节点，让引擎自己判断哪个 deadline 到了。
            let ids: Vec<NodeIdOf<C>> = self.nodes.keys().copied().collect();
            for id in &ids {
                let now: InstantOf<C> = Self::instant(self.now);
                if let Some(node) = self.nodes.get_mut(id) {
                    let acts = node.engine.handle(Event::Tick { now });
                    self.execute(*id, acts, &mut report);
                }
            }
            // 在途消息：只投递 `arrive <= now` 的。
            self.deliver_due(&mut report);
            self.check_invariants();
        }
        report
    }

    /// 向某一节点提议一批命令，并**推进模拟直到拿到回执**。
    ///
    /// 回执不是提议那一刻就有的：`RespondWhen::Decided` 要等 decide，
    /// `RespondWhen::Applied` 还要等状态机吃掉它，两者都需要网络往返。
    /// 所以这里必须自己驱动轮次，否则「写成功」永远测不到。
    ///
    /// 返回 `None` 表示被拒（不是 leader / `Dropped` / `Busy`）或超过
    /// [`Self::max_rounds`] 仍无回执。
    pub fn propose(
        &mut self,
        id: &NodeIdOf<C>,
        entries: Vec<CmdOf<C>>,
        when: RespondWhen,
    ) -> Option<LogIndex> {
        let (slot, respond) = Self::capture_write();
        let node = self.nodes.get_mut(id)?;
        let acts = node.engine.handle(Event::Propose {
            entries,
            when,
            respond,
        });
        let mut report = SimReport::default();
        self.execute(*id, acts, &mut report);
        self.await_slot(&slot).and_then(Result::ok)
    }

    /// 批量提议，语义同 [`Self::propose`]。
    pub fn write(&mut self, id: &NodeIdOf<C>, entry: CmdOf<C>) -> Option<LogIndex> {
        self.propose(id, vec![entry], RespondWhen::Applied)
    }

    /// 依次尝试每个节点，直到某个节点接受并完成这次写。
    pub fn write_round_robin(&mut self, entry: &CmdOf<C>) -> Option<(NodeIdOf<C>, LogIndex)>
    where
        CmdOf<C>: Clone,
    {
        let ids: Vec<NodeIdOf<C>> = self.nodes.keys().copied().collect();
        // 从游标开始绕一圈，而不是「从游标开始然后 break」：游标只是让连续的写
        // 分散到不同节点，不能限制只试一个（第一版用 `Option::take` 把命令取走后
        // 没有放回，循环第二轮就因 `?` 直接返回 `None`——轮询实际只试了一个节点）。
        let start = ids
            .iter()
            .position(|id| *id == self.next_client)
            .unwrap_or(0);
        for offset in 0..ids.len() {
            let id = ids[(start + offset) % ids.len()];
            if let Some(idx) = self.propose(&id, vec![entry.clone()], RespondWhen::Applied) {
                self.next_client = ids[(start + offset + 1) % ids.len()];
                return Some((id, idx));
            }
        }
        None
    }

    /// 按一组 id 造一份目标配置（`Majority` 规则，代次自动取 `当前 + 1`）。
    ///
    /// 代次由这里算而不是让调用方填：填错会静默地让变更「不生效」或「打回上一代」
    /// （`promote_committed_config` 只认严格递增的代次）。
    #[must_use]
    pub fn cluster(&self, ids: &[NodeIdOf<C>]) -> ClusterConfig<C>
    where
        openpaxos_types::NodeOf<C>: Default,
    {
        let voters: BTreeMap<NodeIdOf<C>, openpaxos_types::NodeOf<C>> = ids
            .iter()
            .map(|id| (*id, openpaxos_types::NodeOf::<C>::default()))
            .collect();
        let rule = QuorumRule::Majority(
            Majority::new(ids.iter().copied()).expect("目标配置至少要有一个 voter"),
        );
        let current = self
            .nodes
            .values()
            .map(|n| n.engine.state.committed_config.config_id)
            .max()
            .unwrap_or(0);
        let mut config = ClusterConfig::new(
            voters,
            openpaxos_types::BothQuorums::Single {
                read: rule.clone(),
                write: rule,
            },
        )
        .expect("quorum 规则必须通过校验");
        config.config_id = current + 1;
        config
    }

    /// 受理一次成员变更，返回**是否被受理**（不是是否完成）。
    ///
    /// 完成要走完两阶段：joint 被 decide → 新 voter 追平 → final 被 decide。
    /// 中间可能插入崩溃/分区，所以这里不能等回执；调用方用
    /// [`Self::membership_pending`] 判断是否还在途中。
    ///
    /// 被拒（`Busy`/`Dropped`）时回执在 `handle` 里同步产生，因此可以立刻判定。
    pub fn change_membership(&mut self, id: &NodeIdOf<C>, goal: ClusterConfig<C>) -> bool {
        let (slot, respond) = Self::capture_membership();
        let Some(node) = self.nodes.get_mut(id) else {
            return false;
        };
        let acts = node
            .engine
            .handle(Event::ChangeMembership { goal, respond });
        let mut report = SimReport::default();
        self.execute(*id, acts, &mut report);
        !matches!(slot.0.lock().map(|mut g| g.take()), Ok(Some(Err(_))))
    }

    /// 该节点是否还有一次成员变更在途中。
    #[must_use]
    pub fn membership_pending(&self, id: &NodeIdOf<C>) -> bool {
        self.nodes
            .get(id)
            .is_some_and(|n| n.engine.state.pending.membership.is_some())
    }

    /// 构造一个成员变更回执的捕获槽。
    fn capture_membership() -> (Slot<()>, Responder<()>) {
        let slot = Slot::default();
        let sink = std::sync::Arc::clone(&slot.0);
        let respond = Responder::new(move |r: Result<(), openpaxos_types::RespondError>| {
            if let Ok(mut s) = sink.lock() {
                *s = Some(r);
            }
        });
        (slot, respond)
    }

    /// 线性读：返回水位（同样会推进模拟直到回执）。
    pub fn read(&mut self, id: &NodeIdOf<C>) -> Option<ReadState<C>> {
        let (slot, respond) = Self::capture_read();
        let node = self.nodes.get_mut(id)?;
        let acts = node.engine.handle(Event::ReadIndex { respond });
        let mut report = SimReport::default();
        self.execute(*id, acts, &mut report);
        self.await_slot(&slot).and_then(Result::ok)
    }

    /// 回执最多等多少轮。1000 轮 = 10 秒模拟时间，远大于任何一次正常往返。
    #[must_use]
    pub fn max_rounds(&self) -> u64 {
        1000
    }

    /// 构造一个写回执的捕获槽。
    fn capture_write() -> (Slot<LogIndex>, Responder<WriteResult<C>>) {
        let slot = Slot::default();
        let sink = std::sync::Arc::clone(&slot.0);
        let respond = Responder::new(
            move |r: Result<WriteResult<C>, openpaxos_types::RespondError>| {
                if let Ok(mut s) = sink.lock() {
                    *s = Some(r.map(|w| w.first_index));
                }
            },
        );
        (slot, respond)
    }

    /// 构造一个读回执的捕获槽。
    fn capture_read() -> (Slot<ReadState<C>>, Responder<ReadState<C>>) {
        let slot = Slot::default();
        let sink = std::sync::Arc::clone(&slot.0);
        let respond = Responder::new(
            move |r: Result<ReadState<C>, openpaxos_types::RespondError>| {
                if let Ok(mut s) = sink.lock() {
                    *s = Some(r);
                }
            },
        );
        (slot, respond)
    }

    /// 推进轮次直到槽里有值（或超过上限）。
    fn await_slot<T>(
        &mut self,
        slot: &Slot<T>,
    ) -> Option<Result<T, openpaxos_types::RespondError>> {
        for _ in 0..self.max_rounds() {
            if let Ok(s) = slot.0.lock()
                && s.is_some()
            {
                break;
            }
            self.step(1);
        }
        let mut guard = slot.0.lock().ok()?;
        guard.take()
    }

    /// 断开 `a` 与 `b` 之间的双向链路。
    pub fn isolate(&mut self, a: NodeIdOf<C>, b: NodeIdOf<C>) {
        self.partition.insert((a, b));
        self.partition.insert((b, a));
    }

    /// 恢复链路。
    pub fn heal(&mut self, a: NodeIdOf<C>, b: NodeIdOf<C>) {
        self.partition.remove(&(a, b));
        self.partition.remove(&(b, a));
    }

    /// 清空全部分区。
    pub fn heal_all(&mut self) {
        self.partition.clear();
    }

    /// 让节点崩溃并重启：只恢复**真正落盘**的 `persisted` 状态，丢弃所有未落盘内存态。
    pub fn restart(&mut self, id: &NodeIdOf<C>) {
        let Some(node) = self.nodes.get_mut(id) else {
            return;
        };
        let state = node.persisted.clone();
        let config = node.engine.config.clone();
        let now = node.engine.now;
        let priority = node.engine.priority;
        let id = node.engine.node_id;
        node.engine = Engine::new(
            id,
            config,
            openpaxos_engine::NodeState::restore(state),
            now,
            priority,
        );
        self.restarts += 1;
    }

    /// 有多少个索引被全部节点一致地决定。
    #[must_use]
    pub fn decided_across_nodes(&self) -> u64 {
        self.nodes
            .values()
            .map(|n| n.engine.state.decided_idx)
            .max()
            .unwrap_or(0)
    }

    /// 已经没有任何在途消息（网络静默）。
    #[must_use]
    pub fn is_quiet(&self) -> bool {
        self.in_flight.is_empty()
    }

    // ---- 内部 ----

    fn instant(ms: u64) -> InstantOf<C> {
        InstantOf::<C>::from(ms)
    }

    /// 执行引擎产出的动作。
    fn execute(&mut self, id: NodeIdOf<C>, acts: Vec<Action<C>>, report: &mut SimReport) {
        for act in acts {
            match act {
                Action::Log(op) => {
                    if !self.run_log(id, &op.batch, op.io) {
                        // R7：日志写失败必须中止本批剩余动作。
                        break;
                    }
                }
                Action::Purge(op) => {
                    let upto = op.upto;
                    if let Some(node) = self.nodes.get_mut(&id) {
                        node.log.retain(|k, _| *k > upto);
                        node.persisted.first_index = node.persisted.first_index.max(upto + 1);
                        let acts = node.engine.handle(Event::LogPurged {
                            upto,
                            result: Ok(()),
                        });
                        self.execute(id, acts, report);
                    }
                }
                Action::Net(NetOp::Send { to, msg }) => self.route(id, to, msg, report),
                Action::Sm(op) => self.run_sm(id, op),
                Action::Timer(_) => {}
                Action::Respond(op) => Self::respond(op),
            }
        }
    }

    /// 执行回执动作。`Sim` 自己扮演 runtime，所以必须真的调用 responder——
    /// 引擎只产出 `Action::Respond`，没有人执行它，`propose`/`read` 就永远拿不到结果。
    fn respond(op: openpaxos_engine::RespondOp<C>) {
        match op {
            openpaxos_engine::RespondOp::Write { result, respond } => {
                respond.send(Ok(result));
            }
            openpaxos_engine::RespondOp::Read { state, respond } => {
                respond.send(Ok(state));
            }
            openpaxos_engine::RespondOp::Membership { respond, .. } => {
                respond.send(Ok(()));
            }
        }
    }

    /// 执行一次日志写，并把结果回灌为 `LogWritten`。
    ///
    /// `io` **必须**用 `LogOp` 里带的那个（含 `purpose`）：引擎按 purpose 分流
    /// `on_promised_durable`/`on_appended_durable`/`on_truncated_durable`/`on_decided_durable`/
    /// `on_adopted_durable`。自己拼一个 `Appended` 会让截断与承诺的完成事件走错分支，
    /// 模拟出来的「正确」与真实实现无关。
    fn run_log(
        &mut self,
        id: NodeIdOf<C>,
        batch: &LogBatch<C>,
        io: openpaxos_types::LogIoId<C>,
    ) -> bool {
        let Some(node) = self.nodes.get_mut(&id) else {
            return false;
        };
        let result = apply_batch(node, batch);
        let ok = result.is_ok();
        let state = node.persisted.clone();
        let acts = node.engine.handle(Event::LogWritten { io, state, result });
        self.execute(id, acts, &mut SimReport::default());
        ok
    }

    fn run_sm(&mut self, id: NodeIdOf<C>, op: SmOp<C>) {
        let Some(node) = self.nodes.get_mut(&id) else {
            return;
        };
        match op {
            SmOp::Apply { upto } => {
                node.applied = node.applied.max(upto);
                let acts = node.engine.handle(Event::Applied {
                    upto,
                    results: Vec::new(),
                });
                self.execute(id, acts, &mut SimReport::default());
            }
            SmOp::BuildSnapshot => {
                let meta = SnapshotMeta {
                    last_index: node.applied,
                    last_ballot: node.engine.state.accepted_ballot,
                    snapshot_id: format!("sim-{}", node.applied),
                    config: Some(node.engine.state.committed_config.clone()),
                };
                let data: std::sync::Arc<[u8]> = Vec::new().into();
                node.snapshot = Some((meta.clone(), std::sync::Arc::clone(&data)));
                let acts = node.engine.handle(Event::SnapshotBuilt {
                    meta,
                    data,
                    result: Ok(()),
                });
                self.execute(id, acts, &mut SimReport::default());
            }
            SmOp::ReadSnapshot { to } => {
                let (meta, data) = match &node.snapshot {
                    Some((m, d)) => (m.clone(), Some(std::sync::Arc::clone(d))),
                    None => (
                        SnapshotMeta {
                            last_index: 0,
                            last_ballot: Ballot::zero(),
                            snapshot_id: String::new(),
                            config: None,
                        },
                        None,
                    ),
                };
                let acts = node.engine.handle(Event::SnapshotLoaded { to, meta, data });
                self.execute(id, acts, &mut SimReport::default());
            }
            SmOp::InstallSnapshot { meta, data } => {
                node.applied = node.applied.max(meta.last_index);
                node.snapshot = Some((meta.clone(), data));
                node.log.retain(|k, _| *k > meta.last_index);
                node.persisted.first_index = node.persisted.first_index.max(meta.last_index + 1);
                node.persisted.decided_idx = node.persisted.decided_idx.max(meta.last_index);
                node.persisted.accepted_idx = node.persisted.accepted_idx.max(meta.last_index);
                node.persisted.last_index = node.persisted.last_index.max(meta.last_index);
                let acts = node.engine.handle(Event::SnapshotInstalled {
                    meta,
                    result: Ok(()),
                });
                self.execute(id, acts, &mut SimReport::default());
            }
            SmOp::ReadLogAndSend {
                to,
                from,
                upto,
                ballot,
                purpose,
            } => {
                let entries: Vec<StoredEntry<C>> = node
                    .log
                    .range(from..=upto)
                    .map(|(_, e)| e.clone())
                    .collect();
                if entries.is_empty() {
                    return;
                }
                let msg = match purpose {
                    openpaxos_engine::ReadPurpose::Adopt => Message::LogSuffix {
                        ballot,
                        from,
                        entries,
                    },
                    openpaxos_engine::ReadPurpose::Replicate => Message::AcceptDecide {
                        ballot,
                        from,
                        entries,
                    },
                };
                self.route(id, to, msg, &mut SimReport::default());
            }
        }
    }

    fn route(
        &mut self,
        from: NodeIdOf<C>,
        to: NodeIdOf<C>,
        msg: Message<C>,
        report: &mut SimReport,
    ) {
        if self.partition.contains(&(from, to)) || self.rng.chance(self.drop_percent) {
            report.dropped += 1;
            return;
        }
        // T1：同一 `(from, to)` 链路保序——到达时间不早于该链路已排队的最晚消息。
        let link_floor = self
            .in_flight
            .iter()
            .filter(|(_, _, t, f, _)| *f == from && *t == to)
            .map(|(at, _, _, _, _)| *at)
            .max()
            .unwrap_or(self.now);
        self.seq += 1;
        let delay = 1 + self.rng.below(3);
        let arrive = (self.now + delay * 10).max(link_floor);
        if self.rng.chance(self.dup_percent) {
            let dup = msg.clone();
            let dup_seq = self.seq;
            self.seq += 1;
            self.in_flight.push_back((arrive, dup_seq, to, from, dup));
        }
        self.in_flight.push_back((arrive, self.seq, to, from, msg));
    }

    fn deliver_due(&mut self, report: &mut SimReport) {
        let now = self.now;
        let mut due = Vec::new();
        let mut keep = VecDeque::new();
        while let Some(item) = self.in_flight.pop_front() {
            if item.0 <= now {
                due.push(item);
            } else {
                keep.push_back(item);
            }
        }
        self.in_flight = keep;
        due.sort_by_key(|i| (i.0, i.1));
        for (_, _, to, from, msg) in due {
            let Some(node) = self.nodes.get_mut(&to) else {
                continue;
            };
            let acts = node.engine.handle(Event::Recv { from, msg });
            self.execute(to, acts, report);
        }
    }

    /// 全面检查 I1（前缀不变）/ I2（跨节点一致）/ I3（水位序）/ I6（promised 单调）。
    fn check_invariants(&mut self) {
        let seed = self.seed;
        for (id, node) in &mut self.nodes {
            let st = &node.engine.state;
            assert!(
                st.decided_idx <= st.accepted_idx,
                "[seed={seed}] I3 broken at {id:?}: decided={} > accepted={}",
                st.decided_idx,
                st.accepted_idx
            );
            assert!(
                st.accepted_idx <= st.last_index,
                "[seed={seed}] I3 broken at {id:?}: accepted={} > last={}",
                st.accepted_idx,
                st.last_index
            );
            assert!(
                node.applied <= st.decided_idx,
                "[seed={seed}] I1/T2 broken at {id:?}: applied={} > decided={}",
                node.applied,
                st.decided_idx
            );
            // I6：持久化的 promised 单调不减。
            assert!(
                node.persisted.promised >= node.max_promised,
                "[seed={seed}] I6 broken at {id:?}: promised regressed {:?} -> {:?}",
                node.max_promised,
                node.persisted.promised
            );
            node.max_promised = node.persisted.promised;

            // I1 & I2：逐条核对已决定区间内的真实日志条目。
            let persisted_decided = node.persisted.decided_idx;
            for (&idx, stored) in node.log.range(..=persisted_decided) {
                if let Some((_b, prev)) = node.decided_history.get(&idx) {
                    assert_eq!(
                        prev.entry, stored.entry,
                        "[seed={seed}] I1 broken at {id:?} index {idx}: {:?} changed to {:?}",
                        prev.entry, stored.entry
                    );
                } else {
                    node.decided_history
                        .insert(idx, (node.persisted.accepted_ballot, stored.clone()));
                }
                if let Some(truth) = self.global_decided.get(&idx) {
                    assert_eq!(
                        truth, &stored.entry,
                        "[seed={seed}] I2 AGREEMENT VIOLATION at {id:?} index {idx}: global={truth:?} vs node={:?}",
                        stored.entry
                    );
                } else {
                    self.global_decided.insert(idx, stored.entry.clone());
                }
            }
        }
    }
}

impl<C: PaxosTypeConfig> SimNode<C>
where
    InstantOf<C>: From<u64>,
{
    fn new(id: NodeIdOf<C>, members: ClusterConfig<C>) -> Self {
        Self::with_config(id, members, openpaxos_types::Config::default())
    }

    fn with_config(
        id: NodeIdOf<C>,
        members: ClusterConfig<C>,
        config: openpaxos_types::Config,
    ) -> Self {
        let persisted = openpaxos_types::LogState {
            promised: Ballot::zero(),
            accepted_ballot: Ballot::zero(),
            accepted_idx: 0,
            decided_idx: 0,
            first_index: 1,
            last_index: 0,
            last_config: Some((0, members)),
        };
        let state = openpaxos_engine::NodeState::restore(persisted.clone());
        let engine = Engine::new(id, config, state, InstantOf::<C>::from(0u64), 0);
        Self {
            engine,
            log: BTreeMap::new(),
            persisted,
            max_promised: Ballot::zero(),
            snapshot: None,
            applied: 0,
            decided_history: BTreeMap::new(),
        }
    }
}

/// 在内存日志上执行一个原子批（严格按 `LogStore` 契约校验，并更新真实 `persisted`）。
fn apply_batch<C: PaxosTypeConfig>(
    node: &mut SimNode<C>,
    batch: &LogBatch<C>,
) -> Result<(), openpaxos_types::IoError> {
    let decided = node.persisted.decided_idx;
    if let Some(from) = batch.truncate_from
        && from <= decided
    {
        return Err(openpaxos_types::IoError::Storage(
            format!("I5: truncate_from {from} <= decided {decided}").into(),
        ));
    }
    if let Some(d) = batch.decided_idx
        && d < decided
    {
        return Err(openpaxos_types::IoError::Storage(
            "decided_idx regressed".into(),
        ));
    }
    if let Some(upto) = batch.purge_upto
        && upto > decided
    {
        return Err(openpaxos_types::IoError::Storage(
            format!("purge_upto {upto} > decided {decided}").into(),
        ));
    }
    if let Some(first) = batch.entries.first() {
        let expect = batch.truncate_from.unwrap_or(node.persisted.last_index + 1);
        if first.index != expect {
            return Err(openpaxos_types::IoError::Storage(
                format!("append gap: got {}, expect {expect}", first.index).into(),
            ));
        }
        if !batch
            .entries
            .windows(2)
            .all(|w| w[1].index == w[0].index + 1)
        {
            return Err(openpaxos_types::IoError::Storage(
                "non-contiguous batch".into(),
            ));
        }
    }
    // 原子提交：先改本地副本，再切换。
    let mut log = node.log.clone();
    let mut persisted = node.persisted.clone();
    if let Some(upto) = batch.purge_upto {
        log.retain(|k, _| *k > upto);
        persisted.first_index = persisted.first_index.max(upto + 1);
    }
    if let Some(from) = batch.truncate_from {
        log.retain(|k, _| *k < from);
        persisted.last_index = from - 1;
        persisted.accepted_idx = persisted.accepted_idx.min(from - 1);
        if persisted
            .last_config
            .as_ref()
            .is_some_and(|(idx, _)| *idx >= from)
        {
            persisted.last_config = log.values().rev().find_map(|e| match &e.entry {
                openpaxos_types::Entry::Config(c) => Some((e.index, c.clone())),
                _ => None,
            });
        }
    }
    for e in &batch.entries {
        if let openpaxos_types::Entry::Config(c) = &e.entry {
            persisted.last_config = Some((e.index, c.clone()));
        }
        persisted.last_index = e.index;
        persisted.accepted_idx = persisted.accepted_idx.max(e.index);
        log.insert(e.index, e.clone());
    }
    if let Some(b) = batch.promised {
        persisted.promised = b;
    }
    if let Some(b) = batch.accepted_ballot {
        persisted.accepted_ballot = b;
    }
    if let Some(d) = batch.decided_idx {
        persisted.decided_idx = d;
    }
    assert!(
        persisted.decided_idx <= persisted.accepted_idx,
        "apply_batch broke I3 on node {:?}: batch={batch:?} -> persisted={persisted:?}",
        node.engine.node_id
    );
    node.log = log;
    node.persisted = persisted;
    Ok(())
}
