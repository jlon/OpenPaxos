//! 测试脚手架。

use openpaxos_engine::{Action, Engine, Event, Mode, NetOp, NodeState, SmOp};
use openpaxos_types::{
    Ballot, BothQuorums, ClusterConfig, InstantOf, LogBatch, LogIndex, LogState, Majority, Message,
    QuorumRule,
};

// 确定性时钟读数：与 `std::time::Instant` 不同，它有 `Default`，模拟才能从 0 起跑。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TestInstant(pub u64);

impl From<u64> for TestInstant {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl core::ops::Add<core::time::Duration> for TestInstant {
    type Output = Self;

    fn add(self, rhs: core::time::Duration) -> Self {
        Self(self.0 + u64::try_from(rhs.as_millis()).unwrap_or(u64::MAX))
    }
}

openpaxos_types::declare_paxos_types! {
    pub Cfg { Cmd = u64, CmdResult = u64, Instant = TestInstant }
}

/// 指定成员的集群（读写都用多数派）。
pub fn cluster(ids: &[u64]) -> ClusterConfig<Cfg> {
    let voters = ids.iter().map(|id| (*id, openpaxos_types::BasicNode));
    let quorum = BothQuorums::Single {
        read: QuorumRule::Majority(Majority::new(ids.iter().copied()).expect("非空")),
        write: QuorumRule::Majority(Majority::new(ids.iter().copied()).expect("非空")),
    };
    ClusterConfig::new(voters, quorum).expect("测试配置必须合法")
}

/// 标准三节点集群。
pub fn three_nodes() -> ClusterConfig<Cfg> {
    cluster(&[1, 2, 3])
}

/// 造一个刚启动的引擎。
pub fn engine(id: u64, config: ClusterConfig<Cfg>) -> Engine<Cfg> {
    let state = NodeState {
        promised: Ballot::zero(),
        accepted_ballot: Ballot::zero(),
        accepted_idx: 0,
        decided_idx: 0,
        committed_config: config.clone(),
        effective_config: config,
        inflight_config: None,
        mode: Mode::Follower,
        first_index: 1,
        last_index: 0,
        pending: openpaxos_engine::Pending::default(),
        last_config: None,
        synced_ballot: None,
    };
    Engine::new(
        id,
        openpaxos_types::Config {
            enable_pre_vote: false,
            ..openpaxos_types::Config::default()
        },
        state,
        InstantOf::<Cfg>::default(),
        0,
    )
}

/// 收集所有发出的消息。
pub fn sent(acts: &[Action<Cfg>]) -> Vec<(u64, Message<Cfg>)> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Net(NetOp::Send { to, msg }) => Some((*to, msg.clone())),
            _ => None,
        })
        .collect()
}

/// 收集所有「读本地日志并发出去」的请求。
pub fn read_logs(acts: &[Action<Cfg>]) -> Vec<(u64, LogIndex, LogIndex)> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Sm(SmOp::ReadLogAndSend { to, from, upto, .. }) => Some((*to, *from, *upto)),
            _ => None,
        })
        .collect()
}

/// 收集所有日志读取的用途，按目标节点排序。
pub fn read_purposes(acts: &[Action<Cfg>]) -> Vec<(u64, openpaxos_engine::ReadPurpose)> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Sm(SmOp::ReadLogAndSend { to, purpose, .. }) => Some((*to, *purpose)),
            _ => None,
        })
        .collect()
}

/// 收集所有日志写。
pub fn logs(acts: &[Action<Cfg>]) -> Vec<&LogBatch<Cfg>> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Log(op) => Some(&op.batch),
            _ => None,
        })
        .collect()
}

/// 构造一个持久化状态。
pub fn state_of(accepted: LogIndex, decided: LogIndex) -> LogState<Cfg> {
    LogState {
        first_index: 1,
        last_index: accepted.max(decided),
        accepted_idx: accepted.max(decided),
        decided_idx: decided,
        promised: Ballot::zero(),
        accepted_ballot: Ballot::zero(),
        last_config: None,
    }
}

/// 一个已当选、进入 `Accept` 阶段的三节点 leader。
///
/// 手工喂 `Promise` + `Accepted` 走完 `Recover → Sync → Accept`：
/// 只喂 `Promise` 会让引擎停在 `Sync`（它在等 voter 对 `AcceptSync` 的确认），
/// 而 `Sync` 阶段不受理写与读——测试若只喂一半，断言失败的原因会很误导。
pub fn elected_leader() -> Engine<Cfg> {
    elected_leader_with(three_nodes())
}

/// 在指定成员配置上当选的 leader。
pub fn elected_leader_with(config: ClusterConfig<Cfg>) -> Engine<Cfg> {
    let voters: Vec<u64> = config
        .voter_ids()
        .into_iter()
        .filter(|id| *id != 1)
        .collect();
    let mut e = engine(1, config);
    let mut t = 10_000u64;
    e.handle(Event::Tick {
        now: TestInstant(t),
    });
    while e.state.leader_ballot().is_none() {
        t += 10;
        e.handle(Event::Tick {
            now: TestInstant(t),
        });
        assert!(t < 40_000, "选举没有发生");
    }
    let ballot = e.state.leader_ballot().expect("应已发起竞选");
    for from in &voters {
        e.handle(Event::Recv {
            from: *from,
            msg: Message::Promise {
                ballot,
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
            },
        });
    }
    // `AcceptSync` 的确认：`upto` 用 0（测试集群的日志是空的）。
    for from in &voters {
        e.handle(Event::Recv {
            from: *from,
            msg: Message::Accepted { ballot, upto: 0 },
        });
    }
    assert!(
        matches!(
            e.state.leader_phase(),
            Some(openpaxos_engine::LeaderPhase::Accept)
        ),
        "辅助函数必须把引擎推进到 Accept 阶段，否则写/读都会被拒"
    );
    e
}

/// 三节点集群 + 一个指定 id 的 learner。
pub fn cluster_with_learner(learner: u64) -> ClusterConfig<Cfg> {
    let base = three_nodes();
    // `BasicNode` 是零大小类型，clippy 会建议用 `BTreeSet`——但 `ClusterConfig` 的
    // 契约是 `BTreeMap<NodeId, Node>`（真实系统里 Node 是地址 + 连接池），测试只是恰好用了 `()`。
    #[allow(clippy::zero_sized_map_values)]
    let learners: std::collections::BTreeMap<u64, openpaxos_types::BasicNode> =
        std::iter::once((learner, openpaxos_types::BasicNode)).collect();
    ClusterConfig::with_learners(base.voters.clone(), learners, base.quorum.clone())
        .expect("测试配置必须合法")
}
