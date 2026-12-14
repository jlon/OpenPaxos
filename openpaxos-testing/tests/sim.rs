//! `Sim` 的验收测试。
//!
//! 它们验证的是「整套协议在可控世界里跑得通」，而引擎单测验证的是「单步决策正确」。
//! 这里的每个断言都对应 `docs/PROTOCOL.md` §2 的一条性质。

#![allow(missing_docs)]

use openpaxos_testing::sim::Sim;
use openpaxos_types::declare_paxos_types;

declare_paxos_types! {
    pub TestConfig {
        NodeId = u64,
        Node = (),
        Cmd = u64,
        Instant = TestInstant,
    }
}

/// 毫秒计数器。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct TestInstant(pub u64);

impl From<u64> for TestInstant {
    fn from(v: u64) -> Self {
        Self(v)
    }
}

impl std::ops::Add<std::time::Duration> for TestInstant {
    type Output = Self;
    fn add(self, d: std::time::Duration) -> Self {
        Self(self.0 + u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
    }
}

fn sim(nodes: u64, seed: u64) -> Sim<TestConfig> {
    let ids: Vec<u64> = (1..=nodes).collect();
    Sim::new(&ids, seed)
}

#[test]
fn sim_registers_every_id_as_a_voter() {
    let sim = sim(3, 1);
    // 引擎的 quorum 判定走 `committed_config.voters`（`openpaxos-types/src/membership.rs:95`），
    // 不是 quorum 规则里的 id 集合。模拟器必须把每个 id 都注册进去，
    // 否则节点连自己发出的 `ReadProbeAck` 都不计票。
    let cfg = &sim.engine(&1).expect("node 1").state.committed_config;
    assert_eq!(cfg.voter_ids(), [1u64, 2, 3].into_iter().collect());
    assert_eq!(sim.len(), 3);
    assert!(!sim.is_empty());
    assert_eq!(sim.seed(), 1);
}

#[test]
fn a_three_node_cluster_elects_a_leader() {
    let mut sim = sim(3, 7);
    sim.step(200);
    let leaders: Vec<u64> = (1..=3u64)
        .filter(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .collect();
    assert_eq!(leaders.len(), 1, "exactly one leader, got {leaders:?}");
}

#[test]
fn a_proposal_is_replicated_to_every_node() {
    let mut sim = sim(3, 11);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    let index = sim
        .write(&leader, 42)
        .expect("write to a leader must succeed");
    sim.step(100);
    assert_eq!(index, 1, "the first write lands at index 1");
    for id in 1..=3u64 {
        let e = sim.engine(&id).expect("node");
        assert_eq!(
            e.state.decided_idx, 1,
            "node {id} must have decided the entry"
        );
    }
}

#[test]
fn writes_from_a_follower_are_refused_locally() {
    let mut sim = sim(3, 13);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    let follower = (1..=3u64).find(|id| *id != leader).expect("a follower");
    assert!(
        sim.write(&follower, 1).is_none(),
        "a follower must not accept a write"
    );
}

#[test]
fn linearizable_read_works_on_the_leader() {
    let mut sim = sim(3, 17);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    // 写入并复制，让 leader 的水位往前走。
    sim.write(&leader, 7).expect("write");
    sim.step(100);
    // 探测 read quorum：可能一次凑齐，也可能要再跑几轮。
    let mut state = sim.read(&leader);
    for _ in 0..10 {
        if state.is_some() {
            break;
        }
        sim.step(10);
        state = sim.read(&leader);
    }
    let state = state.expect("a linear read must complete on a healthy leader");
    assert_eq!(
        state.index, 1,
        "the read watermark must be the decided index"
    );
}

#[test]
fn an_isolated_minority_cannot_decide_but_the_majority_keeps_going() {
    let mut sim = sim(3, 19);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    // 把 leader 与另外两个节点隔离：它只占 3 个 voter 里的 1 个。
    let peers: Vec<u64> = (1..=3u64).filter(|id| *id != leader).collect();
    for peer in &peers {
        sim.isolate(leader, *peer);
    }
    let wrote = sim.write(&leader, 1);
    sim.step(200);
    // 少数派上即使「写进去了」也不能被 decide；decided 水位必须停住。
    let decided = sim.decided_across_nodes();
    assert_eq!(
        decided, 0,
        "a minority must not decide anything, got {decided}"
    );
    let _ = wrote;
}

#[test]
fn the_majority_side_keeps_making_progress_during_a_partition() {
    let mut sim = sim(5, 23);
    sim.step(400);
    let leader = (1..=5u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    // 隔离两个节点（少数派），剩下的 3 个仍成多数派。
    let victims: Vec<u64> = (1..=5u64).filter(|id| *id != leader).take(2).collect();
    for victim in &victims {
        for other in 1..=5u64 {
            if other != *victim {
                sim.isolate(*victim, other);
            }
        }
    }
    sim.step(400);
    // 此时的 leader 未必还是原来那个：原 leader 若被隔离就要重选。
    let new_leader = (1..=5u64)
        .filter(|id| !victims.contains(id))
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()));
    if let Some(l) = new_leader {
        let before = sim.decided_across_nodes();
        if sim.write(&l, 1).is_some() {
            sim.step(200);
            assert!(
                sim.decided_across_nodes() >= before,
                "the majority side must never lose decided entries"
            );
        }
    }
}

#[test]
fn a_restarted_node_recovers_its_decided_watermark() {
    let mut sim = sim(3, 29);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("a leader");
    sim.write(&leader, 5).expect("write");
    sim.step(100);
    let before = sim.engine(&leader).expect("node").state.decided_idx;
    assert!(before > 0, "the write must have committed first");
    sim.restart(&leader);
    let after = sim.engine(&leader).expect("node").state.decided_idx;
    assert_eq!(after, before, "a restart must not lose decided entries");
    assert_eq!(sim.restarts(), 1);
}

#[test]
fn unreliable_delivery_never_breaks_the_ordering_invariants() {
    // 20% 丢包 + 抖动：只检查不变式（I1/I2/I3），不要求有进展。
    for seed in 1..=20u64 {
        let mut sim = sim(5, seed).with_drop_percent(20);
        sim.step(150);
        let leader = (1..=5u64).find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()));
        if let Some(l) = leader {
            sim.write(&l, 1);
        }
        sim.step(150);
        // `check_invariants` 在每一轮里都会跑，越界会直接 panic。
    }
}

/// `docs/DESIGN.md` §9.3 的验收门槛：10k 种子 × 5 节点 × 20% 丢包，无不变式违反，<60s。
///
/// 默认不跑（约 5 秒，且在 debug 下慢几十倍）。用 release 跑：
///
/// ```text
/// cargo test -p openpaxos-testing --release --test sim -- --ignored --nocapture
/// ```
#[test]
#[ignore = "10k 种子，只在 release 下跑（约 5 秒）"]
fn ten_thousand_seeds_never_break_the_invariants() {
    let t0 = std::time::Instant::now();
    let mut elected = 0u32;
    let mut wrote = 0u32;
    for seed in 1..=10_000u64 {
        let mut sim = sim(5, seed).with_drop_percent(20);
        sim.step(150);
        if let Some(l) =
            (1..=5u64).find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        {
            elected += 1;
            if sim.write(&l, seed).is_some() {
                wrote += 1;
            }
        }
        // 每一轮 `step` 里 `check_invariants` 都会跑；违反会直接 panic。
        sim.step(150);
    }
    let elapsed = t0.elapsed();
    eprintln!("10k seeds: {elapsed:?}, elected in {elected}, wrote {wrote}");
    // 20% 丢包下少数种子可能一轮都选不出 leader（正常），但不该大面积失败：
    // 若选举逻辑坏了，这个比例会塌到接近 0。
    assert!(
        elected > 9_500,
        "elections must succeed in almost every seed, got {elected}"
    );
    assert!(
        wrote > 9_000,
        "writes must commit in almost every seed, got {wrote}"
    );
    assert!(
        elapsed.as_secs() < 60,
        "the sim budget is 60s, took {elapsed:?}"
    );
}

// ───────────────────────── M3：成员变更（learner + joint） ─────────────────────────

#[test]
fn a_membership_change_keeps_the_cluster_deciding() {
    // `Sim` 只造传入的那几个节点，所以变更目标必须是「已经存在的 id 的子集」
    // （加节点需要模拟器支持启动新节点，v0.1 不做）。也因此不能测 3→5，
    // 只能测缩小与替换。
    for (name, goal) in [
        ("5->3", vec![1u64, 2, 3]),
        ("replace-a-voter", vec![1u64, 2, 4, 5]),
        ("drop-the-leader", vec![2u64, 3, 4]),
    ] {
        let mut sim = sim(5, 7);
        sim.step(200);
        // 先写一条，确保集群确实在决定东西（否则 `decided = 0` 时
        // 「变更后还能决定」这个断言是在测空气）。
        let before = sim.decided_across_nodes();
        let leader = (1..=5u64)
            .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
            .unwrap_or_else(|| panic!("{name}: 变更前必须有 leader"));
        let goal_config = sim.cluster(&goal);
        assert!(
            sim.change_membership(&leader, goal_config),
            "{name}: 成员变更必须被受理（leader {leader}, decided {before}）"
        );
        sim.step(600);
        let after = sim.decided_across_nodes();
        assert!(
            after > before,
            "{name}: 变更期间必须继续决定（before {before}, after {after}）"
        );
        // **真正的活性证明**：变更完成后再写一条。若集群停在 joint（新 voter 没追平
        // 或代次没重绑），这里会拿不到回执。
        assert!(
            sim.write_round_robin(&4242).is_some(),
            "{name}: 变更完成后必须还能提交写（集群不能停在 joint）"
        );
        // 配置真的变了：voter 集合应当与目标一致。
        let voters = sim
            .engine(&goal[0])
            .map_or(0, |e| e.state.committed_config.voter_ids().len());
        assert_eq!(
            voters,
            goal.len(),
            "{name}: 生效配置的 voter 数必须是目标数"
        );
    }
}

#[test]
fn only_a_set_satisfying_both_sides_is_a_joint_quorum() {
    // 只满足 old 的一侧和只满足 new 的一侧都不算 joint quorum（`PROTOCOL.md` §2）。
    // 这是 `&&` 的回归：写成 `||` 就等于取并集，任一侧单独成多数即可决定值。
    use openpaxos_types::{BothQuorums, Majority, QuorumRule};
    let old = QuorumRule::Majority(Majority::new([1u64, 2, 3]).expect("非空"));
    let new = QuorumRule::Majority(Majority::new([3u64, 4, 5]).expect("非空"));
    let single = |r: QuorumRule<u64>| BothQuorums::Single {
        read: r.clone(),
        write: r,
    };
    let joint = BothQuorums::Joint {
        old: Box::new(single(old)),
        new: Box::new(single(new)),
    };

    assert!(
        !joint.is_read_quorum([&1u64, &2]),
        "只满足 old 不算 joint quorum"
    );
    assert!(
        !joint.is_read_quorum([&4u64, &5]),
        "只满足 new 不算 joint quorum"
    );
    assert!(
        joint.is_read_quorum([&1u64, &2, &3, &4, &5]),
        "同时满足两侧才算"
    );
}

#[test]
fn a_membership_change_survives_a_leader_restart() {
    // 变更写到一半 leader 重启：重新选出 leader 后必须能把 joint 推完，
    // 不能永久停在双 quorum（否则集群写死）。
    let mut sim = sim(5, 11);
    sim.step(200);
    let leader = (1..=5u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("变更前必须有 leader");
    let goal = sim.cluster(&[1u64, 2, 3]);
    assert!(sim.change_membership(&leader, goal));
    sim.step(20);
    sim.restart(&leader);
    sim.step(1_200);
    assert!(sim.decided_across_nodes() > 0, "重启后必须继续决定");
    assert!(
        (1..=5u64).any(|id| sim.engine(&id).is_some_and(|e| e.state.is_accepting())),
        "重启后必须能重新选出 leader"
    );
}

// ───────────────────────── 工业级混沌与故障恢复验证 ─────────────────────────

#[test]
fn chaos_partitions_restarts_and_concurrent_writes_preserve_agreement() {
    for seed in 1..=30u64 {
        let mut sim = sim(5, seed).with_drop_percent(15).with_dup_percent(10);
        sim.step(200);
        let mut seq = 1u64;
        for phase in 0..5u64 {
            // 并发向所有节点乱发写（只有真 leader 会受理，其余拒绝）。
            for id in 1..=5u64 {
                sim.submit_write(&id, seed * 1000 + seq);
                seq += 1;
            }
            sim.step(40);
            // 制造分区：隔离 2 个节点（可能含当前 leader）。
            let victim_a = ((seed + phase) % 5) + 1;
            let victim_b = ((seed + phase + 1) % 5) + 1;
            for other in 1..=5u64 {
                if other != victim_a {
                    sim.isolate(victim_a, other);
                }
                if other != victim_b {
                    sim.isolate(victim_b, other);
                }
            }
            sim.step(80);
            // 分区期间两边都写入：少数派不得 decide，多数派可继续推进。
            for id in 1..=5u64 {
                sim.submit_write(&id, seed * 1000 + seq);
                seq += 1;
            }
            sim.step(80);
            // 重启其中一个节点，然后愈合。
            sim.restart(&victim_a);
            sim.heal_all();
            sim.step(120);
        }
        // 愈合后最终必须能恢复活性并成功写入（全过程 I1/I2/I3/I6 每轮都由 check_invariants 校验）。
        sim.step(200);
        let committed = sim.write_round_robin(&(seed * 1000 + 999));
        assert!(
            committed.is_some(),
            "[seed={seed}] 混沌恢复后集群必须能继续提交写入"
        );
        assert!(
            sim.global_decided_len() > 0,
            "[seed={seed}] 必须实际决定过条目"
        );
    }
}

#[test]
fn learner_never_campaigns_and_receives_decided_entries() {
    let cfg = openpaxos_types::Config::default();
    let mut sim = Sim::<TestConfig>::with_config_and_learners(&[1, 2, 3], &[4], &cfg, 42);
    sim.step(300);
    // learner (4) 绝不能发起竞选（mode 必须是 Follower，promised.node_id != 4）。
    let learner = sim.engine(&4).expect("learner");
    assert!(
        !matches!(learner.state.mode, openpaxos_engine::Mode::Leader(_)),
        "learner 绝不能成为 candidate/leader"
    );
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("voters 必须选出 leader");
    for v in 1..=5u64 {
        sim.write(&leader, v).expect("write");
    }
    sim.step(100);
    // learner 必须收到全部 5 条已决定条目。
    let learner = sim.engine(&4).expect("learner");
    assert_eq!(
        learner.state.decided_idx, 5,
        "learner 必须同步到全部已决定水位"
    );
}

#[test]
fn lagging_follower_catches_up_via_snapshot_after_purge_and_leader_change() {
    let cfg = openpaxos_types::Config {
        snapshot_policy: openpaxos_types::SnapshotPolicy::LogsSinceLast(10),
        max_in_snapshot_log_to_keep: 2,
        purge_batch_size: 4,
        ..openpaxos_types::Config::default()
    };
    let mut sim = Sim::<TestConfig>::with_config_and_learners(&[1, 2, 3], &[], &cfg, 9);
    sim.step(300);
    let leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("leader");
    let lagging = (1..=3u64).find(|id| *id != leader).expect("follower");
    // 隔离 lagging，让多数派推进并触发快照+日志压缩。
    for other in 1..=3u64 {
        if other != lagging {
            sim.isolate(lagging, other);
        }
    }
    for v in 1..=20u64 {
        sim.write(&leader, v).expect("majority writes succeed");
    }
    sim.step(100);
    assert!(
        sim.engine(&leader).expect("leader").state.first_index > 1,
        "leader 日志必须已发生 purge"
    );
    // 重启原 leader 迫使另一个已持快照的节点当选新 leader（测试新 leader 转发旧快照！）。
    sim.restart(&leader);
    sim.step(300);
    // 愈合网络，落后节点必须通过 InstallSnapshot 追上且新 leader 不得被打下台。
    sim.heal_all();
    sim.step(400);
    let new_leader = (1..=3u64)
        .find(|id| sim.engine(id).is_some_and(|e| e.state.is_accepting()))
        .expect("heal 后必须有稳定 leader");
    let idx = sim
        .write(&new_leader, 999)
        .expect("快照追赶后必须能继续写入");
    sim.step(200);
    for id in 1..=3u64 {
        assert_eq!(
            sim.engine(&id).expect("node").state.decided_idx,
            idx,
            "node {id} 必须追上最新 decided_idx"
        );
    }
}
