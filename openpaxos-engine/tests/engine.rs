//! 引擎的确定性测试。
//!
//! 没有网络、没有磁盘、没有时钟：全部事件手工喂入，断言只看引擎返回的 `Actions`。
//! 这也是 `Sim` 的雏形——引擎只要能这样驱动，确定性模拟就成立。

mod common;

use common::{
    Cfg, TestInstant, cluster, cluster_with_learner, elected_leader, elected_leader_with, engine,
    logs, read_logs, read_purposes, sent, state_of, three_nodes,
};
use openpaxos_engine::{
    Action, Engine, Event, Leader, LeaderPhase, Mode, NetOp, PendingWrite, Progress, ReadPurpose,
    SmOp, TimerKind, TimerOp,
};
use openpaxos_types::{
    Ballot, BothQuorums, ClusterConfig, Entry, InstantOf, IoError, IoPurpose, LogIndex, LogIoId,
    Message, NotAcceptedReason, RespondError, RespondWhen, Responder, SnapshotMeta, StoredEntry,
    WriteResult,
};
use std::sync::mpsc;
use std::time::Duration;

/// 写请求的应答通道。
type WriteRx = mpsc::Receiver<Result<WriteResult<Cfg>, RespondError>>;

/// 把一个 `Propose` 的 responder 接到 channel 上。
fn proposer() -> (Responder<WriteResult<Cfg>>, WriteRx) {
    let (tx, rx) = mpsc::channel();
    // 不能 `expect`：引擎在 `Drop` 里也要回执，那时接收端可能已经先被 drop。
    (
        Responder::new(move |r| {
            let _ = tx.send(r);
        }),
        rx,
    )
}

/// 竞选必须是 `Leader(Recover)`，不能是独立的 `Candidate` 变体。
fn assert_recovering(e: &Engine<Cfg>) {
    assert!(
        matches!(e.state.mode, Mode::Leader(_)),
        "竞选应处于 Leader(Recover) 模式"
    );
}

/// 推进时钟，直到引擎发起选举。
fn to_election(e: &mut Engine<Cfg>) {
    // 时钟必须单调：从一个足够远的时间点推进，否则第二次调用会退回 i=0 而永远到不了 deadline。
    let start = TestInstant(e.now.0 + 10_000);
    for i in 0..100u64 {
        let now = TestInstant(start.0 + i * 10);
        e.handle(Event::Tick { now });
        if matches!(e.state.leader_phase(), Some(LeaderPhase::Recover)) {
            assert_recovering(e);
            return;
        }
    }
    panic!("一直没有发起选举");
}

#[test]
fn leader_is_elected_after_read_quorum_of_promises() {
    let mut e = engine(1, three_nodes());
    to_election(&mut e);
    let ballot = e.state.leader_ballot().expect("应已发起竞选");

    // 三节点集群：两个承诺即 read quorum。
    for from in [2u64, 3u64] {
        e.handle(Event::Recv {
            from,
            msg: Message::Promise {
                ballot,
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
            },
        });
    }
    assert!(
        matches!(e.state.leader_phase(), Some(LeaderPhase::Accept)),
        "收到 read quorum 的 Promise 后应进入 Accept，实际 {:?}",
        e.state.leader_phase()
    );
    assert_eq!(
        e.state.accepted_ballot, ballot,
        "新 leader 的后缀必须打上自己的 ballot"
    );
}

#[test]
fn propose_is_rejected_before_becoming_leader() {
    let mut e = engine(1, three_nodes());
    let (respond, rx) = proposer();
    e.handle(Event::Propose {
        entries: vec![1],
        when: RespondWhen::Applied,
        respond,
    });
    assert_eq!(
        rx.try_recv().unwrap(),
        Err(RespondError::Dropped),
        "非 leader 必须立即拒绝"
    );
}

#[test]
fn accept_decide_before_sync_is_rejected() {
    let mut e = engine(2, three_nodes());
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot: Ballot::new(0, 1, 0, 1),
            from: 5,
            entries: vec![StoredEntry {
                index: 5,
                entry: Entry::Normal(9),
            }],
        },
    });
    // `promised` 被这条消息推到 ballot 1，但 `accepted_ballot` 仍是 0 → 低 ballot 被拒。
    assert!(
        sent(&acts).iter().any(|(_, m)| matches!(
            m,
            Message::NotAccepted {
                reason: NotAcceptedReason::BallotTooLow,
                ..
            }
        )),
        "未 Sync 就 AcceptDecide 必须被拒"
    );
    assert_eq!(e.state.accepted_idx, 0, "被拒的追加不能改动本地日志");
}

#[test]
fn stale_config_ballot_is_rejected_even_with_higher_round() {
    let mut e = engine(2, three_nodes());
    e.state.committed_config.config_id = 1;
    e.state.effective_config.config_id = 1;
    // 旧代次（0）但 round 极高：必须拒，否则被移出的旧 leader 能把配置打回。
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot: Ballot::new(0, 999, 0, 1),
            source: Ballot::new(0, 999, 0, 1),
        },
    });
    assert!(
        sent(&acts).iter().any(|(_, m)| matches!(
            m,
            Message::NotAccepted {
                reason: NotAcceptedReason::BallotTooLow,
                ..
            }
        )),
        "更旧代次的高 round ballot 必须被拒"
    );
    assert_eq!(
        e.state.accepted_ballot,
        Ballot::zero(),
        "被拒后不能接受该 ballot"
    );
}

#[test]
fn install_snapshot_behind_decided_is_rejected() {
    let mut e = engine(2, three_nodes());
    e.state.decided_idx = 10;
    e.state.accepted_idx = 10;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::InstallSnapshot {
            ballot: Ballot::new(0, 1, 0, 1),
            meta: SnapshotMeta {
                last_index: 5,
                last_ballot: Ballot::new(0, 1, 0, 1),
                snapshot_id: "s".into(),
                config: None,
            },
            data: vec![0u8].into(),
        },
    });
    assert!(
        sent(&acts).iter().any(|(_, m)| matches!(
            m,
            Message::NotAccepted {
                reason: NotAcceptedReason::StaleSnapshot,
                ..
            }
        )),
        "落后于 decided 的快照必须被拒（装上会抹掉已决定的值）"
    );
    assert!(e.pending_snapshot.is_none(), "被拒后不应挂起");
    assert_eq!(e.state.decided_idx, 10, "decided_idx 不能回退");
}

#[test]
fn accept_sync_truncates_to_decided_and_does_not_ack_early() {
    let mut e = engine(2, three_nodes());
    e.state.accepted_idx = 9;
    e.state.decided_idx = 3;
    let ballot = Ballot::new(0, 2, 0, 1);
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot,
            source: ballot,
        },
    });

    // 一次 recv 会产出两条日志写：先记 `promised`，再截断。要断言的是后者的 `truncate_from`。
    let batch = logs(&acts)
        .into_iter()
        .find(|b| b.truncate_from.is_some())
        .cloned()
        .expect("应有一条截断写");
    assert_eq!(
        batch.truncate_from,
        Some(4),
        "truncate_from 必须是 decided_idx + 1"
    );
    assert_eq!(e.state.accepted_idx, 3, "accepted_idx 应截断到 decided");
    assert!(
        !sent(&acts)
            .iter()
            .any(|(_, m)| matches!(m, Message::Accepted { .. })),
        "落盘前不能回 Accepted——否则等于谎称已持久化"
    );
}

#[test]
fn duplicate_accept_decide_is_idempotent() {
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 1;

    let msg = Message::AcceptDecide {
        ballot,
        from: 2,
        entries: vec![StoredEntry {
            index: 2,
            entry: Entry::Normal(7),
        }],
    };
    let first = e.handle(Event::Recv {
        from: 1,
        msg: msg.clone(),
    });
    assert_eq!(e.state.accepted_idx, 2);
    assert!(!logs(&first).is_empty(), "第一次应真的写");

    let second = e.handle(Event::Recv { from: 1, msg });
    assert!(logs(&second).is_empty(), "重复投递不应再写日志");
    assert_eq!(e.state.accepted_idx, 2);
}

#[test]
fn partial_overlap_accept_decide_appends_only_the_new_tail() {
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 3;

    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 2,
            entries: vec![
                StoredEntry {
                    index: 2,
                    entry: Entry::Normal(1),
                },
                StoredEntry {
                    index: 3,
                    entry: Entry::Normal(2),
                },
                StoredEntry {
                    index: 4,
                    entry: Entry::Normal(3),
                },
            ],
        },
    });
    let batch = logs(&acts).first().copied().cloned().expect("应写日志");
    assert_eq!(batch.entries.len(), 1, "只应追加新的一条");
    assert_eq!(batch.entries[0].index, 4);
    assert_eq!(e.state.accepted_idx, 4);
}

#[test]
fn gap_in_accept_decide_is_dropped() {
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 1;

    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 5,
            entries: vec![StoredEntry {
                index: 5,
                entry: Entry::Normal(1),
            }],
        },
    });
    assert!(logs(&acts).is_empty(), "有缺口不能接受");
    assert_eq!(e.state.accepted_idx, 1);
}

#[test]
fn leader_does_not_decide_before_its_own_write_is_durable() {
    // 单节点集群：自己既是唯一 voter，也只能在落盘后算一票（I4b）。
    let mut e = engine(1, cluster(&[1]));
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Accept,
        progress: [(1u64, Progress::new())].into_iter().collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });
    e.state.accepted_ballot = ballot;

    let (respond, _rx) = proposer();
    let acts = e.handle(Event::Propose {
        entries: vec![1],
        when: RespondWhen::Applied,
        respond,
    });
    assert!(!logs(&acts).is_empty(), "应写日志");
    assert_eq!(
        e.state.decided_idx, 0,
        "落盘前不能 decide——否则崩溃会丢已应答的写"
    );

    // 落盘后再喂 write 完成事件：这一次才能 decide。
    let decided_log = logs(&acts)[0].clone();
    let _ = decided_log;
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 1,
            purpose: IoPurpose::Appended,
        },
        state: state_of(1, 0),
        result: Ok(()),
    });
    assert_eq!(
        e.state.decided_idx, 1,
        "自己落盘 + 唯一 voter ⇒ 立刻 decide"
    );
}

#[test]
fn decided_write_responds_only_after_decided_idx_is_durable() {
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 1;
    e.state.decided_idx = 0;

    // 放入一个 `when == Decided` 的挂起写。
    let (respond, rx) = proposer();
    e.state.pending.decided_pending.insert(
        1,
        openpaxos_engine::PendingWrite {
            first_index: 1,
            count: 1,
            respond,
        },
    );

    e.handle(Event::Recv {
        from: 1,
        msg: Message::Decide { ballot, upto: 1 },
    });
    assert!(rx.try_recv().is_err(), "decided_idx 还没落盘，不能应答");

    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 1,
            purpose: IoPurpose::Decided,
        },
        state: state_of(1, 1),
        result: Ok(()),
    });
    assert!(rx.try_recv().is_ok(), "decided_idx 落盘后必须应答");
}

#[test]
fn snapshot_install_ahead_of_decided_is_accepted_and_resets_watermarks() {
    let mut e = engine(2, three_nodes());
    e.state.decided_idx = 3;
    e.state.accepted_idx = 9;
    let meta = SnapshotMeta {
        last_index: 7,
        last_ballot: Ballot::new(0, 2, 0, 1),
        snapshot_id: "s2".into(),
        config: None,
    };

    e.handle(Event::Recv {
        from: 1,
        msg: Message::InstallSnapshot {
            ballot: Ballot::new(0, 1, 0, 1),
            meta: meta.clone(),
            data: vec![1u8].into(),
        },
    });
    assert!(e.pending_snapshot.is_some(), "应挂起等待安装完成");

    e.handle(Event::SnapshotInstalled {
        meta,
        result: Ok(()),
    });
    assert_eq!(e.state.decided_idx, 7, "I10：decided_idx 应推到快照末尾");
    assert_eq!(e.state.accepted_idx, 7, "I10：accepted_idx 应等于快照末尾");
    assert_eq!(e.state.accepted_ballot, Ballot::new(0, 2, 0, 1));
    assert!(e.pending_snapshot.is_none());
}

#[test]
fn io_failure_on_storage_fails_all_pending() {
    let mut e = engine(2, three_nodes());
    let (respond, rx) = proposer();
    e.state.pending.writes.insert(
        1,
        openpaxos_engine::PendingWrite {
            first_index: 1,
            count: 1,
            respond,
        },
    );
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot: Ballot::zero(),
            upto: 1,
            purpose: IoPurpose::Appended,
        },
        state: state_of(0, 0),
        result: Err(IoError::Storage(Box::new(std::io::Error::other(
            "disk gone",
        )))),
    });
    assert!(
        matches!(rx.try_recv(), Ok(Err(_))),
        "存储失败必须立即以 Err 回执，不能让客户端挂到超时"
    );
    assert!(
        e.state.pending.writes.is_empty(),
        "存储失败必须清空挂起表，不能永久悬挂"
    );
}

#[test]
fn drop_fails_all_pending_requests() {
    let (respond, rx) = proposer();
    {
        let mut e = engine(2, three_nodes());
        e.state.pending.writes.insert(
            1,
            openpaxos_engine::PendingWrite {
                first_index: 1,
                count: 1,
                respond,
            },
        );
    }
    // 引擎被 drop：客户端不能永久挂起。
    // 报 `Shutdown` 而不是 `Dropped`——后者在门面层会被映射成 `ForwardToLeader`，
    // 让调用方去重试另一个节点，而真实原因是本节点正在下线。
    assert_eq!(rx.try_recv().unwrap(), Err(RespondError::Shutdown));
}

#[test]
fn leader_heartbeat_carries_commit_index() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Accept,
        progress: [
            (1u64, Progress::new()),
            (2, Progress::new()),
            (3, Progress::new()),
        ]
        .into_iter()
        .collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });
    e.state.decided_idx = 5;
    e.handle(Event::Tick {
        now: InstantOf::<Cfg>::default() + Duration::from_secs(1),
    });
    // 第二次 tick 才会到 heartbeat_deadline。
    let acts = e.handle(Event::Tick {
        now: InstantOf::<Cfg>::default() + Duration::from_secs(2),
    });
    let beats: Vec<_> = sent(&acts)
        .into_iter()
        .filter_map(|(to, m)| match m {
            Message::Heartbeat { commit, .. } => Some((to, commit)),
            _ => None,
        })
        .collect();
    assert!(!beats.is_empty(), "leader 空闲时应发心跳");
    assert!(
        beats.iter().all(|(_, c)| *c == 5),
        "心跳必须携带 decided_idx"
    );
    assert!(beats.iter().all(|(to, _)| *to != 1), "不应给自己发心跳");
}

#[test]
fn stale_ballot_message_is_ignored_without_state_change() {
    let mut e = engine(2, three_nodes());
    let high = Ballot::new(0, 5, 0, 1);
    e.state.promised = high;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::Prepare {
            ballot: Ballot::new(0, 3, 0, 1),
            last: None,
        },
    });
    assert!(
        !sent(&acts)
            .iter()
            .any(|(_, m)| matches!(m, Message::Promise { .. })),
        "对更低 ballot 的 Prepare 不应回 Promise"
    );
    assert!(
        sent(&acts).iter().any(|(_, m)| matches!(
            m,
            Message::NotAccepted {
                ballot: b,
                reason: NotAcceptedReason::BallotTooLow
            } if *b == high
        )),
        "对更低 ballot 的 Prepare 应回 NotAccepted 告知当前最高 promised，防止分裂投票活锁"
    );
    assert_eq!(e.state.promised, high);
}

#[test]
fn higher_ballot_forces_step_down() {
    let mut e = engine(1, three_nodes());
    let mine = Ballot::new(0, 1, 0, 1);
    e.state.mode = Mode::Leader(Leader {
        ballot: mine,
        phase: LeaderPhase::Accept,
        progress: [(1u64, Progress::new())].into_iter().collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });
    e.state.promised = mine;
    e.handle(Event::Recv {
        from: 2,
        msg: Message::Prepare {
            ballot: Ballot::new(0, 9, 0, 2),
            last: None,
        },
    });
    assert!(
        matches!(e.state.mode, Mode::Follower),
        "看到更高 ballot 必须让位"
    );
    assert_eq!(e.state.promised, Ballot::new(0, 9, 0, 2));
}

#[test]
fn replication_starts_only_after_the_peer_is_synced() {
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::new(0, 1, 0, 1);
    e.state.accepted_idx = 8;
    e.state.last_index = 8;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::FetchLog {
            ballot: Ballot::new(0, 1, 0, 1),
            from: 3,
            upto: 6,
        },
    });
    // 引擎不读 payload，只发一个「读 3..=6 发给 1」的动作。
    assert_eq!(read_logs(&acts), vec![(1, 3, 6)], "应精确请求 [3, 6]");
}

#[test]
fn replication_and_adoption_use_different_read_purposes() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.mode = Mode::Follower;

    // 落后节点回答别人的 FetchLog → Adopt
    e.state.accepted_idx = 6;
    e.state.last_index = 6;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::FetchLog {
            ballot,
            from: 3,
            upto: 6,
        },
    });
    let purpose = acts.iter().find_map(|a| match a {
        Action::Sm(SmOp::ReadLogAndSend { purpose, .. }) => Some(*purpose),
        _ => None,
    });
    assert_eq!(
        purpose,
        Some(ReadPurpose::Adopt),
        "FetchLog 的读是为了让对端采用"
    );
}

#[test]
fn fetch_log_clamps_to_local_accepted() {
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::new(0, 1, 0, 1);
    e.state.accepted_idx = 4;
    e.state.last_index = 4;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::FetchLog {
            ballot: Ballot::new(0, 1, 0, 1),
            from: 3,
            upto: 99,
        },
    });
    let read: Vec<_> = read_logs(&acts);
    assert_eq!(read, vec![(1, 3, 4)], "不能承诺自己没有的索引");
}

#[test]
fn leader_replicates_new_writes_only_to_synced_peers() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    let mut progress = std::collections::BTreeMap::new();
    for id in [1u64, 2, 3] {
        progress.insert(id, Progress::new());
    }
    // 只有 2 号完成了 Sync；3 号还没有。
    progress.get_mut(&2).unwrap().synced_ballot = Some(ballot);
    progress.get_mut(&1).unwrap().synced_ballot = Some(ballot);
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Accept,
        progress,
        sync_up_to: 0,
        promises: Vec::new(),
    });

    let (respond, _rx) = proposer();
    let acts = e.handle(Event::Propose {
        entries: vec![1, 2],
        when: RespondWhen::Applied,
        respond,
    });

    assert_eq!(
        read_purposes(&acts),
        vec![(2, ReadPurpose::Replicate)],
        "只给已同步的 peer 复制"
    );
    assert_eq!(
        read_logs(&acts),
        vec![(2, 1, 2)],
        "应把 [1, 2] 两条一起复制给 2 号"
    );
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::AcceptSync { .. })),
        "未同步的 peer 只能收到 AcceptSync"
    );
    assert!(
        !sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::LogSuffix { .. })),
        "绝不能给未同步的 peer 发日志"
    );
}

#[test]
fn sync_completes_on_write_quorum_not_on_all_voters() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 4;
    let mut progress = std::collections::BTreeMap::new();
    for id in [1u64, 2, 3] {
        progress.insert(id, Progress::new());
    }
    // 自己已落盘到 4；2 号已同步到 4；3 号永不响应。
    let me = progress.get_mut(&1).unwrap();
    me.self_durable = 4;
    me.matched = 4;
    me.synced_ballot = Some(ballot);
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Sync { source: ballot },
        progress,
        sync_up_to: 4,
        promises: Vec::new(),
    });

    // 只等 2 号的 ack（三节点 write quorum = 2）。
    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::Accepted { ballot, upto: 4 },
    });
    assert!(
        matches!(e.state.leader_phase(), Some(LeaderPhase::Accept)),
        "write quorum 已同步就该进 Accept，不能等所有 voter（3 号已死）"
    );
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::AcceptSync { .. })),
        "进 Accept 时应给尚未同步的 peer 发 AcceptSync"
    );
}

#[test]
fn sync_does_not_complete_before_own_write_is_durable() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 4;
    let mut progress = std::collections::BTreeMap::new();
    for id in [1u64, 2, 3] {
        progress.insert(id, Progress::new());
    }
    // 自己是 leader，但 `self_durable` 还停在 0（本地写没落盘）。
    progress.get_mut(&1).unwrap().self_durable = 0;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Sync { source: ballot },
        progress,
        sync_up_to: 4,
        promises: Vec::new(),
    });

    e.handle(Event::Recv {
        from: 2,
        msg: Message::Accepted { ballot, upto: 4 },
    });
    assert!(
        matches!(e.state.leader_phase(), Some(LeaderPhase::Sync { .. })),
        "自己没落盘就不能进 Accept——那会把未持久化的内容复制出去"
    );
}

#[test]
fn overwritten_write_is_answered_not_left_hanging() {
    // 客户端写了一笔，然后新 leader 用 AcceptSync 把我这段截掉。
    // 这一笔永远不会 apply，必须立刻回 Err(Overwritten)，否则客户端挂到进程退出。
    let mut e = engine(2, three_nodes());
    let (respond, rx) = proposer();
    e.state.pending.writes.insert(
        7,
        PendingWrite {
            first_index: 7,
            count: 1,
            respond,
        },
    );
    e.state.accepted_idx = 7;
    e.state.decided_idx = 3;

    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot: Ballot::new(0, 2, 0, 1),
            source: Ballot::zero(),
        },
    });
    assert_eq!(
        rx.try_recv().unwrap(),
        Err(RespondError::Overwritten),
        "被覆盖的写必须收到 Overwritten"
    );
    assert!(e.state.pending.writes.is_empty(), "覆盖后不能留着表项");
}

#[test]
fn accepted_ack_does_not_claim_unflushed_entries() {
    // L2b：`Accepted{upto}` 必须是**已落盘**的水位。
    // 场景：一批 1..=2 正在落盘，同时又来了一批 3..=4（乐观推进 accepted_idx = 4）。
    // 第一批的完成事件到达时若读 accepted_idx，就会 ack 到 4——把还没写盘的 3、4 谎称已持久。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    // leader 1 先发一条 AcceptDecide 建立 `peer_leader`，然后发 1..=2。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 1,
            entries: vec![
                StoredEntry {
                    index: 1,
                    entry: Entry::Normal(1),
                },
                StoredEntry {
                    index: 2,
                    entry: Entry::Normal(2),
                },
            ],
        },
    });
    assert_eq!(e.state.accepted_idx, 2);
    // 第二批 3..=4 到达，`accepted_idx` 被乐观推进到 4（还没落盘）。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 3,
            entries: vec![
                StoredEntry {
                    index: 3,
                    entry: Entry::Normal(3),
                },
                StoredEntry {
                    index: 4,
                    entry: Entry::Normal(4),
                },
            ],
        },
    });
    assert_eq!(e.state.accepted_idx, 4, "乐观推进到 4");
    // 现在第一批的落盘完成事件才到。
    let acts = e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 2,
            purpose: IoPurpose::Appended,
        },
        state: state_of(2, 0),
        result: Ok(()),
    });
    let upto = acts.iter().find_map(|a| match a {
        Action::Net(NetOp::Send {
            msg: Message::Accepted { upto, .. },
            ..
        }) => Some(*upto),
        _ => None,
    });
    assert_eq!(
        upto,
        Some(2),
        "ack 只能是这一批真正落盘的水位，不能让 accepted_idx 冒充"
    );
}

#[test]
fn stale_ballot_ack_does_not_move_synced_ballot_backwards() {
    let mut e = engine(1, three_nodes());
    let current = Ballot::new(0, 5, 0, 1);
    e.state.mode = Mode::Leader(Leader {
        ballot: current,
        phase: LeaderPhase::Accept,
        progress: [(1u64, Progress::new()), (2, Progress::new())]
            .into_iter()
            .collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });
    e.state.promised = current;
    if let Mode::Leader(l) = &mut e.state.mode {
        l.progress.get_mut(&2).unwrap().synced_ballot = Some(current);
    }
    // 一条迟到的、旧 ballot 的 ack
    e.handle(Event::Recv {
        from: 2,
        msg: Message::Accepted {
            ballot: Ballot::new(0, 3, 0, 2),
            upto: 9,
        },
    });
    if let Mode::Leader(l) = &e.state.mode {
        assert_eq!(
            l.progress[&2].synced_ballot,
            Some(current),
            "旧 ballot 的 ack 不能把 synced_ballot 改回去"
        );
        assert_eq!(l.progress[&2].matched, 0, "更不能推进 matched");
    }
}

#[test]
fn failed_promised_flush_rolls_back_and_drops_the_vote() {
    let mut e = engine(1, three_nodes());
    to_election(&mut e);
    let ballot = e.state.leader_ballot().unwrap();
    assert!(e.self_votes.contains(&ballot), "竞选时应记下自票");

    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 0,
            purpose: IoPurpose::Promised,
        },
        state: state_of(0, 0),
        result: Err(IoError::Storage(Box::new(std::io::Error::other(
            "disk gone",
        )))),
    });
    assert!(e.self_votes.is_empty(), "落盘失败的自票必须作废");
    assert_eq!(
        e.state.promised,
        Ballot::zero(),
        "promised 必须回退，否则内存与磁盘分叉"
    );
    assert!(
        matches!(e.state.mode, Mode::Follower),
        "没有持久承诺就不能继续当 leader"
    );
}

#[test]
fn recovering_candidate_retries_prepare_instead_of_deadlocking() {
    // 活性：Recover 阶段的 `Prepare` 丢光时，候选者必须到点重发。
    // 若只发心跳甚至什么都不发，节点会永久停在 Recover——它不再触发选举超时，
    // 也永远凑不出 read quorum，整个集群在这个节点上死锁。
    let mut e = engine(1, three_nodes());
    to_election(&mut e);
    let ballot = e.state.leader_ballot().unwrap();
    let sent_before = sent(&e.handle(Event::Tick {
        now: TestInstant(e.now.0),
    }))
    .len();

    // 跨过选举超时。
    let later = TestInstant(e.now.0 + 10_000);
    let acts = e.handle(Event::Tick { now: later });
    let prepares: Vec<_> = sent(&acts)
        .into_iter()
        .filter(|(to, m)| {
            matches!(m, Message::Prepare { ballot: b, .. } if *b == ballot) && *to != 1
        })
        .collect();
    assert_eq!(prepares.len(), 2, "应重发 Prepare 给两个 peer");
    assert!(
        !sent(&acts)
            .iter()
            .any(|(_, m)| matches!(m, Message::Heartbeat { .. })),
        "候选者不能冒充 leader 发心跳"
    );
    let _ = sent_before;
    assert_eq!(e.state.leader_ballot(), Some(ballot), "重发不能自增 ballot");
}

#[test]
fn two_campaigns_do_not_lose_the_earlier_vote() {
    // 第一次竞选的 `promised` 还没落盘就退位，然后重新竞选。
    // 若自票是单槽 `Option`，旧的那张票会被新票覆盖，而磁盘上可能已经持久化了旧 ballot
    // ——「投了票但计不进去」，同一轮可能谁都不够多数。
    let mut e = engine(1, three_nodes());
    to_election(&mut e);
    let first = e.state.leader_ballot().unwrap();

    // 收到更高 ballot 的 Prepare → 退位。
    e.handle(Event::Recv {
        from: 2,
        msg: Message::Prepare {
            ballot: Ballot::new(0, 99, 0, 2),
            last: None,
        },
    });
    assert!(matches!(e.state.mode, Mode::Follower));
    assert_eq!(
        e.self_votes,
        vec![first],
        "退位不能丢掉未落盘的自票——它可能已经写进磁盘了"
    );

    // 第一轮的落盘完成事件晚到：它已经过时，但不能 panic、不能污染第二轮。
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot: first,
            upto: 0,
            purpose: IoPurpose::Promised,
        },
        state: state_of(0, 0),
        result: Ok(()),
    });
    assert!(e.self_votes.is_empty(), "落盘完成后这张票该被消费掉");
    assert!(
        matches!(e.state.mode, Mode::Follower),
        "旧轮次的事件不能把我变回 leader"
    );
}

// ============================================================================
// 第五轮评审抓出的缺陷的回归测试。每条都对应一个「不修就丢数据/永久停住」的场景。
// ============================================================================

#[test]
fn decided_config_entry_promotes_committed_config() {
    // 缺陷 #1：配置 entry 被 decide 后 `committed_config` 从不更新，joint 的
    // `old && new` 永不生效，最终配置可只靠旧 quorum 决定（违 I9）。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 1;
    e.state.last_index = 1;

    // 索引 1 处放一条 joint 配置（config_id = 1）。
    let mut joint = cluster(&[1, 2, 3]);
    joint.config_id = 1;
    e.state.last_config = Some((1, joint.clone()));

    e.handle(Event::Recv {
        from: 1,
        msg: Message::Decide { ballot, upto: 1 },
    });

    assert_eq!(e.state.decided_idx, 1);
    assert_eq!(
        e.state.committed_config.config_id(),
        1,
        "配置 entry 被 decide 时必须立刻生效"
    );
}

#[test]
fn undecided_config_entry_does_not_promote() {
    // 反向：还没 decide 的配置不能生效，否则 joint 期间的 quorum 会提前收紧。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 5;
    e.state.last_index = 5;

    let mut joint = cluster(&[1, 2, 3]);
    joint.config_id = 1;
    e.state.last_config = Some((5, joint));

    e.handle(Event::Recv {
        from: 1,
        msg: Message::Decide { ballot, upto: 4 },
    });

    assert_eq!(e.state.decided_idx, 4);
    assert_eq!(
        e.state.committed_config.config_id(),
        0,
        "配置 entry 未 decide 时不得生效"
    );
}

#[test]
fn heartbeat_from_unsynced_leader_does_not_advance_decided() {
    // 缺陷 #2：follower 在旧 ballot 的后缀上采纳新 leader 的 commit →
    // 把别人的决定当成自己的，同一 index 两个值（违 I1/I2）。
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::new(0, 1, 0, 1);
    e.state.accepted_ballot = Ballot::new(0, 1, 0, 1);
    e.state.accepted_idx = 5;
    e.state.last_index = 5;
    e.state.decided_idx = 0;

    // 新 leader ballot 9 的心跳，但本地后缀还是 ballot 1 的。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::Heartbeat {
            ballot: Ballot::new(0, 9, 0, 1),
            commit: 5,
        },
    });

    assert_eq!(
        e.state.decided_idx, 0,
        "未按本轮 ballot 同步过的后缀不能采纳 commit"
    );
    assert_eq!(
        e.state.promised,
        Ballot::new(0, 9, 0, 1),
        "但承诺与定时器仍要更新"
    );
}

#[test]
fn duplicate_log_suffix_does_not_roll_back_accepted_idx() {
    // 缺陷 #5：重复/延迟的 `LogSuffix` 把 `accepted_idx` 从 115 回退到 110 并截断，
    // 丢掉已计入 quorum 的 111..115。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 115;
    e.state.last_index = 115;
    e.state.decided_idx = 0;

    // 一条 101..110 的旧 `LogSuffix` 迟到。
    let entries: Vec<StoredEntry<Cfg>> = (101..=110)
        .map(|i| StoredEntry {
            index: i,
            entry: Entry::Normal(i),
        })
        .collect();
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::LogSuffix {
            ballot,
            from: 101,
            entries,
        },
    });

    assert_eq!(e.state.accepted_idx, 115, "重复的后缀不得回退水位");
    assert!(logs(&acts).is_empty(), "也不得触发截断写");
}

#[test]
fn log_written_does_not_roll_back_optimistic_accepted_idx() {
    // 缺陷 #7：两个 `Propose` 的完成乱序时，旧完成把 `accepted_idx` 回退 → index 复用
    // → 已 decide 的条目被新值重写（违 T1/T2）。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    // 引擎已乐观推进到 2（两个 Propose 都受理了），但存储只完成了第 1 条。
    e.state.accepted_idx = 2;
    e.state.last_index = 2;

    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 1,
            purpose: IoPurpose::Appended,
        },
        state: state_of(1, 0),
        result: Ok(()),
    });

    assert_eq!(e.state.accepted_idx, 2, "落盘完成只能抬高水位，绝不能回退");
}

#[test]
fn promised_is_restored_after_busy_replay_succeeds() {
    // 缺陷 #8：`Busy` 让 `rollback` 把 `promised` 归零，runtime 重放成功却没人把它恢复 →
    // 之后一个更低的 `Prepare` 被接受，承诺单调（I6）被破坏。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 5, 0, 1);
    e.state.promised = ballot;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Recover,
        progress: [(1u64, Progress::new())].into_iter().collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });

    // 第一次：存储说 Busy → 回滚。
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 0,
            purpose: IoPurpose::Promised,
        },
        state: state_of(0, 0),
        result: Err(IoError::Busy),
    });
    assert_eq!(e.state.promised, Ballot::zero(), "回滚后内存承诺确实归零");
    assert!(matches!(e.state.mode, Mode::Follower));

    // runtime 重放同一条动作并成功。
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 0,
            purpose: IoPurpose::Promised,
        },
        state: state_of(0, 0),
        result: Ok(()),
    });
    assert_eq!(
        e.state.promised, ballot,
        "重放成功后必须恢复，负责承诺会倒退"
    );
}

#[test]
fn truncation_fails_decided_pending_and_membership_too() {
    // 缺陷 #9：`fail_overwritten_from` 只清 `writes`，`decided_pending` 与 `membership`
    // 永久悬挂；`pending.membership` 一直是 `Some` 会让之后所有成员变更都被 `Busy` 拒绝。
    let mut e = engine(2, three_nodes());
    let (w_respond, w_rx) = proposer();
    let (d_respond, d_rx) = proposer();
    let (m_tx, m_rx) = mpsc::channel();
    let m_respond: Responder<()> = Responder::new(move |r| {
        let _ = m_tx.send(r);
    });

    e.state.pending.writes.insert(
        5,
        openpaxos_engine::PendingWrite {
            first_index: 5,
            count: 1,
            respond: w_respond,
        },
    );
    e.state.pending.decided_pending.insert(
        6,
        openpaxos_engine::PendingWrite {
            first_index: 6,
            count: 1,
            respond: d_respond,
        },
    );
    e.state.pending.membership = Some(openpaxos_engine::PendingMembership {
        index: 7,
        goal: cluster(&[1, 2, 3]),
        respond: m_respond,
    });

    // 新 leader 从 3 起截断。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot: Ballot::new(0, 2, 0, 1),
            source: Ballot::new(0, 2, 0, 1),
        },
    });

    assert!(
        matches!(w_rx.try_recv(), Ok(Err(_))),
        "被覆盖的 Applied 写必须回执"
    );
    assert!(
        matches!(d_rx.try_recv(), Ok(Err(_))),
        "被覆盖的 Decided 写必须回执"
    );
    assert!(
        matches!(m_rx.try_recv(), Ok(Err(_))),
        "被覆盖的成员变更必须回执"
    );
    assert!(
        e.state.pending.membership.is_none(),
        "成员变更槽必须释放，否则永久 Busy"
    );
}

#[test]
fn sync_leader_sends_accept_sync_before_log_suffix_arrives() {
    // 缺陷 #4：Sync 阶段从不发 `AcceptSync` → peer 的 `synced_ballot` 永远为 None →
    // `can_enter_accept` 永远为假 → 集群永久不可用。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Recover,
        progress: [
            (1u64, Progress::new()),
            (2, Progress::new()),
            (3, Progress::new()),
        ]
        .into_iter()
        .collect(),
        sync_up_to: 0,
        promises: Vec::new(),
    });

    // 模拟本节点的 `promised` 已落盘（自票必须落盘后才计入 read quorum）。
    e.handle(Event::LogWritten {
        io: openpaxos_types::LogIoId {
            ballot,
            upto: 0,
            purpose: openpaxos_types::IoPurpose::Promised,
        },
        state: state_of(0, 0),
        result: Ok(()),
    });

    // 2 号有更长的后缀（ballot 1, idx 10），我自己的是空的。
    // 三节点里「自己 + 2 号」已是 read quorum，`enter_sync` 就在这一条上发生。
    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::Promise {
            ballot,
            accepted_ballot: ballot,
            accepted_idx: 10,
            decided_idx: 0,
        },
    });

    assert!(
        matches!(e.state.leader_phase(), Some(LeaderPhase::Sync { .. })),
        "应进入 Sync 向 2 号搬运后缀"
    );
    // 关键断言：进入 Sync 时只向非 holder 的 3 号发 AcceptSync，绝不能提前向 holder (2 号)
    // 发 AcceptSync——那会在 FetchLog 搬运完成前把 2 号的权威后缀截断销毁！
    let accept_syncs: Vec<u64> = sent(&acts)
        .into_iter()
        .filter_map(|(to, m)| matches!(m, Message::AcceptSync { .. }).then_some(to))
        .collect();
    assert_eq!(
        accept_syncs,
        vec![3],
        "搬运完成前只能给非 holder 发 AcceptSync，不能截断 holder 尚未搬运的权威后缀"
    );
    // 并且只向持有权威后缀的 2 号取数，且从 `decided_idx + 1` 起。
    let fetch = sent(&acts).into_iter().find_map(|(to, m)| match m {
        Message::FetchLog { from, upto, .. } => Some((to, from, upto)),
        _ => None,
    });
    assert_eq!(fetch, Some((2, 1, 10)), "应向 2 号索取 (0, 10] 的全部内容");
}

/// 缺陷 #3 的回归：权威后缀必须覆盖 `max_decided`，且 `decided_idx` 只能在
/// 内容真的搬回来之后才推进。
#[test]
fn authority_must_cover_max_decided() {
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 7, 0, 2);
    e.state.promised = ballot;
    // 自己：ballot 6 的短后缀，只到 90。
    e.state.accepted_ballot = Ballot::new(0, 6, 0, 2);
    e.state.accepted_idx = 90;
    e.state.decided_idx = 90;
    e.state.last_index = 90;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Recover,
        progress: [
            (1u64, Progress::new()),
            (2, Progress::new()),
            (3, Progress::new()),
        ]
        .into_iter()
        .collect(),
        sync_up_to: 0,
        promises: vec![openpaxos_engine::PromiseInfo {
            from: 2,
            accepted_ballot: Ballot::new(0, 6, 0, 2),
            accepted_idx: 90,
            decided_idx: 90,
        }],
    });

    // 1 号：ballot 5（更低）但更长，且已决定到 120。自己 + 1 号已够 read quorum。
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::Promise {
            ballot,
            accepted_ballot: Ballot::new(0, 5, 0, 1),
            accepted_idx: 120,
            decided_idx: 120,
        },
    });

    // 关键：此时还没有 91..120 的内容，绝不能把 `decided_idx` 提上去。
    assert_eq!(
        e.state.decided_idx, 90,
        "日志还没搬回来，decided_idx 不能凭空推进"
    );
    assert_eq!(
        e.state.accepted_idx, 90,
        "截断到自己的 decided_idx，等搬运补上缺口"
    );
    let fetch = sent(&acts).into_iter().find_map(|(to, m)| match m {
        Message::FetchLog { from, upto, .. } => Some((to, from, upto)),
        _ => None,
    });
    assert_eq!(
        fetch,
        Some((1, 91, 120)),
        "必须向 1 号要 (90, 120]，而不是按自己更短的 90 收工"
    );
    assert_eq!(
        e.state.leader_sync_up_to(),
        Some(120),
        "sync_up_to 必须取权威后缀的长度，否则 AcceptSync 后仍会缺 91..120"
    );
}

#[test]
fn duplicate_accept_sync_does_not_truncate_accepted_entries() {
    // 真实缺陷：`enter_accept` 会给所有 voter 发 `AcceptSync`，而重复的 `AcceptSync`
    // 会让 follower 再截断一次——把期间通过 `AcceptDecide` 追加、且 leader 已收到
    // `Accepted` 的条目删掉。leader 的 `next_index` 只增不减，不会重发那段。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 3, 0, 1);
    e.state.promised = ballot;
    e.state.decided_idx = 2;
    e.state.accepted_idx = 2;
    e.state.last_index = 2;

    // 第一次 `AcceptSync`：截断到 decided，等落盘。
    let first = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot,
            source: ballot,
        },
    });
    assert!(
        logs(&first).iter().any(|b| b.truncate_from == Some(3)),
        "第一次应截断"
    );
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: 2,
            purpose: IoPurpose::Truncated,
        },
        state: state_of(2, 2),
        result: Ok(()),
    });

    // leader 复制来 3、4 两条，已落盘（leader 收到了 Accepted）。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 3,
            entries: vec![
                StoredEntry {
                    index: 3,
                    entry: Entry::Normal(30),
                },
                StoredEntry {
                    index: 4,
                    entry: Entry::Normal(40),
                },
            ],
        },
    });
    assert_eq!(e.state.accepted_idx, 4);

    // 重复的 `AcceptSync` 到达（leader 重试或重连重发）。
    let dup = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot,
            source: ballot,
        },
    });

    assert!(
        logs(&dup).iter().all(|b| b.truncate_from.is_none()),
        "重复的 AcceptSync 不得再截断"
    );
    assert_eq!(e.state.accepted_idx, 4, "已接受的 3、4 不能丢");
    // 但它必须回 `Accepted`，否则 leader 重连后收不到确认。
    assert!(
        sent(&dup)
            .iter()
            .any(|(to, m)| *to == 1 && matches!(m, Message::Accepted { upto: 2, .. })),
        "重复的 AcceptSync 应直接回 Accepted{{upto: decided_idx}}"
    );
}

#[test]
fn accept_sync_in_flight_does_not_enqueue_a_second_truncate() {
    // 截断还没落盘时又来一条同 ballot 的 `AcceptSync`：不能排第二次截断，也不能提前 ack。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 3, 0, 1);
    e.state.promised = ballot;
    e.state.decided_idx = 2;
    e.state.accepted_idx = 5;
    e.state.last_index = 5;

    let first = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot,
            source: ballot,
        },
    });
    assert_eq!(logs(&first).len(), 1);
    let second = e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot,
            source: ballot,
        },
    });
    assert!(logs(&second).is_empty(), "落盘前不得排第二次截断");
    assert!(
        !sent(&second)
            .iter()
            .any(|(_, m)| matches!(m, Message::Accepted { .. })),
        "落盘前也不能回 Accepted"
    );
}

#[test]
fn decided_config_entry_promotes_committed_config_only_when_persisted() {
    // 缺陷 #1 的完整闭环：配置 entry 被 decide 后，quorum 必须立刻按新配置算。
    // 这条同时验证 `last_config` 确实被写入了（否则 promote 空转）。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 2, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    e.state.accepted_idx = 2;
    e.state.last_index = 2;

    // leader 复制来一个 joint 配置（config_id = 1），落在索引 3。
    let joint = {
        let mut c = cluster(&[1, 2, 3, 4]);
        c.config_id = 1;
        c
    };
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 3,
            entries: vec![StoredEntry {
                index: 3,
                entry: Entry::Config(joint.clone()),
            }],
        },
    });
    assert_eq!(
        e.state.effective_config.config_id(),
        1,
        "配置 entry 写进日志后 effective_config 就要更新"
    );
    assert_eq!(
        e.state.committed_config.config_id(),
        0,
        "还没 decide，committed 不能变"
    );

    // decide 到 3，并且 decided_idx 落盘。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::Decide { ballot, upto: 3 },
    });
    assert_eq!(e.state.decided_idx, 3);
    assert_eq!(
        e.state.committed_config.config_id(),
        1,
        "decide 越过配置 entry 后必须立刻提升"
    );

    // 提升后 quorum 按新配置算：4 个节点的多数派是 3，而不是 3 个节点的 2。
    assert!(
        matches!(&e.state.committed_config.quorum, BothQuorums::Single { .. }),
        "这里用的是单配置而非 joint"
    );
    assert_eq!(e.state.committed_config.voter_ids().len(), 4);
}

#[test]
fn config_entry_truncated_away_never_promotes() {
    // 反向：配置 entry 被截断掉（从没 decide），之后即使 `decided_idx` 越过那个索引，
    // 也不能把这条已不存在的配置提升为 `committed_config`。
    let mut e = engine(2, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.accepted_ballot = ballot;
    let mut c = cluster(&[1, 2, 3, 4]);
    c.config_id = 1;
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot,
            from: 1,
            entries: vec![StoredEntry {
                index: 1,
                entry: Entry::Config(c),
            }],
        },
    });
    assert_eq!(e.state.effective_config.config_id(), 1);

    // 更高 ballot 的 leader 从 1 起截断：那条配置没了。
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptSync {
            ballot: Ballot::new(0, 9, 0, 1),
            source: ballot,
        },
    });
    assert_eq!(
        e.state.effective_config.config_id(),
        0,
        "截断后 effective 必须回落到 committed"
    );

    // 之后 1..3 被正常 decide，`committed_config` 仍必须是旧配置。
    let new_ballot = Ballot::new(0, 9, 0, 1);
    e.handle(Event::Recv {
        from: 1,
        msg: Message::AcceptDecide {
            ballot: new_ballot,
            from: 1,
            entries: vec![
                StoredEntry {
                    index: 1,
                    entry: Entry::Normal(1),
                },
                StoredEntry {
                    index: 2,
                    entry: Entry::Normal(2),
                },
                StoredEntry {
                    index: 3,
                    entry: Entry::Normal(3),
                },
            ],
        },
    });
    e.handle(Event::Recv {
        from: 1,
        msg: Message::Decide {
            ballot: new_ballot,
            upto: 3,
        },
    });
    assert_eq!(
        e.state.committed_config.config_id(),
        0,
        "被截掉的配置永远不能生效"
    );
    assert_eq!(
        e.state.committed_config.voter_ids().len(),
        3,
        "仍是原来的三节点"
    );
}

#[test]
fn install_snapshot_from_stale_ballot_is_rejected() {
    // 旧 leader 的快照可能晚到，而本节点已经承诺了更高的 ballot。
    // 若不比 `promised`，它就能力 `last_index` 恰好够大的快照覆盖掉新 leader
    // 已经让本节点接受的后缀（违 I1/I2/L3）。
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::new(0, 5, 0, 1);
    e.state.decided_idx = 3;
    e.state.accepted_idx = 20;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::InstallSnapshot {
            ballot: Ballot::new(0, 3, 0, 1),
            meta: SnapshotMeta {
                last_index: 15,
                last_ballot: Ballot::new(0, 3, 0, 1),
                snapshot_id: "s".into(),
                config: None,
            },
            data: vec![0u8].into(),
        },
    });
    assert!(
        sent(&acts).iter().any(|(_, m)| matches!(
            m,
            Message::NotAccepted {
                reason: NotAcceptedReason::BallotTooLow,
                ..
            }
        )),
        "ballot 低于 promised 的快照必须以 BallotTooLow 拒绝，促使旧 leader 退位"
    );
    assert!(e.pending_snapshot.is_none());
    assert_eq!(e.state.accepted_idx, 20, "已接受的后缀不能被旧快照抹掉");
}

#[test]
fn installing_snapshot_raises_promised() {
    // 装快照会把 `accepted_ballot` 设为快照的 `last_ballot`。若 `promised` 不跟着抬高，
    // 之后一个更低的 `Prepare{ballot < accepted_ballot}` 会被当成「更高的 ballot」接受，
    // 节点就对低于自己已接受 ballot 的候选人投了票（违 I6）。
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::zero();
    e.state.decided_idx = 0;
    e.state.accepted_idx = 0;
    let b5 = Ballot::new(0, 5, 0, 1);
    let _ = e.handle(Event::Recv {
        from: 1,
        msg: Message::InstallSnapshot {
            ballot: b5,
            meta: SnapshotMeta {
                last_index: 10,
                last_ballot: b5,
                snapshot_id: "s".into(),
                config: None,
            },
            data: vec![0u8].into(),
        },
    });
    e.handle(Event::SnapshotInstalled {
        meta: e.pending_snapshot.as_ref().unwrap().meta.clone(),
        result: Ok(()),
    });
    assert_eq!(
        e.state.promised, b5,
        "装快照后 promised 必须 >= last_ballot"
    );
}

#[test]
fn snapshot_installed_acks_the_sender_not_the_snapshot_author() {
    // 快照常由新 leader 转发旧 leader 造的检查点。`Accepted` 必须回给发送者，
    // 否则真 leader 的 `synced_ballot` 永不置位，节点卡在 `Sync` 直到下次选举。
    let mut e = engine(2, three_nodes());
    let b_old = Ballot::new(0, 3, 0, 1);
    let b_new = Ballot::new(0, 5, 0, 3);
    e.state.promised = b_new;
    e.peer_leader = Some((3, b_new));
    // 用 `AcceptSync` 让 `leader_ballot()` 有值（`pending_snapshot.leader` 取自它；
    // 为空时 `snapshot_installed` 不发 `Accepted`）。
    e.state.decided_idx = 0;
    e.state.accepted_idx = 0;
    let _ = e.handle(Event::Recv {
        from: 3,
        msg: Message::AcceptSync {
            ballot: b_new,
            source: b_new,
        },
    });
    let _ = e.handle(Event::Recv {
        from: 3,
        msg: Message::InstallSnapshot {
            ballot: b_new,
            meta: SnapshotMeta {
                last_index: 10,
                last_ballot: b_old,
                snapshot_id: "s".into(),
                config: None,
            },
            data: vec![0u8].into(),
        },
    });
    let acts = e.handle(Event::SnapshotInstalled {
        meta: e.pending_snapshot.as_ref().unwrap().meta.clone(),
        result: Ok(()),
    });
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::Accepted { .. })),
        "Accepted 必须回给发送快照的那个节点（3），而不是快照作者的 node_id（1）"
    );
    assert!(
        !sent(&acts).iter().any(|(to, _)| *to == 1),
        "不能回给快照作者"
    );
}

#[test]
fn failed_truncate_rolls_back_accepted_ballot() {
    // `AcceptSync` 在发起截断时就把 `accepted_ballot` 改成本轮。写失败若不回滚它，
    // 之后 `AcceptDecide` 只看 `accepted_ballot` 就放行，把新条目追加到未截断的
    // 旧后缀上（违 L3/I1）。
    let mut e = engine(2, three_nodes());
    e.state.decided_idx = 2;
    e.state.accepted_idx = 8;
    let old = Ballot::new(0, 3, 0, 1);
    e.state.accepted_ballot = old;
    let new = Ballot::new(0, 5, 0, 3);
    let acts = e.handle(Event::Recv {
        from: 3,
        msg: Message::AcceptSync {
            ballot: new,
            source: new,
        },
    });
    let io = acts
        .iter()
        .find_map(|a| match a {
            Action::Log(op) if op.io.purpose == IoPurpose::Truncated => Some(op.io.clone()),
            _ => None,
        })
        .expect("必须发起截断");
    assert_eq!(e.state.accepted_ballot, new, "发起时先改内存");
    // 写失败：Busy 是可重试的，但内存必须回到与磁盘一致的状态。
    let _ = e.handle(Event::LogWritten {
        io,
        state: state_of(8, 2),
        result: Err(IoError::Busy),
    });
    assert_eq!(
        e.state.accepted_ballot, old,
        "截断失败必须回滚 accepted_ballot"
    );
    assert_eq!(e.state.accepted_idx, 8, "accepted_idx 也要回到写前");
}

#[test]
fn sync_leader_retries_fetch_log_on_heartbeat() {
    // `retry_replication` 在 `LeaderPhase::Sync` 时直接返回（那时还没有 Accept 可复制），
    // 所以 `FetchLog` 一旦丢包就再无补发机会：leader 永久停在 Sync，集群没有 leader。
    // TCP 断连必丢在途消息（T1），这条重发是活性必需，不是优化。
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 1, 0, 1);
    e.state.promised = ballot;
    e.state.decided_idx = 0;
    e.state.accepted_idx = 0;
    // 直接构造「已凑够 read quorum、进入 Sync」的状态：2 号持有到 10 的后缀。
    let _ = e.handle(Event::Recv {
        from: 2,
        msg: Message::Promise {
            ballot,
            accepted_ballot: Ballot::zero(),
            accepted_idx: 10,
            decided_idx: 5,
        },
    });
    e.state.mode = openpaxos_engine::Mode::Leader(openpaxos_engine::Leader {
        ballot,
        phase: openpaxos_engine::LeaderPhase::Sync { source: ballot },
        promises: vec![openpaxos_engine::PromiseInfo {
            from: 2,
            accepted_ballot: Ballot::zero(),
            accepted_idx: 10,
            decided_idx: 5,
        }],
        progress: std::collections::BTreeMap::default(),
        sync_up_to: 10,
    });
    // 心跳到点：必须重发 FetchLog。
    e.heartbeat_deadline = e.now;
    let acts = e.handle(Event::Tick { now: e.now });

    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 2 && matches!(m, Message::FetchLog { .. })),
        "Sync 阶段的心跳必须重发 FetchLog"
    );
}

// ---------- 线性读探测（M2） ----------

fn read_channel() -> Responder<openpaxos_types::ReadState<Cfg>> {
    Responder::new(|_| {})
}

/// 收集发出的探测，返回 `(round, 目标)`。
fn probes(acts: &[Action<Cfg>]) -> Vec<(u64, u64)> {
    sent(acts)
        .into_iter()
        .filter_map(|(to, m)| match m {
            Message::ReadProbe { round, .. } => Some((round, to)),
            _ => None,
        })
        .collect()
}

/// 从动作里取出读回执。
fn read_reply(acts: &[Action<Cfg>]) -> Option<openpaxos_types::ReadState<Cfg>> {
    acts.iter().find_map(|a| match a {
        Action::Respond(openpaxos_engine::RespondOp::Read { state, .. }) => Some(state.clone()),
        _ => None,
    })
}

#[test]
fn read_probe_waits_for_a_read_quorum() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;

    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    assert!(
        read_reply(&acts).is_none(),
        "leader alone must not answer a linear read"
    );
    let ps = probes(&acts);
    assert_eq!(ps.len(), 2, "must probe both peers, got {ps:?}");

    // 一个 voter 应答就够了（自己 + 1）。
    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::ReadProbeAck {
            ballot,
            round: ps[0].0,
            decided_idx: 7,
        },
    });
    let state = read_reply(&acts).expect("a quorum must answer");
    // 水位取应答里的最大值，而不是发起时的本地水位。
    assert_eq!(state.index, 7);
    assert_eq!(state.ballot, ballot);
}

#[test]
fn read_probe_takes_the_highest_index_over_the_quorum() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    let round = probes(&acts)[0].0;
    // 先来的应答水位较低：不能就这样应答，否则读到的是旧值。
    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::ReadProbeAck {
            ballot,
            round,
            decided_idx: 3,
        },
    });
    let state = read_reply(&acts).expect("quorum reached");
    assert_eq!(state.index, 3);
    // 迟到的更高应答只能被丢弃（表项已删），不会产生第二条回执。
    let acts = e.handle(Event::Recv {
        from: 3,
        msg: Message::ReadProbeAck {
            ballot,
            round,
            decided_idx: 9,
        },
    });
    assert!(read_reply(&acts).is_none());
}

#[test]
fn stale_read_probe_is_rejected() {
    let mut e = engine(2, three_nodes());
    e.state.promised = Ballot::new(0, 5, 0, 1);
    let stale = Ballot::new(0, 4, 0, 1);
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::ReadProbe {
            ballot: stale,
            round: 1,
        },
    });
    assert!(
        matches!(
            sent(&acts)[0].1,
            Message::NotAccepted {
                reason: NotAcceptedReason::BallotTooLow,
                ..
            }
        ),
        "an obsolete leader must not get a witness"
    );
}

#[test]
fn read_probes_do_not_reset_the_election_timer() {
    let mut e = engine(2, three_nodes());
    let b = Ballot::new(0, 1, 0, 1);
    e.state.promised = b;
    let deadline = e.election_deadline;
    let acts = e.handle(Event::Recv {
        from: 1,
        msg: Message::ReadProbe {
            ballot: b,
            round: 1,
        },
    });
    assert_eq!(
        e.election_deadline, deadline,
        "a probe is not proof of leadership"
    );
    // 应答也要发出，否则 follower 白等。
    assert!(matches!(sent(&acts)[0].1, Message::ReadProbeAck { .. }));
}

#[test]
fn read_probe_ack_from_a_learner_does_not_count_toward_the_quorum() {
    let mut e = elected_leader_with(cluster_with_learner(4));
    let ballot = e.state.accepted_ballot;
    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    let round = probes(&acts)[0].0;
    // learner 的应答只能抬高水位，不能凑票。
    let acts = e.handle(Event::Recv {
        from: 4,
        msg: Message::ReadProbeAck {
            ballot,
            round,
            decided_idx: 9,
        },
    });
    assert!(
        read_reply(&acts).is_none(),
        "a learner must not complete a read quorum"
    );
}

// ---------- 快照发送侧与日志压缩（M2） ----------

/// 收集 `SmOp::ReadSnapshot` 的目标。
fn snapshot_requests(acts: &[Action<Cfg>]) -> Vec<u64> {
    acts.iter()
        .filter_map(|a| match a {
            Action::Sm(SmOp::ReadSnapshot { to }) => Some(*to),
            _ => None,
        })
        .collect()
}

#[test]
fn leader_asks_for_a_snapshot_when_the_peer_fell_behind_compaction() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    // leader 已推进到 100 并压缩到 50：`first_index = 51`。
    e.state.accepted_idx = 100;
    e.state.last_index = 100;
    e.state.decided_idx = 100;
    e.state.first_index = 51;
    // peer 2 落后到已被压缩的区间；peer 3 已追平（它的默认 `next_index` 也是 1，
    // 不显式设成 100 的话断言会同时命中两个 peer）。
    let p = e.state.progress_mut(&2).expect("peer 2");
    p.synced_ballot = Some(ballot);
    p.matched = 0;
    p.next_index = 1;
    let p3 = e.state.progress_mut(&3).expect("peer 3");
    p3.synced_ballot = Some(ballot);
    p3.matched = 100;
    p3.next_index = 101;

    let acts = e.handle(Event::Tick {
        now: TestInstant(e.now.0 + 1000),
    });
    assert_eq!(
        snapshot_requests(&acts),
        vec![2],
        "must fall back to a snapshot, not read a purged range"
    );
    assert!(e.state.progress(&2).expect("peer").snapshotting);
}

#[test]
fn a_snapshotting_peer_gets_no_accept_decide() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    e.state.accepted_idx = 100;
    e.state.last_index = 100;
    e.state.decided_idx = 100;
    e.state.first_index = 51;
    let p = e.state.progress_mut(&2).expect("peer 2");
    p.synced_ballot = Some(ballot);
    p.next_index = 1;

    // 第一次触发快照。
    e.handle(Event::Tick {
        now: TestInstant(e.now.0 + 1000),
    });
    // 之后的复制请求不能再碰这个 peer（否则读已 purge 的区间，且与快照竞争）。
    let acts = e.handle(Event::Tick {
        now: TestInstant(e.now.0 + 2000),
    });
    assert!(
        read_logs(&acts).iter().all(|(to, ..)| *to != 2),
        "no log reads while snapshotting"
    );
}

#[test]
fn stale_snapshot_rejection_resets_the_peer_without_stepping_down() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    e.state.decided_idx = 40;
    e.state.first_index = 51;
    let p = e.state.progress_mut(&2).expect("peer 2");
    p.snapshotting = true;
    p.synced_ballot = Some(ballot);
    p.next_index = 10;

    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::NotAccepted {
            ballot,
            reason: NotAcceptedReason::StaleSnapshot,
        },
    });
    // 我是合法 leader：绝不能因为对端比快照更新就让位。
    assert_eq!(
        e.state.leader_ballot(),
        Some(ballot),
        "StaleSnapshot is not a leadership challenge"
    );
    let p = e.state.progress(&2).expect("peer");
    assert!(
        !p.snapshotting,
        "must release the snapshot flag or the peer is stuck forever"
    );
    assert!(
        p.next_index > 40,
        "next_index must not fall back into the compacted range"
    );
    let _ = acts;
}

#[test]
fn ballot_too_low_rejection_does_step_down() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    e.handle(Event::Recv {
        from: 2,
        msg: Message::NotAccepted {
            ballot,
            reason: NotAcceptedReason::BallotTooLow,
        },
    });
    assert!(
        !matches!(e.state.mode, Mode::Leader(_)),
        "a higher ballot must make us step down"
    );
}

#[test]
fn snapshot_policy_triggers_a_build_after_enough_applied_entries() {
    let mut e = elected_leader();
    e.config.snapshot_policy = openpaxos_types::SnapshotPolicy::LogsSinceLast(10);
    e.last_snapshot_index = 0;
    e.state.decided_idx = 10;
    let acts = e.handle(Event::Applied {
        upto: 10,
        results: Vec::new(),
    });
    assert!(
        acts.iter()
            .any(|a| matches!(a, Action::Sm(SmOp::BuildSnapshot))),
        "policy due at 10/10"
    );
    assert!(
        e.snapshot_in_progress,
        "must latch so applied batches do not flood the state machine"
    );
}

#[test]
fn snapshot_build_is_not_requested_twice() {
    let mut e = elected_leader();
    e.config.snapshot_policy = openpaxos_types::SnapshotPolicy::LogsSinceLast(1);
    e.snapshot_in_progress = true;
    let acts = e.handle(Event::Applied {
        upto: 100,
        results: Vec::new(),
    });
    assert!(
        !acts
            .iter()
            .any(|a| matches!(a, Action::Sm(SmOp::BuildSnapshot)))
    );
}

#[test]
fn purge_is_split_into_batches_and_continues_until_the_target() {
    let mut e = elected_leader();
    e.config.max_in_snapshot_log_to_keep = 0;
    e.config.purge_batch_size = 30;
    e.state.first_index = 1;
    let acts = e.handle(Event::SnapshotBuilt {
        meta: SnapshotMeta {
            last_index: 100,
            last_ballot: e.state.accepted_ballot,
            snapshot_id: String::new(),
            config: None,
        },
        data: Vec::new().into(),
        result: Ok(()),
    });
    let purges: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            Action::Purge(p) => Some(p.upto),
            _ => None,
        })
        .collect();
    assert_eq!(purges, vec![30], "one batch per round");
    // 完成这一批后必须自己续上下一批。
    let acts = e.handle(Event::LogPurged {
        upto: 30,
        result: Ok(()),
    });
    let next: Vec<_> = acts
        .iter()
        .filter_map(|a| match a {
            Action::Purge(p) => Some(p.upto),
            _ => None,
        })
        .collect();
    assert_eq!(next, vec![60], "purge must continue until purge_target");
}

#[test]
fn loading_a_missing_snapshot_releases_the_peer_for_retry() {
    let mut e = elected_leader();
    let p = e.state.progress_mut(&2).expect("peer 2");
    p.snapshotting = true;
    let acts = e.handle(Event::SnapshotLoaded {
        to: 2,
        meta: SnapshotMeta {
            last_index: 10,
            last_ballot: e.state.accepted_ballot,
            snapshot_id: String::new(),
            config: None,
        },
        data: None,
    });
    assert!(
        sent(&acts)
            .iter()
            .all(|(_, m)| !matches!(m, Message::InstallSnapshot { .. })),
        "no empty snapshot may be sent"
    );
    assert!(!e.state.progress(&2).expect("peer").snapshotting);
}

#[test]
fn a_loaded_snapshot_is_sent_to_the_requesting_peer() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    e.state.progress_mut(&2).expect("peer 2").snapshotting = true;
    let meta = SnapshotMeta {
        last_index: 10,
        last_ballot: ballot,
        snapshot_id: "s1".into(),
        config: None,
    };
    let acts = e.handle(Event::SnapshotLoaded {
        to: 2,
        meta,
        data: Some(vec![1u8, 2, 3].into()),
    });
    let msgs = sent(&acts);
    assert!(matches!(&msgs[0].1, Message::InstallSnapshot { ballot: b, .. } if *b == ballot));
    assert_eq!(msgs[0].0, 2);
    // 兜底定时器必须一起装上，否则对端不回就永久卡住。
    assert!(acts.iter().any(|a| matches!(
        a,
        Action::Timer(TimerOp::Reset {
            kind: TimerKind::SnapshotTransfer,
            ..
        })
    )));
}

// ---------- 启动序列对齐（M2） ----------

#[test]
fn restore_takes_the_max_of_log_and_applied() {
    // apply 落盘了、日志的 decided 批没落盘：decided 必须取状态机的值，
    // 否则重放会重复应用已生效的条目。
    let mut log = state_of(90, 90);
    log.first_index = 1;
    let applied = openpaxos_types::AppliedState::<Cfg> {
        last_applied: 100,
        last_snapshot: None,
    };
    let st = openpaxos_engine::NodeState::restore_aligned(log, &applied).expect("可以恢复");
    assert_eq!(st.decided_idx, 100);
    assert!(st.accepted_idx >= st.decided_idx, "I3: decided <= accepted");
}

#[test]
fn restore_refuses_a_log_gap_behind_the_state_machine() {
    // 日志被 purge 到 51，状态机只到 10：中间 40 条永远补不回来。
    let mut log = state_of(100, 100);
    log.first_index = 51;
    let applied = openpaxos_types::AppliedState::<Cfg> {
        last_applied: 10,
        last_snapshot: None,
    };
    let err =
        openpaxos_engine::NodeState::restore_aligned(log, &applied).expect_err("必须拒绝启动");
    assert!(matches!(
        err,
        openpaxos_types::Fatal::LogGap {
            first: 51,
            last: 10
        }
    ));
}

#[test]
fn restore_accepts_a_gap_covered_by_the_snapshot() {
    // 同样的空洞，但状态机手上有一份覆盖到 60 的快照：数据没丢，可以启动。
    let mut log = state_of(100, 100);
    log.first_index = 51;
    let applied = openpaxos_types::AppliedState::<Cfg> {
        last_applied: 60,
        last_snapshot: Some(SnapshotMeta {
            last_index: 60,
            last_ballot: Ballot::zero(),
            snapshot_id: "s".into(),
            config: None,
        }),
    };
    let st = openpaxos_engine::NodeState::restore_aligned(log, &applied).expect("快照覆盖了空洞");
    assert_eq!(st.decided_idx, 100);
}

#[test]
fn restore_does_not_lower_accepted_below_decided() {
    let log = state_of(5, 20);
    let applied = openpaxos_types::AppliedState::<Cfg> {
        last_applied: 50,
        last_snapshot: None,
    };
    let st = openpaxos_engine::NodeState::restore_aligned(log, &applied).expect("可以恢复");
    assert_eq!(st.decided_idx, 50);
    assert_eq!(st.accepted_idx, 50);
    assert_eq!(st.last_index, 50);
}

// ───────────────────────── M3：成员变更（learner + joint） ─────────────────────────

/// 成员变更的应答通道。
type MemberRx = mpsc::Receiver<Result<(), RespondError>>;

fn member_proposer() -> (Responder<()>, MemberRx) {
    let (tx, rx) = mpsc::channel();
    (
        Responder::new(move |r| {
            let _ = tx.send(r);
        }),
        rx,
    )
}

/// 目标配置（代次 1）。
fn goal_config(ids: &[u64]) -> ClusterConfig<Cfg> {
    let mut c = cluster(ids);
    c.config_id = 1;
    c
}

/// 一份已经决定、但还没被最终配置取代的 joint 配置（`{1,2,3}` → `{1,2,3,4}`）。
fn committed_joint() -> ClusterConfig<Cfg> {
    let old = three_nodes();
    let goal = club_config(&[1, 2, 3, 4]);
    let mut voters = old.voters.clone();
    voters.insert(4, openpaxos_types::BasicNode);
    ClusterConfig {
        config_id: 1,
        voters,
        learners: old.learners.clone(),
        // `new` 必须是**目标配置的**规则：最终配置的 voters 由 `new.ids()` 推出，
        // 若这里沿用 old 的规则（ids 只有 1..3），最终配置会丢掉 4 号新成员。
        quorum: BothQuorums::Joint {
            old: Box::new(old.quorum.clone()),
            new: Box::new(goal.quorum),
        },
    }
}

/// 经过最终配置（代次 2，四个 voter，单份规则）。
fn committed_final() -> ClusterConfig<Cfg> {
    let mut c = club_config(&[1, 2, 3, 4]);
    c.config_id = 2;
    c
}

/// 指定成员的配置（代次 0）。
fn club_config(ids: &[u64]) -> ClusterConfig<Cfg> {
    cluster(ids)
}

/// 从动作里取出写入的配置 entry。
fn config_entries(acts: &[Action<Cfg>]) -> Vec<ClusterConfig<Cfg>> {
    logs(acts)
        .iter()
        .flat_map(|b| b.entries.iter())
        .filter_map(|e| match &e.entry {
            Entry::Config(c) => Some(c.clone()),
            _ => None,
        })
        .collect()
}

/// 走一遍「`decided_idx` 落盘」，让引擎处理 `on_decided_durable`。
fn decided_durable(e: &mut Engine<Cfg>, to: LogIndex) -> Vec<Action<Cfg>> {
    let ballot = e.state.promised;
    e.handle(Event::LogWritten {
        io: LogIoId {
            ballot,
            upto: to,
            purpose: IoPurpose::Decided,
        },
        state: state_of(to.max(e.state.accepted_idx), to),
        result: Ok(()),
    })
}

#[test]
fn a_membership_change_is_proposed_as_a_joint_config() {
    // 单步切换会造出两个不相交的 quorum（`PROTOCOL.md` §5.1）。第一次写进日志的
    // 必须是 joint：voters = old ∪ new，规则 = 两侧都要满足。
    let mut e = elected_leader();
    let (respond, _rx) = member_proposer();
    let acts = e.handle(Event::ChangeMembership {
        goal: goal_config(&[1, 2, 3, 4]),
        respond,
    });

    let configs = config_entries(&acts);
    assert_eq!(configs.len(), 1, "一次变更只写一条配置 entry");
    let joint = &configs[0];
    assert!(
        matches!(joint.quorum, BothQuorums::Joint { .. }),
        "第一条配置必须是 joint，否则变更窗口里会出现两个不相交的 quorum"
    );
    assert_eq!(
        joint.voters.keys().copied().collect::<Vec<_>>(),
        vec![1, 2, 3, 4],
        "joint 的 voters 必须是 old ∪ new"
    );
    assert_eq!(joint.config_id, 1, "joint 占 old+1");
}

#[test]
fn a_membership_change_is_refused_while_a_joint_is_committed() {
    // 重启后 `pending.membership` 是空的（内存态），拦不住第二次变更。
    // 判据必须来自日志里的真相：`committed_config` 还是 joint 就拒绝。
    let mut e = elected_leader();
    e.state.committed_config = committed_joint();

    let (respond, rx) = member_proposer();
    let acts = e.handle(Event::ChangeMembership {
        goal: goal_config(&[1, 2, 3]),
        respond,
    });
    assert!(
        config_entries(&acts).is_empty(),
        "joint 未完成时不得再写配置 entry"
    );
    assert!(matches!(rx.try_recv(), Ok(Err(RespondError::Busy))));
}

#[test]
fn a_learner_receives_accept_sync_when_it_is_the_only_new_member() {
    // learner 的**唯一**作用是收日志（`PROTOCOL.md` §5.0）。只发给 voter 会让
    // learner 永远没有后缀，joint 阶段的「已追平」判定永远为假。
    let mut e = engine(1, cluster_with_learner(4));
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
    let mut targets = Vec::new();
    for from in [2u64, 3] {
        for action in e.handle(Event::Recv {
            from,
            msg: Message::Promise {
                ballot,
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
            },
        }) {
            if let Action::Net(NetOp::Send { to, msg }) = action
                && matches!(msg, Message::AcceptSync { .. })
            {
                targets.push(to);
            }
        }
    }
    targets.sort_unstable();
    targets.dedup();
    assert!(
        targets.contains(&4),
        "learner 必须收到 AcceptSync，否则永远追不上；实际 {targets:?}"
    );
}

#[test]
fn the_final_config_is_proposed_once_the_new_voters_catch_up() {
    // joint 已 decide 且新 voter 都追平 → leader 提议最终配置（第二阶段）。
    //
    // 这个测试走**真实路径**，不手改 `committed_config`：那样会绕过
    // `promote_committed_config` 里的「代次跃迁时重绑 ballot」，从而掩盖
    // 「配置一变、leader 的 ballot 就变成旧代次、所有消息被对端丢弃」这个真缺陷。
    let mut e = elected_leader();
    e.state.accepted_idx = 10;
    e.state.decided_idx = 9;
    e.state.last_config = Some((10, committed_joint()));
    for id in [1u64, 2, 3] {
        if let Some(p) = e.state.progress_mut(&id) {
            p.matched = 10;
        }
    }
    // 4 号是新成员：`progress` 里**本来就没有**它的条目（表是按变更前的配置建的）。
    assert!(e.state.progress(&4).is_none(), "前置：4 号是新增成员");
    let ballot = e.state.leader_ballot().expect("应已当选");
    e.state.accepted_ballot = ballot;

    // ① 收到 `Decide { upto: 10 }`：joint 在这里被决定，代次从 0 跃迁到 1。
    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::Decide { ballot, upto: 10 },
    });
    assert_eq!(
        e.state.committed_config.config_id, 1,
        "joint 已 decide 并生效"
    );
    assert!(
        matches!(e.state.committed_config.quorum, BothQuorums::Joint { .. }),
        "生效的是 joint 配置"
    );
    // **代次跃迁后 leader 的 ballot 必须跟着换代次**，否则它的消息会被对端按
    // 「旧代次」丢弃（`recv` 的 `b.config_id < committed_config.config_id()`）。
    let rebound = e.state.leader_ballot().expect("代次跃迁不能把 leader 弄丢");
    assert_eq!(rebound.config_id, 1, "leader 的 ballot 必须换到新代次");
    assert_eq!(
        rebound.round(),
        ballot.round(),
        "换代次不能改变 round（不改变排序关系）"
    );
    // 4 号还没追平 → 这一步不能写最终配置。
    assert!(
        e.state.progress(&4).is_some(),
        "必须给新成员建进度条目，否则永远收不到日志"
    );
    assert!(
        config_entries(&acts).is_empty(),
        "4 号还没追平，不能切最终配置（否则它没有历史日志却参与 quorum，集群写死）"
    );

    // ② 4 号追平（`Accepted` 是「它的后缀到了 upto」的唯一证据）→ 提议最终配置。
    let acts = e.handle(Event::Recv {
        from: 4,
        msg: Message::Accepted {
            ballot: rebound,
            upto: 10,
        },
    });
    let configs = config_entries(&acts);
    assert_eq!(configs.len(), 1, "追平后必须提议最终配置");
    assert!(
        !matches!(configs[0].quorum, BothQuorums::Joint { .. }),
        "最终配置不能还是 joint"
    );
    assert_eq!(configs[0].voters.len(), 4);
    assert_eq!(
        configs[0].config_id, 2,
        "final 必须是 joint+1，否则 promote 不生效"
    );
}

#[test]
fn the_final_config_waits_for_a_slow_new_voter() {
    // 新节点还没追平就切到最终配置，等于让一个没有历史日志的节点参与 quorum：
    // 任何写都凑不够 write quorum，集群写死。
    let mut e = elected_leader();
    e.state.committed_config = committed_joint();
    e.state.accepted_idx = 100;
    e.state.decided_idx = 100;
    for id in [1u64, 2, 3] {
        if let Some(p) = e.state.progress_mut(&id) {
            p.matched = 100;
        }
    }
    if let Some(p) = e.state.progress_mut(&4) {
        p.matched = 5;
    }
    let acts = e.handle(Event::Tick {
        now: TestInstant(e.now.0 + 1000),
    });
    assert!(
        config_entries(&acts).is_empty(),
        "落后 95 条的新 voter 还没追平，不能切最终配置"
    );
}

#[test]
fn a_membership_change_resolves_only_after_leaving_joint() {
    // 回执的语义是「目标配置已生效」。joint 只完成一半：新 voter 还没追平、
    // 最终配置还没被决定。在 joint 上就回 `Ok` 是在撒谎。
    let mut e = elected_leader();
    let (respond, rx) = member_proposer();
    e.state.pending.membership = Some(openpaxos_engine::PendingMembership {
        index: 5,
        goal: goal_config(&[1, 2, 3, 4]),
        respond,
    });

    // ① 还没到 index：不回执。
    e.state.committed_config = three_nodes();
    decided_durable(&mut e, 4);
    assert!(rx.try_recv().is_err(), "条目还没 decide，不能回执");

    // ② index 到了但配置还是 joint：仍不回执。
    e.state.committed_config = committed_joint();
    decided_durable(&mut e, 5);
    assert!(rx.try_recv().is_err(), "joint 只完成一半，不能回执");

    // ③ 离开 joint：回执 Ok。
    e.state.committed_config = committed_final();
    decided_durable(&mut e, 6);
    assert!(
        matches!(rx.try_recv(), Ok(Ok(()))),
        "离开 joint 后必须回执 Ok"
    );
}

#[test]
fn leaving_joint_without_reaching_the_goal_reports_overwritten() {
    // 我这次变更被更高 ballot 覆盖，日志里那个位置是别人的配置：
    // 不能回 `Ok`（目标没达成），也不能永久挂起（违 I8）。
    let mut e = elected_leader();
    let (respond, rx) = member_proposer();
    let mut goal = goal_config(&[1, 2, 3, 4]);
    goal.config_id = 9;
    e.state.pending.membership = Some(openpaxos_engine::PendingMembership {
        index: 5,
        goal,
        respond,
    });
    // 已离开 joint，但代次只有 2，够不着目标代次 9。
    let mut final_config = club_config(&[1, 2, 3, 4]);
    final_config.config_id = 2;
    e.state.committed_config = final_config;
    decided_durable(&mut e, 5);
    assert!(matches!(rx.try_recv(), Ok(Err(RespondError::Overwritten))));
}

#[test]
fn a_new_voter_gets_a_progress_entry_after_the_change_completes() {
    // 新 voter 从没和我通过消息，`progress` 里没有它的条目 —— `replicate_to` 会
    // 静默什么都不做，新成员永远收不到日志。
    let mut e = elected_leader();
    let (respond, rx) = member_proposer();
    e.state.pending.membership = Some(openpaxos_engine::PendingMembership {
        index: 5,
        goal: goal_config(&[1, 2, 3, 4]),
        respond,
    });
    e.state.committed_config = committed_final();
    assert!(e.state.progress(&4).is_none(), "前置：变更前没有 4 的进度");
    decided_durable(&mut e, 5);
    assert!(matches!(rx.try_recv(), Ok(Ok(()))));
    assert!(
        e.state.progress(&4).is_some(),
        "新 voter 必须有进度条目，否则收不到日志"
    );
}

#[test]
fn a_membership_change_is_refused_while_a_joint_is_still_undecided() {
    // joint 已写进日志、但还没 decide：`committed_config` 仍是旧配置，只看它会放行
    // 第二次变更，两条 joint 同时在途，`last_config` 被后一条覆盖，前一次永久卡住。
    // 判据必须来自日志里的真相，而「日志里最后一条配置」就是 `effective_config`。
    let mut e = elected_leader();
    e.state.committed_config = three_nodes();
    e.state.effective_config = committed_joint();
    e.state.last_config = Some((1, committed_joint()));

    // 目标必须与**旧**配置不同，否则 `joint_transition` 会因为「没有变化」而早退，
    // 测试就变成在验证另一条分支了。
    let (respond, rx) = member_proposer();
    let acts = e.handle(Event::ChangeMembership {
        goal: goal_config(&[1, 2, 3, 4]),
        respond,
    });
    assert!(
        config_entries(&acts).is_empty(),
        "joint 还在途时不得再写配置 entry"
    );
    assert!(matches!(rx.try_recv(), Ok(Err(RespondError::Busy))));
}

// ───────────────────────── P0/P1 协议安全与活性回归 ─────────────────────────

#[test]
fn fatal_engine_permanently_rejects_requests_and_ignores_messages() {
    let mut e = elected_leader();
    e.on_io_failure(
        openpaxos_types::IoError::Storage("disk corrupted".into()),
        &mut Vec::new(),
    );
    assert!(e.is_fatal(), "存储致命错误后引擎必须进入 fail-stop");

    let (respond, rx) = proposer();
    let acts = e.handle(Event::Propose {
        entries: vec![1],
        when: RespondWhen::Applied,
        respond,
    });
    assert!(acts.is_empty(), "fail-stop 节点绝不能再产出任何动作");
    assert!(
        matches!(rx.try_recv(), Ok(Err(RespondError::Fatal(_)))),
        "fail-stop 节点必须以 Fatal 拒绝新写"
    );

    let acts = e.handle(Event::Recv {
        from: 2,
        msg: Message::Prepare {
            ballot: Ballot::new(0, 99, 0, 2),
            last: None,
        },
    });
    assert!(acts.is_empty(), "fail-stop 节点绝不能再响应投票或协议消息");
}

#[test]
fn pre_vote_protects_healthy_leader_from_disruption() {
    let mut e = engine(2, three_nodes());
    e.config.enable_pre_vote = true;
    let b1 = Ballot::new(0, 1, 0, 1);
    // 刚收到健康 leader 1 的心跳。
    e.now = TestInstant(1000);
    e.handle(Event::Recv {
        from: 1,
        msg: Message::Heartbeat {
            ballot: b1,
            commit: 0,
        },
    });
    // 分区回归节点 3 拿着超高 round 99 发来 PreVote：必须拒绝且绝不抬高 promised！
    e.now = TestInstant(1050);
    let acts = e.handle(Event::Recv {
        from: 3,
        msg: Message::PreVote {
            ballot: Ballot::new(0, 99, 0, 3),
            last: None,
        },
    });
    assert_eq!(e.state.promised, b1, "PreVote 绝不能抬高 promised");
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::PreVoteResp { granted: false, .. })),
        "健康 leader 活跃期间必须拒绝 PreVote"
    );
}

#[test]
fn read_probe_with_higher_ballot_never_modifies_promised() {
    let mut e = engine(2, three_nodes());
    let b1 = Ballot::new(0, 1, 0, 1);
    e.state.promised = b1;
    let acts = e.handle(Event::Recv {
        from: 3,
        msg: Message::ReadProbe {
            ballot: Ballot::new(0, 10, 0, 3),
            round: 1,
        },
    });
    assert_eq!(e.state.promised, b1, "ReadProbe 绝不能抬高 promised");
    assert!(logs(&acts).is_empty(), "ReadProbe 绝不能触发日志写盘");
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 3 && matches!(m, Message::ReadProbeAck { round: 1, .. })),
        "ballot >= promised 的 ReadProbe 应正常返回 ReadProbeAck"
    );
}

#[test]
fn fetch_log_retry_picks_highest_ballot_not_longest_stale_index() {
    let mut e = engine(1, three_nodes());
    let ballot = Ballot::new(0, 10, 0, 1);
    e.state.promised = ballot;
    e.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Sync {
            source: Ballot::new(0, 5, 0, 2),
        },
        progress: [
            (1u64, Progress::new()),
            (2, Progress::new()),
            (3, Progress::new()),
        ]
        .into_iter()
        .collect(),
        sync_up_to: 50,
        promises: vec![
            // 节点 3：低 ballot(2) 但未决定后缀更长(100) —— 脏后缀！
            openpaxos_engine::PromiseInfo {
                from: 3,
                accepted_ballot: Ballot::new(0, 2, 0, 3),
                accepted_idx: 100,
                decided_idx: 10,
            },
            // 节点 2：高 ballot(5) 但较短(50) —— 真正的权威后缀！
            openpaxos_engine::PromiseInfo {
                from: 2,
                accepted_ballot: Ballot::new(0, 5, 0, 2),
                accepted_idx: 50,
                decided_idx: 10,
            },
        ],
    });
    let acts = e.handle(Event::Tick {
        now: TestInstant(e.now.0 + 10_000),
    });
    let fetch = sent(&acts).into_iter().find_map(|(to, m)| match m {
        Message::FetchLog { upto, .. } => Some((to, upto)),
        _ => None,
    });
    assert_eq!(
        fetch,
        Some((2, 50)),
        "FetchLog 重试必须向更高 accepted_ballot 的 2 号拉取，绝不能向低 ballot 更长的 3 号拉取"
    );
}

#[test]
fn respond_when_never_replicates_immediately_and_succeeds() {
    let mut e = elected_leader();
    let ballot = e.state.accepted_ballot;
    for peer in [2u64, 3] {
        e.state.progress_mut(&peer).unwrap().synced_ballot = Some(ballot);
    }
    let (respond, rx) = proposer();
    let acts = e.handle(Event::Propose {
        entries: vec![42],
        when: RespondWhen::Never,
        respond,
    });
    let mut responded = false;
    let mut replicated = 0usize;
    for act in acts {
        match act {
            Action::Respond(openpaxos_engine::RespondOp::Write { result, respond }) => {
                respond.send(Ok(result));
                responded = true;
            }
            Action::Sm(SmOp::ReadLogAndSend { .. }) => {
                replicated += 1;
            }
            _ => {}
        }
    }
    assert!(responded, "RespondWhen::Never 应立即回执 Ok");
    assert_eq!(
        replicated, 2,
        "RespondWhen::Never 必须立即向两个 peer 触发复制"
    );
    assert!(matches!(rx.try_recv(), Ok(Ok(r)) if r.first_index == 1 && r.count == 1));
    assert_eq!(e.state.pending.len(), 0, "Never 不得占用 pending 表");
}

#[test]
fn transfer_leader_sends_timeout_now_and_steps_down() {
    let mut e = elected_leader();
    let (respond, rx) = member_proposer();
    let acts = e.handle(Event::TransferLeader { target: 2, respond });
    assert!(matches!(rx.try_recv(), Ok(Ok(()))));
    assert!(
        matches!(e.state.mode, Mode::Follower),
        "发起 TransferLeader 后原 leader 必须退位"
    );
    assert!(
        sent(&acts)
            .iter()
            .any(|(to, m)| *to == 2 && matches!(m, Message::TimeoutNow { .. })),
        "必须向目标节点发送 TimeoutNow"
    );
}

#[test]
fn streaming_chunked_snapshot_splits_reassembles_and_rejects_gaps_or_oversize() {
    let mut leader = elected_leader();
    leader.config.snapshot_chunk_size = 16;
    leader.state.progress_mut(&2).unwrap().snapshotting = true;
    let payload: Vec<u8> = (0..50u8).collect();
    let meta = SnapshotMeta {
        last_index: 10,
        last_ballot: leader.state.promised,
        snapshot_id: "chunked-snap-10".to_owned(),
        config: None,
    };

    let acts = leader.handle(Event::SnapshotLoaded {
        to: 2,
        meta: meta.clone(),
        data: Some(payload.clone().into()),
    });
    let chunks: Vec<Message<Cfg>> = sent(&acts)
        .into_iter()
        .filter(|(to, _)| *to == 2)
        .map(|(_, m)| m)
        .collect();
    assert_eq!(
        chunks.len(),
        4,
        "50B 按 16B 切片必须产出 4 个分片 (16+16+16+2)"
    );
    assert!(matches!(
        &chunks[0],
        Message::InstallSnapshotChunk {
            offset: 0,
            done: false,
            ..
        }
    ));
    assert!(matches!(
        &chunks[3],
        Message::InstallSnapshotChunk {
            offset: 48,
            done: true,
            ..
        }
    ));

    // 1. 接收端验证：跳片（缺 offset=16）必须被拒绝且不触发安装。
    let mut follower = common::engine(2, three_nodes());
    let _ = follower.handle(Event::Recv {
        from: 1,
        msg: chunks[0].clone(),
    });
    let acts_gap = follower.handle(Event::Recv {
        from: 1,
        msg: chunks[2].clone(),
    });
    assert!(
        !acts_gap
            .iter()
            .any(|a| matches!(a, Action::Sm(SmOp::InstallSnapshot { .. }))),
        "跳片不得触发安装"
    );

    // 2. 超过 max_snapshot_bytes 上限必须拒绝防 OOM。
    follower.config.max_snapshot_bytes = 32;
    for c in &chunks {
        let acts_oom = follower.handle(Event::Recv {
            from: 1,
            msg: c.clone(),
        });
        assert!(
            !acts_oom
                .iter()
                .any(|a| matches!(a, Action::Sm(SmOp::InstallSnapshot { .. }))),
            "超出 max_snapshot_bytes 必须拒绝组装"
        );
    }

    // 3. 完整按序投递全部 4 片：必须精确拼接出原始 50B 并触发 InstallSnapshot！
    follower.config.max_snapshot_bytes = 1024;
    let mut installed_payload = None;
    for c in chunks {
        let acts_ok = follower.handle(Event::Recv { from: 1, msg: c });
        for a in acts_ok {
            if let Action::Sm(SmOp::InstallSnapshot { data, .. }) = a {
                installed_payload = Some(data);
            }
        }
    }
    assert_eq!(
        installed_payload.as_deref(),
        Some(payload.as_slice()),
        "流式分片拼接后的快照载荷必须逐字节与发送方一致"
    );
}

#[test]
fn lease_read_serves_zero_rtt_within_window_and_falls_back_after_expiry() {
    let mut e = elected_leader();
    e.config.enable_lease_read = true;
    e.config.election_timeout_min = Duration::from_millis(300);
    e.state.decided_idx = 7;
    let ballot = e.state.promised;

    // 1. 推进时钟越过选举期初始确认（租约已过期）：必须走 ReadProbe，绝不可 0-RTT。
    let base = e.now + Duration::from_secs(1);
    e.now = base;
    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    assert!(
        !probes(&acts).is_empty(),
        "未建立有效租约前必须发送 ReadProbe"
    );

    // 2. 收到 peer 2 的 HeartbeatAck：1+2 满足多数派租约，窗口内 [base, base+150ms) 必须 0-RTT 立即应答！
    e.now = base;
    let _ = e.handle(Event::Recv {
        from: 2,
        msg: Message::HeartbeatAck { ballot },
    });
    e.now = base + Duration::from_millis(100); // 距 ack 100ms < 150ms 租约窗口
    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    assert!(
        probes(&acts).is_empty(),
        "有效租约期内必须是 0-RTT 零网络包"
    );
    assert_eq!(
        read_reply(&acts).map(|r| r.index),
        Some(7),
        "0-RTT Lease Read 必须直接返回当前 decided_idx"
    );

    // 3. 租约过期（距 ack 200ms >= 150ms）：必须自动退回 ReadProbe 保安全！
    e.now = base + Duration::from_millis(200);
    let acts = e.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    assert!(
        !probes(&acts).is_empty(),
        "租约过期后绝不可 0-RTT 本地读，必须退回 ReadProbe"
    );
}

#[test]
fn follower_read_fetches_index_from_leader_and_waits_for_local_apply() {
    let mut leader = elected_leader();
    leader.config.enable_lease_read = true;
    leader.config.enable_follower_read = true;
    leader.state.decided_idx = 5;
    let ballot = leader.state.promised;
    leader.now = common::TestInstant(100);
    let _ = leader.handle(Event::Recv {
        from: 2,
        msg: Message::HeartbeatAck { ballot },
    });

    let mut follower = common::engine(2, three_nodes());
    follower.config.enable_follower_read = true;
    follower.state.promised = ballot;
    follower.state.accepted_ballot = ballot;
    follower.peer_leader = Some((1, ballot));

    let acts_f1 = follower.handle(Event::ReadIndex {
        respond: read_channel(),
    });
    let req = sent(&acts_f1)
        .into_iter()
        .find_map(|(to, m)| match m {
            Message::ReadIndexReq { ballot: b, req_id } => Some((to, b, req_id)),
            _ => None,
        })
        .expect("Follower Read 必须向 Leader 发送 ReadIndexReq");
    assert_eq!(req.0, 1);

    let acts_l = leader.handle(Event::Recv {
        from: 2,
        msg: Message::ReadIndexReq {
            ballot: req.1,
            req_id: req.2,
        },
    });
    let resp = sent(&acts_l)
        .into_iter()
        .find_map(|(to, m)| match m {
            Message::ReadIndexResp {
                ballot: b,
                req_id,
                index,
            } => Some((to, b, req_id, index)),
            _ => None,
        })
        .expect("Leader 必须回复 ReadIndexResp");
    assert_eq!(resp.0, 2);
    assert_eq!(resp.3, 5);

    follower.last_applied = 2;
    let acts_f2 = follower.handle(Event::Recv {
        from: 1,
        msg: Message::ReadIndexResp {
            ballot: resp.1,
            req_id: resp.2,
            index: resp.3,
        },
    });
    assert!(
        read_reply(&acts_f2).is_none(),
        "Follower 本地 applied < target 时绝不可提前放行读"
    );

    let acts_f3 = follower.handle(Event::Applied {
        upto: 5,
        results: Vec::new(),
    });
    assert_eq!(read_reply(&acts_f3).map(|r| r.index), Some(5));
}

#[test]
fn progress_flow_control_throttles_probe_and_bounds_inflight_window() {
    let mut e = elected_leader();
    e.config.max_payload_entries = 1;
    e.config.max_inflight_msgs = 2;
    let ballot = e.state.promised;

    if let Some(p) = e.state.progress_mut(&2) {
        p.become_probe();
        p.synced_ballot = Some(ballot);
        p.matched = 0;
        p.next_index = 1;
    }

    // 1. Probe 态：一次性提出 5 条写，只允许向 peer 2 发 1 批（防打爆慢节点）。
    let (respond, _rx) = proposer();
    let acts = e.handle(Event::Propose {
        entries: vec![1, 2, 3, 4, 5],
        when: RespondWhen::Applied,
        respond,
    });
    let sends_probe = acts
        .iter()
        .filter(|a| matches!(a, Action::Sm(SmOp::ReadLogAndSend { to: 2, .. })))
        .count();
    assert_eq!(sends_probe, 1, "Probe 态一次只能发送 1 批");

    // 再次提交新写：probe_sent 阻止继续向 peer 2 倾泻。
    let (respond2, _rx2) = proposer();
    let acts2 = e.handle(Event::Propose {
        entries: vec![6],
        when: RespondWhen::Applied,
        respond: respond2,
    });
    let sends_probe2 = acts2
        .iter()
        .filter(|a| matches!(a, Action::Sm(SmOp::ReadLogAndSend { to: 2, .. })))
        .count();
    assert_eq!(sends_probe2, 0, "Probe 态收到 ACK 前不得继续倾泻");

    // 2. 收到 Accepted { upto: 1 }：切换至 Replicate 态，立即流水线填满 max_inflight_msgs=2！
    let acts3 = e.handle(Event::Recv {
        from: 2,
        msg: Message::Accepted { ballot, upto: 1 },
    });
    let sends_rep = acts3
        .iter()
        .filter(|a| matches!(a, Action::Sm(SmOp::ReadLogAndSend { to: 2, .. })))
        .count();
    assert_eq!(
        sends_rep, 2,
        "切入 Replicate 态后应按 max_inflight_msgs=2 填满滑动窗口"
    );
    assert_eq!(
        e.state.progress(&2).unwrap().state,
        openpaxos_engine::ProgressState::Replicate
    );
}
