//! 时间推进：选举超时、心跳、退避重试与快照超时。

use crate::action::{Action, Actions, LogOp, NetOp};
use crate::engine::Engine;
use crate::state::{Mode, PreVoteState};
use openpaxos_types::{Ballot, BallotOf, InstantOf, Message, NodeIdOf, PaxosTypeConfig};

/// 检查定时器是否到点。
pub(crate) fn handle<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    let now = eng.now;
    // 退避重试：此前因 `IoError::Busy` 挂起的 apply 到点后重新触发。
    if let Some(deadline) = eng.backoff_deadline
        && now >= deadline
    {
        eng.backoff_deadline = None;
        if let Some(upto) = eng.pending_retry_apply.take()
            && upto > 0
        {
            Engine::request_apply(upto.max(eng.state.decided_idx), acts);
        }
    }

    match eng.state.mode {
        Mode::Leader(_)
            if matches!(
                eng.state.leader_phase(),
                Some(crate::state::LeaderPhase::Recover)
            ) =>
        {
            on_recover_tick(eng, acts, now);
        }
        Mode::Leader(_) => on_leader_tick(eng, acts),
        Mode::Follower => {
            if now >= eng.election_deadline {
                if eng.config.enable_pre_vote && eng.state.active_config().voters.len() > 1 {
                    start_pre_vote(eng, acts);
                } else {
                    start_candidacy(eng, acts);
                }
            }
        }
    }
}

/// 竞选中的节点到点重发 `Prepare`，而不是发心跳。
fn on_recover_tick<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    acts: &mut Actions<C>,
    now: InstantOf<C>,
) {
    if now < eng.election_deadline {
        return;
    }
    let Some(ballot) = eng.state.leader_ballot() else {
        return;
    };
    let last = Some((eng.state.accepted_idx, eng.state.accepted_ballot));
    let targets: Vec<NodeIdOf<C>> = eng
        .state
        .active_config()
        .voter_ids()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in targets {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::Prepare { ballot, last },
        }));
    }
    eng.reset_election_timer(acts);
}

fn on_leader_tick<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    let now = eng.now;
    // 快照传输兜底超时：释放卡住的 `snapshotting` 标志以便重试复制。
    if let Mode::Leader(l) = &mut eng.state.mode {
        for p in l.progress.values_mut() {
            if p.snapshotting && p.snapshot_deadline.is_some_and(|dl| now >= dl) {
                p.become_probe();
                p.next_index = p.matched + 1;
            }
        }
    }

    if now < eng.heartbeat_deadline {
        return;
    }
    let Some(ballot) = eng.state.leader_ballot() else {
        return;
    };
    // Sync 阶段重发 `FetchLog`：必须与 `enter_sync` 使用**同一套** `(accepted_ballot, accepted_idx)`
    // 权威后缀选择规则，绝不能按 `accepted_idx` 单字段挑选（违 T1）。
    if matches!(
        eng.state.leader_phase(),
        Some(crate::state::LeaderPhase::Sync { .. })
    ) && let Some((holder, _source, source_idx)) =
        crate::handler::prepare::select_authoritative(eng)
        && holder != eng.node_id
        && source_idx > eng.state.decided_idx
    {
        acts.push(Action::Net(NetOp::Send {
            to: holder,
            msg: Message::FetchLog {
                ballot,
                from: eng.state.decided_idx + 1,
                upto: source_idx,
            },
        }));
    }
    // 仅在 `Accept` 阶段发心跳：`Sync` 阶段尚未完成权威后缀搬运，不能发心跳压制其他节点选举
    // （否则一旦 `holder` 宕机，整个集群会被卡在 `Sync` 的伪 leader 永久压制）。
    if eng.config.enable_heartbeat && eng.state.is_accepting() {
        let commit = eng.state.decided_idx;
        let targets: Vec<NodeIdOf<C>> = eng
            .state
            .progress_of_peers()
            .into_iter()
            .filter(|n| n != &eng.node_id)
            .collect();
        for to in targets {
            acts.push(Action::Net(NetOp::Send {
                to,
                msg: Message::Heartbeat { ballot, commit },
            }));
        }
    }
    // 必须更新 `eng.heartbeat_deadline`，否则之后每次 Tick 都会重复广播心跳与重试。
    eng.reset_heartbeat_timer(acts);
    // 心跳周期里顺带重试未送达的复制（TCP 断连会丢在途消息，只能靠重发补偿）。
    eng.retry_replication(acts);
    // 重试尚未凑齐 read quorum 的线性读探测（防止单次 `ReadProbe`/`ReadProbeAck` 丢包导致读永久挂起）。
    if eng.state.is_accepting() && !eng.state.pending.reads.is_empty() {
        let voters: Vec<NodeIdOf<C>> = eng
            .state
            .active_config()
            .voter_ids()
            .into_iter()
            .filter(|id| id != &eng.node_id)
            .collect();
        let rounds: Vec<u64> = eng.state.pending.reads.keys().copied().collect();
        for round in rounds {
            for &to in &voters {
                acts.push(Action::Net(NetOp::Send {
                    to,
                    msg: Message::ReadProbe { ballot, round },
                }));
            }
        }
    }
    // joint 第二阶段周期性推进检查。
    crate::handler::membership::maybe_finish_joint(eng, acts);
}

/// 发起预投票（Pre-Vote）：不落盘、不修改 `promised`，探测是否能凑齐 read quorum。
pub(crate) fn start_pre_vote<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    // 只有 voter 才能发起预投票/竞选（learner 与已移出节点严禁参选）。
    if !eng.state.active_config().is_voter(&eng.node_id) {
        eng.pre_vote = None;
        return;
    }
    let next_round = eng.state.promised.round() + 1;
    let ballot: BallotOf<C> = Ballot::new(
        eng.state.active_config().config_id(),
        next_round,
        eng.priority,
        eng.node_id,
    );
    eng.pre_vote = Some(PreVoteState {
        ballot,
        granted: vec![eng.node_id],
    });
    let last = Some((eng.state.accepted_idx, eng.state.accepted_ballot));
    let targets: Vec<NodeIdOf<C>> = eng
        .state
        .active_config()
        .voter_ids()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in targets {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::PreVote { ballot, last },
        }));
    }
    eng.reset_election_timer(acts);
}

/// 发起一轮正式竞选（`Prepare`）。
pub(crate) fn start_candidacy<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    // 只有当前配置的 voter 才允许竞选：learner 与已移出集群的节点严禁参选，
    // 否则会不断发送高 ballot Prepare 干扰健康集群。
    if !eng.state.active_config().is_voter(&eng.node_id) {
        eng.pre_vote = None;
        if eng.state.leader_ballot().is_some() {
            eng.state.mode = crate::state::Mode::Follower;
            eng.state.synced_ballot = None;
        }
        return;
    }
    eng.pre_vote = None;
    // round 跨配置单调递增（`DESIGN.md` §4.1）：配置变更后不回零，否则新配置永远选不出 leader。
    let next_round = eng.state.promised.round() + 1;
    let ballot: BallotOf<C> = Ballot::new(
        eng.state.active_config().config_id(),
        next_round,
        eng.priority,
        eng.node_id,
    );

    eng.state.promised = ballot;
    // 竞选就是 `Leader(Recover)`：同一个 ballot、同一份 promises，只是还没凑够票。
    let mut progress = std::collections::BTreeMap::new();
    for id in eng.state.active_config().all_ids() {
        progress.insert(id, crate::state::Progress::<C>::new());
    }
    eng.state.mode = Mode::Leader(crate::state::Leader {
        ballot,
        phase: crate::state::LeaderPhase::Recover,
        progress,
        sync_up_to: eng.state.accepted_idx,
        promises: Vec::new(),
    });
    acts.push(Action::Log(LogOp {
        batch: crate::state::watermarks(Some(ballot), None, None),
        io: crate::state::log_io(
            ballot,
            eng.state.accepted_idx,
            openpaxos_types::IoPurpose::Promised,
        ),
    }));

    let last = Some((eng.state.accepted_idx, eng.state.accepted_ballot));
    let targets: Vec<NodeIdOf<C>> = eng
        .state
        .active_config()
        .voter_ids()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in targets {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::Prepare { ballot, last },
        }));
    }
    // 自己给自己一票：只在 `promised` 落盘后计入（`io_done::log_written`）。
    eng.note_self_vote(ballot);
    eng.reset_election_timer(acts);
}
