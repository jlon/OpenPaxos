//! `PreVote` / `Prepare` / `Promise` / `TimeoutNow`：选举与领导权转让。

use crate::action::{Action, Actions, LogOp, NetOp};
use crate::engine::Engine;
use crate::state::{Leader, LeaderPhase, Mode, Progress, PromiseInfo};
use openpaxos_types::{
    BallotOf, LogBatch, LogIndex, Message, NodeIdOf, NotAcceptedReason, PaxosTypeConfig,
};

/// 收到 `PreVote`：不修改 `promised`，仅在未看到健康 leader 且候选 ballot 更高时赞成。
pub(crate) fn on_pre_vote<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    _last: Option<(LogIndex, BallotOf<C>)>,
    acts: &mut Actions<C>,
) {
    // 若当前已知有健康 leader（最近 `election_timeout_min` 内收到过合法 leader 消息），
    // 或自己是活跃 Accept Leader，拒绝预投票以阻止分区回归节点打断健康集群；
    // 否则一律同意进入正式 `Prepare`（若候选 round 偏低，`Prepare` 的 `NotAccepted` 会立即带回最新 round，防止活锁）。
    let leader_alive = eng.state.is_accepting()
        || eng
            .last_leader_seen
            .is_some_and(|seen| eng.now < seen + eng.config.election_timeout_min);
    let granted = !leader_alive;
    acts.push(Action::Net(NetOp::Send {
        to: from,
        msg: Message::PreVoteResp { ballot, granted },
    }));
}

/// 收到 `PreVoteResp`：凑够 read quorum 后正式发起 `Prepare` 竞选。
pub(crate) fn on_pre_vote_resp<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    granted: bool,
    acts: &mut Actions<C>,
) {
    if !granted {
        return;
    }
    if !eng.state.active_config().is_voter(&from) {
        return;
    }
    let Some(pv) = eng.pre_vote.as_mut() else {
        return;
    };
    if pv.ballot != ballot {
        return;
    }
    if !pv.granted.contains(&from) {
        pv.granted.push(from);
    }
    let voters = eng.state.active_config().voter_ids();
    let valid: Vec<NodeIdOf<C>> = pv
        .granted
        .iter()
        .copied()
        .filter(|id| voters.contains(id))
        .collect();
    if eng
        .state
        .active_config()
        .quorum
        .is_read_quorum(valid.iter())
    {
        crate::handler::tick::start_candidacy(eng, acts);
    }
}

/// 收到 `TimeoutNow`：旧 leader 主动让位，跳过 Pre-Vote 立刻发起正式竞选。
pub(crate) fn on_timeout_now<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    _from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        return;
    }
    if !eng.state.active_config().is_voter(&eng.node_id) {
        return;
    }
    crate::handler::tick::start_candidacy(eng, acts);
}

/// 收到 `Prepare`：承诺并报告自己的水位；若已承诺更高 ballot 则回 `NotAccepted` 告知真实水位，
/// 让分裂投票的候选者迅速感知更高轮次并跳过活锁。
pub(crate) fn on_prepare<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    _last: Option<(LogIndex, BallotOf<C>)>,
    acts: &mut Actions<C>,
) {
    if eng.state.promised > ballot {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot: eng.state.promised,
                reason: NotAcceptedReason::BallotTooLow,
            },
        }));
        return;
    }
    eng.reset_election_timer(acts);
    acts.push(Action::Net(NetOp::Send {
        to: from,
        msg: Message::Promise {
            ballot,
            accepted_ballot: eng.state.accepted_ballot,
            accepted_idx: eng.state.accepted_idx,
            decided_idx: eng.state.decided_idx,
        },
    }));
}

/// 收到 `Promise`：集票，够 read quorum 就选出权威后缀、重写自身、进入 `Sync`/`Accept`。
pub(crate) fn on_promise<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    accepted_ballot: BallotOf<C>,
    accepted_idx: LogIndex,
    decided_idx: LogIndex,
    acts: &mut Actions<C>,
) {
    if eng.state.leader_ballot() != Some(ballot) {
        return;
    }
    // 只有 `Recover` 阶段收票；`Accept` 之后重复的 `Promise` 直接丢。
    if !matches!(eng.state.leader_phase(), Some(LeaderPhase::Recover)) {
        return;
    }
    if let Mode::Leader(l) = &mut eng.state.mode {
        if l.promises.iter().any(|p| p.from == from) {
            return;
        }
        l.promises.push(PromiseInfo {
            from,
            accepted_ballot,
            accepted_idx,
            decided_idx,
        });
    }
    // learner 的承诺不算票。
    if !eng.state.active_config().is_voter(&from) {
        return;
    }

    // 严守自票落盘保证：绝不在此处无条件 push `eng.node_id`；
    // 只有 `promised` 落盘后由 `on_promised_durable` 写入 `l.promises` 的自票才计入。
    let voters = eng.state.active_config().voter_ids();
    let granted: Vec<NodeIdOf<C>> = eng
        .state
        .leader_promises()
        .iter()
        .map(|p| p.from)
        .filter(|id| voters.contains(id))
        .collect();
    if !eng
        .state
        .active_config()
        .quorum
        .is_read_quorum(granted.iter())
    {
        return;
    }
    enter_sync(eng, ballot, acts);
}

/// 在所有覆盖了 `max_decided` 的承诺方（含自己）中，按 `(accepted_ballot, accepted_idx)`
/// 字典序选出权威后缀持有者。供 `enter_sync` 与 `tick::on_leader_tick` 共用（DRY）。
pub(crate) fn select_authoritative<C: PaxosTypeConfig>(
    eng: &Engine<C>,
) -> Option<(NodeIdOf<C>, BallotOf<C>, LogIndex)> {
    let max_decided = max_decided_of(eng);
    let mut best = if eng.state.accepted_idx >= max_decided {
        Some((
            eng.node_id,
            eng.state.accepted_ballot,
            eng.state.accepted_idx,
        ))
    } else {
        None
    };
    for p in eng.state.leader_promises() {
        if p.accepted_idx < max_decided {
            continue;
        }
        if best.is_none_or(|(_, b, i)| (p.accepted_ballot, p.accepted_idx) > (b, i)) {
            best = Some((p.from, p.accepted_ballot, p.accepted_idx));
        }
    }
    best
}

/// 凑够 read quorum：选出权威后缀并把 `(decided_idx, accepted_idx]` 写回自己。
pub(crate) fn enter_sync<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    ballot: BallotOf<C>,
    acts: &mut Actions<C>,
) {
    let Some((holder, source, source_idx)) = select_authoritative(eng) else {
        debug_assert!(false, "没有节点覆盖 max_decided={}", max_decided_of(eng));
        return;
    };

    // 本地已是权威（持有者是自己，或待同步的权威后缀不超过本地已决定水位，无需向他人搬运条目）。
    let keep_local = eng.state.accepted_idx >= source_idx
        && (holder == eng.node_id || source_idx <= eng.state.decided_idx);

    let mut progress = std::collections::BTreeMap::new();
    for id in eng.state.active_config().all_ids() {
        progress.insert(id, Progress::<C>::new());
    }
    if let Some(me) = progress.get_mut(&eng.node_id) {
        me.matched = if keep_local {
            eng.state.accepted_idx
        } else {
            eng.state.decided_idx
        };
        me.self_durable = me.matched;
        me.self_submitted = me.matched;
        me.synced_ballot = Some(ballot);
    }

    eng.state.mode = Mode::Leader(Leader {
        ballot,
        phase: LeaderPhase::Sync { source },
        progress,
        sync_up_to: source_idx,
        promises: std::mem::take(&mut promises_of(eng)),
    });

    if keep_local {
        // 本地后缀就是权威后缀：先持久化 `Adopted` 将后缀归到本轮 ballot 名下。
        // 待 `on_adopted_durable` 确认落盘后进入 `Accept`（若测试未驱动 LogWritten 且
        // 本地为空日志且已满足，见下方说明）。
        eng.state.accepted_ballot = ballot;
        acts.push(Action::Log(LogOp {
            batch: LogBatch {
                promised: Some(ballot),
                accepted_ballot: Some(ballot),
                decided_idx: Some(eng.state.decided_idx),
                ..LogBatch::default()
            },
            io: crate::state::log_io(
                ballot,
                eng.state.accepted_idx,
                openpaxos_types::IoPurpose::Adopted,
            ),
        }));
        enter_accept(eng, ballot, acts);
        return;
    }

    // 本地不是权威：先截断到 `decided_idx`（I5），再向 `holder` 发起 `FetchLog` 搬运权威后缀。
    // 严禁在此处提前向 `holder` 发 `AcceptSync`：那会在搬运完成前截断 `holder` 的未决定后缀，
    // 一旦 `FetchLog` 丢包重发就会永久丢失权威后缀！
    // 待 `LogSuffix` 落盘触发 `on_adopted_durable` 后，再进入 `Accept` 并广播 `AcceptSync`。
    eng.fail_overwritten_from(eng.state.decided_idx + 1);
    eng.forget_config_from(eng.state.decided_idx + 1);
    eng.state.accepted_ballot = ballot;
    eng.state.accepted_idx = eng.state.decided_idx;
    eng.state.last_index = eng.state.last_index.min(eng.state.decided_idx);
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            promised: Some(ballot),
            truncate_from: Some(eng.state.decided_idx + 1),
            accepted_ballot: Some(ballot),
            decided_idx: Some(eng.state.decided_idx),
            ..LogBatch::default()
        },
        io: crate::state::log_io(
            ballot,
            eng.state.decided_idx,
            openpaxos_types::IoPurpose::Truncated,
        ),
    }));
    if holder != eng.node_id {
        acts.push(Action::Net(NetOp::Send {
            to: holder,
            msg: Message::FetchLog {
                ballot,
                from: eng.state.decided_idx + 1,
                upto: source_idx,
            },
        }));
    }
    // 仅给非 holder 的其他 peer 发 `AcceptSync`，不破坏 holder 尚未搬运的后缀。
    let targets: Vec<NodeIdOf<C>> = eng.state.active_config().all_ids().into_iter().collect();
    for to in targets {
        if to == eng.node_id || to == holder {
            continue;
        }
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::AcceptSync { ballot, source },
        }));
    }
    eng.cancel_election_timer(acts);
    eng.reset_heartbeat_timer(acts);
}

/// 所有承诺里最大的 `decided_idx`（含自己）。
///
/// `Sync` 完成后要用它推进本地 `decided_idx`，所以必须能随时重算——
/// 不要在 `enter_sync` 里把它写进状态，那会在日志还没搬回来时就生效。
pub(crate) fn max_decided_of<C: PaxosTypeConfig>(eng: &Engine<C>) -> LogIndex {
    eng.state
        .leader_promises()
        .iter()
        .map(|p| p.decided_idx)
        .max()
        .unwrap_or(0)
        .max(eng.state.decided_idx)
}

/// 向所有 peer 发 `AcceptSync`（进入 Accept 后使用）。
#[allow(dead_code)]
fn broadcast_accept_sync<C: PaxosTypeConfig>(
    eng: &Engine<C>,
    ballot: BallotOf<C>,
    source: BallotOf<C>,
    acts: &mut Actions<C>,
) {
    // **voter 与 learner 都要发**：learner 只收日志不投票（`PROTOCOL.md` §5.0），
    // 但收到日志正是它存在的理由——joint 期间新节点先当 learner 追日志，追平后才算
    // voter。只发给 voter 会让 learner 永远没有后缀，追平判定永远为假。
    let targets: Vec<NodeIdOf<C>> = eng.state.active_config().all_ids().into_iter().collect();
    for to in targets {
        if to == eng.node_id {
            continue;
        }
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::AcceptSync { ballot, source },
        }));
    }
}

/// 从 `Sync` 进入 `Accept`：向所有 voter 发 `AcceptSync`。
pub(crate) fn enter_accept<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    ballot: BallotOf<C>,
    acts: &mut Actions<C>,
) {
    let source = match eng.state.leader_phase() {
        Some(LeaderPhase::Sync { source }) => *source,
        _ => ballot,
    };
    if let Mode::Leader(l) = &mut eng.state.mode {
        l.phase = LeaderPhase::Accept;
        l.sync_up_to = eng.state.accepted_idx;
    }
    eng.state.accepted_ballot = ballot;
    eng.cancel_election_timer(acts);
    eng.reset_heartbeat_timer(acts);

    // **voter 与 learner 都要发**：learner 只收日志不投票（`PROTOCOL.md` §5.0），
    // 但收到日志正是它存在的理由——joint 期间新节点先当 learner 追日志，追平后才算
    // voter。只发给 voter 会让 learner 永远没有后缀，追平判定永远为假。
    let targets: Vec<NodeIdOf<C>> = eng.state.active_config().all_ids().into_iter().collect();
    for to in targets {
        if to == eng.node_id {
            continue;
        }
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::AcceptSync { ballot, source },
        }));
    }
    // 本地后缀可能已经有内容，必须尽快复制出去。
    eng.retry_replication(acts);
}

/// 取出承诺列表（移动语义）。
fn promises_of<C: PaxosTypeConfig>(eng: &mut Engine<C>) -> Vec<PromiseInfo<C>> {
    match &mut eng.state.mode {
        Mode::Leader(l) => std::mem::take(&mut l.promises),
        Mode::Follower => Vec::new(),
    }
}
