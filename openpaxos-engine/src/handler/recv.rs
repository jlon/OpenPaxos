//! 入站消息分发。

use crate::action::{Action, Actions, LogOp, NetOp};
use crate::engine::Engine;
use crate::handler;
use crate::state::{Mode, watermarks};
use openpaxos_types::{BallotOf, Message, NodeIdOf, NotAcceptedReason, PaxosTypeConfig};

/// 处理一条入站消息。
pub(crate) fn handle<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    msg: Message<C>,
    acts: &mut Actions<C>,
) {
    // 过期代次过滤：更旧代次的 ballot 一律拒（`DESIGN.md` §4.1）。
    let b = ballot_of(&msg);
    if b.config_id < eng.state.committed_config.config_id() {
        if needs_reject_reply(&msg) {
            acts.push(Action::Net(NetOp::Send {
                to: from,
                msg: Message::NotAccepted {
                    ballot: b,
                    reason: NotAcceptedReason::BallotTooLow,
                },
            }));
        }
        return;
    }
    // 只读探测与预投票绝不抬高 `promised`、绝不触发 `step_down`。
    if updates_promised(&msg) && b > eng.state.promised {
        eng.state.promised = b;
        eng.pre_vote = None;
        // 更高 ballot 接管：释放旧 leader 残留的半成品分片快照缓冲，防止内存泄漏。
        eng.incoming_snapshot = None;
        acts.push(Action::Log(LogOp {
            batch: watermarks(Some(b), None, None),
            io: crate::state::log_io(
                b,
                eng.state.accepted_idx,
                openpaxos_types::IoPurpose::Promised,
            ),
        }));
        handler::accept::step_down(eng, acts);
    }
    // 只有「不低于当前 promised 的有效权威消息」且当前为 Follower 才重置选举超时。
    if b >= eng.state.promised && resets_election_timeout(&msg) {
        if matches!(eng.state.mode, Mode::Follower) {
            eng.reset_election_timer(acts);
        }
        if is_leader_activity(&msg) {
            eng.last_leader_seen = Some(eng.now);
        }
    }
    dispatch(eng, from, msg, acts);
}

#[allow(clippy::too_many_lines)]
fn dispatch<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    msg: Message<C>,
    acts: &mut Actions<C>,
) {
    match msg {
        Message::PreVote { ballot, last } => {
            handler::prepare::on_pre_vote(eng, from, ballot, last, acts);
        }
        Message::PreVoteResp { ballot, granted } => {
            handler::prepare::on_pre_vote_resp(eng, from, ballot, granted, acts);
        }
        Message::TimeoutNow { ballot } => {
            handler::prepare::on_timeout_now(eng, from, ballot, acts);
        }
        Message::Prepare { ballot, last } => {
            handler::prepare::on_prepare(eng, from, ballot, last, acts);
        }
        Message::Promise {
            ballot,
            accepted_ballot,
            accepted_idx,
            decided_idx,
        } => {
            handler::prepare::on_promise(
                eng,
                from,
                ballot,
                accepted_ballot,
                accepted_idx,
                decided_idx,
                acts,
            );
        }
        Message::AcceptSync { ballot, source } => {
            handler::accept::on_accept_sync(eng, from, ballot, source, acts);
        }
        Message::FetchLog {
            ballot,
            from: start,
            upto,
        } => {
            handler::accept::on_fetch_log(eng, from, ballot, start, upto, acts);
        }
        Message::LogSuffix {
            ballot,
            from: start,
            entries,
        } => {
            handler::accept::on_log_suffix(eng, from, ballot, start, entries, acts);
        }
        Message::AcceptDecide {
            ballot,
            from: start,
            entries,
        } => {
            handler::accept::on_accept_decide(eng, from, ballot, start, &entries, acts);
        }
        Message::Accepted { ballot, upto } => {
            handler::accept::on_accepted(eng, from, ballot, upto, acts);
        }
        Message::Decide { ballot, upto } => {
            handler::accept::on_decide(eng, from, ballot, upto, acts);
        }
        Message::InstallSnapshot { ballot, meta, data } => {
            handler::snapshot::on_install(eng, from, ballot, meta, data, acts);
        }
        Message::InstallSnapshotChunk {
            ballot,
            meta,
            offset,
            data,
            done,
        } => {
            handler::snapshot::on_install_chunk(eng, from, ballot, meta, offset, data, done, acts);
        }
        Message::NotAccepted { ballot, reason } => {
            handler::accept::on_not_accepted(eng, from, ballot, reason, acts);
        }
        Message::Heartbeat { ballot, commit } => {
            handler::accept::on_heartbeat(eng, from, ballot, commit, acts);
        }
        Message::HeartbeatAck { ballot } => {
            handler::accept::on_heartbeat_ack(eng, from, ballot);
        }
        Message::ReadIndexReq { ballot, req_id } => {
            handler::read_index::on_read_index_req(eng, from, ballot, req_id, acts);
        }
        Message::ReadIndexResp {
            ballot,
            req_id,
            index,
        } => {
            handler::read_index::on_read_index_resp(eng, from, ballot, req_id, index, acts);
        }
        Message::ReadProbe { ballot, round } => {
            handler::read_index::on_probe(eng, from, ballot, round, acts);
        }
        Message::ReadProbeAck {
            ballot,
            round,
            decided_idx,
        } => {
            handler::read_index::on_probe_ack(eng, from, ballot, round, decided_idx, acts);
        }
    }
}

/// 哪些消息可以合法抬高本地 `promised`。
///
/// `ReadProbe`/`ReadProbeAck`/`PreVote`/`PreVoteResp`/`TimeoutNow` 均不是正式投票或权威提交，
/// 绝不能抬高 `promised` 或打断健康 leader。
fn updates_promised<C: PaxosTypeConfig>(msg: &Message<C>) -> bool {
    !matches!(
        msg,
        Message::PreVote { .. }
            | Message::PreVoteResp { .. }
            | Message::TimeoutNow { .. }
            | Message::HeartbeatAck { .. }
            | Message::ReadIndexReq { .. }
            | Message::ReadIndexResp { .. }
            | Message::ReadProbe { .. }
            | Message::ReadProbeAck { .. }
    )
}

/// 哪些消息能证明「对端 leader/候选者仍活跃」从而重置 follower 的选举定时器。
fn resets_election_timeout<C: PaxosTypeConfig>(msg: &Message<C>) -> bool {
    matches!(
        msg,
        Message::Prepare { .. }
            | Message::AcceptSync { .. }
            | Message::AcceptDecide { .. }
            | Message::Decide { .. }
            | Message::Heartbeat { .. }
            | Message::InstallSnapshot { .. }
            | Message::InstallSnapshotChunk { .. }
    )
}

/// 哪些消息证明当前存在一个活跃的合法 leader（用于 Pre-Vote 保护健康 leader）。
fn is_leader_activity<C: PaxosTypeConfig>(msg: &Message<C>) -> bool {
    matches!(
        msg,
        Message::AcceptSync { .. }
            | Message::AcceptDecide { .. }
            | Message::Decide { .. }
            | Message::Heartbeat { .. }
            | Message::InstallSnapshot { .. }
            | Message::InstallSnapshotChunk { .. }
    )
}

/// 消息携带的 ballot。
fn ballot_of<C: PaxosTypeConfig>(msg: &Message<C>) -> BallotOf<C> {
    match msg {
        Message::PreVote { ballot, .. }
        | Message::PreVoteResp { ballot, .. }
        | Message::TimeoutNow { ballot }
        | Message::Prepare { ballot, .. }
        | Message::Promise { ballot, .. }
        | Message::AcceptSync { ballot, .. }
        | Message::FetchLog { ballot, .. }
        | Message::LogSuffix { ballot, .. }
        | Message::AcceptDecide { ballot, .. }
        | Message::Accepted { ballot, .. }
        | Message::Decide { ballot, .. }
        | Message::InstallSnapshot { ballot, .. }
        | Message::InstallSnapshotChunk { ballot, .. }
        | Message::NotAccepted { ballot, .. }
        | Message::Heartbeat { ballot, .. }
        | Message::HeartbeatAck { ballot }
        | Message::ReadIndexReq { ballot, .. }
        | Message::ReadIndexResp { ballot, .. }
        | Message::ReadProbe { ballot, .. }
        | Message::ReadProbeAck { ballot, .. } => *ballot,
    }
}

/// 是否需要回一条 `NotAccepted`。
fn needs_reject_reply<C: PaxosTypeConfig>(msg: &Message<C>) -> bool {
    matches!(
        msg,
        Message::AcceptSync { .. }
            | Message::AcceptDecide { .. }
            | Message::InstallSnapshot { .. }
            | Message::InstallSnapshotChunk { .. }
    )
}
