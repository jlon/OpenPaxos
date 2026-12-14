//! 客户端写。

use crate::action::{Action, Actions, LogOp};
use crate::engine::Engine;
use crate::state::PendingWrite;
use openpaxos_types::{
    CmdOf, Entry, LogBatch, LogIndex, NodeIdOf, PaxosTypeConfig, RespondError, RespondWhen,
    Responder, StoredEntry, WriteResult,
};

/// 受理一批客户端写。
///
/// 三道闸门（`DESIGN.md` §17）：非 `Accept` 阶段的 leader / 未决定后缀过长 / 挂起表满。
pub(crate) fn handle<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    entries: Vec<CmdOf<C>>,
    when: RespondWhen,
    respond: Responder<WriteResult<C>>,
    acts: &mut Actions<C>,
) {
    handle_batch(eng, vec![(entries, when, respond)], acts);
}

/// 批量受理多个并发写请求（Group Commit）：合并为单次原子 `LogBatch` 与单波复制。
pub(crate) fn handle_batch<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    requests: Vec<crate::event::ProposeRequest<C>>,
    acts: &mut Actions<C>,
) {
    if requests.is_empty() {
        return;
    }
    // 非 leader，或仍在 Recover/Sync：整批立即拒绝。
    if !eng.state.is_accepting() {
        for (_, _, respond) in requests {
            respond.send(Err(RespondError::Dropped));
        }
        return;
    }
    let Some(ballot) = eng.state.leader_ballot() else {
        for (_, _, respond) in requests {
            respond.send(Err(RespondError::Dropped));
        }
        return;
    };
    let total_cmds: usize = requests.iter().map(|(e, _, _)| e.len()).sum();
    let mut stored = Vec::with_capacity(total_cmds);
    let mut batch_first = None;
    let mut batch_last = eng.state.accepted_idx;

    for (entries, when, respond) in requests {
        if entries.is_empty() {
            respond.send(Err(RespondError::Busy));
            continue;
        }
        if eng.state.uncommitted() >= eng.config.max_uncommitted_suffix
            || eng.state.pending.len() >= eng.config.max_pending_requests
        {
            respond.send(Err(RespondError::Busy));
            continue;
        }
        let first = eng.state.accepted_idx + 1;
        let count = u32::try_from(entries.len()).expect("batch size fits u32");
        let last = first + LogIndex::from(count) - 1;
        batch_first.get_or_insert(first);
        batch_last = last;

        for (i, cmd) in entries.into_iter().enumerate() {
            stored.push(StoredEntry {
                index: first + i as LogIndex,
                entry: Entry::Normal(cmd),
            });
        }
        eng.state.accepted_idx = last;
        eng.state.last_index = eng.state.last_index.max(last);

        if when == RespondWhen::Never {
            acts.push(Action::Respond(crate::action::RespondOp::Write {
                result: WriteResult {
                    first_index: first,
                    count,
                    ballot,
                    results: Vec::new(),
                },
                respond,
            }));
        } else {
            let pending = PendingWrite {
                first_index: first,
                count,
                respond,
            };
            if when == RespondWhen::Applied {
                eng.state.pending.writes.insert(last, pending);
            } else {
                eng.state.pending.decided_pending.insert(last, pending);
            }
        }
    }

    let Some(first) = batch_first else {
        return;
    };
    if let Some(p) = eng.state.progress_mut(&eng.node_id) {
        p.self_submitted = batch_last;
    }
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            entries: stored,
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(ballot, batch_last, openpaxos_types::IoPurpose::Appended),
    }));
    eng.mark_new_accepted(first, batch_last, ballot, acts);

    let peers: Vec<NodeIdOf<C>> = eng
        .state
        .progress_of_peers()
        .into_iter()
        .filter(|id| id != &eng.node_id)
        .collect();
    for to in peers {
        eng.replicate_to(to, acts);
    }
}
