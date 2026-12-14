//! I/O 完成事件。
//!
//! 这里的 `io` / `state` / `meta` 都按值接收：它们来自 `Event`，是引擎对「一次 I/O 结果」
//! 的唯一持有者，改成引用只会逼 `Event` 的分发处先 clone 一遍。

#![allow(clippy::needless_pass_by_value)]

use crate::action::{Action, Actions, RespondOp};
use crate::engine::Engine;
use openpaxos_types::{
    CmdResultOf, IoPurpose, LogIndex, LogIoId, LogState, PaxosTypeConfig, SnapshotMeta, WriteResult,
};
use std::sync::Arc;

/// 日志写完成。
pub(crate) fn log_written<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    io: LogIoId<C>,
    state: LogState<C>,
    result: Result<(), openpaxos_types::IoError>,
    acts: &mut Actions<C>,
) {
    if let Err(e) = result {
        eng.rollback(&io);
        eng.on_io_failure(e, acts);
        return;
    }
    eng.commit_in_flight(&io, &state);
    if io.purpose == IoPurpose::Promised {
        // 自票的生命周期与「是否已经过时」无关：只要这次落盘有了明确结果，
        // 这张票就必须从待定表里消失。否则它永久占用内存，且 `rollback` 之外再无清理点。
        eng.self_votes.retain(|b| *b != io.ballot);
    }
    if io.ballot < eng.state.promised {
        // 迟到的完成：已被更高 ballot 覆盖，丢弃。
        return;
    }
    // 用存储返回的真实状态校正乐观推进：
    // 只有「真正写入了条目」的写操作（Appended / Adopted / Bootstrapped）才允许抬高
    // `accepted_idx` / `last_index`；纯元数据写（Promised / Decided）或截断（Truncated）
    // 绝不能把截断前磁盘上残留的旧 `accepted_idx` 复活到内存里（否则后续 Decide 会在空洞上推进，违 I3/T2）。
    if matches!(
        io.purpose,
        IoPurpose::Appended | IoPurpose::Adopted | IoPurpose::Bootstrapped
    ) {
        eng.state.accepted_idx = eng.state.accepted_idx.max(state.accepted_idx);
        eng.state.last_index = eng.state.last_index.max(state.last_index);
    }
    // `first_index` 是压缩下界，只由 purge 推进，这里也无条件抬高即可。
    eng.state.first_index = eng.state.first_index.max(state.first_index);

    match io.purpose {
        IoPurpose::Promised => {
            // `rollback` 在 `Busy` 之后把内存 `promised` 归零，而 runtime 会重放同一条
            // 日志动作。重放成功时磁盘上已经是这个 ballot，内存必须跟上来——否则
            // 之后一个更低的 `Prepare` 会被当成「更高的承诺」接受，承诺单调（I6）被破坏。
            eng.state.promised = eng.state.promised.max(io.ballot);
            eng.on_promised_durable(io.ballot, acts);
        }
        IoPurpose::Appended => eng.on_appended_durable(io.ballot, state.accepted_idx, acts),
        IoPurpose::Truncated => eng.on_truncated_durable(io.ballot, acts),
        IoPurpose::Decided => eng.on_decided_durable(state.decided_idx, acts),
        IoPurpose::Adopted => eng.on_adopted_durable(io.ballot, state.accepted_idx, acts),
        IoPurpose::Bootstrapped => {
            // 自举写成：把索引 1 告诉调用方，并立即启动选举定时器触发首次选举。
            if let Some(respond) = eng.bootstrap_slot.take() {
                respond.send(Ok(eng.state.accepted_idx));
            }
            eng.reset_election_timer(acts);
        }
    }
}

/// 日志压缩完成。
pub(crate) fn log_purged<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    upto: LogIndex,
    result: Result<(), openpaxos_types::IoError>,
    acts: &mut Actions<C>,
) {
    eng.purge_in_flight = false;
    if let Err(e) = result {
        eng.on_io_failure(e, acts);
        return;
    }
    eng.state.first_index = eng.state.first_index.max(upto + 1);
    // 还有没清完的就再来一批：仅在本次 purge 真正落盘成功后才推进 `first_index`。
    let batch = eng.config.purge_batch_size.max(1);
    if eng.state.first_index <= eng.purge_target {
        let next = eng
            .state
            .first_index
            .saturating_add(batch - 1)
            .min(eng.purge_target);
        eng.purge_in_flight = true;
        acts.push(Action::Purge(crate::action::PurgeOp {
            upto: next,
            _marker: core::marker::PhantomData,
        }));
    }
}

/// 快照构建完成。
pub(crate) fn snapshot_built<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    meta: SnapshotMeta<C>,
    _data: Arc<[u8]>,
    result: Result<(), openpaxos_types::IoError>,
    acts: &mut Actions<C>,
) {
    eng.snapshot_in_progress = false;
    if let Err(e) = result {
        eng.on_io_failure(e, acts);
        return;
    }
    eng.last_snapshot_index = meta.last_index;
    // 落完快照后清理被快照覆盖的日志，保留 `max_in_snapshot_log_to_keep` 条。
    let purge_upto = meta
        .last_index
        .saturating_sub(eng.config.max_in_snapshot_log_to_keep);
    let batch = eng.config.purge_batch_size.max(1);
    if purge_upto >= eng.state.first_index {
        eng.purge_target = eng.purge_target.max(purge_upto);
        if !eng.purge_in_flight {
            let first = eng
                .state
                .first_index
                .saturating_add(batch - 1)
                .min(eng.purge_target);
            eng.purge_in_flight = true;
            acts.push(Action::Purge(crate::action::PurgeOp {
                upto: first,
                _marker: core::marker::PhantomData,
            }));
        }
    }
}

/// 快照安装完成。
pub(crate) fn snapshot_installed<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    meta: SnapshotMeta<C>,
    result: Result<(), openpaxos_types::IoError>,
    acts: &mut Actions<C>,
) {
    if let Err(e) = result {
        eng.pending_snapshot = None;
        eng.on_io_failure(e, acts);
        return;
    }
    let Some(pending) = eng.pending_snapshot.take() else {
        return;
    };
    if pending.meta != meta {
        return;
    }
    // 恢复快照携带的集群配置（若快照更晚），防止日志 purge 后新节点丢失集群成员表。
    if let Some(cfg) = meta.config.clone()
        && cfg.config_id >= eng.state.committed_config.config_id
    {
        eng.state.committed_config = cfg.clone();
        eng.state.effective_config = cfg.clone();
        eng.state.last_config = Some((meta.last_index, cfg));
    }
    // I10：安装后 `accepted_idx = decided_idx = snapshot.last_index`。
    // `accepted_ballot` 必须绑定到当前转发快照的 leader ballot（`max(leader, meta.last_ballot)`），
    // 否则新 leader 转发旧检查点后紧接着发来的 `AcceptDecide { ballot: leader }` 会因
    // `ballot != accepted_ballot` 被拒并把合法新 leader 踢下台！
    let accept_ballot = pending
        .leader
        .map_or(meta.last_ballot, |l| l.max(meta.last_ballot));
    eng.state.decided_idx = meta.last_index;
    eng.state.accepted_idx = meta.last_index;
    eng.state.first_index = meta.last_index + 1;
    eng.state.last_index = meta.last_index;
    eng.state.accepted_ballot = accept_ballot;
    eng.state.promised = eng.state.promised.max(accept_ballot);
    eng.state.synced_ballot = pending.leader;
    eng.last_snapshot_index = meta.last_index;
    eng.last_applied = eng.last_applied.max(meta.last_index);
    crate::handler::read_index::drain_ready_follower_reads(eng, acts);
    acts.push(Action::Log(crate::action::LogOp {
        batch: crate::state::watermarks(
            Some(eng.state.promised),
            Some(accept_ballot),
            Some(meta.last_index),
        ),
        io: crate::state::log_io(
            accept_ballot,
            meta.last_index,
            openpaxos_types::IoPurpose::Decided,
        ),
    }));
    if let Some(leader) = pending.leader {
        eng.note_leader(pending.from, leader);
        acts.push(Action::Net(crate::action::NetOp::Send {
            to: pending.from,
            msg: openpaxos_types::Message::Accepted {
                ballot: leader,
                upto: meta.last_index,
            },
        }));
    }
}

/// 状态机 apply 完成：应答 `when == Applied` 的写，并按索引区间分发业务结果 `CmdResult`。
pub(crate) fn applied<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    upto: LogIndex,
    mut results: Vec<(LogIndex, CmdResultOf<C>)>,
    acts: &mut Actions<C>,
) {
    eng.last_applied = eng.last_applied.max(upto);
    crate::handler::read_index::drain_ready_follower_reads(eng, acts);
    let keys: Vec<LogIndex> = eng
        .state
        .pending
        .writes
        .range(..=upto)
        .map(|(k, _)| *k)
        .collect();
    let ballot = eng.state.accepted_ballot;
    if !results.is_empty() {
        results.sort_unstable_by_key(|(idx, _)| *idx);
    }
    let mut res_iter = results.into_iter().peekable();
    for k in keys {
        if let Some(p) = eng.state.pending.writes.remove(&k) {
            let end = p.first_index + LogIndex::from(p.count) - 1;
            let mut batch_results = Vec::new();
            while let Some((idx, _)) = res_iter.peek() {
                if *idx < p.first_index {
                    res_iter.next();
                } else if *idx <= end {
                    if let Some((_, r)) = res_iter.next() {
                        batch_results.push(r);
                    }
                } else {
                    break;
                }
            }
            let result = WriteResult {
                first_index: p.first_index,
                count: p.count,
                ballot,
                results: batch_results,
            };
            acts.push(Action::Respond(RespondOp::Write {
                result,
                respond: p.respond,
            }));
        }
    }
    maybe_snapshot(eng, upto, acts);
}

/// 按 `Config::snapshot_policy` 决定要不要建快照。
///
/// 判据用 **applied** 而不是 decided：快照必须覆盖一段已经被状态机吃掉的前缀，
/// 否则装快照的人会比「逐条 apply」少看到一些条目。
fn maybe_snapshot<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    applied_upto: LogIndex,
    acts: &mut Actions<C>,
) {
    if eng.snapshot_in_progress {
        return;
    }
    let due = match eng.config.snapshot_policy {
        openpaxos_types::SnapshotPolicy::Never => false,
        openpaxos_types::SnapshotPolicy::LogsSinceLast(n) => {
            applied_upto.saturating_sub(eng.last_snapshot_index) >= n
        }
    };
    if !due {
        return;
    }
    // 0 条也算「有内容」？不算：空快照没有意义，还会把 `first_index` 推到 1 之后。
    if applied_upto == 0 {
        return;
    }
    eng.snapshot_in_progress = true;
    acts.push(Action::Sm(crate::action::SmOp::BuildSnapshot));
}
