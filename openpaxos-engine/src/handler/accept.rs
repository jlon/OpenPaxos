//! 同步、接受与决定：`AcceptSync` / `FetchLog` / `LogSuffix` / `AcceptDecide` /
//! `Accepted` / `Decide` / `NotAccepted` / `Heartbeat`。

use crate::action::{Action, Actions, LogOp, NetOp, SmOp};
use crate::engine::Engine;
use crate::state::{Leader, LeaderPhase, Mode, watermarks};
use openpaxos_types::{
    BallotOf, LogBatch, LogIndex, Message, NodeIdOf, NotAcceptedReason, PaxosTypeConfig,
    StoredEntry,
};

/// 收到 `AcceptSync`：截断到 `decided_idx` 并接受新 ballot。
///
/// **不带 payload**：要装的记录一律走 `AcceptDecide`（`DESIGN.md` §5.1.1）。
///
/// 注意：`Accepted` 不能在这里直接发——`truncate_from` 还没落盘，先发就等于
/// 声称「已持久化」，而新 leader 会据此判定 write quorum（违 L2b）。
/// 由 `io_done::log_written` 在 `IoPurpose::Truncated` 完成后发。
pub(crate) fn on_accept_sync<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    _source: BallotOf<C>,
    acts: &mut Actions<C>,
) {
    // 已有更高的 accepted_ballot 说明我接受过更新的值，不能回退到旧 ballot。
    if ballot < eng.state.promised || ballot < eng.state.accepted_ballot {
        reject(eng, from, ballot, NotAcceptedReason::BallotTooLow, acts);
        return;
    }
    // 幂等：本 ballot 的同步已经落盘过，再截一次会删掉 `AcceptDecide` 追加的条目。
    // leader 的 `next_index` 只增不减，不会重发那段（T1 允许重复投递，这是必须挡的）。
    if eng.state.synced_ballot == Some(ballot) {
        eng.note_leader(from, ballot);
        // 必须回复 `decided_idx`（已确认持久化），不能回复可能尚在乐观态的 `accepted_idx`（守 L2b）。
        let upto = eng.state.decided_idx;
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::Accepted { ballot, upto },
        }));
        return;
    }
    // 同一 ballot 的同步正在进行（截断还没落盘）：不能再排一次截断，也不能提前 ack。
    // 等 `io_done` 在 `IoPurpose::Truncated` 完成时发 `Accepted`。
    if eng.state.accepted_ballot == ballot {
        eng.note_leader(from, ballot);
        return;
    }
    // 截断会丢掉 `decided_idx` 之后的全部本地内容：那些写永远不会 apply，先回执。
    let truncate_from = eng.state.decided_idx + 1;
    eng.fail_overwritten_from(truncate_from);
    eng.forget_config_from(truncate_from);
    eng.state.accepted_ballot = ballot;
    // I5：`truncate_from` 必须 > `decided_idx`。
    eng.state.accepted_idx = eng.state.decided_idx;
    eng.state.last_index = eng.state.last_index.min(eng.state.decided_idx);
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            truncate_from: Some(eng.state.decided_idx + 1),
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(
            ballot,
            eng.state.decided_idx,
            openpaxos_types::IoPurpose::Truncated,
        ),
    }));
    eng.note_leader(from, ballot);
}

/// 收到 `FetchLog`：把本地 `[start, upto]` 读出来发给对方。
pub(crate) fn on_fetch_log<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    start: LogIndex,
    upto: LogIndex,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        reject(eng, from, ballot, NotAcceptedReason::BallotTooLow, acts);
        return;
    }
    let upto = upto.min(eng.state.accepted_idx).min(eng.state.last_index);
    if start > upto {
        return;
    }
    acts.push(Action::Sm(SmOp::ReadLogAndSend {
        to: from,
        from: start,
        upto,
        ballot,
        purpose: crate::action::ReadPurpose::Adopt,
    }));
}

/// 收到 `LogSuffix`：把它作为本轮的权威后缀落地。
///
/// 之后有两条去向：
/// - 「我是新 leader，正在 Sync」→ 进 `Accept` 并把后缀推给 peer；
/// - 「我只是个落后节点」→ 就地落地，不做别的。
pub(crate) fn on_log_suffix<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    start: LogIndex,
    entries: Vec<StoredEntry<C>>,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised || entries.is_empty() {
        return;
    }
    // **只接受连续、无缺口的一段**：首条索引必须等于 `start`，且每条都比前一条大 1。
    // 只查首条是不够的——`entries = [(5), (7)]` 会让 `accepted_idx` 推到 7，而索引 6
    // 从未存在；后续 `apply` 读到缺口就停，状态机永远缺一条，但引擎以为已应用到 7
    // （违 T2）。这是**不可信输入**，必须逐条校验。
    if entries[0].index != start || !entries.windows(2).all(|w| w[1].index == w[0].index + 1) {
        return;
    }
    // `LogSuffix` 是「采用更权威的后缀」，`start` 必须严格大于 `decided_idx`——
    // 否则会把已决定的内容重写掉（违 T2）。发起方已在 `FetchLog` 里保证这点，
    // 这里再挡一次是因为消息内容不可信。
    if start <= eng.state.decided_idx {
        return;
    }
    let last = entries.last().map_or(start, |e| e.index);
    // 幂等（T1 允许重复投递）：这段已经全在本地后缀里，重写只会把
    // 后续通过 `AcceptDecide` 追加、且可能已计入 write quorum 的内容截掉。
    // 重复到达时不截断、不回退，只重发 `Accepted`。
    if eng.state.accepted_ballot == ballot && last <= eng.state.accepted_idx {
        eng.note_leader(from, ballot);
        return;
    }
    // 部分重叠：`start <= accepted_idx < last` 时不能回退水位，也不能整段重写。
    // 只追加 `accepted_idx + 1..=last`，且要求这段确实在消息里连续给出。
    if eng.state.accepted_ballot == ballot && start <= eng.state.accepted_idx {
        let skip = usize::try_from(eng.state.accepted_idx + 1 - start).unwrap_or(usize::MAX);
        let Some(tail) = entries.get(skip..) else {
            return;
        };
        let tail = tail.to_vec();
        let Some(new_last) = tail.last().map(|e| e.index) else {
            return;
        };
        // 配置必须在这条路径上也记：`LogSuffix` 承载的可能是新 leader 刚从别人那儿
        // 搬来的 `Entry::Config`，漏掉它 `last_config` 就永远是旧值，
        // `promote_committed_config` 永不提升，quorum 永远按旧成员算（违 I9）。
        eng.note_config_entries(&tail);
        eng.state.accepted_idx = new_last;
        eng.state.last_index = eng.state.last_index.max(new_last);
        acts.push(Action::Log(LogOp {
            batch: LogBatch {
                entries: tail,
                accepted_ballot: Some(ballot),
                ..LogBatch::default()
            },
            io: crate::state::log_io(ballot, new_last, openpaxos_types::IoPurpose::Adopted),
        }));
        eng.note_leader(from, ballot);
        return;
    }
    // 缺口校验：截断/采用起点不能超过本地 `accepted_idx + 1`，否则会在日志中留出空洞。
    if start > eng.state.accepted_idx + 1 {
        return;
    }
    eng.note_config_entries(&entries);
    eng.state.accepted_idx = last;
    eng.state.accepted_ballot = ballot;
    eng.state.last_index = last;
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            truncate_from: Some(start),
            entries,
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(ballot, last, openpaxos_types::IoPurpose::Adopted),
    }));

    // 落盘后才回 `Accepted`（由 `io_done` 按 `LogIoId` 发），先回等于谎称已持久（L2b）。
    // 这条 `Accepted` 同时是 leader 推进 `matched` 与 Sync 完成检查的依据。
    eng.note_leader(from, ballot);
}

/// 收到 `AcceptDecide`：追加记录。
///
/// 必须先有 `AcceptSync`（`accepted_ballot` 已是本 ballot），否则说明 leader 跳过了
/// 重写步骤——那样接受会把旧后缀与新后缀混在一起（违 L3）。
pub(crate) fn on_accept_decide<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    start: LogIndex,
    entries: &[StoredEntry<C>],
    acts: &mut Actions<C>,
) {
    // 必须先收到 `AcceptSync` 把 `accepted_ballot` 打到本轮 ballot。
    // 只比大小是不够的：`promised` 已被这条消息自身推到 ballot，`accepted_ballot`
    // 却仍是旧值（通常是 0），那样会把未重写过的旧后缀和新内容混在一起（违 L3）。
    if ballot != eng.state.accepted_ballot {
        reject(eng, from, ballot, NotAcceptedReason::BallotTooLow, acts);
        return;
    }
    if entries.is_empty() {
        return;
    }
    // 消息自洽性：首条索引必须等于 `start`，且整段连续。
    // 不校验的话，`start` 与真实索引发散时会按 `skip` 切错位置，把空位写进日志（违 I7）。
    if entries[0].index != start
        || entries
            .iter()
            .enumerate()
            .any(|(i, e)| e.index != start + i as LogIndex)
    {
        reject(eng, from, ballot, NotAcceptedReason::BallotTooLow, acts);
        return;
    }
    let last = entries.last().map_or(start, |e| e.index);
    // 幂等（T1 允许重复投递）：整段都已在本地后缀里，不重写日志；
    // 但必须重发 `Accepted`——否则此前 `Accepted` 丢包后，leader 重试 `AcceptDecide`
    // 永远拿不到 ack，`matched` 与 `decided_idx` 会永久停摆！
    if last <= eng.state.accepted_idx {
        eng.note_leader(from, ballot);
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::Accepted {
                ballot,
                upto: eng.state.accepted_idx,
            },
        }));
        return;
    }
    // 缺口：接不上本地后缀。丢包或乱序，丢弃等重发。
    if start > eng.state.accepted_idx + 1 {
        return;
    }
    // 部分重复：跳过本地已持有的前缀，只追加新的尾部。
    let skip = usize::try_from(eng.state.accepted_idx + 1 - start).unwrap_or(usize::MAX);
    let Some(tail) = entries.get(skip..) else {
        return;
    };
    if tail.is_empty() {
        return;
    }
    let tail = tail.to_vec();
    eng.note_config_entries(&tail);
    eng.state.accepted_idx = last;
    eng.state.accepted_ballot = ballot;
    eng.state.last_index = eng.state.last_index.max(last);
    acts.push(Action::Log(LogOp {
        batch: LogBatch {
            entries: tail,
            accepted_ballot: Some(ballot),
            ..LogBatch::default()
        },
        io: crate::state::log_io(ballot, last, openpaxos_types::IoPurpose::Appended),
    }));
    // ack 由 `io_done` 在落盘后发；这里只记住跟的是谁。
    eng.note_leader(from, ballot);
}

/// 收到 `Accepted`：推进 peer 进度，可能推进 `decided_idx`。
pub(crate) fn on_accepted<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    upto: LogIndex,
    acts: &mut Actions<C>,
) {
    let is_leader = eng.state.leader_ballot() == Some(ballot);
    if !is_leader {
        return;
    }
    let now = eng.now;
    let mut needs_replicate = false;
    if let Some(p) = eng.state.progress_mut(&from) {
        p.last_ack_at = Some(now);
        let was_synced = p.synced_ballot == Some(ballot);
        p.matched = p.matched.max(upto);
        while p.inflight.front().is_some_and(|&end| end <= p.matched) {
            p.inflight.pop_front();
        }
        p.become_replicate();
        if was_synced {
            // 流水线模式：只推进不回拨 `next_index`，避免重复发送在途批次。
            p.next_index = p.next_index.max(p.matched + 1);
        } else {
            // 刚完成本轮 `AcceptSync` 同步：以对方的真实 `matched + 1` 作为起点。
            p.next_index = p.matched + 1;
            p.synced_ballot = Some(ballot);
        }
        needs_replicate = p.next_index <= eng.state.accepted_idx;
    }
    // Sync 阶段：任何一条 ack 都可能让「write quorum 已同步」成立。
    if matches!(eng.state.leader_phase(), Some(LeaderPhase::Sync { .. })) {
        if can_enter_accept(eng, ballot) {
            crate::handler::prepare::enter_accept(eng, ballot, acts);
        }
        return;
    }
    // Accept 阶段：仅在仍有未发送后缀时调用 `replicate_to`，省掉热路径冗余查表。
    if needs_replicate {
        eng.replicate_to(from, acts);
    }
    try_advance_decided(eng, acts);
    // **新 voter 追平的那一刻就是这里**：`Accepted` 是「这个 peer 的后缀到了 upto」的
    // 唯一证据。只挂在 `advance_decided` 上是不够的——joint 决定之后若 `decided_idx`
    // 不再推进（客户端停写），`try_advance_decided` 会直接返回而不调用 `advance_decided`，
    // 第二阶段就永不发起，集群永久停在 joint。这是本测试抓到的第四个真缺陷。
    crate::handler::membership::maybe_finish_joint(eng, acts);
}

/// Sync → Accept 的切换条件（`DESIGN.md` §5.5.1）：**write quorum 已同步**且**自己已落盘**。
///
/// 不是「全部 voter 都同步」——那会让一个死节点永久卡住新 leader 上任（活性丧失）。
pub(crate) fn can_enter_accept<C: PaxosTypeConfig>(eng: &Engine<C>, ballot: BallotOf<C>) -> bool {
    let Some(sync_up_to) = eng.state.leader_sync_up_to() else {
        return false;
    };
    let me = eng.node_id;
    let Some(p) = eng.state.progress(&me) else {
        return false;
    };
    // 自己的后缀必须已落盘，否则进了 Accept 就会把没持久化的内容复制出去。
    if p.self_durable < sync_up_to {
        return false;
    }
    // 零克隆借用 `active_config` 进行 quorum 判定。
    let cfg = eng.state.active_config();
    cfg.quorum.is_write_quorum_by(|v| {
        if v == &me {
            return true;
        }
        cfg.voters.contains_key(v)
            && eng
                .state
                .progress(v)
                .is_some_and(|p| p.synced_ballot == Some(ballot) && p.matched >= sync_up_to)
    })
}

/// 收到 `Decide`：采纳 leader 的决定水位。
pub(crate) fn on_decide<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    _from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    upto: LogIndex,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        return;
    }
    // **必须先按本轮 ballot 重写过后缀才能采纳决定**。否则本地还留着旧 ballot 的内容
    // （值可能完全不同），却把 `decided_idx` 推到 `upto` —— 把别人的决定当成自己的，
    // 直接违反 I1/I2（同一 index 两个值）。这不是保守：`AcceptSync` 是唯一能解除该限制的动作。
    if eng.state.accepted_ballot != ballot {
        return;
    }
    advance_decided(eng, upto, acts);
}

/// 收到 `NotAccepted`。
///
/// # `StaleSnapshot` 不是「让位」信号
///
/// 它的含义是「你发的快照水位低于我已 decide 的索引」。这说明**接收方比这份快照更新**，
/// 而我（leader）手上的快照才是过期的那个。此时 step down 是错的：我可能仍是合法 leader，
/// 只是这份快照用不上了。
///
/// 正确反应（`DESIGN.md` §7.4）：
/// 1. 放开该 peer 的 `snapshotting`，否则它会永久卡在「正在发快照」而不再收到任何东西；
/// 2. 把 `next_index` 退回 `decided_idx + 1`，让它重新走普通复制——**不允许重发同一份快照**。
///
/// # `BallotTooLow` 才是让位信号
///
/// 它意味着对端已承诺更高的 ballot，我这一轮已经没有权威了。
pub(crate) fn on_not_accepted<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    reason: NotAcceptedReason,
    acts: &mut Actions<C>,
) {
    match reason {
        NotAcceptedReason::StaleSnapshot => {
            // 只处理「我还是 leader 且这一条是发给我的」的情形。
            if eng.state.leader_ballot() != Some(ballot) {
                return;
            }
            let floor = eng.state.decided_idx + 1;
            if let Some(p) = eng.state.progress_mut(&from) {
                p.become_probe();
                p.synced_ballot = None;
                p.next_index = p.next_index.max(floor);
            }
            // 重试一次普通复制。若它仍然需要快照（`next_index < first_index`），
            // 那时会重新走 `ReadSnapshot`，拿到的会是**更新**的快照。
            eng.replicate_to(from, acts);
        }
        NotAcceptedReason::BallotTooLow => {
            // 只有针对当前（或更高）leader ballot 的拒绝才触发让位；
            // 迟到的旧轮次 `NotAccepted` 绝不能把已经当选的新一轮 leader 踢下台。
            if eng.state.leader_ballot().is_some_and(|lb| ballot >= lb) {
                step_down(eng, acts);
            }
        }
    }
}

/// 收到 `Heartbeat`：维持 leader 权威并推进 `decided_idx`。
pub(crate) fn on_heartbeat<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    commit: LogIndex,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        return;
    }
    eng.reset_election_timer(acts);
    // 启用 Lease Read 时回复 `HeartbeatAck` 为 leader 续期租约（零落盘、不改 promised）。
    if eng.config.enable_lease_read {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::HeartbeatAck { ballot },
        }));
    }
    // 同 `on_decide`：未按本轮 ballot 同步过的后缀不能采纳别人的 commit。
    // 心跳仍然重置选举定时器（它证明 leader 活着），但**不**推进 decided。
    if eng.state.accepted_ballot != ballot {
        return;
    }
    advance_decided(eng, commit, acts);
}

/// 收到 `HeartbeatAck`：刷新该 peer 在当前 leader 轮次下的租约确认时间戳。
pub(crate) fn on_heartbeat_ack<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
) {
    if eng.state.leader_ballot() == Some(ballot) && eng.state.is_accepting() {
        eng.record_peer_ack(from);
    }
}

/// 推进 `decided_idx` 并发起 apply。`decided_idx` 只能单调增（I3/T2）。
pub(crate) fn advance_decided<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    upto: LogIndex,
    acts: &mut Actions<C>,
) {
    let upto = upto.min(eng.state.accepted_idx);
    if upto <= eng.state.decided_idx {
        return;
    }
    eng.state.decided_idx = upto;
    // **配置必须在 decided 推进的同一处生效**（`DESIGN.md` §16.2）：joint 一旦被决定，
    // 后续所有 quorum 判定都必须按 `old && new` 算，不能等 apply 回传——
    // apply 可能落后几百毫秒，那段时间的判定会用错配置，直接破坏 I9。
    eng.promote_committed_config(upto);
    acts.push(Action::Log(LogOp {
        batch: watermarks(None, None, Some(upto)),
        io: crate::state::log_io(
            eng.state.promised,
            upto,
            openpaxos_types::IoPurpose::Decided,
        ),
    }));
    Engine::request_apply(upto, acts);
    eng.note_decided(upto, acts);
    // joint 已 decide：若新一侧都已追平，立刻提议最终配置（两阶段的第二阶段）。
    crate::handler::membership::maybe_finish_joint(eng, acts);
}

/// leader 用 write quorum 推进 `decided_idx`。
///
/// 两个易错点：
/// 1. 自己的 `matched` 必须换成 `min(matched, self_durable)`——未落盘的写不能算一票（I4b）；
/// 2. 只看 voter，learner 不参与。
pub(crate) fn try_advance_decided<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    let Some(ballot) = eng.state.leader_ballot() else {
        return;
    };
    let Some(leader) = leader_ref(eng, ballot) else {
        return;
    };
    let me = eng.node_id;
    // 零克隆热路径：直接借用 `leader.progress` 与 `active_config`，避免每次 `Accepted` 克隆 quorum 与 voter 集合。
    let cfg = eng.state.active_config();
    let mut candidates: Vec<LogIndex> = leader
        .progress
        .iter()
        .map(|(id, p)| {
            if id == &me {
                p.matched.min(p.self_durable)
            } else {
                p.matched
            }
        })
        .collect();
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    candidates.dedup();

    let mut decided = eng.state.decided_idx;
    for reached in candidates {
        if reached <= decided {
            break;
        }
        let ok = cfg.quorum.is_write_quorum_by(|v| {
            cfg.voters.contains_key(v)
                && leader.progress.get(v).is_some_and(|p| {
                    let m = if v == &me {
                        p.matched.min(p.self_durable)
                    } else {
                        p.matched
                    };
                    m >= reached
                })
        });
        if ok {
            decided = reached;
            break;
        }
    }
    if decided > eng.state.decided_idx {
        advance_decided(eng, decided, acts);
        // `advance_decided` 可能触发 `promote_committed_config` 重绑 `config_id` 甚至退位，
        // 必须取最新 `leader_ballot()`，且向全部成员（含 learner）广播 `Decide`。
        let latest_ballot = eng.state.leader_ballot().unwrap_or(ballot);
        let targets: Vec<NodeIdOf<C>> = eng.state.active_config().all_ids().into_iter().collect();
        for to in targets {
            if to == eng.node_id {
                continue;
            }
            acts.push(Action::Net(NetOp::Send {
                to,
                msg: Message::Decide {
                    ballot: latest_ballot,
                    upto: decided,
                },
            }));
        }
    }
}

/// 让位：任何角色看到更高 ballot 都回到 follower。
pub(crate) fn step_down<C: PaxosTypeConfig>(eng: &mut Engine<C>, acts: &mut Actions<C>) {
    let was_leader = matches!(eng.state.mode, Mode::Leader(_));
    eng.state.mode = Mode::Follower;
    // 线性读只对发起时的 ballot 有效；被动让位后它们的探测不再有意义。
    eng.fail_reads(&openpaxos_types::RespondError::Dropped);
    if was_leader {
        eng.cancel_election_timer(acts);
    }
    eng.reset_election_timer(acts);
}

/// 直接回一条（或一批合并的）读请求（水位已确认时）。
pub(crate) fn respond_read<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    key: u64,
    acts: &mut Actions<C>,
) {
    let Some(p) = eng.state.pending.reads.remove(&key) else {
        return;
    };
    for respond in p.responds {
        acts.push(Action::Respond(crate::action::RespondOp::Read {
            state: p.at.clone(),
            respond,
        }));
    }
    for (to, req_id) in p.remote_requesters {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::ReadIndexResp {
                ballot: p.at.ballot,
                req_id,
                index: p.at.index,
            },
        }));
    }
}

fn leader_ref<C: PaxosTypeConfig>(eng: &Engine<C>, ballot: BallotOf<C>) -> Option<&Leader<C>> {
    match &eng.state.mode {
        Mode::Leader(l) if l.ballot == ballot => Some(l),
        _ => None,
    }
}

fn reject<C: PaxosTypeConfig>(
    _eng: &mut Engine<C>,
    to: NodeIdOf<C>,
    ballot: BallotOf<C>,
    reason: NotAcceptedReason,
    acts: &mut Actions<C>,
) {
    acts.push(Action::Net(NetOp::Send {
        to,
        msg: Message::NotAccepted { ballot, reason },
    }));
}
