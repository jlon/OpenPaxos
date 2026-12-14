//! 快照的接收。

use crate::action::{Action, Actions, NetOp, SmOp, TimerKind, TimerOp};
use crate::engine::Engine;
use crate::state::PendingSnapshot;
use openpaxos_types::{
    BallotOf, Message, NodeIdOf, NotAcceptedReason, PaxosTypeConfig, SnapshotMeta,
};
use std::sync::Arc;

/// 收到 `InstallSnapshot`。
///
/// 三类情况（`DESIGN.md` §16.1）：
/// - `last_index < decided_idx` → **拒绝**。装上会把 `decided_idx` 往回拨，抹掉已决定的值（违 I3/T2）。
/// - `decided_idx <= last_index < accepted_idx` → 接受，并截断本地未决定后缀。
/// - `last_index >= accepted_idx` → 全盘接受。
///
/// 拒绝不是保守，是正确性要求：`decided_idx` 一旦回退，已经应答给客户端的值就可能被改。
pub(crate) fn on_install<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    meta: SnapshotMeta<C>,
    data: Arc<[u8]>,
    acts: &mut Actions<C>,
) {
    // 1. `ballot < promised`：旧 leader 的过期快照，必须回 `BallotTooLow` 让其退位。
    if ballot < eng.state.promised {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot: eng.state.promised,
                reason: NotAcceptedReason::BallotTooLow,
            },
        }));
        return;
    }
    // 2. `last_index < decided_idx`：快照水位低于已决定索引，回 `StaleSnapshot` 让 leader 切回普通复制。
    if meta.last_index < eng.state.decided_idx {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot,
                reason: NotAcceptedReason::StaleSnapshot,
            },
        }));
        return;
    }
    if eng.pending_snapshot.is_some() {
        // 已有快照在装：丢弃新的，避免两份快照交错写状态机。
        return;
    }
    // `Accepted` 必须回给**当前** ballot 的 leader，不能回给 `meta.last_ballot.node_id`：
    // 快照可能是上一个 leader 造好后由新 leader 转发的，那边早就不是 leader 了。
    // 认错收件人会让真 leader 的 `synced_ballot` 永不置位，节点卡在 `Sync` 直到下次选举。
    eng.pending_snapshot = Some(PendingSnapshot {
        meta: meta.clone(),
        // 用**发送方**的 ballot，不是 `state.leader_ballot()`：后者只在
        // `Mode::Leader` 下才有值，而收到快照的一律是 follower——那样 `leader` 恒为
        // `None`，`snapshot_installed` 就不会发 `Accepted`，真 leader 的
        // `synced_ballot` 永不置位，节点卡在 `Sync` 直到下次选举。
        leader: Some(ballot),
        from,
    });
    acts.push(Action::Sm(SmOp::InstallSnapshot { meta, data }));
}

/// 收到流式快照分片 `InstallSnapshotChunk`：校验 ballot / 水位 / 偏移连续性 / OOM 上限，
/// 集齐最后一个分片（`done == true`）后无缝转交 [`on_install`]。
#[allow(clippy::too_many_arguments)]
pub(crate) fn on_install_chunk<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    from: NodeIdOf<C>,
    ballot: BallotOf<C>,
    meta: SnapshotMeta<C>,
    offset: u64,
    data: Arc<[u8]>,
    done: bool,
    acts: &mut Actions<C>,
) {
    if ballot < eng.state.promised {
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot: eng.state.promised,
                reason: NotAcceptedReason::BallotTooLow,
            },
        }));
        return;
    }
    if meta.last_index < eng.state.decided_idx {
        eng.incoming_snapshot = None;
        acts.push(Action::Net(NetOp::Send {
            to: from,
            msg: Message::NotAccepted {
                ballot,
                reason: NotAcceptedReason::StaleSnapshot,
            },
        }));
        return;
    }
    if eng.pending_snapshot.is_some() {
        return;
    }

    if offset == 0 {
        if data.len() > eng.config.max_snapshot_bytes {
            eng.incoming_snapshot = None;
            return;
        }
        if done {
            // 单片即完整：零二次拷贝直通 `on_install`。
            eng.incoming_snapshot = None;
            on_install(eng, from, ballot, meta, data, acts);
            return;
        }
        eng.incoming_snapshot = Some(crate::engine::IncomingSnapshot {
            from,
            ballot,
            meta,
            buf: data.to_vec(),
        });
        return;
    }

    let Some(inc) = eng.incoming_snapshot.as_mut() else {
        // 丢了首片或已被取消：丢弃，等发送方 `snapshot_transfer_timeout` 后重传。
        return;
    };
    if inc.from != from
        || inc.ballot != ballot
        || inc.meta.snapshot_id != meta.snapshot_id
        || (inc.buf.len() as u64) != offset
    {
        // 偏移不连续或来源/版本不匹配：清空半成品，绝不拼出损坏快照。
        eng.incoming_snapshot = None;
        return;
    }
    if inc.buf.len().saturating_add(data.len()) > eng.config.max_snapshot_bytes {
        eng.incoming_snapshot = None;
        return;
    }
    inc.buf.extend_from_slice(&data);

    if done && let Some(finished) = eng.incoming_snapshot.take() {
        on_install(
            eng,
            finished.from,
            finished.ballot,
            finished.meta,
            finished.buf.into(),
            acts,
        );
    }
}

/// 收到了给某个 follower 准备快照的载荷。
///
/// **`data == None` 是一个必须处理的分支**：状态机可能已经把那份快照清理掉了
/// （它自己滚动更新），此时不能假装发成功——那样 follower 会永远等一条不会来的
/// 消息。正确做法是让该 peer 退回 `synced_ballot = None`，下一轮 `replicate_to`
/// 会重新请求一次（状态机那时多半已经建好新的快照）。
pub(crate) fn on_snapshot_loaded<C: PaxosTypeConfig>(
    eng: &mut Engine<C>,
    to: NodeIdOf<C>,
    meta: SnapshotMeta<C>,
    data: Option<Arc<[u8]>>,
    acts: &mut Actions<C>,
) {
    let Some(ballot) = eng.state.leader_ballot() else {
        return;
    };
    let Some(p) = eng.state.progress(&to) else {
        return;
    };
    if !p.snapshotting {
        // 已经不是这个 peer 需要快照的时刻了（例如它自己追上来了）：丢弃。
        return;
    }
    let Some(data) = data else {
        // 状态机没有这份快照：清掉标志，让 `replicate_to` 下一轮重新走一遍。
        if let Some(p) = eng.state.progress_mut(&to) {
            p.become_probe();
        }
        return;
    };
    let deadline = eng.now + eng.config.snapshot_transfer_timeout;
    if let Some(p) = eng.state.progress_mut(&to) {
        p.snapshot_deadline = Some(deadline);
    }
    // 若状态机产生的 meta 未携带集群配置，补上当前已决定的集群配置，确保接收方能恢复拓扑。
    let mut meta = meta;
    if meta.config.is_none() && !eng.state.committed_config.voters.is_empty() {
        meta.config = Some(eng.state.committed_config.clone());
    }
    let chunk_size = eng.config.snapshot_chunk_size.max(1);
    if data.len() <= chunk_size {
        acts.push(Action::Net(NetOp::Send {
            to,
            msg: Message::InstallSnapshot { ballot, meta, data },
        }));
    } else {
        let total = data.len();
        let mut offset = 0usize;
        while offset < total {
            let end = (offset + chunk_size).min(total);
            let done = end == total;
            let chunk: Arc<[u8]> = data[offset..end].into();
            acts.push(Action::Net(NetOp::Send {
                to,
                msg: Message::InstallSnapshotChunk {
                    ballot,
                    meta: meta.clone(),
                    offset: offset as u64,
                    data: chunk,
                    done,
                },
            }));
            offset = end;
        }
    }
    acts.push(Action::Timer(TimerOp::Reset {
        kind: TimerKind::SnapshotTransfer,
        deadline,
    }));
}
