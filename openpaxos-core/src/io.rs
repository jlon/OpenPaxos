//! I/O 泵的公共类型。
//!
//! 之所以单独成模块：`Core` 自己要在一个 `select!` 里同时等「客户端命令」「I/O 完成」
//! 「定时器到点」，这三类事件必须能被同一种渠道表达。

use std::sync::Arc;

/// 反序列化快照失败。
#[derive(Debug)]
pub struct SnapshotDecodeError(pub Arc<dyn std::error::Error + Send + Sync>);

impl core::fmt::Display for SnapshotDecodeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "failed to decode snapshot payload: {}", self.0)
    }
}

impl core::error::Error for SnapshotDecodeError {}

/// 状态机的应用水位落在日志可用区间之下。
///
/// 出现只有两种可能：日志被 purge 掉了状态机还没应用的部分（`LogStore` 违反契约），
/// 或者状态机的 `last_applied` 被人为改大（`StateMachine` 违反契约）。
///
/// **两种都不是「跳过就好」**：跳过会让已决定的值在状态机里凭空消失，而引擎收到
/// `Applied` 后会以「数据已应用」为由应答客户端（违 T2）。所以它是 `Storage` 类错误
/// ——必须停机，不能当 `Busy` 重试。
#[derive(Debug)]
pub struct AppliedGap {
    /// 状态机已应用到哪。
    pub last_applied: openpaxos_types::LogIndex,
    /// 日志里第一条可用索引。
    pub first_index: openpaxos_types::LogIndex,
}

impl core::fmt::Display for AppliedGap {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(
            f,
            "state machine at {} but the log starts at {}: ({}..{}] was purged before being applied",
            self.last_applied, self.first_index, self.last_applied, self.first_index
        )
    }
}

impl core::error::Error for AppliedGap {}
