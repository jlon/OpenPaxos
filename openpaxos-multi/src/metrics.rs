//! 无锁宿主指标与单组只读状态视图。

use openpaxos_types::{BallotOf, LogIndex, NodeIdOf, PaxosTypeConfig};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

fn escape_prom_label(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// 单个共识组的无锁只读状态镜像。
#[derive(Debug, Clone)]
pub struct GroupView<C: PaxosTypeConfig> {
    /// 当前已知 leader。
    pub leader: Option<NodeIdOf<C>>,
    /// 本节点在该组是否处于可受理写的 leader 态。
    pub accepting: bool,
    /// 当前承诺 ballot。
    pub promised: BallotOf<C>,
    /// 已决定水位。
    pub decided_idx: LogIndex,
    /// 已应用水位。
    pub applied_idx: LogIndex,
    /// 该组当前是否处于休眠态（零心跳开销）。
    pub hibernating: bool,
}

impl<C: PaxosTypeConfig> Default for GroupView<C> {
    fn default() -> Self {
        Self {
            leader: None,
            accepting: false,
            promised: openpaxos_types::Ballot::zero(),
            decided_idx: 0,
            applied_idx: 0,
            hibernating: false,
        }
    }
}

/// 宿主机全局原子运行指标（无锁递增，跨分片共享）。
#[derive(Debug, Default)]
pub struct HostMetrics {
    /// 当前托管的共识组总数。
    pub total_groups: AtomicU64,
    /// 当前处于休眠态的共识组数量。
    pub hibernating_groups: AtomicU64,
    /// 累计执行的跨组 `write_multi` 落盘次数。
    pub wal_batches_total: AtomicU64,
    /// 累计在 `write_multi` 中合并落盘的组写入次数（与 `wal_batches_total` 之比即跨组聚合度）。
    pub wal_group_writes_total: AtomicU64,
    /// 累计跨组 `apply_multi` 次数。
    pub apply_batches_total: AtomicU64,
    /// 累计收到的写提案数。
    pub proposals_total: AtomicU64,
    /// 累计收到的线性读数。
    pub reads_total: AtomicU64,
    /// 累计发送的协议消息数。
    pub messages_sent: AtomicU64,
    /// 累计接收的协议消息数。
    pub messages_received: AtomicU64,
    /// 内存热日志缓存命中次数。
    pub log_cache_hits: AtomicU64,
    /// 内存热日志缓存未命中次数。
    pub log_cache_misses: AtomicU64,
}

/// 宿主指标的瞬时可读快照。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HostMetricsSnapshot {
    /// 当前托管的共识组总数。
    pub total_groups: u64,
    /// 当前处于休眠态的共识组数量。
    pub hibernating_groups: u64,
    /// 累计跨组 `write_multi` 落盘次数。
    pub wal_batches_total: u64,
    /// 累计合并落盘的组写入次数。
    pub wal_group_writes_total: u64,
    /// 累计跨组 `apply_multi` 次数。
    pub apply_batches_total: u64,
    /// 累计写提案数。
    pub proposals_total: u64,
    /// 累计线性读数。
    pub reads_total: u64,
    /// 累计发送消息数。
    pub messages_sent: u64,
    /// 累计接收消息数。
    pub messages_received: u64,
    /// 热日志缓存命中次数。
    pub log_cache_hits: u64,
    /// 热日志缓存未命中次数。
    pub log_cache_misses: u64,
}

impl HostMetrics {
    /// 获取当前所有计数器的 relaxed 快照。
    #[must_use]
    pub fn snapshot(&self) -> HostMetricsSnapshot {
        HostMetricsSnapshot {
            total_groups: self.total_groups.load(Ordering::Relaxed),
            hibernating_groups: self.hibernating_groups.load(Ordering::Relaxed),
            wal_batches_total: self.wal_batches_total.load(Ordering::Relaxed),
            wal_group_writes_total: self.wal_group_writes_total.load(Ordering::Relaxed),
            apply_batches_total: self.apply_batches_total.load(Ordering::Relaxed),
            proposals_total: self.proposals_total.load(Ordering::Relaxed),
            reads_total: self.reads_total.load(Ordering::Relaxed),
            messages_sent: self.messages_sent.load(Ordering::Relaxed),
            messages_received: self.messages_received.load(Ordering::Relaxed),
            log_cache_hits: self.log_cache_hits.load(Ordering::Relaxed),
            log_cache_misses: self.log_cache_misses.load(Ordering::Relaxed),
        }
    }
}

impl HostMetricsSnapshot {
    /// 导出标准 Prometheus 文本抓取格式（`text/plain; version=0.0.4`），零额外依赖。
    #[must_use]
    pub fn to_prometheus(&self, node_id: impl core::fmt::Display) -> String {
        let label = escape_prom_label(&node_id.to_string());
        let mut out = String::with_capacity(1024);
        let rows: [(&str, &str, &str, u64); 11] = [
            (
                "openpaxos_multi_groups",
                "Current number of hosted consensus groups",
                "gauge",
                self.total_groups,
            ),
            (
                "openpaxos_multi_hibernating_groups",
                "Current number of hibernating consensus groups",
                "gauge",
                self.hibernating_groups,
            ),
            (
                "openpaxos_multi_wal_batches_total",
                "Total cross-group WAL write_multi physical batches",
                "counter",
                self.wal_batches_total,
            ),
            (
                "openpaxos_multi_wal_group_writes_total",
                "Total group log writes coalesced into WAL batches",
                "counter",
                self.wal_group_writes_total,
            ),
            (
                "openpaxos_multi_apply_batches_total",
                "Total cross-group state machine apply_multi batches",
                "counter",
                self.apply_batches_total,
            ),
            (
                "openpaxos_multi_proposals_total",
                "Total proposals across all hosted groups",
                "counter",
                self.proposals_total,
            ),
            (
                "openpaxos_multi_reads_total",
                "Total linearizable reads across all hosted groups",
                "counter",
                self.reads_total,
            ),
            (
                "openpaxos_multi_messages_sent_total",
                "Total multiplexed protocol messages sent",
                "counter",
                self.messages_sent,
            ),
            (
                "openpaxos_multi_messages_received_total",
                "Total multiplexed protocol messages received",
                "counter",
                self.messages_received,
            ),
            (
                "openpaxos_multi_log_cache_hits_total",
                "Total per-group hot log cache hits",
                "counter",
                self.log_cache_hits,
            ),
            (
                "openpaxos_multi_log_cache_misses_total",
                "Total per-group hot log cache misses",
                "counter",
                self.log_cache_misses,
            ),
        ];
        for (name, help, kind, val) in rows {
            let _ = writeln!(out, "# HELP {name} {help}");
            let _ = writeln!(out, "# TYPE {name} {kind}");
            let _ = writeln!(out, "{name}{{node=\"{label}\"}} {val}");
        }
        out
    }
}
