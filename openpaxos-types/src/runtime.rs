//! 运行时参数。

use std::time::Duration;

/// 何时触发快照。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotPolicy {
    /// 自上次快照起累计这么多条已 applied 记录就触发。
    LogsSinceLast(u64),
    /// 只在显式调用 `build_snapshot` 时触发。
    Never,
}

/// 重试退避。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    /// 首次退避。
    pub base: Duration,
    /// 每次退避的乘数上限（以 `base` 为基准的指数增长封顶）。
    pub max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            base: Duration::from_millis(10),
            max: Duration::from_secs(1),
        }
    }
}

impl Backoff {
    /// 第 `attempt` 次重试（从 0 开始）的等待时长，封顶 `max`。
    #[must_use]
    pub fn delay(&self, attempt: u32) -> Duration {
        let shift = attempt.min(20);
        self.base
            .saturating_mul(1u32 << shift.min(20))
            .min(self.max)
    }
}

/// 引擎的运行时参数。
///
/// 只放**引擎真的会读**的字段（`DESIGN.md` §17 的 YAGNI 决策）：
/// 一个配了却不生效的旋钮比没有更糟。
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// 选举超时下界。实际值在 `[min, max)` 内随机，避免同时超时。
    pub election_timeout_min: Duration,
    /// 选举超时上界。
    pub election_timeout_max: Duration,
    /// leader 空闲时发 `Heartbeat` 的间隔。必须显著小于 `election_timeout_min`。
    pub heartbeat_interval: Duration,
    /// 单条 `AcceptDecide` 最多携带的条目数。
    pub max_payload_entries: u64,
    /// `accepted_idx - decided_idx` 的上界；超过后停止受理新写（背压，`DESIGN.md` §4.3）。
    pub max_uncommitted_suffix: u64,
    /// `pending` 表的总上限（`DESIGN.md` §5.6 的三道闸门之一）。
    pub max_pending_requests: usize,
    /// 快照触发策略。
    pub snapshot_policy: SnapshotPolicy,
    /// 快照后保留多少条日志（低于 `decided_idx - n` 的部分可清理）。
    pub max_in_snapshot_log_to_keep: u64,
    /// 一份快照的分发超时。
    ///
    /// 整份快照占住一条连接（T1 连接内保序），若对端不回 `Accepted`，
    /// 该 peer 的复制会永久停摆。到点后引擎放开 `snapshotting`，下一轮重新发。
    pub snapshot_transfer_timeout: Duration,
    /// 流式分块快照单片字节上限（超过此大小自动拆分为 `InstallSnapshotChunk` 流式传输，默认 1 MiB）。
    pub snapshot_chunk_size: usize,
    /// 接收端允许组装的单份快照最大字节数（OOM 防护上限，默认 512 MiB）。
    pub max_snapshot_bytes: usize,
    /// 单次 purge 的最多条数。
    pub purge_batch_size: u64,
    /// 是否启用 Pre-Vote。
    pub enable_pre_vote: bool,
    /// 是否发送空闲心跳。
    pub enable_heartbeat: bool,
    /// 是否启用 0-RTT Leader Lease Read（需节点间时钟漂移有界，默认 `false`）。
    pub enable_lease_read: bool,
    /// 是否启用 Follower 线性一致读（Follower 向 Leader 批量取 `read_index` 并等待本地 `apply`，默认 `false`）。
    pub enable_follower_read: bool,
    /// 单 peer 允许同时在途的最大复制批次数（滑动窗口流控，默认 64）。
    pub max_inflight_msgs: usize,
    /// 入口 channel 容量（mpsc 满则 send 侧 await，天然反压）。
    pub api_channel_size: usize,
    /// 客户端写超时。超时返回 `ClientWriteError::Timeout`（可能已提交）。
    pub write_timeout: Duration,
    /// 本节点运维选主优先级（写入 ballot；数值越大同轮次越优先当选）。
    pub priority: u32,
    /// IO 退避。
    pub backoff: Backoff,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            election_timeout_min: Duration::from_millis(300),
            election_timeout_max: Duration::from_millis(600),
            heartbeat_interval: Duration::from_millis(100),
            max_payload_entries: 128,
            max_uncommitted_suffix: 8192,
            max_pending_requests: 4096,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(10_000),
            max_in_snapshot_log_to_keep: 1000,
            snapshot_transfer_timeout: Duration::from_secs(30),
            snapshot_chunk_size: 1024 * 1024,
            max_snapshot_bytes: 512 * 1024 * 1024,
            purge_batch_size: 512,
            enable_pre_vote: true,
            enable_heartbeat: true,
            enable_lease_read: false,
            enable_follower_read: false,
            max_inflight_msgs: 64,
            api_channel_size: 1024,
            write_timeout: Duration::from_secs(10),
            priority: 0,
            backoff: Backoff::default(),
        }
    }
}

impl Config {
    /// 校验参数之间的约束。引擎启动时调用一次，不合法就拒绝启动。
    ///
    /// # Errors
    /// 返回违反的约束描述。
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.election_timeout_min.is_zero() {
            return Err("election_timeout_min must be > 0");
        }
        if self.election_timeout_min >= self.election_timeout_max {
            return Err("election_timeout_min must be < election_timeout_max");
        }
        // 心跳必须至少比选举超时快 3 倍，否则单次抖动就会触发误选主。
        if self.enable_heartbeat
            && self.heartbeat_interval.saturating_mul(3) > self.election_timeout_min
        {
            return Err("heartbeat_interval must be at most election_timeout_min / 3");
        }
        if self.max_payload_entries == 0 {
            return Err("max_payload_entries must be > 0");
        }
        if self.max_uncommitted_suffix == 0 {
            return Err("max_uncommitted_suffix must be > 0");
        }
        if self.max_pending_requests == 0 {
            return Err("max_pending_requests must be > 0");
        }
        if self.purge_batch_size == 0 {
            return Err("purge_batch_size must be > 0");
        }
        if self.snapshot_chunk_size == 0 {
            return Err("snapshot_chunk_size must be > 0");
        }
        if self.max_snapshot_bytes == 0 {
            return Err("max_snapshot_bytes must be > 0");
        }
        if self.max_inflight_msgs == 0 {
            return Err("max_inflight_msgs must be > 0");
        }
        if self.enable_lease_read && !self.enable_heartbeat {
            return Err("enable_lease_read requires enable_heartbeat = true");
        }
        if self.api_channel_size == 0 {
            return Err("api_channel_size must be > 0");
        }
        if self.write_timeout.is_zero() {
            return Err("write_timeout must be > 0");
        }
        Ok(())
    }
}
