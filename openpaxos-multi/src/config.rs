//! `MultiPaxos` 宿主配置与合法性校验。

use std::time::Duration;

/// Multi-Paxos-Group 宿主运行参数。
#[derive(Debug, Clone)]
pub struct MultiConfig {
    /// 固定分片调度 worker 数量（推荐设为 CPU 核数或 4..=16，与托管组数无关）。
    pub num_shards: usize,
    /// 每个分片共享定时器轮询粒度（默认 20ms）。
    pub tick_interval: Duration,
    /// 是否启用空闲组休眠（默认 `true`：稳态无写入的分片停止心跳与选举定时）。
    pub enable_hibernation: bool,
    /// 组连续多少个 tick 无业务/协议状态变化后进入休眠（默认 50，即 1s）。
    pub hibernate_after_ticks: u32,
    /// 每组内存热日志缓存最大条目数（默认 1024）。
    pub log_cache_entries_per_group: usize,
    /// 每个分片命令/事件输入通道容量（默认 4096）。
    pub shard_channel_cap: usize,
    /// 每个远程节点多路复用发送队列容量（默认 4096）。
    pub peer_channel_cap: usize,
    /// 单次分片轮询最多排空多少条入队消息/命令（默认 256）。
    pub max_batch_drain: usize,
}

impl Default for MultiConfig {
    fn default() -> Self {
        Self {
            num_shards: 4,
            tick_interval: Duration::from_millis(20),
            enable_hibernation: true,
            hibernate_after_ticks: 50,
            log_cache_entries_per_group: 1024,
            shard_channel_cap: 4096,
            peer_channel_cap: 4096,
            max_batch_drain: 256,
        }
    }
}

impl MultiConfig {
    /// 校验宿主配置合法性。
    ///
    /// # Errors
    /// 存在零值或非法配置时返回可读错误说明。
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.num_shards == 0 {
            return Err("num_shards must be >= 1");
        }
        if self.tick_interval.is_zero() {
            return Err("tick_interval must be > 0");
        }
        if self.enable_hibernation && self.hibernate_after_ticks == 0 {
            return Err("hibernate_after_ticks must be >= 1 when hibernation is enabled");
        }
        if self.shard_channel_cap == 0 || self.peer_channel_cap == 0 {
            return Err("channel capacities must be >= 1");
        }
        if self.max_batch_drain == 0 {
            return Err("max_batch_drain must be >= 1");
        }
        Ok(())
    }
}
