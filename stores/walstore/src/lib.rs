//! `openpaxos-walstore`：分段磁盘 WAL + 低内存偏移索引 [`LogStore`]。
//!
//! # 工业级存储架构
//!
//! 1. **分段存储（Segmented WAL）**：日志按 `segment_size_bytes`（默认 64 MiB）自动滚动为
//!    `segment-00000001.wal`、`segment-00000002.wal`…；
//! 2. **低内存稀疏偏移索引**：内存 `BTreeMap` 仅保存 `(LogIndex -> { seg_id, offset, len })`
//!    （约 24 字节/条），**绝不把日志 payload 常驻内存**；冷读通过无锁并发 `pread` 直接按偏移从段文件读取；
//! 3. **O(1) 零写放大日志压缩**：`purge_upto` 先原子更新轻量 `meta.bin`（CRC32 + `sync_all` + `rename`），
//!    随后直接 `unlink` 所有最大索引 `<= purge_upto` 的已封口段文件，无需重写存活日志；
//! 4. **原子批写与撕裂恢复**：单批原子帧带 IEEE CRC32；重启时按段顺序重放，仅自动截断最后一个活跃段末尾
//!    未落盘的半帧/撕裂帧，文件中部任何损坏立刻报错拒绝启动；
//! 5. **非阻塞异步 I/O**：磁盘写与 `fsync` 均运行在 `tokio::task::spawn_blocking`，不阻塞 Tokio worker。

#![deny(missing_docs)]

mod codec;
mod segment;
pub mod snapshot;

pub use snapshot::{SnapshotFileInfo, SnapshotReader, SnapshotStore, SnapshotWriter};

use crate::codec::{
    BatchMeta, EntrySpan, HEADER_LEN, MAX_FRAME_LEN, MetaSnapshot, WAL_MAGIC, crc32,
    decode_batch_frame, decode_entry, encode_batch_frame, storage_err,
};
use crate::segment::{
    list_segment_ids, open_segment_rw, read_exact_at, read_meta, read_meta_readonly, segment_path,
    write_meta_atomic,
};
use openpaxos_types::{
    Ballot, ClusterConfig, CmdOf, Entry, IoError, LogBatch, LogIndex, LogReader, LogState,
    LogStore, NodeIdOf, NodeOf, PaxosTypeConfig, StoredEntry,
};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};

/// 分段 WAL 持久化选项。
#[derive(Debug, Clone, Copy)]
pub struct WalOptions {
    /// 每次 `write` 后是否执行 `File::sync_all()`（默认 `true`，保证掉电不丢）。
    pub sync_on_write: bool,
    /// 单个段文件的滚动字节阈值（默认 64 MiB）。
    pub segment_size_bytes: u64,
}

impl Default for WalOptions {
    fn default() -> Self {
        Self {
            sync_on_write: true,
            segment_size_bytes: 64 * 1024 * 1024,
        }
    }
}

/// 内存中每条日志的轻量磁盘定位信息（不含 payload 本体）。
#[derive(Debug, Clone, Copy)]
struct EntryLoc {
    seg_id: u64,
    offset: u64,
    len: u32,
}

/// 段文件元数据（仅内存维护）。
struct SegmentInfo {
    file: Arc<File>,
    max_index: LogIndex,
    disk_len: u64,
}

/// 低内存日志索引与状态视图（读多写少，由 `RwLock` 保护）。
struct WalIndex<C: PaxosTypeConfig> {
    state: LogState<C>,
    entries: BTreeMap<LogIndex, EntryLoc>,
    configs: BTreeMap<LogIndex, ClusterConfig<C>>,
    segments: BTreeMap<u64, SegmentInfo>,
}

impl<C: PaxosTypeConfig> WalIndex<C> {
    fn empty() -> Self {
        Self {
            state: LogState {
                promised: Ballot::zero(),
                accepted_ballot: Ballot::zero(),
                accepted_idx: 0,
                decided_idx: 0,
                first_index: 1,
                last_index: 0,
                last_config: None,
            },
            entries: BTreeMap::new(),
            configs: BTreeMap::new(),
            segments: BTreeMap::new(),
        }
    }

    fn validate_batch(&self, batch: &LogBatch<C>) -> Result<(), IoError> {
        if let Some(from) = batch.truncate_from
            && from <= self.state.decided_idx
        {
            return Err(storage_err(format!(
                "truncate_from {from} <= decided_idx {} (I5)",
                self.state.decided_idx
            )));
        }
        if let Some(d) = batch.decided_idx
            && d < self.state.decided_idx
        {
            return Err(storage_err(format!(
                "decided_idx would regress from {} to {d}",
                self.state.decided_idx
            )));
        }
        if let Some(upto) = batch.purge_upto
            && upto > self.state.decided_idx
        {
            return Err(storage_err(format!(
                "purge_upto {upto} > decided_idx {}",
                self.state.decided_idx
            )));
        }
        if let Some(first) = batch.entries.first() {
            let expect = batch.truncate_from.unwrap_or(self.state.last_index + 1);
            if first.index != expect {
                return Err(storage_err(format!(
                    "append starts at {} but the log expects {expect}",
                    first.index
                )));
            }
        }
        if !batch
            .entries
            .windows(2)
            .all(|w| w[1].index == w[0].index + 1)
        {
            return Err(storage_err("appended entries are not contiguous"));
        }
        Ok(())
    }

    fn apply_meta_and_spans(
        &mut self,
        seg_id: u64,
        meta: &BatchMeta<C>,
        spans: &[(EntrySpan, Option<ClusterConfig<C>>)],
    ) {
        if let Some(upto) = meta.purge_upto {
            self.entries.retain(|i, _| *i > upto);
            self.configs.retain(|i, _| *i > upto);
            self.state.first_index = self.state.first_index.max(upto + 1);
        }
        if let Some(from) = meta.truncate_from
            && from > self.state.decided_idx
        {
            self.entries.retain(|i, _| *i < from);
            self.configs.retain(|i, _| *i < from);
            for seg in self.segments.values_mut() {
                seg.max_index = seg.max_index.min(from - 1);
            }
            self.state.last_index = from - 1;
            self.state.accepted_idx = self.state.accepted_idx.min(from - 1);
            if let Some((cfg_idx, _)) = self.state.last_config
                && cfg_idx >= from
            {
                self.state.last_config = self
                    .configs
                    .iter()
                    .next_back()
                    .map(|(&idx, c)| (idx, c.clone()));
            }
        }
        let mut max_in_seg = 0u64;
        for (span, maybe_cfg) in spans {
            if let Some(c) = maybe_cfg
                && self
                    .state
                    .last_config
                    .as_ref()
                    .is_none_or(|(ci, _)| span.index >= *ci)
            {
                self.configs.insert(span.index, c.clone());
                self.state.last_config = Some((span.index, c.clone()));
            }
            self.state.last_index = self.state.last_index.max(span.index);
            self.state.accepted_idx = self.state.accepted_idx.max(span.index);
            max_in_seg = max_in_seg.max(span.index);
            if span.index >= self.state.first_index {
                self.entries.insert(
                    span.index,
                    EntryLoc {
                        seg_id,
                        offset: span.offset,
                        len: span.len,
                    },
                );
            }
        }
        if max_in_seg > 0
            && let Some(seg) = self.segments.get_mut(&seg_id)
        {
            seg.max_index = seg.max_index.max(max_in_seg);
        }
        if let Some(b) = meta.promised {
            self.state.promised = self.state.promised.max(b);
        }
        if let Some(b) = meta.accepted_ballot {
            self.state.accepted_ballot = self.state.accepted_ballot.max(b);
        }
        if let Some(d) = meta.decided_idx {
            self.state.decided_idx = self.state.decided_idx.max(d);
        }
    }
}

struct ActiveWriter {
    dir: PathBuf,
    active_seg_id: u64,
    active_file: File,
    active_len: u64,
    opts: WalOptions,
}

impl ActiveWriter {
    fn rotate(&mut self) -> Result<(u64, Arc<File>), IoError> {
        let next_id = self.active_seg_id + 1;
        let file = open_segment_rw(&self.dir, next_id)?;
        let shared = Arc::new(
            file.try_clone()
                .map_err(|e| storage_err(format!("clone rotated segment fd: {e}")))?,
        );
        self.active_seg_id = next_id;
        self.active_file = file;
        self.active_len = 0;
        Ok((next_id, shared))
    }
}

/// 只读离线 WAL 诊断报告（由 [`WalLog::inspect`] 返回，不修改磁盘上的任何字节）。
#[derive(Debug, Clone)]
pub struct WalInspection<C: PaxosTypeConfig> {
    /// 目录中按升序排列的段文件编号列表。
    pub segment_ids: Vec<u64>,
    /// 所有段文件合计物理字节数。
    pub total_bytes: u64,
    /// 校验通过的完整帧总数。
    pub frame_count: u64,
    /// 内存中活跃的日志条目数（`first_index..=last_index`）。
    pub indexed_entries: usize,
    /// 重放后的逻辑日志状态（包含 `promised`/`decided_idx`/`last_config`）。
    pub state: LogState<C>,
}

/// 分段磁盘持久化 WAL [`LogStore`]。
///
/// `Clone` 共享底层目录句柄与稀疏偏移索引。
pub struct WalLog<C: PaxosTypeConfig> {
    index: Arc<RwLock<WalIndex<C>>>,
    writer: Arc<Mutex<ActiveWriter>>,
}

impl<C: PaxosTypeConfig> Clone for WalLog<C> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
            writer: Arc::clone(&self.writer),
        }
    }
}

impl<C> WalLog<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    /// 使用默认选项（每写 `fsync`、64 MiB 段滚动）打开或创建目录中的分段 WAL。
    ///
    /// # Errors
    /// 目录不可创建、段文件不可读或检测到非尾帧损坏时返回 [`IoError::Storage`]。
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, IoError> {
        Self::open_with_options(dir, WalOptions::default())
    }

    /// 使用自定义选项打开或创建分段 WAL，并重放全部段建立低内存偏移索引。
    ///
    /// # Errors
    /// I/O 错误或非尾帧 CRC32 校验失败时返回 [`IoError::Storage`]。
    #[allow(clippy::too_many_lines)]
    pub fn open_with_options(dir: impl AsRef<Path>, opts: WalOptions) -> Result<Self, IoError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| storage_err(format!("create wal dir failed: {e}")))?;

        let mut index = WalIndex::<C>::empty();
        if let Some(meta) = read_meta::<C>(&dir)? {
            index.state = meta.into_state();
            if let Some((idx, ref cfg)) = index.state.last_config {
                index.configs.insert(idx, cfg.clone());
            }
        }

        let mut seg_ids = list_segment_ids(&dir)?;
        if seg_ids.is_empty() {
            seg_ids.push(1);
        }
        let last_seg_id = *seg_ids.last().unwrap();

        let mut active_file: Option<File> = None;
        let mut active_len = 0u64;

        for &seg_id in &seg_ids {
            let is_last_seg = seg_id == last_seg_id;
            let mut file = open_segment_rw(&dir, seg_id)?;
            let file_len = file
                .metadata()
                .map_err(|e| storage_err(format!("stat segment {seg_id}: {e}")))?
                .len();

            let shared = Arc::new(
                file.try_clone()
                    .map_err(|e| storage_err(format!("clone segment {seg_id} fd: {e}")))?,
            );
            index.segments.insert(
                seg_id,
                SegmentInfo {
                    file: shared,
                    max_index: 0,
                    disk_len: file_len,
                },
            );

            let mut valid_offset = 0u64;
            let mut needs_truncate = false;

            while valid_offset < file_len {
                let remaining = file_len - valid_offset;
                if remaining < HEADER_LEN as u64 {
                    if is_last_seg {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated header in closed segment {seg_id} at {valid_offset}"
                    )));
                }
                let mut header = [0u8; HEADER_LEN];
                file.read_exact(&mut header)
                    .map_err(|e| storage_err(format!("read segment {seg_id} header: {e}")))?;
                if header[0..4] != WAL_MAGIC {
                    return Err(storage_err(format!(
                        "bad magic in segment {seg_id} at offset {valid_offset}"
                    )));
                }
                let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(header[8..12].try_into().unwrap());
                if payload_len > MAX_FRAME_LEN {
                    return Err(storage_err(format!(
                        "segment {seg_id} frame length {payload_len} exceeds limit"
                    )));
                }
                let frame_total = HEADER_LEN as u64 + u64::from(payload_len);
                if frame_total > remaining {
                    if is_last_seg {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated payload in closed segment {seg_id} at {valid_offset}"
                    )));
                }

                let mut payload = vec![0u8; payload_len as usize];
                file.read_exact(&mut payload)
                    .map_err(|e| storage_err(format!("read segment {seg_id} payload: {e}")))?;

                let actual_crc = crc32(&payload);
                if actual_crc != expected_crc {
                    if is_last_seg && valid_offset + frame_total == file_len {
                        needs_truncate = true;
                        break;
                    }
                    return Err(storage_err(format!(
                        "wal mid-file crc mismatch in segment {seg_id} at {valid_offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
                    )));
                }

                let (meta, spans) =
                    decode_batch_frame::<C>(&payload, valid_offset + HEADER_LEN as u64)?;
                index.apply_meta_and_spans(seg_id, &meta, &spans);
                valid_offset += frame_total;
            }

            if needs_truncate {
                file.set_len(valid_offset)
                    .map_err(|e| storage_err(format!("truncate torn tail in seg {seg_id}: {e}")))?;
                if opts.sync_on_write {
                    file.sync_all()
                        .map_err(|e| storage_err(format!("sync truncated seg {seg_id}: {e}")))?;
                }
            }
            if let Some(info) = index.segments.get_mut(&seg_id) {
                info.disk_len = valid_offset;
            }
            if is_last_seg {
                file.seek(SeekFrom::Start(valid_offset))
                    .map_err(|e| storage_err(format!("seek active seg {seg_id}: {e}")))?;
                active_file = Some(file);
                active_len = valid_offset;
            }
        }

        // 过滤掉早于 `meta.bin` 记录的 `first_index` 的残留索引（若段文件尚未删净）。
        let first_idx = index.state.first_index;
        index.entries.retain(|i, _| *i >= first_idx);

        Ok(Self {
            index: Arc::new(RwLock::new(index)),
            writer: Arc::new(Mutex::new(ActiveWriter {
                dir,
                active_seg_id: last_seg_id,
                active_file: active_file.expect("at least one segment"),
                active_len,
                opts,
            })),
        })
    }

    /// 当前活跃段与所有历史段合计磁盘占用字节数（诊断/测试用）。
    #[must_use]
    pub fn file_len(&self) -> u64 {
        self.index
            .read()
            .expect("wal index lock")
            .segments
            .values()
            .map(|s| s.disk_len)
            .sum()
    }

    /// 当前存在的段文件总数（测试段滚动与 O(1) 删段用）。
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.index.read().expect("wal index lock").segments.len()
    }

    /// 内存稀疏索引中的条目数量。
    #[must_use]
    pub fn indexed_entry_count(&self) -> usize {
        self.index.read().expect("wal index lock").entries.len()
    }

    /// 离线只读巡检 WAL 目录：逐段校验魔数、格式版本与 IEEE CRC32，返回完整水位与配置信息，
    /// **绝不修改或截断磁盘上的任何文件**。
    ///
    /// # Errors
    /// 目录不可读、格式版本不支持或存在帧损坏时返回 [`IoError::Storage`]。
    #[allow(clippy::too_many_lines)]
    pub fn inspect(dir: impl AsRef<Path>) -> Result<WalInspection<C>, IoError> {
        let dir = dir.as_ref();
        let mut index = WalIndex::<C>::empty();
        if let Some(meta) = read_meta_readonly::<C>(dir)? {
            index.state = meta.into_state();
            if let Some((idx, ref cfg)) = index.state.last_config {
                index.configs.insert(idx, cfg.clone());
            }
        }
        let seg_ids = list_segment_ids(dir)?;
        let mut total_bytes = 0u64;
        let mut frame_count = 0u64;
        let last_seg_id = seg_ids.last().copied();

        for &seg_id in &seg_ids {
            let is_last = Some(seg_id) == last_seg_id;
            let mut file = File::open(segment_path(dir, seg_id))
                .map_err(|e| storage_err(format!("open segment {seg_id} readonly: {e}")))?;
            let file_len = file
                .metadata()
                .map_err(|e| storage_err(format!("stat segment {seg_id}: {e}")))?
                .len();
            total_bytes += file_len;

            let mut offset = 0u64;
            while offset < file_len {
                let remaining = file_len - offset;
                if remaining < HEADER_LEN as u64 {
                    if is_last {
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated header in closed segment {seg_id} at {offset}"
                    )));
                }
                let mut header = [0u8; HEADER_LEN];
                file.read_exact(&mut header)
                    .map_err(|e| storage_err(format!("read segment {seg_id} header: {e}")))?;
                if header[0..4] != WAL_MAGIC {
                    return Err(storage_err(format!(
                        "bad magic in segment {seg_id} at {offset}"
                    )));
                }
                let payload_len = u32::from_le_bytes(header[4..8].try_into().unwrap());
                let expected_crc = u32::from_le_bytes(header[8..12].try_into().unwrap());
                if payload_len > MAX_FRAME_LEN {
                    return Err(storage_err(format!(
                        "segment {seg_id} frame length {payload_len} exceeds limit"
                    )));
                }
                let frame_total = HEADER_LEN as u64 + u64::from(payload_len);
                if frame_total > remaining {
                    if is_last {
                        break;
                    }
                    return Err(storage_err(format!(
                        "truncated payload in closed segment {seg_id} at {offset}"
                    )));
                }
                let mut payload = vec![0u8; payload_len as usize];
                file.read_exact(&mut payload)
                    .map_err(|e| storage_err(format!("read segment {seg_id} payload: {e}")))?;
                let actual_crc = crc32(&payload);
                if actual_crc != expected_crc {
                    if is_last && offset + frame_total == file_len {
                        break;
                    }
                    return Err(storage_err(format!(
                        "wal crc mismatch in segment {seg_id} at {offset}: expected {expected_crc:#x}, got {actual_crc:#x}"
                    )));
                }
                let (meta, spans) = decode_batch_frame::<C>(&payload, offset + HEADER_LEN as u64)?;
                index.apply_meta_and_spans(seg_id, &meta, &spans);
                frame_count += 1;
                offset += frame_total;
            }
        }
        let first_idx = index.state.first_index;
        index.entries.retain(|i, _| *i >= first_idx);
        Ok(WalInspection {
            segment_ids: seg_ids,
            total_bytes,
            frame_count,
            indexed_entries: index.entries.len(),
            state: index.state,
        })
    }

    /// 离线灾备逃生通道（永久多数派丢失恢复）：在停机状态下向单台幸存节点 WAL 强制追加一条
    /// `config_id` 严格递增的新成员配置 [`Entry::Config`] 并同步推进 `decided_idx` 与 `meta.bin`。
    ///
    /// # 安全警告
    /// 仅当旧集群其余多数派节点**永久不可恢复**时使用；否则在旧多数派仍存活时强改配置会引发脑裂。
    ///
    /// # Errors
    /// 目录损坏、写入或 `fsync` 失败时返回 [`IoError::Storage`]。
    pub fn unsafe_force_config(
        dir: impl AsRef<Path>,
        mut new_config: ClusterConfig<C>,
    ) -> Result<LogState<C>, IoError> {
        let dir = dir.as_ref();
        let wal = Self::open_with_options(
            dir,
            WalOptions {
                sync_on_write: true,
                ..WalOptions::default()
            },
        )?;
        let (next_index, next_cfg_id) = {
            let guard = wal.index.read().expect("wal index lock");
            let prev_cfg_id = guard
                .state
                .last_config
                .as_ref()
                .map_or(0, |(_, c)| c.config_id);
            (guard.state.last_index + 1, prev_cfg_id + 1)
        };
        new_config.config_id = new_config.config_id.max(next_cfg_id);

        let batch = LogBatch::<C> {
            entries: vec![StoredEntry {
                index: next_index,
                entry: Entry::Config(new_config),
            }],
            decided_idx: Some(next_index),
            ..LogBatch::default()
        };

        let mut w = wal.writer.lock().expect("wal writer lock");
        let seg_id = w.active_seg_id;
        let (frame, spans) = encode_batch_frame(&batch, w.active_len)?;
        w.active_file
            .write_all(&frame)
            .map_err(|e| storage_err(format!("force config write: {e}")))?;
        w.active_file
            .sync_all()
            .map_err(|e| storage_err(format!("force config fsync: {e}")))?;
        w.active_len += frame.len() as u64;

        let batch_meta = BatchMeta::<C> {
            truncate_from: None,
            purge_upto: None,
            promised: None,
            accepted_ballot: None,
            decided_idx: Some(next_index),
            entry_count: 1,
        };
        let out_state = {
            let mut guard = wal.index.write().expect("wal index lock");
            if let Some(seg) = guard.segments.get_mut(&seg_id) {
                seg.disk_len = w.active_len;
            }
            guard.apply_meta_and_spans(seg_id, &batch_meta, &spans);
            guard.state.clone()
        };
        let snap = MetaSnapshot::from_state(&out_state);
        write_meta_atomic(&w.dir, &snap, true)?;
        Ok(out_state)
    }
}

impl<C> LogStore<C> for WalLog<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: Serialize + DeserializeOwned,
    NodeIdOf<C>: Serialize + DeserializeOwned,
    NodeOf<C>: Serialize + DeserializeOwned,
{
    type Reader = WalReader<C>;

    fn state(&mut self) -> impl std::future::Future<Output = Result<LogState<C>, IoError>> + Send {
        let state = self.index.read().expect("wal index lock").state.clone();
        std::future::ready(Ok(state))
    }

    fn reader(&self) -> Self::Reader {
        WalReader {
            index: Arc::clone(&self.index),
        }
    }

    async fn write(&mut self, batch: LogBatch<C>) -> Result<LogState<C>, IoError> {
        let index = Arc::clone(&self.index);
        let writer = Arc::clone(&self.writer);

        tokio::task::spawn_blocking(move || {
            // 1. 内存先校验全部约束，不合法整批拒绝、不碰磁盘。
            {
                let guard = index.read().expect("wal index lock");
                guard.validate_batch(&batch)?;
            }

            let mut w = writer.lock().expect("wal writer lock");

            // 2. 在当前活跃段追加单批原子帧 + fsync。
            let seg_id = w.active_seg_id;
            let (frame, spans) = encode_batch_frame(&batch, w.active_len)?;
            w.active_file
                .write_all(&frame)
                .map_err(|e| storage_err(format!("wal write seg {seg_id}: {e}")))?;
            if w.opts.sync_on_write {
                w.active_file
                    .sync_all()
                    .map_err(|e| storage_err(format!("wal sync_all seg {seg_id}: {e}")))?;
            }
            w.active_len += frame.len() as u64;
            let new_active_len = w.active_len;

            // 3. 落盘成功后再提交低内存偏移索引。
            let batch_meta = BatchMeta::<C> {
                truncate_from: batch.truncate_from,
                purge_upto: batch.purge_upto,
                promised: batch.promised,
                accepted_ballot: batch.accepted_ballot,
                decided_idx: batch.decided_idx,
                entry_count: u32::try_from(spans.len()).unwrap_or(u32::MAX),
            };

            let (out_state, obsolete_segs, active_fully_purged) = {
                let mut guard = index.write().expect("wal index lock");
                if let Some(seg) = guard.segments.get_mut(&seg_id) {
                    seg.disk_len = new_active_len;
                }
                guard.apply_meta_and_spans(seg_id, &batch_meta, &spans);

                // 若触发 purge_upto，找出所有已封口且完全被 purge 覆盖的旧段以便 O(1) 删除。
                let mut to_delete = Vec::new();
                if let Some(upto) = batch.purge_upto {
                    for (&sid, info) in &guard.segments {
                        if sid < seg_id && info.max_index <= upto {
                            to_delete.push(sid);
                        }
                    }
                }
                // 若 purge 后活跃段已无任何存活条目且文件非空，立即滚动新段并允许删除旧活跃段。
                let active_fully_purged =
                    batch.purge_upto.is_some() && guard.entries.is_empty() && new_active_len > 0;
                (guard.state.clone(), to_delete, active_fully_purged)
            };

            // 4. 若触发 purge_upto：先原子落盘 `meta.bin`（防止删段后丢失 first_index/ballot），再 O(1) unlink 旧段！
            if batch.purge_upto.is_some() {
                let snap = MetaSnapshot::from_state(&out_state);
                write_meta_atomic(&w.dir, &snap, w.opts.sync_on_write)?;
                let mut all_delete = obsolete_segs;
                if active_fully_purged {
                    let (next_id, shared) = w.rotate()?;
                    index.write().expect("wal index lock").segments.insert(
                        next_id,
                        SegmentInfo {
                            file: shared,
                            max_index: 0,
                            disk_len: 0,
                        },
                    );
                    all_delete.push(seg_id);
                }
                if !all_delete.is_empty() {
                    {
                        let mut guard = index.write().expect("wal index lock");
                        for &sid in &all_delete {
                            guard.segments.remove(&sid);
                        }
                    }
                    for sid in all_delete {
                        let _ = fs::remove_file(segment_path(&w.dir, sid));
                    }
                }
            }

            // 5. 若当前活跃段达到滚动阈值，则切到新段文件。
            if w.active_len >= w.opts.segment_size_bytes.max(1) {
                let (next_id, shared) = w.rotate()?;
                index.write().expect("wal index lock").segments.insert(
                    next_id,
                    SegmentInfo {
                        file: shared,
                        max_index: 0,
                        disk_len: 0,
                    },
                );
            }

            Ok(out_state)
        })
        .await
        .map_err(|e| storage_err(format!("wal blocking task panicked: {e}")))?
    }
}

/// 分段 WAL 并发只读句柄：持短读锁查偏移，释放锁后直接 `pread` 段文件（读写零互斥）。
pub struct WalReader<C: PaxosTypeConfig> {
    index: Arc<RwLock<WalIndex<C>>>,
}

impl<C: PaxosTypeConfig> Clone for WalReader<C> {
    fn clone(&self) -> Self {
        Self {
            index: Arc::clone(&self.index),
        }
    }
}

impl<C> LogReader<C> for WalReader<C>
where
    C: PaxosTypeConfig,
    CmdOf<C>: DeserializeOwned,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    async fn entries(
        &self,
        range: std::ops::Range<LogIndex>,
    ) -> Result<Vec<StoredEntry<C>>, IoError> {
        // 先持短读锁收集 `(index, Arc<File>, offset, len)`，立刻释锁再交由 `spawn_blocking` 无锁 `pread`。
        type ReadItem = (LogIndex, Arc<File>, u64, u32);
        let items: Vec<ReadItem> = {
            let g = self.index.read().expect("wal index lock");
            if range.start < g.state.first_index {
                return Err(storage_err(format!(
                    "reading {} is below first_index {}; take a snapshot instead",
                    range.start, g.state.first_index
                )));
            }
            let cap = usize::try_from(range.end.saturating_sub(range.start)).unwrap_or(0);
            let mut items = Vec::with_capacity(cap);
            for i in range {
                let Some(&loc) = g.entries.get(&i) else {
                    break;
                };
                let Some(seg) = g.segments.get(&loc.seg_id) else {
                    return Err(storage_err(format!(
                        "segment {} missing for index {i}",
                        loc.seg_id
                    )));
                };
                items.push((i, Arc::clone(&seg.file), loc.offset, loc.len));
            }
            items
        };

        if items.is_empty() {
            return Ok(Vec::new());
        }

        tokio::task::spawn_blocking(move || {
            let mut out = Vec::with_capacity(items.len());
            let mut buf = Vec::new();
            for (idx, file, offset, len) in items {
                buf.resize(len as usize, 0);
                read_exact_at(&file, offset, &mut buf)?;
                let entry: Entry<C> = decode_entry(&buf)?;
                out.push(StoredEntry { index: idx, entry });
            }
            Ok(out)
        })
        .await
        .map_err(|e| storage_err(format!("wal pread blocking task panicked: {e}")))?
    }
}
