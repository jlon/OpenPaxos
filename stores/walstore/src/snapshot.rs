//! 磁盘流式分块快照存储（零全量内存常驻 + 增量 CRC32 + 原子发布 + 无锁并发 `pread`）。
//!
//! 专为大状态机快照与 [`openpaxos_types::Message::InstallSnapshotChunk`] 流式分片传输设计：
//! - **写路径（[`SnapshotWriter`]）**：按块流式写入 `<id>.snap.tmp` 并增量计算 IEEE CRC32；
//!   [`SnapshotWriter::finish`] 落盘 `<id>.snap.crc.tmp`，按顺序 `sync_all` -> 原子 `rename` -> 同步父目录，
//!   掉电绝不留下半截可见快照；
//! - **读路径（[`SnapshotReader`]）**：通过无锁 `pread` 按 `(offset, max_len)` 读取任意分片，
//!   多从节点并发拉取互不阻塞、零全量内存加载；
//! - **路径安全**：严格校验 `snapshot_id` 仅含安全字符，彻底杜绝目录穿越。

use crate::codec::{crc32_update, storage_err};
use crate::segment::read_exact_at;
use openpaxos_types::IoError;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const SNAP_CRC_MAGIC: [u8; 4] = *b"OPXS";
const SNAP_FORMAT_VERSION: u16 = 1;
const SNAP_CRC_FILE_LEN: usize = 4 + 2 + 8 + 4;
const DATA_SUFFIX: &str = ".snap";
const CRC_SUFFIX: &str = ".snap.crc";
const TMP_SUFFIX: &str = ".tmp";
const VERIFY_BUF_LEN: usize = 64 * 1024;

/// 校验 `snapshot_id` 仅包含安全文件名字符，禁止路径分隔符与 `..`。
fn validate_snapshot_id(id: &str) -> Result<(), IoError> {
    if id.is_empty() || id.len() > 128 {
        return Err(storage_err("snapshot_id must be 1..=128 bytes"));
    }
    if id.starts_with('.') || id.contains("..") {
        return Err(storage_err(format!("unsafe snapshot_id: {id:?}")));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(storage_err(format!(
            "snapshot_id contains disallowed characters: {id:?}"
        )));
    }
    Ok(())
}

fn encode_sidecar(total_len: u64, crc: u32) -> [u8; SNAP_CRC_FILE_LEN] {
    let mut out = [0u8; SNAP_CRC_FILE_LEN];
    out[0..4].copy_from_slice(&SNAP_CRC_MAGIC);
    out[4..6].copy_from_slice(&SNAP_FORMAT_VERSION.to_le_bytes());
    out[6..14].copy_from_slice(&total_len.to_le_bytes());
    out[14..18].copy_from_slice(&crc.to_le_bytes());
    out
}

fn decode_sidecar(bytes: &[u8]) -> Result<(u64, u32), IoError> {
    if bytes.len() != SNAP_CRC_FILE_LEN || bytes[0..4] != SNAP_CRC_MAGIC {
        return Err(storage_err("corrupted snapshot sidecar header"));
    }
    let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
    if version != SNAP_FORMAT_VERSION {
        return Err(storage_err(format!(
            "unsupported snapshot sidecar version {version}"
        )));
    }
    let total_len = u64::from_le_bytes(bytes[6..14].try_into().unwrap());
    let crc = u32::from_le_bytes(bytes[14..18].try_into().unwrap());
    Ok((total_len, crc))
}

/// 已完成落盘的快照文件元信息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotFileInfo {
    /// 快照标识。
    pub snapshot_id: String,
    /// 快照文件总字节数。
    pub total_len: u64,
    /// 整个快照文件的 IEEE CRC32 校验和。
    pub crc32: u32,
}

/// 磁盘流式分块快照目录管理器。
#[derive(Debug, Clone)]
pub struct SnapshotStore {
    dir: PathBuf,
}

impl SnapshotStore {
    /// 打开或创建快照存储目录，并自动清理上次崩溃残留的 `.tmp` 临时文件。
    ///
    /// # Errors
    /// 目录无法创建或遍历失败时返回 [`IoError::Storage`]。
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, IoError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| storage_err(format!("create snapshot dir: {e}")))?;
        for entry in
            fs::read_dir(&dir).map_err(|e| storage_err(format!("read snapshot dir: {e}")))?
        {
            let entry = entry.map_err(|e| storage_err(format!("snapshot dir entry: {e}")))?;
            let path = entry.path();
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if name.ends_with(TMP_SUFFIX) {
                    let _ = fs::remove_file(&path);
                } else if let Some(id) = name.strip_suffix(DATA_SUFFIX) {
                    // 清理上次在 rename(.snap) 与 rename(.snap.crc) 之间崩溃残留的孤儿数据文件。
                    let crc_file = dir.join(format!("{id}{CRC_SUFFIX}"));
                    if !crc_file.exists() {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
        }
        Ok(Self { dir })
    }

    /// 返回底层快照目录路径。
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn data_path(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}{DATA_SUFFIX}"))
    }

    fn crc_path(&self, id: &str) -> PathBuf {
        self.dir.join(format!("{id}{CRC_SUFFIX}"))
    }

    /// 启动一次流式分块快照写入（写入 `.tmp` 文件，直到 [`SnapshotWriter::finish`] 才原子可见）。
    ///
    /// # Errors
    /// `snapshot_id` 非法或临时文件无法创建时返回 [`IoError::Storage`]。
    pub fn begin_write(&self, snapshot_id: &str) -> Result<SnapshotWriter, IoError> {
        validate_snapshot_id(snapshot_id)?;
        let tmp_data_path = self
            .dir
            .join(format!("{snapshot_id}{DATA_SUFFIX}{TMP_SUFFIX}"));
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_data_path)
            .map_err(|e| storage_err(format!("create snapshot tmp {snapshot_id}: {e}")))?;
        Ok(SnapshotWriter {
            dir: self.dir.clone(),
            snapshot_id: snapshot_id.to_string(),
            tmp_data_path,
            final_data_path: self.data_path(snapshot_id),
            final_crc_path: self.crc_path(snapshot_id),
            file,
            crc_state: 0xFFFF_FFFFu32,
            written_bytes: 0,
        })
    }

    /// 打开已完成快照的并发随机分片读句柄。
    ///
    /// # Errors
    /// 快照不存在、sidecar 损坏或文件长度不匹配时返回 [`IoError::Storage`]。
    pub fn open_reader(&self, snapshot_id: &str) -> Result<SnapshotReader, IoError> {
        validate_snapshot_id(snapshot_id)?;
        let sidecar = fs::read(self.crc_path(snapshot_id))
            .map_err(|e| storage_err(format!("read snapshot crc {snapshot_id}: {e}")))?;
        let (total_len, expected_crc) = decode_sidecar(&sidecar)?;
        let file = File::open(self.data_path(snapshot_id))
            .map_err(|e| storage_err(format!("open snapshot data {snapshot_id}: {e}")))?;
        let actual_len = file
            .metadata()
            .map_err(|e| storage_err(format!("stat snapshot {snapshot_id}: {e}")))?
            .len();
        if actual_len != total_len {
            return Err(storage_err(format!(
                "snapshot {snapshot_id} length mismatch: expected {total_len}, got {actual_len}"
            )));
        }
        Ok(SnapshotReader {
            file,
            total_len,
            expected_crc,
        })
    }

    /// 全量流式校验指定快照的 CRC32（常数内存 64 KiB 缓冲）。
    ///
    /// # Errors
    /// 快照缺失、截断或 CRC32 不一致时返回 [`IoError::Storage`]。
    pub fn verify(&self, snapshot_id: &str) -> Result<u64, IoError> {
        validate_snapshot_id(snapshot_id)?;
        let sidecar = fs::read(self.crc_path(snapshot_id))
            .map_err(|e| storage_err(format!("read snapshot crc {snapshot_id}: {e}")))?;
        let (total_len, expected_crc) = decode_sidecar(&sidecar)?;
        let mut file = File::open(self.data_path(snapshot_id))
            .map_err(|e| storage_err(format!("open snapshot {snapshot_id}: {e}")))?;
        let mut buf = vec![0u8; VERIFY_BUF_LEN];
        let mut crc_state = 0xFFFF_FFFFu32;
        let mut total_read = 0u64;
        loop {
            let n = file
                .read(&mut buf)
                .map_err(|e| storage_err(format!("verify read {snapshot_id}: {e}")))?;
            if n == 0 {
                break;
            }
            crc_state = crc32_update(crc_state, &buf[..n]);
            total_read += n as u64;
        }
        if total_read != total_len {
            return Err(storage_err(format!(
                "snapshot {snapshot_id} truncated: expected {total_len}, read {total_read}"
            )));
        }
        let actual_crc = !crc_state;
        if actual_crc != expected_crc {
            return Err(storage_err(format!(
                "snapshot {snapshot_id} crc mismatch: expected {expected_crc:#x}, got {actual_crc:#x}"
            )));
        }
        Ok(total_len)
    }

    /// 列出目录中所有已提交（`.snap` 与 `.snap.crc` 均存在）的快照 ID（字典序）。
    ///
    /// # Errors
    /// 目录读取失败时返回 [`IoError::Storage`]。
    pub fn list_ids(&self) -> Result<Vec<String>, IoError> {
        let mut ids = Vec::new();
        for entry in
            fs::read_dir(&self.dir).map_err(|e| storage_err(format!("list snapshots: {e}")))?
        {
            let entry = entry.map_err(|e| storage_err(format!("snapshot entry: {e}")))?;
            let name = entry.file_name();
            let Some(s) = name.to_str() else { continue };
            if let Some(id) = s.strip_suffix(CRC_SUFFIX)
                && self.data_path(id).exists()
            {
                ids.push(id.to_string());
            }
        }
        ids.sort();
        Ok(ids)
    }

    /// 清理除 `keep_id` 之外的全部历史快照文件，返回删除的快照个数。
    ///
    /// # Errors
    /// 目录读取失败时返回 [`IoError::Storage`]。
    pub fn prune_except(&self, keep_id: Option<&str>) -> Result<usize, IoError> {
        let mut removed = 0usize;
        for id in self.list_ids()? {
            if keep_id == Some(id.as_str()) {
                continue;
            }
            let _ = fs::remove_file(self.crc_path(&id));
            let _ = fs::remove_file(self.data_path(&id));
            removed += 1;
        }
        Ok(removed)
    }
}

/// 流式分块快照写入器：逐块落盘并增量更新 CRC32，仅在 [`Self::finish`] 后原子可见。
pub struct SnapshotWriter {
    dir: PathBuf,
    snapshot_id: String,
    tmp_data_path: PathBuf,
    final_data_path: PathBuf,
    final_crc_path: PathBuf,
    file: File,
    crc_state: u32,
    written_bytes: u64,
}

impl SnapshotWriter {
    /// 追加一个快照分片并增量更新 CRC32。
    ///
    /// # Errors
    /// 磁盘写入失败时返回 [`IoError::Storage`]。
    pub fn write_chunk(&mut self, chunk: &[u8]) -> Result<(), IoError> {
        if chunk.is_empty() {
            return Ok(());
        }
        self.file
            .write_all(chunk)
            .map_err(|e| storage_err(format!("write snapshot chunk: {e}")))?;
        self.crc_state = crc32_update(self.crc_state, chunk);
        self.written_bytes += chunk.len() as u64;
        Ok(())
    }

    /// 返回当前已写入字节数。
    #[must_use]
    pub fn written_bytes(&self) -> u64 {
        self.written_bytes
    }

    /// 原子提交快照：先 `sync_all` 数据文件并 `rename`，再写入校验 sidecar 并 `rename`，最后同步目录。
    ///
    /// # Errors
    /// 落盘或重命名失败时返回 [`IoError::Storage`]。
    pub fn finish(self, sync: bool) -> Result<SnapshotFileInfo, IoError> {
        if sync {
            self.file
                .sync_all()
                .map_err(|e| storage_err(format!("sync snapshot data: {e}")))?;
        }
        drop(self.file);
        fs::rename(&self.tmp_data_path, &self.final_data_path)
            .map_err(|e| storage_err(format!("rename snapshot data: {e}")))?;

        let crc32 = !self.crc_state;
        let sidecar = encode_sidecar(self.written_bytes, crc32);
        let tmp_crc_path = self
            .dir
            .join(format!("{}{CRC_SUFFIX}{TMP_SUFFIX}", self.snapshot_id));
        {
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_crc_path)
                .map_err(|e| storage_err(format!("create snapshot crc tmp: {e}")))?;
            f.write_all(&sidecar)
                .map_err(|e| storage_err(format!("write snapshot crc tmp: {e}")))?;
            if sync {
                f.sync_all()
                    .map_err(|e| storage_err(format!("sync snapshot crc tmp: {e}")))?;
            }
        }
        fs::rename(&tmp_crc_path, &self.final_crc_path)
            .map_err(|e| storage_err(format!("rename snapshot crc: {e}")))?;
        if sync && let Ok(d) = File::open(&self.dir) {
            let _ = d.sync_all();
        }
        Ok(SnapshotFileInfo {
            snapshot_id: self.snapshot_id,
            total_len: self.written_bytes,
            crc32,
        })
    }
}

/// 并发无锁分片快照读句柄（底层使用 `pread`，多 reader 共享文件零游标竞争）。
pub struct SnapshotReader {
    file: File,
    total_len: u64,
    expected_crc: u32,
}

impl SnapshotReader {
    /// 快照总字节长度。
    #[must_use]
    pub fn total_len(&self) -> u64 {
        self.total_len
    }

    /// sidecar 记录的预期 CRC32。
    #[must_use]
    pub fn expected_crc(&self) -> u32 {
        self.expected_crc
    }

    /// 从精确偏移 `offset` 处读取最多 `max_len` 字节（越过末尾时返回空 `Vec`）。
    ///
    /// # Errors
    /// 磁盘读取失败时返回 [`IoError::Storage`]。
    pub fn read_chunk(&self, offset: u64, max_len: usize) -> Result<Vec<u8>, IoError> {
        if offset >= self.total_len || max_len == 0 {
            return Ok(Vec::new());
        }
        let rem = self.total_len - offset;
        let to_read = usize::try_from(rem.min(max_len as u64)).unwrap_or(max_len);
        let mut buf = vec![0u8; to_read];
        read_exact_at(&self.file, offset, &mut buf)?;
        Ok(buf)
    }
}
