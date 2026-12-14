//! 段文件管理（`segment-NNNNNNNN.wal`）、原子元数据快照（`meta.bin`）与无锁并发 `pread`。

use crate::codec::{MetaSnapshot, decode_meta_frame, encode_meta_frame, storage_err};
use openpaxos_types::{IoError, NodeIdOf, NodeOf, PaxosTypeConfig};
use serde::{Serialize, de::DeserializeOwned};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

const SEG_PREFIX: &str = "segment-";
const SEG_SUFFIX: &str = ".wal";
const META_FILE: &str = "meta.bin";
const META_TMP_FILE: &str = "meta.bin.tmp";

pub(crate) fn segment_path(dir: &Path, seg_id: u64) -> PathBuf {
    dir.join(format!("{SEG_PREFIX}{seg_id:08}{SEG_SUFFIX}"))
}

/// 扫描目录中所有合法段文件并按 `seg_id` 升序排列。
pub(crate) fn list_segment_ids(dir: &Path) -> Result<Vec<u64>, IoError> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| storage_err(format!("read wal dir: {e}")))? {
        let entry = entry.map_err(|e| storage_err(format!("read wal dir entry: {e}")))?;
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if let Some(rest) = s.strip_prefix(SEG_PREFIX)
            && let Some(num) = rest.strip_suffix(SEG_SUFFIX)
            && let Ok(id) = num.parse::<u64>()
        {
            ids.push(id);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

/// 打开或创建指定编号的段文件。
pub(crate) fn open_segment_rw(dir: &Path, seg_id: u64) -> Result<File, IoError> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(segment_path(dir, seg_id))
        .map_err(|e| storage_err(format!("open segment {seg_id}: {e}")))
}

/// 无锁并发随机位置读（Unix 下使用 `pread`，不修改文件游标，读写互不阻塞）。
#[cfg(unix)]
pub(crate) fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<(), IoError> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
        .map_err(|e| storage_err(format!("pread at offset {offset}: {e}")))
}

/// 非 Unix 平台回退：克隆 fd 独立 seek 读，避免竞争共享游标。
#[cfg(not(unix))]
pub(crate) fn read_exact_at(file: &File, offset: u64, buf: &mut [u8]) -> Result<(), IoError> {
    use std::io::{Read, Seek, SeekFrom};
    let mut dup = file
        .try_clone()
        .map_err(|e| storage_err(format!("clone segment fd: {e}")))?;
    dup.seek(SeekFrom::Start(offset))
        .map_err(|e| storage_err(format!("seek segment offset {offset}: {e}")))?;
    dup.read_exact(buf)
        .map_err(|e| storage_err(format!("read segment offset {offset}: {e}")))
}

/// 原子持久化元数据检查点（写 tmp -> `sync_all` -> `rename` -> 同步父目录）。
pub(crate) fn write_meta_atomic<C>(
    dir: &Path,
    meta: &MetaSnapshot<C>,
    sync: bool,
) -> Result<(), IoError>
where
    C: PaxosTypeConfig,
    NodeIdOf<C>: Serialize,
    NodeOf<C>: Serialize,
{
    let bytes = encode_meta_frame(meta)?;
    let tmp_path = dir.join(META_TMP_FILE);
    let final_path = dir.join(META_FILE);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|e| storage_err(format!("open meta tmp: {e}")))?;
        f.write_all(&bytes)
            .map_err(|e| storage_err(format!("write meta tmp: {e}")))?;
        if sync {
            f.sync_all()
                .map_err(|e| storage_err(format!("sync meta tmp: {e}")))?;
        }
    }
    fs::rename(&tmp_path, &final_path).map_err(|e| storage_err(format!("rename meta: {e}")))?;
    if sync && let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// 读取持久化元数据检查点并清理崩溃残留的 `meta.bin.tmp`（不存在返回 `Ok(None)`）。
pub(crate) fn read_meta<C>(dir: &Path) -> Result<Option<MetaSnapshot<C>>, IoError>
where
    C: PaxosTypeConfig,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    let tmp_path = dir.join(META_TMP_FILE);
    if tmp_path.exists() {
        let _ = fs::remove_file(&tmp_path);
    }
    read_meta_readonly(dir)
}

/// 严格只读加载 `meta.bin`（绝不删除或写入任何文件，供离线巡检使用）。
pub(crate) fn read_meta_readonly<C>(dir: &Path) -> Result<Option<MetaSnapshot<C>>, IoError>
where
    C: PaxosTypeConfig,
    NodeIdOf<C>: DeserializeOwned,
    NodeOf<C>: DeserializeOwned,
{
    let path = dir.join(META_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(&path).map_err(|e| storage_err(format!("read meta.bin: {e}")))?;
    decode_meta_frame(&bytes).map(Some)
}
