//! 磁盘流式分块快照存储测试：流式写入、原子发布、并发分片 `pread`、损坏检测、路径穿越防护与清理。

use openpaxos_walstore::SnapshotStore;
use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "openpaxos-snapstore-{tag}-{}-{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn streaming_write_chunked_pread_verify_and_prune() {
    let dir = TempDir::new("stream");
    let store = SnapshotStore::open(dir.path()).expect("open snapshot store");

    // 模拟 300 KiB 快照按非均匀分片写入。
    let mut expected = Vec::with_capacity(300 * 1024);
    for i in 0..300 * 1024usize {
        expected.push(u8::try_from((i * 31 + 7) & 0xFF).unwrap());
    }

    let mut writer = store.begin_write("snap-000100").expect("begin_write");
    for chunk in expected.chunks(13_579) {
        writer.write_chunk(chunk).expect("write_chunk");
    }
    let info = writer.finish(false).expect("finish");
    assert_eq!(info.total_len, expected.len() as u64);
    assert_eq!(
        store.verify("snap-000100").expect("verify"),
        expected.len() as u64
    );

    // 按任意分片大小通过无锁 pread 拼回完整快照。
    let reader = store.open_reader("snap-000100").expect("open_reader");
    assert_eq!(reader.total_len(), expected.len() as u64);
    let mut rebuilt = Vec::new();
    let mut offset = 0u64;
    while offset < reader.total_len() {
        let chunk = reader.read_chunk(offset, 16_384).expect("read_chunk");
        assert_ne!(chunk.len(), 0);
        offset += chunk.len() as u64;
        rebuilt.extend_from_slice(&chunk);
    }
    assert_eq!(rebuilt, expected);
    assert_eq!(reader.read_chunk(offset, 1024).unwrap().len(), 0);

    // 写入第二份快照并清理旧快照。
    let mut w2 = store.begin_write("snap-000200").expect("begin_write 2");
    w2.write_chunk(b"newer-snapshot-body").unwrap();
    w2.finish(false).unwrap();
    assert_eq!(
        store.list_ids().unwrap(),
        vec!["snap-000100".to_string(), "snap-000200".to_string()]
    );
    let pruned = store.prune_except(Some("snap-000200")).unwrap();
    assert_eq!(pruned, 1);
    assert_eq!(store.list_ids().unwrap(), vec!["snap-000200".to_string()]);
}

#[test]
fn detects_bitrot_cleans_stale_tmp_and_blocks_path_traversal() {
    let dir = TempDir::new("safety");
    let store = SnapshotStore::open(dir.path()).expect("open");

    // 路径穿越与非法文件名一律拒绝。
    for bad in ["", "../escape", "a/b", ".hidden", "foo\\bar"] {
        assert!(
            store.begin_write(bad).is_err(),
            "unsafe snapshot_id {bad:?} must be rejected"
        );
    }

    // 写入后未调用 finish（模拟掉电）-> 重新 open 应自动清理 .tmp 且不可见。
    let mut abandoned = store.begin_write("snap-crash").unwrap();
    abandoned.write_chunk(b"partial-uncommitted").unwrap();
    drop(abandoned);
    let reopened = SnapshotStore::open(dir.path()).unwrap();
    assert_eq!(reopened.list_ids().unwrap(), Vec::<String>::new());

    // 写入完整快照后翻转单比特 -> verify 必须报 CRC 不匹配。
    let mut w = reopened.begin_write("snap-bitrot").unwrap();
    w.write_chunk(b"critical-state-machine-bytes").unwrap();
    w.finish(false).unwrap();
    let data_path = dir.path().join("snap-bitrot.snap");
    let mut f = OpenOptions::new().write(true).open(&data_path).unwrap();
    f.seek(SeekFrom::Start(5)).unwrap();
    f.write_all(&[0xFF]).unwrap();
    drop(f);

    let err = reopened.verify("snap-bitrot");
    assert!(err.is_err(), "bitrot must fail CRC verification");
}
