use crate::{open_store, verify_root_identity};
use crate::watcher::{self, SelfExpectMap};
use hoping_sync_core::hash::{content_hash_from_leaves, digest_from_slice, expected_leaves, hex_digest, leaf_hash, Digest, LEAF_SIZE};
use hoping_sync_core::merge::{ClientIntent, FileMeta};
use hoping_sync_core::rules::{
    checked_join, ensure_parent_dirs, system_time_from_nanos, system_time_to_nanos, validate_relative_path,
};
use hoping_sync_core::store::{
    ClientBatchCommit,
    ClientChangeInput, CommitOutcome, EntryRecord, IngestSpec, PlannedKind, PlannedOp, PrefillLeaf,
    ServerStore, ServerStoreReader,
    KIND_DELETED, KIND_DIR, KIND_FILE,
};
use hoping_sync_net::tls::{accept_tls, server_acceptor};
use hoping_sync_net::FramedStream;
use hoping_sync_proto::*;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

pub const STAGE_DIR_NAME: &str = ".hoping-sync-stage-srv";
const TRASH_DIR_NAME: &str = ".hoping-sync-trash";
const SNAPSHOT_PAGE_SIZE: usize = 1_000;
const MAX_BATCH_OPS: usize = 2_000;
const ORPHAN_INGEST_AGE_SECS: i64 = 24 * 60 * 60;

type SyncFramed = FramedStream<tokio_rustls::TlsStream<TcpStream>>;

pub struct ServerRuntime {
    pub data_dir: PathBuf,
    pub store: Arc<Mutex<ServerStore>>,
    space_locks: std::sync::Mutex<HashMap<i64, Arc<Mutex<()>>>>,
    pub self_expected: Arc<Mutex<SelfExpectMap>>,
    space_signals: std::sync::Mutex<HashMap<i64, Arc<tokio::sync::watch::Sender<u64>>>>,
    watcher_stops: std::sync::Mutex<HashMap<i64, Arc<AtomicBool>>>,
    /// Pooled query-only reader bypassing the store mutex.
    /// `None` for in-memory stores (tests).
    reader: Option<Arc<ServerStoreReader>>,
    next_conn_id: AtomicU64,
    ingest_owners: Mutex<HashMap<String, HashSet<u64>>>,
}

impl ServerRuntime {
    pub fn open(data_dir: &Path) -> Result<Arc<Self>, String> {
        let (_, store) = open_store(data_dir)?;
        let reader = store.reader().map(Arc::new);
        let runtime = Arc::new(Self {
            data_dir: data_dir.to_path_buf(),
            store: Arc::new(Mutex::new(store)),
            space_locks: std::sync::Mutex::new(HashMap::new()),
            self_expected: Arc::new(Mutex::new(SelfExpectMap::default())),
            space_signals: std::sync::Mutex::new(HashMap::new()),
            watcher_stops: std::sync::Mutex::new(HashMap::new()),
            reader,
            next_conn_id: AtomicU64::new(1),
            ingest_owners: Mutex::new(HashMap::new()),
        });
        runtime.recover_pending_batches(None)?;
        runtime.store().prune_file_blocks()?;
        runtime.sweep_orphan_ingest();
        let space_ids: Vec<i64> = runtime.store().list_spaces()?.into_iter().map(|s| s.id).collect();
        for id in space_ids {
            runtime.ensure_space_watcher(id);
        }
        Ok(runtime)
    }

    pub fn store(&self) -> std::sync::MutexGuard<'_, ServerStore> {
        self.store.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Query-only accessor that bypasses the store write mutex.
    /// Returns `None` for in-memory stores; callers must fall back to `store()`.
    pub fn reader(&self) -> Option<Arc<ServerStoreReader>> {
        self.reader.clone()
    }

    pub(crate) fn lock_space_for_watcher(&self, space_id: i64) -> Arc<Mutex<()>> {
        self.space_lock(space_id)
    }

    pub fn ensure_space_watcher(self: &Arc<Self>, space_id: i64) {
        let mut stops = self.watcher_stops.lock().unwrap_or_else(|e| e.into_inner());
        if stops.contains_key(&space_id) {
            return;
        }
        let stop = Arc::new(AtomicBool::new(false));
        stops.insert(space_id, stop.clone());
        watcher::spawn_space_watcher(Arc::downgrade(self), space_id, stop);
    }

    pub(crate) fn signal_commit_for(&self, space_id: i64) {
        let mut map = self.space_signals.lock().unwrap_or_else(|e| e.into_inner());
        let sender = map
            .entry(space_id)
            .or_insert_with(|| Arc::new(tokio::sync::watch::channel(0u64).0))
            .clone();
        drop(map);
        sender.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub(crate) fn subscribe_space_commits(&self, space_id: i64) -> tokio::sync::watch::Receiver<u64> {
        let mut map = self.space_signals.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(space_id)
            .or_insert_with(|| Arc::new(tokio::sync::watch::channel(0u64).0))
            .subscribe()
    }

    fn space_lock(&self, space_id: i64) -> Arc<Mutex<()>> {
        let mut map = self.space_locks.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(space_id).or_insert_with(|| Arc::new(Mutex::new(()))).clone()
    }

    fn alloc_conn_id(&self) -> u64 {
        self.next_conn_id.fetch_add(1, Ordering::Relaxed)
    }

    fn register_ingest_owner(&self, tid: &str, conn_id: u64) {
        let mut map = self.ingest_owners.lock().unwrap_or_else(|e| e.into_inner());
        map.entry(tid.to_string()).or_default().insert(conn_id);
    }

    fn remove_connection_owners(&self, conn_id: u64, tids: &[String]) -> HashSet<String> {
        let mut map = self.ingest_owners.lock().unwrap_or_else(|e| e.into_inner());
        let mut still_owned = HashSet::new();
        for tid in tids {
            if let Some(set) = map.get_mut(tid) {
                set.remove(&conn_id);
                if set.is_empty() {
                    map.remove(tid);
                } else {
                    still_owned.insert(tid.clone());
                }
            }
        }
        still_owned
    }

    fn has_ingest_owners(&self, tid: &str) -> bool {
        let map = self.ingest_owners.lock().unwrap_or_else(|e| e.into_inner());
        map.get(tid).is_some_and(|s| !s.is_empty())
    }

    /// Removes stale `state=0` ingest sessions and abandoned `.part` files older
    /// than 24h that are not owned by any live connection. Crash-safe and
    /// concurrency-guarded by `space_lock` plus owner refcount checks.
    pub fn sweep_orphan_ingest(&self) {
        let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
        let cutoff = now_secs - ORPHAN_INGEST_AGE_SECS;
        let stale = self.store().stale_ingest_sessions(cutoff).unwrap_or_default();
        for info in stale {
            if self.has_ingest_owners(&info.transfer_id) {
                continue;
            }
            let lock = self.space_lock(info.space_id);
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            if self.has_ingest_owners(&info.transfer_id) {
                continue;
            }
            let temp_path = PathBuf::from(&info.temp_path);
            self.store().cleanup_ingest(&info.transfer_id).ok();
            if is_expected_stage_part(&temp_path, &info.transfer_id) {
                let _ = fs::remove_file(&temp_path);
            }
        }

        let spaces = match self.store().list_spaces() {
            Ok(s) => s,
            Err(_) => return,
        };
        for space in spaces {
            let root = match self.space_root_checked(space.id) {
                Ok(r) => r,
                Err(_) => continue,
            };
            let stage = root.join(STAGE_DIR_NAME);
            let entries = match fs::read_dir(&stage) {
                Ok(e) => e,
                Err(_) => continue,
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else { continue };
                let Some(stem) = name.strip_suffix(".part") else { continue };
                if !valid_transfer_id(stem) {
                    continue;
                }
                let Ok(meta) = fs::symlink_metadata(&path) else { continue };
                if !meta.file_type().is_file() || meta.file_type().is_symlink() {
                    continue;
                }
                let age_ok = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .is_some_and(|d| (d.as_secs() as i64) < cutoff);
                if !age_ok {
                    continue;
                }
                if self.has_ingest_owners(stem) {
                    continue;
                }
                let has_session = self.store().ingest_info(stem).ok().flatten().is_some();
                if !has_session {
                    let lock = self.space_lock(space.id);
                    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
                    if !self.has_ingest_owners(stem) && self.store().ingest_info(stem).ok().flatten().is_none() {
                        let _ = fs::remove_file(&path);
                    }
                }
            }
        }
    }

    pub fn issue_token(&self, space_name: &str, device_name: &str) -> Result<String, String> {
        let space_id = self
            .store()
            .space_by_name(space_name)?
            .ok_or_else(|| format!("Space「{space_name}」不存在"))?
            .id;
        self.store().issue_space_token(space_id, device_name)
    }

    pub fn recover_now(&self) -> Result<(), String> {
        self.recover_pending_batches(None)
    }

    fn recover_space(&self, space_id: i64) -> Result<(), String> {
        self.recover_pending_batches(Some(space_id))
    }

    fn recover_pending_batches(&self, only_space: Option<i64>) -> Result<(), String> {
        let journals = self.store().batch_journals()?;
        for (journal_id, json) in journals {
            let batch: RecoveryBatch = serde_json::from_str(&json).map_err(|err| format!("恢复日志 {journal_id} 损坏：{err}"))?;
            if only_space.is_some_and(|s| s != batch.space_id) {
                continue;
            }
            let lock = self.space_lock(batch.space_id);
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            let root = self.space_root_checked(batch.space_id)?;
            let ids: Vec<String> = batch.planned.iter().map(|p| p.op_id.clone()).collect();
            let done = match self.reader() {
                Some(r) => r.processed_results(&batch.client_id, &ids)?,
                None => self.store().processed_results(&batch.client_id, &ids)?,
            };
            let keep: Vec<usize> = (0..batch.planned.len()).filter(|&i| !done.contains_key(&batch.planned[i].op_id)).collect();
            let fs_batch = RecoveryBatch {
                space_id: batch.space_id,
                client_id: batch.client_id.clone(),
                filter_version: batch.filter_version,
                planned: keep.iter().map(|&i| batch.planned[i].clone()).collect(),
                items: keep.iter().map(|&i| batch.items[i].clone()).collect(),
                consumed_transfers: batch.consumed_transfers.clone(),
                trash_subfolder: batch.trash_subfolder.clone(),
            };
            apply_batch_fs(&root, &fs_batch, batch.space_id, &self.self_expected)?;
            let mut store = self.store();
            store.commit_client_batch(&ClientBatchCommit {
                space_id: batch.space_id,
                client_id: &batch.client_id,
                filter_version: batch.filter_version,
                planned: &batch.planned,
                consumed_tids: &batch.consumed_transfers,
                retain_tids: &HashSet::new(),
                journal_id: &journal_id,
            })?;
            drop(store);
            self.signal_commit_for(batch.space_id);
        }
        Ok(())
    }

    fn has_space_journals(&self, space_id: i64) -> Result<bool, String> {
        match self.reader() {
            Some(r) => r.has_space_journals(space_id),
            None => self.store().has_space_journals(space_id),
        }
    }

    pub(crate) fn space_root_checked(&self, space_id: i64) -> Result<PathBuf, String> {
        let space = match self.reader() {
            Some(r) => r.space_by_id(space_id)?,
            None => self.store().space_by_id(space_id)?,
        }.ok_or("Space 不存在")?;
        verify_root_identity(Path::new(&space.root_path), space.root_dev, space.root_ino)
    }
}

impl Drop for ServerRuntime {
    fn drop(&mut self) {
        let stops = self.watcher_stops.get_mut().unwrap_or_else(|e| e.into_inner());
        for flag in stops.values() {
            flag.store(true, Ordering::Relaxed);
        }
    }
}

pub fn stage_dir(root: &Path) -> Result<PathBuf, String> {
    let dir = root.join(STAGE_DIR_NAME);
    match fs::symlink_metadata(&dir) {
        Ok(meta) if meta.is_dir() && !meta.file_type().is_symlink() => (),
        Ok(_) => return Err("服务端暂存目录被非普通目录占用".into()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            fs::create_dir(&dir).map_err(|e| format!("创建暂存目录失败：{e}"))?;
        }
        Err(err) => return Err(err.to_string()),
    }
    Ok(dir)
}

#[derive(Clone, Serialize, Deserialize)]
struct RecoveryItem {
    write_path: String,
    staged_path: Option<String>,
    is_delete: bool,
    mtime_ns: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct RecoveryBatch {
    space_id: i64,
    client_id: String,
    filter_version: u32,
    planned: Vec<PlannedOp>,
    items: Vec<RecoveryItem>,
    consumed_transfers: Vec<String>,
    trash_subfolder: String,
}

fn set_file_mtime(path: &Path, mtime_ns: i64) -> Result<(), String> {
    #[cfg(unix)]
    let file = OpenOptions::new().read(true).open(path).map_err(|err| format!("打开文件设置时间失败 {}：{err}", path.display()))?;
    #[cfg(not(unix))]
    let file = OpenOptions::new().write(true).open(path).map_err(|err| format!("打开文件设置时间失败 {}：{err}", path.display()))?;
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(mtime_ns))).map_err(|err| err.to_string())
}

fn valid_transfer_id(tid: &str) -> bool {
    !tid.is_empty() && tid.len() <= 128 && tid.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn is_expected_stage_part(path: &Path, tid: &str) -> bool {
    valid_transfer_id(tid)
        && path.file_name().and_then(|s| s.to_str()) == Some(format!("{tid}.part").as_str())
        && path.parent().and_then(|p| p.file_name()).and_then(|s| s.to_str()) == Some(STAGE_DIR_NAME)
        && fs::symlink_metadata(path).map(|m| m.is_file() && !m.file_type().is_symlink()).unwrap_or(false)
}

fn write_at_pos(file: &File, mut offset: u64, mut data: &[u8]) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        while !data.is_empty() {
            match file.write_at(data, offset) {
                Ok(0) => return Err("暂存文件位置写入返回 0 字节".into()),
                Ok(n) => {
                    offset += n as u64;
                    data = &data[n..];
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(format!("写入暂存文件失败：{err}")),
            }
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let mut f = file;
        f.seek(SeekFrom::Start(offset)).map_err(|err| format!("定位暂存文件失败：{err}"))?;
        f.write_all(data).map_err(|err| format!("写入暂存文件失败：{err}"))
    }
}

fn buffered_copy(src: &File, dst: &File, len: u64) -> Result<(), String> {
    let mut reader = src;
    let mut writer = dst;
    let mut remaining = len;
    let mut buf = vec![0u8; 4 * 1024 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = reader.read(&mut buf[..want]).map_err(|err| format!("读取源文件失败：{err}"))?;
        if n == 0 {
            return Err("复制过程中源文件提前结束".into());
        }
        writer.write_all(&buf[..n]).map_err(|err| format!("写入克隆文件失败：{err}"))?;
        remaining -= n as u64;
    }
    Ok(())
}

/// Creates an independent-inode copy of `src` at `dst` using copy-on-write clone
/// (macOS `clonefile` / Linux `FICLONE`) when supported, falling back to a large
/// buffered copy via a temporary file + atomic rename. Never uses hard links so
/// setting mtime or replacing the destination never mutates the basis file.
#[cfg(target_os = "macos")]
fn try_cow_clone(src: &Path, tmp: &Path) -> bool {
    let tmp_file = match OpenOptions::new().read(true).write(true).create_new(true).open(tmp) {
        Ok(f) => f,
        Err(_) => return false,
    };
    drop(tmp_file);
    let mut c_src = src.as_os_str().as_encoded_bytes().to_vec();
    c_src.push(0);
    let mut c_dst = tmp.as_os_str().as_encoded_bytes().to_vec();
    c_dst.push(0);
    let rc = unsafe { libc::clonefile(c_src.as_ptr() as *const libc::c_char, c_dst.as_ptr() as *const libc::c_char, 0) };
    if rc != 0 {
        let _ = fs::remove_file(tmp);
        return false;
    }
    true
}

#[cfg(target_os = "linux")]
fn try_cow_clone(src: &Path, tmp: &Path) -> bool {
    use std::os::fd::AsRawFd;
    let dst_file = match OpenOptions::new().read(true).write(true).create(true).truncate(true).open(tmp) {
        Ok(f) => f,
        Err(_) => return false,
    };
    const FICLONE: libc::c_ulong = 0x4004_9409;
    let Ok(src_file) = File::open(src) else { return false };
    let rc = unsafe { libc::ioctl(dst_file.as_raw_fd(), FICLONE, src_file.as_raw_fd()) };
    drop(dst_file);
    if rc != 0 {
        let _ = fs::remove_file(tmp);
        return false;
    }
    true
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn try_cow_clone(_src: &Path, _tmp: &Path) -> bool {
    false
}

fn clone_or_copy_file(src: &Path, dst: &Path) -> Result<(), String> {
    static CLONE_SEQ: AtomicU64 = AtomicU64::new(1);
    let seq = CLONE_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = dst.file_name().and_then(|s| s.to_str()).unwrap_or("stage.part");
    let tmp = dst.with_file_name(format!(".{file_name}.clone-{}-{seq}", std::process::id()));
    let result = (|| -> Result<(), String> {
        let src_file = File::open(src).map_err(|err| format!("打开秒传基础文件失败：{err}"))?;
        let size = src_file.metadata().map_err(|err| err.to_string())?.len();
        if !try_cow_clone(src, &tmp) {
            let dst_file = OpenOptions::new().read(true).write(true).create(true).truncate(true).open(&tmp)
                .map_err(|err| format!("创建复制目标失败：{err}"))?;
            buffered_copy(&src_file, &dst_file, size)?;
        }
        fs::rename(&tmp, dst).map_err(|err| format!("原子替换暂存副本失败：{err}"))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}
fn apply_batch_fs(root: &Path, batch: &RecoveryBatch, space_id: i64, self_map: &Arc<Mutex<SelfExpectMap>>) -> Result<(), String> {
    for p in &batch.planned {
        if let PlannedKind::PutEntry { value, .. } = &p.kind {
            if value.kind == KIND_DIR {
                ensure_parent_dirs(root, &p.path)?;
                let dir = checked_join(root, &p.path)?;
                if !dir.exists() {
                    fs::create_dir(&dir).map_err(|err| err.to_string())?;
                }
            }
        }
    }
    for item in &batch.items {
        if let Some(src) = &item.staged_path {
            let src_path = Path::new(src);
            let target = ensure_parent_dirs(root, &item.write_path)?;
            if src_path.is_file() {
                set_file_mtime(src_path, item.mtime_ns)?;
                watcher::expect_present(self_map, space_id, &item.write_path, src_path, item.mtime_ns);
                fs::rename(src_path, &target).map_err(|err| format!("原子写入 {} 失败：{err}", item.write_path))?;
            } else if !target.is_file() {
                return Err(format!("暂存源与目标都不存在：{}", item.write_path));
            }
        }
    }
    for item in &batch.items {
        if item.is_delete {
            let live = checked_join(root, &item.write_path)?;
            if live.exists() {
                watcher::expect_absent(self_map, space_id, &item.write_path);
                let trash_root = root.join(TRASH_DIR_NAME);
                match fs::symlink_metadata(&trash_root) {
                    Ok(meta) if !meta.is_dir() || meta.file_type().is_symlink() => return Err("回收目录不是普通目录".into()),
                    Ok(_) => (),
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => fs::create_dir(&trash_root).map_err(|e| e.to_string())?,
                    Err(err) => return Err(err.to_string()),
                }
                let trash_dest = trash_root.join(&batch.trash_subfolder).join(&item.write_path);
                if let Some(parent) = trash_dest.parent() {
                    fs::create_dir_all(parent).map_err(|err| err.to_string())?;
                }
                fs::rename(&live, &trash_dest).map_err(|err| format!("移入回收目录失败 {}：{err}", item.write_path))?;
            }
        }
    }
    Ok(())
}

pub async fn serve_tcp(runtime: Arc<ServerRuntime>, listener: TcpListener, mut shutdown: watch::Receiver<bool>) -> Result<SocketAddr, String> {
    let addr = listener.local_addr().map_err(|err| err.to_string())?;
    let acceptor = server_acceptor(&runtime.data_dir)?;
    let mut tasks = JoinSet::new();
    let weak_runtime = Arc::downgrade(&runtime);
    let mut maintenance_shutdown = shutdown.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(3600));
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Some(rt) = weak_runtime.upgrade() {
                        tokio::task::spawn_blocking(move || rt.sweep_orphan_ingest());
                    }
                }
                _ = maintenance_shutdown.changed() => break,
            }
        }
    });
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let (socket, _) = accepted.map_err(|err| err.to_string())?;
                socket.set_nodelay(true).ok();
                let acceptor = acceptor.clone();
                let runtime = runtime.clone();
                tasks.spawn(async move {
                    if let Ok(tls) = accept_tls(&acceptor, socket).await {
                        let _ = handle_connection(tls, runtime).await;
                    }
                });
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
    tasks.shutdown().await;
    Ok(addr)
}

fn err_envelope(code: ErrorCode, message: impl Into<String>) -> ServerEnvelope {
    ServerEnvelope {
        payload: Some(ServerPayload::Error(ErrorReply {
            code: code as u32,
            message: message.into(),
            retry_after_ms: 1_000,
        })),
    }
}

async fn send_msg(framed: &mut SyncFramed, env: &ServerEnvelope) -> Result<(), String> {
    framed.send(env).await.map_err(|err| err.to_string())
}

async fn send_msg_no_flush(framed: &mut SyncFramed, env: &ServerEnvelope) -> Result<(), String> {
    framed.send_no_flush(env).await.map_err(|err| err.to_string())
}

async fn recv_msg(framed: &mut SyncFramed) -> Result<Option<ClientEnvelope>, String> {
    framed.recv().await.map_err(|err| err.to_string())
}

fn entry_to_proto(entry: &EntryRecord) -> EntryMeta {
    EntryMeta {
        path: entry.path.clone(),
        kind: entry.kind as u32,
        size: entry.size.max(0) as u64,
        mtime_ns: entry.mtime_ns,
        content_hash: entry.content_hash.map(|h| h.to_vec()).unwrap_or_default(),
        entry_rev: entry.entry_rev,
    }
}

fn opt_digest(bytes: &[u8]) -> Result<Option<Digest>, String> {
    if bytes.is_empty() { Ok(None) } else { digest_from_slice(bytes).map(Some) }
}

struct ConnectionOwnerGuard {
    runtime: Arc<ServerRuntime>,
    conn_id: u64,
    owned_tids: Arc<Mutex<HashSet<String>>>,
}

impl Drop for ConnectionOwnerGuard {
    fn drop(&mut self) {
        let tids: Vec<String> = self.owned_tids.lock().unwrap_or_else(|e| e.into_inner()).iter().cloned().collect();
        self.runtime.remove_connection_owners(self.conn_id, &tids);
    }
}

async fn handle_connection(stream: tokio_rustls::TlsStream<TcpStream>, runtime: Arc<ServerRuntime>) -> Result<(), String> {
    let conn_id = runtime.alloc_conn_id();
    let owned_tids = Arc::new(Mutex::new(HashSet::new()));
    let _owner_guard = ConnectionOwnerGuard { runtime: runtime.clone(), conn_id, owned_tids: owned_tids.clone() };
    let mut framed = FramedStream::with_max_frame(stream, MAX_STREAM_FRAME);
    let first = recv_msg(&mut framed).await?.ok_or("客户端未发送 Hello 即断开")?;
    let ClientPayload::Hello(hello) = first.payload.ok_or("空握手消息")? else {
        return Err("首条消息必须为 Hello".into());
    };
    let space_result = { runtime.store().space_by_name(&hello.space_name)? };
    let space = match space_result {
        Some(s) => s,
        None => {
            send_msg(&mut framed, &err_envelope(ErrorCode::PermissionDenied, "Space 不存在")).await?;
            return Ok(());
        }
    };
    let Some(identity) = (match runtime.reader() {
        Some(r) => r.authenticate_token(&hello.auth_token, space.id)?,
        None => runtime.store().authenticate_token(&hello.auth_token, space.id)?,
    }) else {
        send_msg(&mut framed, &err_envelope(ErrorCode::AuthFailed, "令牌无效、已被吊销或不属于该 Space")).await?;
        return Ok(());
    };
    let Ok((major, minor)) = negotiate(
        VersionRange { min_major: hello.min_major, max_major: hello.max_major, max_minor: hello.max_minor },
        VersionRange::current(),
    ) else {
        send_msg(&mut framed, &err_envelope(ErrorCode::VersionIncompatible, "协议主版本不兼容")).await?;
        return Ok(());
    };
    let canonical_root = runtime.space_root_checked(space.id)?;
    runtime.ensure_space_watcher(space.id);
    let welcome = Welcome {
        major,
        minor,
        space_id: space.id,
        head_rev: space.head_rev,
        filter_version: space.filter_version,
        max_frame: MAX_STREAM_FRAME as u32,
        capabilities: 0,
        root_identity: format!("{}:{}", space.root_dev, space.root_ino),
        filter_json: space.filter_json.clone(),
        client_id: identity.client_id.clone(),
    };
    send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::Welcome(welcome)) }).await?;

    while let Some(env) = recv_msg(&mut framed).await? {
        let Some(payload) = env.payload else { continue };
        match payload {
            ClientPayload::PrepareUploads(req) => {
                let rt = runtime.clone();
                let root = canonical_root.clone();
                let owned_for_call = owned_tids.clone();
                let prep_result = tokio::task::spawn_blocking(move || {
                    handle_prepare_uploads(&rt, &root, space.id, conn_id, &owned_for_call, req)
                })
                .await
                .map_err(|err| format!("准备上传任务异常：{err}"))?;
                match prep_result {
                    Ok(msg) => {
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::PreparedUploads(msg)) }).await?;
                        match recv_upload_stream(&mut framed, &runtime, space.id, conn_id).await {
                            Ok(finished) => {
                                send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::UploadsFinished(finished)) }).await?;
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    Err(err) => {
                        let _ = send_msg(&mut framed, &err_envelope(ErrorCode::SourceChanged, err)).await;
                        break;
                    }
                }
            }
            ClientPayload::ClientBatch(mut batch) => {
                // Long-poll wait stays on the async task so it never occupies a worker or blocking thread.
                if batch.wait_ms > 0 && batch.ops.is_empty() {
                    let mut rx = runtime.subscribe_space_commits(space.id);
                    let head_now = match runtime.reader() {
                        Some(r) => r.space_by_id(space.id)?.map_or(0, |s| s.head_rev),
                        None => runtime.store().space_by_id(space.id)?.map_or(0, |s| s.head_rev),
                    };
                    if head_now <= batch.client_cursor {
                        let wait = std::time::Duration::from_millis(u64::from(batch.wait_ms.min(25_000)));
                        let client_closed = tokio::select! {
                            _ = tokio::time::timeout(wait, rx.changed()) => false,
                            incoming = framed.recv::<ClientEnvelope>() => {
                                match incoming {
                                    Ok(None) | Err(_) => true,
                                    // Never silently swallow a pipelined request: fail explicitly so
                                    // client reconnects cleanly rather than losing its request frame.
                                    Ok(Some(_)) => true,
                                }
                            }
                        };
                        if client_closed {
                            return Err("长轮询期间客户端连接已断开或发送了非预期请求".into());
                        }
                    }
                }
                batch.wait_ms = 0;
                let rt = runtime.clone();
                let root = canonical_root.clone();
                let cid = identity.client_id.clone();
                let device = identity.device_name.clone();
                let result = tokio::task::spawn_blocking(move || {
                    handle_client_batch_sync(&rt, &root, space.id, &cid, &device, batch, conn_id)
                })
                .await
                .map_err(|err| format!("批次提交任务异常：{err}"))?;
                match result {
                    Ok(msg) => send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::ClientBatchResult(msg)) }).await?,
                    Err(err) => send_msg(&mut framed, &err_envelope(ErrorCode::BatchStale, err)).await?,
                }
            }
            ClientPayload::GetSnapshot(_) => {
                let (head_rev, entries) = match runtime.reader() {
                    Some(r) => r.snapshot_entries(space.id)?,
                    None => runtime.store().snapshot_entries(space.id)?,
                };
                let space_now = match runtime.reader() {
                    Some(r) => r.space_by_id(space.id)?,
                    None => runtime.store().space_by_id(space.id)?,
                }.ok_or("Space 不存在")?;
                if entries.is_empty() {
                    send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::SnapshotPage(SnapshotPage {
                        entries: Vec::new(), done: true, head_rev, filter_version: space_now.filter_version, filter_json: space_now.filter_json,
                    })) }).await?;
                } else {
                    let total = entries.len();
                    for (page_idx, chunk) in entries.chunks(SNAPSHOT_PAGE_SIZE).enumerate() {
                        let done = (page_idx + 1) * SNAPSHOT_PAGE_SIZE >= total;
                        let items: Vec<EntryMeta> = chunk.iter().map(entry_to_proto).collect();
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::SnapshotPage(SnapshotPage {
                            entries: items, done, head_rev, filter_version: space_now.filter_version, filter_json: space_now.filter_json.clone(),
                        })) }).await?;
                    }
                }
            }
            ClientPayload::DownloadFiles(req) => {
                if let Err(err) = handle_download_files(&mut framed, &canonical_root, req).await {
                    let _ = send_msg(&mut framed, &err_envelope(ErrorCode::SourceChanged, err)).await;
                    break;
                }
            }
            _ => {
                let _ = send_msg(&mut framed, &err_envelope(ErrorCode::InvalidFrame, "当前状态收到不支持的请求")).await;
                break;
            }
        }
    }
    Ok(())
}

const DELTA_MIN_SIZE: u64 = 4 * 1024 * 1024;

fn parse_leaf_hashes(bytes: &[u8], size: u64) -> Result<Vec<Digest>, String> {
    if !bytes.len().is_multiple_of(32) || bytes.len() / 32 != expected_leaves(size) as usize {
        return Err("上传块哈希清单长度与文件大小不符".into());
    }
    bytes.as_chunks::<32>().0.iter().map(|b| digest_from_slice(b)).collect()
}

fn load_basis_blocks(runtime: &ServerRuntime, basis_path: &Path, size: u64, expected_hash: Digest) -> Result<Option<Vec<Digest>>, String> {
    let cached_blocks = runtime.store().cached_block_hashes(expected_hash, size)?;
    if let Some(cached) = cached_blocks {
        if content_hash_from_leaves(size, &cached)? == expected_hash {
            return Ok(Some(cached));
        }
    }
    let mut file = File::open(basis_path).map_err(|err| err.to_string())?;
    let before = file.metadata().map_err(|err| err.to_string())?;
    if before.len() != size || !before.is_file() {
        return Ok(None);
    }
    let before_mtime = system_time_to_nanos(before.modified().map_err(|err| err.to_string())?);
    let mut leaves = Vec::with_capacity(expected_leaves(size) as usize);
    let mut buf = vec![0u8; LEAF_SIZE as usize];
    let mut left = size;
    while left > 0 {
        let want = left.min(LEAF_SIZE) as usize;
        file.read_exact(&mut buf[..want]).map_err(|err| err.to_string())?;
        leaves.push(leaf_hash(&buf[..want]));
        left -= want as u64;
    }
    if size == 0 {
        leaves.push(leaf_hash(&[]));
    }
    let after = file.metadata().map_err(|err| err.to_string())?;
    let after_mtime = system_time_to_nanos(after.modified().map_err(|err| err.to_string())?);
    if after.len() != size || after_mtime != before_mtime {
        return Ok(None);
    }
    if content_hash_from_leaves(size, &leaves)? != expected_hash {
        return Ok(None);
    }
    runtime.store().save_block_hashes(expected_hash, size, &leaves)?;
    Ok(Some(leaves))
}

/// Copies selected block indices from one basis file handle to the sparse staging
/// file, hashing the actual bytes written so prefilled DB leaf hashes can never
/// diverge from staged content. Offsets are identical in basis and target files.
fn verified_copy_leaves(
    basis_path: &Path,
    temp_path: &Path,
    target_size: u64,
    expected_leaves: &[Digest],
    indices: &[u64],
) -> Result<Vec<PrefillLeaf>, String> {
    if indices.is_empty() {
        return Ok(Vec::new());
    }
    let mut src = File::open(basis_path).map_err(|err| err.to_string())?;
    let mut dst = OpenOptions::new().read(true).write(true).open(temp_path).map_err(|err| err.to_string())?;
    dst.set_len(target_size).map_err(|err| err.to_string())?;
    let mut records = Vec::with_capacity(indices.len());
    let mut buf = vec![0u8; LEAF_SIZE as usize];
    for &idx in indices {
        let offset = idx * LEAF_SIZE;
        let len = LEAF_SIZE.min(target_size.saturating_sub(offset));
        if len == 0 {
            continue;
        }
        src.seek(SeekFrom::Start(offset)).map_err(|err| err.to_string())?;
        src.read_exact(&mut buf[..len as usize]).map_err(|err| err.to_string())?;
        let actual = leaf_hash(&buf[..len as usize]);
        let expected = expected_leaves.get(idx as usize).copied();
        if expected != Some(actual) {
            return Err("基础文件在准备期间发生变化".into());
        }
        dst.seek(SeekFrom::Start(offset)).map_err(|err| err.to_string())?;
        dst.write_all(&buf[..len as usize]).map_err(|err| err.to_string())?;
        records.push(PrefillLeaf { offset, len, hash: actual });
    }
    Ok(records)
}

fn flatten_ranges(ranges: Vec<(u64, u64)>) -> Vec<u64> {
    let mut flat = Vec::with_capacity(ranges.len() * 2);
    for (s, e) in ranges {
        flat.push(s);
        flat.push(e);
    }
    flat
}

fn handle_prepare_uploads(
    runtime: &ServerRuntime,
    root: &Path,
    space_id: i64,
    conn_id: u64,
    conn_owned_tids: &Arc<Mutex<HashSet<String>>>,
    req: PrepareUploadsRequest,
) -> Result<PreparedUploads, String> {
    if req.items.len() > MAX_BATCH_OPS {
        return Err("单批准备上传文件数超过上限".into());
    }
    // Serialize prepare/prefill against concurrent ClientBatch commits on this
    // Space so basis files cannot be replaced mid-clone. Held inside spawn_blocking.
    let space_lock = runtime.space_lock(space_id);
    let _space_guard = space_lock.lock().unwrap_or_else(|e| e.into_inner());
    let staging = stage_dir(root)?;
    let mut out: Vec<Option<PreparedItem>> = vec![None; req.items.len()];
    let mut specs = Vec::new();
    let mut spec_slots = Vec::new();

    {
        let store = runtime.store();
        for (slot, item) in req.items.iter().enumerate() {
            validate_relative_path(&item.path)?;
            let hash = digest_from_slice(&item.content_hash)?;
            if !valid_transfer_id(&item.transfer_id) {
                return Err("transfer_id 格式非法".into());
            }
            let live_entry = store.entry_at(space_id, &item.path)?;
            if let Some(live) = live_entry {
                if live.kind == KIND_FILE && live.size >= 0 && live.size as u64 == item.size && live.content_hash == Some(hash) {
                    out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: Vec::new(), skip_upload: true });
                    continue;
                }
            }
            let temp_path = staging.join(format!("{}.part", item.transfer_id));
            specs.push(IngestSpec {
                transfer_id: item.transfer_id.clone(),
                space_id,
                target_path: item.path.clone(),
                expected_size: item.size,
                expected_hash: hash,
                mtime_ns: item.mtime_ns,
                temp_path: temp_path.to_string_lossy().into_owned(),
            });
            spec_slots.push(slot);
        }
        drop(store);
    }

    // Single transaction creates all ingest sessions instead of one per file.
    runtime.store().open_ingest_batch(&specs)?;

    // Ensure sparse staging files exist with correct length and register connection owners.
    for spec in &specs {
        {
            let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&spec.temp_path).map_err(|err| err.to_string())?;
            if file.metadata().map_err(|err| err.to_string())?.len() != spec.expected_size {
                file.set_len(spec.expected_size).map_err(|err| err.to_string())?;
            }
        }
        runtime.register_ingest_owner(&spec.transfer_id, conn_id);
        conn_owned_tids.lock().unwrap_or_else(|e| e.into_inner()).insert(spec.transfer_id.clone());
    }

    for (&slot, spec) in spec_slots.iter().zip(&specs) {
        let item = &req.items[slot];
        let hash = spec.expected_hash;
        let fresh = match runtime.reader() {
            Some(r) => r.ingest_info(&item.transfer_id)?,
            None => runtime.store().ingest_info(&item.transfer_id)?,
        }.is_some_and(|info| info.received_bytes == 0);

        // 1) Whole-file cross-path dedup ("instant upload"): server already stores identical content elsewhere.
        //    Materialize via CoW clone / buffered copy (no per-leaf DB rows!) and record one full range.
        if fresh {
            let other = match runtime.reader() {
                Some(r) => r.find_live_file_by_hash(space_id, item.size, hash)?,
                None => runtime.store().find_live_file_by_hash(space_id, item.size, hash)?,
            };
            if let Some(other) = other {
                if other.path != item.path {
                    let basis_abs = checked_join(root, &other.path)?;
                    if basis_abs.is_file() {
                        let temp_path = PathBuf::from(&spec.temp_path);
                        if clone_or_copy_file(&basis_abs, &temp_path).is_ok() && runtime.store().mark_ingest_full_range(&item.transfer_id).is_ok() {
                            out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: Vec::new(), skip_upload: false });
                            continue;
                        }
                    }
                }
            }
        }

        // 2) Same-offset 1 MiB block delta for large files against current target file on server.
        if fresh && item.size >= DELTA_MIN_SIZE && !item.block_hashes.is_empty() {
            let new_leaves = parse_leaf_hashes(&item.block_hashes, item.size)?;
            if content_hash_from_leaves(item.size, &new_leaves)? != hash {
                return Err("块哈希清单与文件总摘要不一致".into());
            }
            let basis_entry = runtime.store().entry_at(space_id, &item.path)?;
            if let Some(basis) = basis_entry {
                if basis.kind == KIND_FILE && basis.size > 0 {
                    if let Some(basis_hash) = basis.content_hash {
                        let basis_abs = checked_join(root, &item.path)?;
                        if basis_abs.is_file() {
                            let basis_blocks = load_basis_blocks(runtime, &basis_abs, basis.size as u64, basis_hash)?;
                            if let Some(basis_blocks) = basis_blocks {
                                let shared = basis_blocks.len().min(new_leaves.len());
                                let indices: Vec<u64> = (0..shared).filter(|&i| basis_blocks[i] == new_leaves[i]).map(|i| i as u64).collect();
                                if !indices.is_empty() {
                                    if let Ok(records) = verified_copy_leaves(&basis_abs, &PathBuf::from(&spec.temp_path), item.size, &new_leaves, &indices) {
                                        if runtime.store().prefill_ingest_leaves(&item.transfer_id, &records).is_ok() {
                                            let missing = match runtime.reader() {
                                                Some(r) => r.missing_ingest_ranges(&item.transfer_id)?,
                                                None => runtime.store().missing_ingest_ranges(&item.transfer_id)?,
                                            };
                                            out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: flatten_ranges(missing), skip_upload: false });
                                            continue;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        let missing = match runtime.reader() {
            Some(r) => r.missing_ingest_ranges(&item.transfer_id)?,
            None => runtime.store().missing_ingest_ranges(&item.transfer_id)?,
        };
        out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: flatten_ranges(missing), skip_upload: false });
    }

    Ok(PreparedUploads { items: out.into_iter().flatten().collect() })
}

async fn recv_upload_stream(framed: &mut SyncFramed, runtime: &ServerRuntime, space_id: i64, conn_id: u64) -> Result<UploadsFinished, String> {
    const FLUSH_BYTES: u64 = 32 * 1024 * 1024;
    const GLOBAL_FLUSH_BYTES: u64 = 128 * 1024 * 1024;
    // Cache opened file handles and expected sizes for this connection's session
    // so each 1 MiB chunk does not reopen SQLite + `.part` from scratch.
    let mut open_files: HashMap<String, (File, u64)> = HashMap::new();
    let mut pending: HashMap<String, Vec<hoping_sync_core::store::IngestLeafItem>> = HashMap::new();
    let mut pending_bytes: HashMap<String, u64> = HashMap::new();
    let mut global_pending_bytes: u64 = 0;

    loop {
        let env = recv_msg(framed).await?.ok_or("上传流中途断开")?;
        match env.payload {
            Some(ClientPayload::UploadChunk(chunk)) => {
                if chunk.data.is_empty() {
                    continue;
                }
                if !open_files.contains_key(&chunk.transfer_id) {
                    let info = match runtime.reader() {
                        Some(r) => r.ingest_info(&chunk.transfer_id)?,
                        None => runtime.store().ingest_info(&chunk.transfer_id)?,
                    }.ok_or("上传会话不存在")?;
                    if info.space_id != space_id {
                        return Err("上传会话不属于当前 Space".into());
                    }
                    {
                        let owners = runtime.ingest_owners.lock().unwrap_or_else(|e| e.into_inner());
                        let allowed = owners.get(&chunk.transfer_id).is_some_and(|set| set.contains(&conn_id));
                        if !allowed {
                            return Err("上传会话未在当前连接注册 PrepareUploads".into());
                        }
                    }
                    let file = OpenOptions::new().read(true).write(true).open(&info.temp_path).map_err(|err| err.to_string())?;
                    open_files.insert(chunk.transfer_id.clone(), (file, info.expected_size));
                }
                let chunk_len = chunk.data.len() as u64;
                let end = chunk.offset.checked_add(chunk_len).ok_or("块偏移溢出")?;
                {
                    let (file, expected_size) = open_files.get(&chunk.transfer_id).unwrap();
                    if end > *expected_size {
                        return Err("上传块超出文件声明大小".into());
                    }
                    // File write strictly precedes SQLite batch commit.
                    write_at_pos(file, chunk.offset, &chunk.data)?;
                }
                let lhash = leaf_hash(&chunk.data);
                let tid = chunk.transfer_id.clone();
                pending.entry(tid.clone()).or_default().push((chunk.offset, chunk_len, lhash));
                *pending_bytes.entry(tid.clone()).or_insert(0) += chunk_len;
                global_pending_bytes += chunk_len;
                if pending_bytes.get(&tid).copied().unwrap_or(0) >= FLUSH_BYTES || global_pending_bytes >= GLOBAL_FLUSH_BYTES {
                    let drained: Vec<hoping_sync_core::store::IngestLeafBatch> = pending.drain().collect();
                    pending_bytes.clear();
                    global_pending_bytes = 0;
                    runtime.store().record_ingest_leaf_batches_multi(&drained)?;
                }
            }
            Some(ClientPayload::FinishUploads(req)) => {
                // Close cached handles before sync_all in finish_one_upload.
                for tid in &req.transfer_ids {
                    open_files.remove(tid);
                }
                drop(open_files);
                if !pending.is_empty() {
                    let drained: Vec<hoping_sync_core::store::IngestLeafBatch> = pending.drain().collect();
                    runtime.store().record_ingest_leaf_batches_multi(&drained)?;
                }
                pending_bytes.clear();
                let mut results = Vec::with_capacity(req.transfer_ids.len());
                // Parallelize fsync + hashing in blocking threads in bounded waves of 16.
                for wave in req.transfer_ids.chunks(16) {
                    let mut handles = Vec::with_capacity(wave.len());
                    for tid in wave {
                        let rt = runtime.store.clone();
                        let reader = runtime.reader();
                        let space_id_c = space_id;
                        let tid_c = tid.clone();
                        handles.push((tid.clone(), tokio::task::spawn_blocking(move || {
                            finish_one_upload_via(&rt, reader.as_deref(), space_id_c, &tid_c)
                        })));
                    }
                    for (tid, handle) in handles {
                        match handle.await.map_err(|e| format!("上传收尾任务异常：{e}"))? {
                            Ok(()) => results.push(UploadResult { transfer_id: tid, ok: true, error: String::new() }),
                            Err(err) => {
                                // A failed finish must not leave a "complete" range table with
                                // corrupt content, or the next PrepareUploads would return
                                // missing_ranges=[] and loop forever. Detach this connection's
                                // ownership first, then clean session + `.part` only when no
                                // OTHER active connection still owns the session.
                                runtime.remove_connection_owners(conn_id, std::slice::from_ref(&tid));
                                if !runtime.has_ingest_owners(&tid) {
                                    if let Ok(Some(info)) = match runtime.reader() {
                                        Some(r) => r.ingest_info(&tid),
                                        None => runtime.store().ingest_info(&tid),
                                    } {
                                        if is_expected_stage_part(Path::new(&info.temp_path), &tid) {
                                            let _ = fs::remove_file(&info.temp_path);
                                        }
                                    }
                                    let _ = runtime.store().cleanup_ingest(&tid);
                                }
                                results.push(UploadResult { transfer_id: tid, ok: false, error: err });
                            }
                        }
                    }
                }
                return Ok(UploadsFinished { results });
            }
            _ => return Err("上传阶段收到非上传数据帧".into()),
        }
    }
}

fn hash_staged_file_leaves(path: &Path, expected_size: u64) -> Result<(Digest, Vec<Digest>), String> {
    let mut file = File::open(path).map_err(|err| err.to_string())?;
    let mut leaves = Vec::new();
    let mut buf = vec![0u8; LEAF_SIZE as usize];
    let mut left = expected_size;
    while left > 0 {
        let want = left.min(LEAF_SIZE) as usize;
        file.read_exact(&mut buf[..want]).map_err(|err| err.to_string())?;
        leaves.push(leaf_hash(&buf[..want]));
        left -= want as u64;
    }
    if expected_size == 0 {
        leaves.push(leaf_hash(&[]));
    }
    let hash = content_hash_from_leaves(expected_size, &leaves)?;
    Ok((hash, leaves))
}

fn finish_one_upload_via(
    store_arc: &Arc<Mutex<ServerStore>>,
    reader: Option<&ServerStoreReader>,
    space_id: i64,
    tid: &str,
) -> Result<(), String> {
    let info = match reader {
        Some(r) => r.ingest_info(tid)?,
        None => store_arc.lock().unwrap_or_else(|e| e.into_inner()).ingest_info(tid)?,
    }.ok_or("上传会话不存在")?;
    if info.space_id != space_id {
        return Err("上传会话不属于当前 Space".into());
    }
    let missing = match reader {
        Some(r) => r.missing_ingest_ranges(tid)?,
        None => store_arc.lock().unwrap_or_else(|e| e.into_inner()).missing_ingest_ranges(tid)?,
    };
    if !missing.is_empty() {
        return Err("仍有未上传的字节区间".into());
    }
    let path = Path::new(&info.temp_path);
    if !path.is_file() {
        return Err("暂存文件不存在".into());
    }
    let file = File::open(path).map_err(|err| err.to_string())?;
    if file.metadata().map_err(|err| err.to_string())?.len() != info.expected_size {
        return Err("暂存文件尺寸不匹配".into());
    }
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(info.mtime_ns))).map_err(|err| err.to_string())?;
    file.sync_all().map_err(|err| err.to_string())?;
    drop(file);

    let cached_leaves = store_arc.lock().unwrap_or_else(|e| e.into_inner()).ingest_leaf_hashes_if_complete(tid)?;
    let (computed, leaves_for_cache) = match cached_leaves {
        Some(leaves) => {
            let h = content_hash_from_leaves(info.expected_size, &leaves)?;
            (h, leaves)
        }
        None => hash_staged_file_leaves(path, info.expected_size)?,
    };
    if computed != info.expected_hash {
        return Err("暂存内容摘要与声明不符".into());
    }
    store_arc
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .complete_ingest_with_cache(tid, info.expected_size, &leaves_for_cache)
}

fn handle_client_batch_sync(
    runtime: &ServerRuntime,
    root: &Path,
    session_space_id: i64,
    client_id: &str,
    device_name: &str,
    batch: ClientBatch,
    conn_id: u64,
) -> Result<ClientBatchResult, String> {
    if batch.ops.len() > MAX_BATCH_OPS {
        return Err("单批操作数超过上限".into());
    }
    if runtime.has_space_journals(session_space_id)? {
        runtime.recover_space(session_space_id)?;
    }
    let space_lock = runtime.space_lock(session_space_id);
    let _guard = space_lock.lock().unwrap_or_else(|e| e.into_inner());

    let (space_id, planned, batch_id, consumed_transfers, recovery_batch, cached_results) = {
        let store = runtime.store();
        let space = store.space_by_id(session_space_id)?.ok_or("Space 不存在")?;
        if space.filter_version != batch.filter_version {
            return Ok(ClientBatchResult {
                ack: None,
                events: Vec::new(),
                head_rev: space.head_rev,
                need_snapshot: true,
                filter_version: space.filter_version,
                filter_json: space.filter_json,
            });
        }
        let space_id = space.id;
        let all_ids: Vec<String> = batch.ops.iter().map(|op| op.op_id.clone()).collect();
        let cached_results = store.processed_results(client_id, &all_ids)?;
        let mut inputs = Vec::with_capacity(batch.ops.len());
        for op in &batch.ops {
            if cached_results.contains_key(&op.op_id) {
                continue;
            }
            let base_hash = opt_digest(&op.base_hash)?;
            let intent = match op.op {
                op_kind::PUT => ClientIntent::Put(FileMeta { size: op.size, mtime_ns: op.mtime_ns, hash: digest_from_slice(&op.content_hash)? }),
                op_kind::MKDIR => ClientIntent::Mkdir,
                op_kind::REMOVE => ClientIntent::Remove,
                _ => return Err("未知 ClientOp 类型".into()),
            };
            inputs.push(ClientChangeInput { op_id: op.op_id.clone(), path: op.path.clone(), base_kind: op.base_kind, base_size: op.base_size, base_hash, intent });
        }
        let planned = store.plan_client_batch(space_id, batch.filter_version, device_name, &inputs)?;
        let mut transfer_by_op = HashMap::new();
        for op in &batch.ops {
            transfer_by_op.insert(op.op_id.clone(), op.transfer_id.clone());
        }
        let mut items = Vec::with_capacity(planned.len());
        let mut consumed = Vec::new();
        for p in &planned {
            let mut staged = None;
            let mut is_delete = false;
            let mut mtime_ns = 0i64;
            match &p.kind {
                PlannedKind::PutEntry { value, .. } if value.kind == KIND_FILE => {
                    let tid = transfer_by_op.get(&p.op_id).cloned().unwrap_or_default();
                    let info = store.ingest_info(&tid)?.ok_or_else(|| format!("操作缺少已上传暂存内容：{}", p.request_path))?;
                    if info.space_id != space_id || info.state != 1 || info.expected_hash != value.hash.unwrap_or_default() || !Path::new(&info.temp_path).is_file() {
                        return Err(format!("暂存内容未通过校验：{}", p.request_path));
                    }
                    staged = Some(info.temp_path);
                    mtime_ns = value.mtime_ns;
                    consumed.push(tid);
                }
                PlannedKind::PutEntry { value, .. } if value.kind == KIND_DELETED => {
                    is_delete = true;
                }
                _ => {}
            }
            items.push(RecoveryItem {
                write_path: p.path.clone(),
                staged_path: staged,
                is_delete,
                mtime_ns,
            });
        }
        let mut hash_input = Vec::new();
        hash_input.extend_from_slice(client_id.as_bytes());
        for op_id in planned.iter().map(|p| p.op_id.clone()) {
            hash_input.extend_from_slice(op_id.as_bytes());
            hash_input.push(0);
        }
        let batch_id = format!("b-{}", &hex_digest(blake3::hash(&hash_input).as_bytes())[..24]);
        if !planned.is_empty() {
            let rb = RecoveryBatch {
                space_id,
                client_id: client_id.to_string(),
                filter_version: batch.filter_version,
                planned: planned.clone(),
                items,
                consumed_transfers: consumed.clone(),
                trash_subfolder: batch_id.clone(),
            };
            store.save_batch_journal(&batch_id, space_id, &serde_json::to_string(&rb).map_err(|err| err.to_string())?)?;
            (space_id, planned, batch_id, consumed, Some(rb), cached_results)
        } else {
            (space_id, planned, batch_id, consumed, None, cached_results)
        }
    };

    let outcome: CommitOutcome = if let Some(rb) = &recovery_batch {
        apply_batch_fs(root, rb, space_id, &runtime.self_expected)?;
        // Detach this connection from consumed ingest ownership; if another live
        // connection still shares a legacy transfer_id, retain its DB session.
        let owned_vec: Vec<String> = consumed_transfers.clone();
        let retain_tids = runtime.remove_connection_owners(conn_id, &owned_vec);
        let mut store = runtime.store();
        let committed = store.commit_client_batch(&ClientBatchCommit {
            space_id,
            client_id,
            filter_version: batch.filter_version,
            planned: &planned,
            consumed_tids: &consumed_transfers,
            retain_tids: &retain_tids,
            journal_id: &batch_id,
        })?;
        drop(store);
        runtime.signal_commit_for(space_id);
        committed
    } else {
        let head_rev = runtime.store().space_by_id(space_id)?.map_or(0, |s| s.head_rev);
        CommitOutcome { head_rev, results: Vec::new() }
    };

    let (ack_items, events, head_rev, need_snapshot, filter_version, filter_json) = {
        let store = runtime.store();
        let space_now = store.space_by_id(space_id)?.ok_or("Space 不存在")?;
        let fresh_by_op: HashMap<&str, (&PlannedOp, &hoping_sync_core::store::OpResult)> = planned
            .iter()
            .zip(outcome.results.iter())
            .map(|(p, r)| (p.op_id.as_str(), (p, r)))
            .collect();
        let mut lookup_paths = Vec::new();
        for op in &batch.ops {
            lookup_paths.push(op.path.clone());
        }
        for (p, r) in planned.iter().zip(outcome.results.iter()) {
            lookup_paths.push(p.path.clone());
            lookup_paths.push(r.detail_path.clone());
        }
        for r in cached_results.values() {
            lookup_paths.push(r.detail_path.clone());
        }
        lookup_paths.sort();
        lookup_paths.dedup();
        let entries_map = store.entries_at_many(space_id, &lookup_paths)?;
        let mut ack_items = Vec::with_capacity(batch.ops.len());
        for op in &batch.ops {
            let (r, detail_path): (&hoping_sync_core::store::OpResult, String) =
                if let Some((p, r)) = fresh_by_op.get(op.op_id.as_str()).copied() {
                    (r, p.path.clone())
                } else if let Some(r) = cached_results.get(&op.op_id) {
                    (r, r.detail_path.clone())
                } else {
                    continue;
                };
            let current = entries_map.get(&detail_path);
            let server_original = entries_map.get(&op.path);
            ack_items.push(AckItem {
                op_id: r.op_id.clone(),
                outcome: r.outcome.clone(),
                server_entry_rev: current.as_ref().map_or(r.entry_rev, |e| e.entry_rev),
                detail_path,
                entry: current.map(entry_to_proto),
                request_path: op.path.clone(),
                server_entry: server_original.map(entry_to_proto),
            });
        }
        let span = space_now.head_rev - batch.client_cursor;
        let need_snapshot = batch.client_cursor > space_now.head_rev || batch.client_cursor < 0 || span > 50_000;
        let events = if need_snapshot || space_now.head_rev <= batch.client_cursor {
            Vec::new()
        } else {
            store.changes_since(space_id, batch.client_cursor, 50_001)?
                .into_iter()
                .map(|c| EventOp {
                    rev: c.rev,
                    kind: c.event_kind,
                    entry: Some(entry_to_proto(&c.entry)),
                    path: c.path,
                    filter_version: c.filter_version,
                    origin_client: c.origin_client,
                    origin_device: c.origin_device,
                })
                .collect()
        };
        (ack_items, events, space_now.head_rev, need_snapshot, space_now.filter_version, space_now.filter_json)
    };

    Ok(ClientBatchResult {
        ack: Some(AckBatch { head_rev, items: ack_items }),
        events,
        head_rev,
        need_snapshot,
        filter_version,
        filter_json,
    })
}

async fn handle_download_files(framed: &mut SyncFramed, root: &Path, req: DownloadFilesRequest) -> Result<(), String> {
    let mut sources = Vec::with_capacity(req.items.len());
    for item in &req.items {
        let path = checked_join(root, &item.path)?;
        let file = File::open(&path).map_err(|err| format!("打开下载文件失败 {}：{err}", item.path))?;
        let meta = file.metadata().map_err(|err| err.to_string())?;
        if !meta.is_file() {
            return Err(format!("下载目标不是普通文件：{}", item.path));
        }
        sources.push((item, file, meta));
    }
    for (index, (item, mut file, meta)) in sources.into_iter().enumerate() {
        let index = index as u32;
        let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
        send_msg_no_flush(framed, &ServerEnvelope { payload: Some(ServerPayload::DownloadFileStart(DownloadFileStart {
            index, path: item.path.clone(), size: meta.len(), mtime_ns, content_hash: item.expected_hash.clone(),
        })) }).await?;
        let mut offset = 0u64;
        let mut buf = vec![0u8; LEAF_SIZE as usize];
        loop {
            let count = file.read(&mut buf).map_err(|err| err.to_string())?;
            if count == 0 {
                break;
            }
            send_msg_no_flush(framed, &ServerEnvelope { payload: Some(ServerPayload::DownloadChunk(DownloadChunk {
                index, offset, data: buf[..count].to_vec(),
            })) }).await?;
            offset += count as u64;
        }
        // DownloadFileEnd flushes the whole file's buffered frames to the wire.
        send_msg(framed, &ServerEnvelope { payload: Some(ServerPayload::DownloadFileEnd(DownloadFileEnd {
            index, content_hash: item.expected_hash.clone(),
        })) }).await?;
    }
    Ok(())
}
