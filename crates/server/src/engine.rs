use bytes::Bytes;
use crate::{open_store, verify_root_identity};
use crate::watcher::{self, SelfExpectMap};
use hoping_sync_core::file_io::{clone_or_copy_file, read_at_pos, write_at_pos};
use hoping_sync_core::hash::{content_hash_from_leaves, digest_from_slice, expected_leaves, hash_file_leaves_parallel, hex_digest, leaf_hash, Digest, LEAF_SIZE};
use hoping_sync_core::merge::{ClientIntent, FileMeta};
use hoping_sync_core::rules::{
    checked_join, ensure_parent_dirs, path_norm, system_time_from_nanos, system_time_to_nanos, validate_relative_path,
};
use hoping_sync_core::store::{
    ClientBatchCommit,
    ClientChangeInput, EntryRecord, IngestPrefill, IngestReady, IngestSpec, PlannedKind, PlannedOp, PrefillLeaf, RetentionStats,
    ChangeRecord, ServerStore, ServerStoreReader, SpaceRecord,
    KIND_DELETED, KIND_DIR, KIND_FILE,
};
use hoping_sync_net::tls::{accept_tls, server_acceptor};
use hoping_sync_net::FramedStream;
use hoping_sync_proto::*;
use prost::Message;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

mod download;
mod ingest;
use ingest::{IngestWriter, SharedUpload};

pub const STAGE_DIR_NAME: &str = ".hoping-sync-stage-srv";
const TRASH_DIR_NAME: &str = ".hoping-sync-trash";
/// Retention for pruned change-log events and processed-operation records.
/// 30 days; processed ops are what stops a reconnecting client from replaying an
/// old operation, so this must stay far longer than any realistic offline time.
const CHANGE_LOG_RETENTION_SECS: i64 = 30 * 86_400;
/// Events / records removed per transaction while pruning, so a large backlog
/// never holds the write lock for long.
const PRUNE_BATCH: usize = 5_000;
const PRUNE_BATCH_PAUSE: std::time::Duration = std::time::Duration::from_micros(500);
const EVENTS_PAGE_BYTE_BUDGET: usize = 2_500_000;
const TRASH_PRUNE_BATCHES_PER_PASS: usize = 200;
const SNAPSHOT_PAGE_SIZE: usize = 1_000;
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
    uploads: Mutex<HashMap<u64, Arc<SharedUpload>>>,
    disk_slots: Arc<tokio::sync::Semaphore>,
    ingest_owners: Mutex<HashMap<String, HashSet<u64>>>,
    /// Capability bits announced in `Welcome`; tests lower it to emulate older servers.
    advertised_caps: AtomicU64,
}

impl ServerRuntime {
    /// Overrides the capability bits announced in `Welcome`.
    pub fn set_advertised_capabilities(&self, caps: u64) {
        self.advertised_caps.store(caps, Ordering::Relaxed);
    }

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
            uploads: Mutex::default(),
            disk_slots: Arc::new(tokio::sync::Semaphore::new(16)),
            ingest_owners: Mutex::new(HashMap::new()),
            advertised_caps: AtomicU64::new(SYNC_CAPABILITIES),
        });
        runtime.recover_pending_batches(None)?;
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

    async fn disk<T: Send + 'static>(&self, job: impl FnOnce() -> Result<T, String> + Send + 'static) -> Result<T, String> {
        let permit = self.disk_slots.clone().acquire_owned().await.map_err(|err| err.to_string())?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            job()
        }).await.map_err(|err| format!("磁盘任务异常：{err}"))?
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
    /// Runs one retention pass over every space: prunes expired change-log events
    /// and processed-operation records, and removes trash batches older than the
    /// space's `tombstone_ttl_secs`. Each step is idempotent and crash-safe: the
    /// database work is split into small transactions and the trash removal only
    /// deletes files that are already unlinked from the live tree.
    pub fn run_retention_pass(&self) -> Result<(), String> {
        const MAX_BATCHES: usize = 200;
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
        let spaces = self.store().list_spaces()?;
        for space in &spaces {
            let keep_from = now - CHANGE_LOG_RETENTION_SECS;
            // Drain in short transactions, releasing the write lock between batches.
            // A space that fails (e.g. removed meanwhile) is logged and skipped so
            // the other spaces are still pruned in this pass.
            for _ in 0..MAX_BATCHES {
                let result = self.store().prune_changes(space.id, keep_from, PRUNE_BATCH);
                match result {
                    Ok(deleted) if deleted >= PRUNE_BATCH => std::thread::sleep(PRUNE_BATCH_PAUSE),
                    Ok(_) => break,
                    Err(err) => {
                        eprintln!("保留期清理失败（Space {}）：{err}", space.name);
                        break;
                    }
                }
            }
            let lock = self.space_lock(space.id);
            let mut after = String::new();
            loop {
                let next = {
                    let _guard = lock.lock().unwrap_or_else(|err| err.into_inner());
                    self.store().prune_tombstones_batch(space.id, &after, PRUNE_BATCH)
                };
                match next {
                    Ok(Some(path)) => {
                        after = path;
                        std::thread::sleep(PRUNE_BATCH_PAUSE);
                    }
                    Ok(None) => break,
                    Err(err) => {
                        eprintln!("墓碑清理失败（Space {}）：{err}", space.name);
                        break;
                    }
                }
            }
        }
        if let Err(err) = self.prune_block_cache() {
            eprintln!("孤立块缓存清理失败：{err}");
        }
        for _ in 0..MAX_BATCHES {
            // Log and move on rather than aborting the pass: the trash stage below
            // is independent and still needs to run this hour.
            let deleted = match self.store().prune_processed_ops(now - CHANGE_LOG_RETENTION_SECS, PRUNE_BATCH) {
                Ok(deleted) => deleted,
                Err(err) => {
                    eprintln!("保留期清理失败（已处理操作记录）：{err}");
                    break;
                }
            };
            if deleted < PRUNE_BATCH {
                break;
            }
            std::thread::sleep(PRUNE_BATCH_PAUSE);
        }
        for space in &spaces {
            let root = match self.space_root_checked(space.id) {
                Ok(root) => root,
                Err(err) => {
                    eprintln!("保留期清理跳过 Space {}：{err}", space.name);
                    continue;
                }
            };
            let ttl = space.tombstone_ttl_secs.max(0);
            if ttl == 0 {
                continue;
            }
            let lock = self.space_lock(space.id);
            let result = {
                let _guard = lock.lock().unwrap_or_else(|err| err.into_inner());
                if self.has_space_journals(space.id)? {
                    continue;
                }
                detach_expired_trash(&root, now - ttl, TRASH_PRUNE_BATCHES_PER_PASS)
            };
            match result.and_then(remove_detached_trash) {
                // Hit the per-pass bound: more expired batches remain for the next pass.
                Ok(TRASH_PRUNE_BATCHES_PER_PASS) => eprintln!("回收目录仍有未清理完的过期批次，下一轮继续（{}）", space.name),
                Ok(_) => {}
                Err(err) => eprintln!("回收目录清理失败（{}）：{err}", space.name),
            }
        }
        Ok(())
    }

    fn prune_block_cache(&self) -> Result<(), String> {
        let live = match self.reader() {
            Some(reader) => reader.live_file_hashes()?,
            None => self.store().live_file_hashes()?,
        };
        let mut after = None;
        loop {
            after = self.store().prune_file_blocks_batch(after, &live, PRUNE_BATCH)?;
            if after.is_none() {
                return Ok(());
            }
            std::thread::sleep(PRUNE_BATCH_PAUSE);
        }
    }

    /// Change-log size and retention boundary of the first space, for tests and
    /// diagnostics of the retention pass.
    pub fn retention_stats(&self) -> Result<RetentionStats, String> {
        self.store().retention_stats()
    }

    /// Test-only: backdates every change-log event by 90 days so the next
    /// retention pass sees them as expired.
    #[doc(hidden)]
    pub fn age_all_changes_for_test(&self) -> Result<(), String> {
        self.store().age_all_changes_for_test()
    }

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

    fn recover_space_locked(&self, space_id: i64) -> Result<(), String> {
        let journals = self.store().batch_journals_for_space(space_id)?;
        for (journal_id, json) in journals {
            let batch: RecoveryBatch = serde_json::from_str(&json).map_err(|err| format!("恢复日志 {journal_id} 损坏：{err}"))?;
            if batch.space_id == space_id {
                self.recover_batch_locked(&journal_id, &batch)?;
            }
        }
        Ok(())
    }

    fn recover_pending_batches(&self, only_space: Option<i64>) -> Result<(), String> {
        let journals = match only_space {
            Some(space_id) => self.store().batch_journals_for_space(space_id)?,
            None => self.store().batch_journals()?,
        };
        for (journal_id, json) in journals {
            let batch: RecoveryBatch = serde_json::from_str(&json).map_err(|err| format!("恢复日志 {journal_id} 损坏：{err}"))?;
            if only_space.is_some_and(|s| s != batch.space_id) {
                continue;
            }
            let lock = self.space_lock(batch.space_id);
            let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
            self.recover_batch_locked(&journal_id, &batch)?;
        }
        Ok(())
    }

    /// Caller must hold `space_lock` for `batch.space_id` (Rust mutexes are not reentrant).
    fn recover_batch_locked(&self, journal_id: &str, batch: &RecoveryBatch) -> Result<(), String> {
        let root = self.space_root_checked(batch.space_id)?;
        let (done, filter_version) = {
            let store = self.store();
            let ids: Vec<String> = batch.planned.iter().map(|p| p.op_id.clone()).collect();
            let done = store.processed_results(&batch.client_id, &ids)?;
            let filter_version = store
                .space_by_id(batch.space_id)?
                .ok_or("Space 不存在")?
                .filter_version;
            (done, filter_version)
        };

        // Only replay items that have not already been committed. Legacy journals can
        // contain duplicate paths/op_ids (e.g. mixed spaces from one client) whose
        // original `expected_entry_rev` can never all pass CAS together; keep FS replay
        // ordered and make sure the commit list has at most one write per target path.
        let mut keep: Vec<usize> = Vec::new();
        let mut seen_op_ids: HashSet<&str> = HashSet::new();
        for (i, p) in batch.planned.iter().enumerate() {
            let Some(item) = batch.items.get(i) else { break };
            if done.contains_key(&p.op_id) || !seen_op_ids.insert(p.op_id.as_str()) {
                continue;
            }
            if let PlannedKind::PutEntry { value, .. } = &p.kind {
                if value.kind == KIND_FILE {
                    let src_available = item.staged_path.as_ref().is_some_and(|src| Path::new(src).is_file());
                    let target_available = checked_join(&root, &item.write_path).map(|t| t.is_file()).unwrap_or(false);
                    if !src_available && !target_available {
                        // Staged bytes are gone and target was never written. Leave the
                        // op out of `processed_ops` and drop its ingest session below so
                        // the client cleanly re-uploads it on its next batch.
                        continue;
                    }
                }
            }
            keep.push(i);
        }
        let fs_batch = RecoveryBatch {
            space_id: batch.space_id,
            client_id: batch.client_id.clone(),
            filter_version,
            planned: keep.iter().map(|&i| batch.planned[i].clone()).collect(),
            items: keep.iter().map(|&i| batch.items[i].clone()).collect(),
            consumed_transfers: batch.consumed_transfers.clone(),
            trash_subfolder: batch.trash_subfolder.clone(),
        };
        apply_batch_fs(&root, &fs_batch, batch.space_id, &self.self_expected)?;

        let mut commit_planned = fs_batch.planned.clone();
        let mut last_pos_by_path: HashMap<String, usize> = HashMap::new();
        let mut last_pos_by_live_norm: HashMap<String, usize> = HashMap::new();
        for (idx, p) in commit_planned.iter().enumerate() {
            if let PlannedKind::PutEntry { value, .. } = &p.kind {
                last_pos_by_path.insert(p.path.clone(), idx);
                if value.kind != KIND_DELETED {
                    last_pos_by_live_norm.insert(path_norm(&p.path), idx);
                }
            }
        }
        {
            let store = self.store();
            for (idx, p) in commit_planned.iter_mut().enumerate() {
                if let PlannedKind::PutEntry { value, .. } = &p.kind {
                    let norm_clash = value.kind != KIND_DELETED
                        && last_pos_by_live_norm.get(&path_norm(&p.path)).copied() != Some(idx);
                    if last_pos_by_path.get(&p.path).copied() != Some(idx) || norm_clash {
                        p.kind = PlannedKind::Noop { outcome: "already_converged".into() };
                    } else {
                        // Re-anchor CAS to current state under space_lock: external
                        // watcher or another client may have touched the path after the
                        // original batch crashed mid-commit.
                        p.expected_entry_rev = store.entry_at(batch.space_id, &p.path)?.map(|e| e.entry_rev);
                    }
                }
            }
        }

        let mut store = self.store();
        store.commit_client_batch(&ClientBatchCommit {
            space_id: batch.space_id,
            client_id: &batch.client_id,
            filter_version,
            planned: &commit_planned,
            consumed_tids: &batch.consumed_transfers,
            retain_tids: &HashSet::new(),
            journal_id,
        })?;
        drop(store);
        self.signal_commit_for(batch.space_id);
        Ok(())
    }

    pub(crate) fn has_space_journals(&self, space_id: i64) -> Result<bool, String> {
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

fn ensure_directory(path: &Path) -> Result<(), String> {
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && fs::symlink_metadata(path).is_ok_and(|meta| meta.is_dir()) => Ok(()),
        Err(err) => Err(format!("无法创建目录 {}：{err}", path.display())),
    }
}

fn apply_batch_fs(root: &Path, batch: &RecoveryBatch, space_id: i64, self_map: &Arc<Mutex<SelfExpectMap>>) -> Result<(), String> {
    for p in &batch.planned {
        if let PlannedKind::PutEntry { value, .. } = &p.kind {
            if value.kind == KIND_DIR {
                let dir = ensure_parent_dirs(root, &p.path)?;
                ensure_directory(&dir)?;
            }
        }
    }
    for item in &batch.items {
        if let Some(src) = &item.staged_path {
            let src_path = Path::new(src);
            let target = ensure_parent_dirs(root, &item.write_path)?;
            if let Some(meta) = fs::symlink_metadata(src_path).ok().filter(|meta| meta.is_file()) {
                set_file_mtime(src_path, item.mtime_ns)?;
                watcher::expect_present(self_map, space_id, &item.write_path, &meta, item.mtime_ns);
                fs::rename(src_path, &target).map_err(|err| format!("原子写入 {} 失败：{err}", item.write_path))?;
            } else if !target.is_file() {
                return Err(format!("暂存源与目标都不存在：{}", item.write_path));
            }
        }
    }
    let mut trash_batch = None;
    for item in &batch.items {
        if item.is_delete {
            let live = checked_join(root, &item.write_path)?;
            if live.exists() {
                watcher::expect_absent(self_map, space_id, &item.write_path);
                if trash_batch.is_none() {
                    let trash_root = root.join(TRASH_DIR_NAME);
                    ensure_directory(&trash_root)?;
                    let batch_dir = ensure_parent_dirs(&trash_root, &batch.trash_subfolder)?;
                    ensure_directory(&batch_dir)?;
                    trash_batch = Some(batch_dir);
                }
                let trash_dest = ensure_parent_dirs(trash_batch.as_ref().unwrap(), &item.write_path)?;
                fs::rename(&live, &trash_dest).map_err(|err| format!("移入回收目录失败 {}：{err}", item.write_path))?;
            }
        }
    }
    Ok(())
}

/// Removes trash batch directories of `root` deleted before `cutoff`.
///
/// A batch is dated by ITS OWN directory mtime, which the server writes when it
/// creates the directory to move deleted files in — i.e. the moment of the
/// deletion. File mtimes inside are deliberately not used:
/// - files moved into the trash keep the mtime of their content, so a file that
///   was unchanged for months and deleted today must not count as months old;
/// - that mtime comes from the client, and sync preserves it as is, so a file
///   from a machine with a wrong clock can be dated years ahead. Letting it
///   decide would keep such a batch forever.
///
/// A batch with no regular file is dated the same way. The caller holds the
/// space's commit lock, and so do the commit and recovery paths that move files
/// into the trash, so an empty batch cannot be a deletion in progress; it is
/// what a crash between "create directory" and "move file" leaves behind.
///
/// Symbolic links are never followed: a link is skipped rather than used as a
/// deletion target. At most `max_batches` expired batches are removed per call.
fn detach_expired_trash(root: &Path, cutoff: i64, max_batches: usize) -> Result<Vec<PathBuf>, String> {
    if max_batches == 0 { return Ok(Vec::new()); }
    let trash_root = root.join(TRASH_DIR_NAME);
    let meta = match fs::symlink_metadata(&trash_root) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(err.to_string()),
    };
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err("回收目录不是普通目录".into());
    }
    let mut stale = HashSet::new();
    for entry in fs::read_dir(&trash_root).map_err(|err| err.to_string())? {
        let entry = entry.map_err(|err| err.to_string())?;
        // symlink_metadata: a link in place of a batch directory is left alone.
        let meta = fs::symlink_metadata(entry.path()).map_err(|err| err.to_string())?;
        if !meta.is_dir() || meta.file_type().is_symlink() {
            continue;
        }
        let deleted_at = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_secs() as i64);
        let name = entry.file_name();
        if name.as_encoded_bytes().starts_with(b".deleting-") {
            stale.insert(entry.path());
        } else if deleted_at < cutoff {
            let mut detached = std::ffi::OsString::from(".deleting-");
            detached.push(name);
            let target = trash_root.join(detached);
            if fs::symlink_metadata(&target).is_ok() {
                continue;
            }
            fs::rename(entry.path(), &target).map_err(|err| err.to_string())?;
            stale.insert(target);
        }
        if stale.len() >= max_batches {
            break;
        }
    }
    Ok(stale.into_iter().collect())
}

fn remove_detached_trash(stale: Vec<PathBuf>) -> Result<usize, String> {
    let removed = stale.len();
    for dir in stale {
        match fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(format!("删除过期回收批次失败 {}：{err}", dir.display())),
        }
    }
    Ok(removed)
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
                        tokio::task::spawn_blocking(move || {
                            rt.sweep_orphan_ingest();
                            if let Err(err) = rt.run_retention_pass() {
                                eprintln!("保留期清理失败：{err}");
                            }
                        });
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
                let keepalive = socket2::TcpKeepalive::new().with_time(std::time::Duration::from_secs(60));
                #[cfg(any(target_os = "linux", target_os = "macos", windows))]
                let keepalive = keepalive.with_interval(std::time::Duration::from_secs(15));
                let _ = socket2::SockRef::from(&socket).set_tcp_keepalive(&keepalive);
                let acceptor = acceptor.clone();
                let runtime = runtime.clone();
                tasks.spawn(async move {
                    if let Ok(tls) = accept_tls(&acceptor, socket).await {
                        if let Err(err) = handle_connection(tls, runtime).await {
                            log_connection_error(&err);
                        }
                    }
                });
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
    tasks.shutdown().await;
    Ok(addr)
}


#[cfg(test)]
mod connection_log_tests {
    #[test]
    fn transport_closes_are_filtered_but_protocol_errors_kept() {
        assert!(super::is_routine_disconnect("peer closed connection without sending TLS close_notify"));
        assert!(super::is_routine_disconnect("Broken pipe (os error 32)"));
        assert!(super::is_routine_disconnect("上传流中途断开"));
        assert!(!super::is_routine_disconnect("上传块超出文件声明大小"));
        assert!(!super::is_routine_disconnect("暂存内容摘要与声明不符"));
    }
}

static LAST_CONN_ERR_LOG_SECS: AtomicU64 = AtomicU64::new(0);

fn is_routine_disconnect(err: &str) -> bool {
    ["without sending TLS close_notify", "Broken pipe", "Connection reset by peer", "Connection aborted", "上传流中途断开"]
        .iter().any(|text| err.contains(text))
}

fn log_connection_error(err: &str) {
    if is_routine_disconnect(err) {
        return;
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let last = LAST_CONN_ERR_LOG_SECS.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= 5
        && LAST_CONN_ERR_LOG_SECS.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
    {
        eprintln!("同步连接异常断开：{err}");
    }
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

async fn send_msg<S>(framed: &mut FramedStream<S>, env: &ServerEnvelope) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    framed.send(env).await.map_err(|err| err.to_string())
}

async fn send_msg_no_flush<S>(framed: &mut FramedStream<S>, env: &ServerEnvelope) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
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
        self.runtime.uploads.lock().unwrap_or_else(|err| err.into_inner()).retain(|_, batch| batch.owner != self.conn_id);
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
    let caps = hello.capabilities & runtime.advertised_caps.load(Ordering::Relaxed);
    let welcome = Welcome {
        major,
        minor,
        space_id: space.id,
        head_rev: space.head_rev,
        filter_version: space.filter_version,
        max_frame: MAX_STREAM_FRAME as u32,
        capabilities: caps,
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
                    Ok((mut msg, specs)) => {
                        let batch = Arc::new(SharedUpload {
                            owner: conn_id, client: identity.client_id.clone(), space: space.id,
                            specs: specs.into_iter().map(|spec| (spec.transfer_id.clone(), spec)).collect(),
                        });
                        if caps & CAP_PARALLEL_UPLOAD != 0 {
                            msg.upload_id = runtime.alloc_conn_id();
                            runtime.uploads.lock().unwrap_or_else(|err| err.into_inner()).insert(msg.upload_id, batch.clone());
                        }
                        let upload_id = msg.upload_id;
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::PreparedUploads(msg)) }).await?;
                        let finished = recv_upload_stream(&mut framed, &runtime, batch, conn_id, upload_id).await?;
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::UploadsFinished(finished)) }).await?;
                    }
                    Err(err) => {
                        let _ = send_msg(&mut framed, &err_envelope(ErrorCode::SourceChanged, err)).await;
                        break;
                    }
                }
            }
            ClientPayload::JoinUpload(join) if caps & CAP_PARALLEL_UPLOAD != 0 => {
                let batch = runtime.uploads.lock().unwrap_or_else(|err| err.into_inner())
                    .get(&join.upload_id).filter(|batch| batch.client == identity.client_id && batch.space == space.id)
                    .cloned().ok_or("并行上传批次无效")?;
                let finished = recv_upload_stream(&mut framed, &runtime, batch, conn_id, join.upload_id).await?;
                send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::UploadsFinished(finished)) }).await?;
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
                        tokio::select! {
                            _ = tokio::time::timeout(wait, rx.changed()) => {}
                            _ = framed.read_one_or_eof() => {
                                return Err("长轮询期间客户端连接已断开或发送了非预期请求".into());
                            }
                        }
                    }
                }
                batch.wait_ms = 0;
                let rt = runtime.clone();
                let root = canonical_root.clone();
                let cid = identity.client_id.clone();
                let device = identity.device_name.clone();
                let result = tokio::task::spawn_blocking(move || {
                    let peer = BatchPeer { client_id: &cid, device_name: &device, conn_id, minor };
                    handle_client_batch_sync(&rt, &root, space.id, peer, batch)
                })
                .await
                .map_err(|err| format!("批次提交任务异常：{err}"))?;
                match result {
                    Ok(msg) => {
                        if msg.ack.is_some() {
                            let tids: Vec<_> = owned_tids.lock().unwrap_or_else(|err| err.into_inner()).drain().collect();
                            runtime.remove_connection_owners(conn_id, &tids);
                        }
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::ClientBatchResult(msg)) }).await?;
                    }
                    Err(err) => send_msg(&mut framed, &err_envelope(ErrorCode::BatchStale, err)).await?,
                }
            }
            ClientPayload::GetSnapshot(_) => {
                let worker = runtime.clone();
                let (sender, mut pages) = tokio::sync::mpsc::channel(2);
                let producer = tokio::task::spawn_blocking(move || {
                    let emit = |space: &SpaceRecord, rows: Vec<EntryRecord>, done| {
                        let mut page = SnapshotPage {
                            entries: Vec::with_capacity(rows.len()), done: false, head_rev: space.head_rev,
                            filter_version: space.filter_version, filter_json: space.filter_json.clone(),
                        };
                        let mut size = page.encoded_len() + 32;
                        for row in rows {
                            let entry = entry_to_proto(&row);
                            let bytes = entry.encoded_len() + 6;
                            if size + bytes > MAX_STREAM_FRAME && !page.entries.is_empty() {
                                let next = SnapshotPage {
                                    entries: Vec::new(), done: false, head_rev: space.head_rev,
                                    filter_version: space.filter_version, filter_json: space.filter_json.clone(),
                                };
                                sender.blocking_send(page).map_err(|_| "快照接收端已断开")?;
                                page = next;
                                size = page.encoded_len() + 32;
                            }
                            if size + bytes > MAX_STREAM_FRAME {
                                return Err("单条快照超出帧大小上限".to_string());
                            }
                            size += bytes;
                            page.entries.push(entry);
                        }
                        page.done = done;
                        sender.blocking_send(page).map_err(|_| "快照接收端已断开".to_string())
                    };
                    match worker.reader() {
                        Some(reader) => reader.stream_snapshot(space.id, SNAPSHOT_PAGE_SIZE, emit),
                        None => worker.store().stream_snapshot(space.id, SNAPSHOT_PAGE_SIZE, emit),
                    }
                });
                while let Some(page) = pages.recv().await {
                    send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::SnapshotPage(page)) }).await?;
                }
                producer.await.map_err(|err| format!("快照读取任务异常：{err}"))??;
            }
            ClientPayload::DownloadPack(request) if caps & CAP_ZSTD_SMALL_DOWNLOAD != 0 => {
                let root = canonical_root.clone();
                let pack = runtime.disk(move || download::pack(&root, request)).await?;
                send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::DownloadPack(pack)) }).await?;
            }
            ClientPayload::GetBlocks(item) if caps & CAP_DOWNLOAD_BLOCKS != 0 => {
                let root = canonical_root.clone();
                let worker = runtime.clone();
                let blocks = runtime.disk(move || download::blocks(&worker, &root, space.id, item)).await?;
                send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::Blocks(blocks)) }).await?;
            }
            ClientPayload::DownloadFiles(req) => {
                if let Err(err) = handle_download_files(&mut framed, &runtime, &canonical_root, req).await {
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

fn load_basis_blocks(runtime: &ServerRuntime, basis_path: &Path, source: Option<&File>, size: u64, expected_hash: Digest) -> Result<Option<Vec<Digest>>, String> {
    let cached_blocks = match runtime.reader() {
        Some(reader) => reader.cached_block_hashes(expected_hash, size)?,
        None => runtime.store().cached_block_hashes(expected_hash, size)?,
    };
    if let Some(cached) = cached_blocks {
        if content_hash_from_leaves(size, &cached)? == expected_hash {
            return Ok(Some(cached));
        }
    }
    let opened;
    let file = match source {
        Some(source) => source,
        None => {
            opened = File::open(basis_path).map_err(|err| err.to_string())?;
            &opened
        }
    };
    let before = file.metadata().map_err(|err| err.to_string())?;
    if before.len() != size || !before.is_file() {
        return Ok(None);
    }
    let before_mtime = system_time_to_nanos(before.modified().map_err(|err| err.to_string())?);
    let leaves = hash_file_leaves_parallel(file, size)?;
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
    source: &File,
    target: &File,
    target_size: u64,
    expected: &[Digest],
    basis: &[Digest],
    buffer: &mut Vec<u8>,
) -> Result<Vec<PrefillLeaf>, String> {
    const RUN_LEAVES: usize = 4;
    let shared = basis.len().min(expected.len());
    let mut records = Vec::new();
    let mut index = 0;
    while index < shared {
        if basis[index] != expected[index] {
            index += 1;
            continue;
        }
        let start = index;
        while index < shared && index - start < RUN_LEAVES && basis[index] == expected[index] {
            index += 1;
        }
        let offset = start as u64 * LEAF_SIZE;
        let length = ((index as u64 * LEAF_SIZE).min(target_size) - offset) as usize;
        if buffer.len() < length {
            buffer.resize(length, 0);
        }
        read_at_pos(source, offset, &mut buffer[..length])?;
        for (pos, bytes) in buffer[..length].chunks(LEAF_SIZE as usize).enumerate() {
            let hash = leaf_hash(bytes);
            if hash != expected[start + pos] {
                return Err("基础文件在准备期间发生变化".into());
            }
            records.push(PrefillLeaf { offset: offset + pos as u64 * LEAF_SIZE, len: bytes.len() as u64, hash });
        }
        write_at_pos(target, offset, &buffer[..length])?;
    }
    Ok(records)
}

fn prepare_upload_copy(
    runtime: &ServerRuntime, root: &Path, spec: &IngestSpec, item: &PrepareItem,
    basis: Option<&EntryRecord>, fresh: bool, buffer: &mut Vec<u8>,
) -> Result<Option<IngestPrefill>, String> {
    let temp = Path::new(&spec.temp_path);
    if fresh && item.size > 0 {
        let other = match runtime.reader() {
            Some(reader) => reader.find_live_file_by_hash(spec.space_id, item.size, spec.expected_hash)?,
            None => runtime.store().find_live_file_by_hash(spec.space_id, item.size, spec.expected_hash)?,
        };
        if let Some(other) = other.filter(|other| other.path != item.path) {
            let path = checked_join(root, &other.path)?;
            if path.is_file() && clone_or_copy_file(&path, temp).is_ok()
                && fs::metadata(temp).is_ok_and(|meta| meta.len() == item.size) {
                return Ok(Some(IngestPrefill { basis_path: other.path, basis_rev: other.entry_rev, leaves: None }));
            }
        }
    }
    let target = OpenOptions::new().write(true).create(true).truncate(false).open(temp).map_err(|err| err.to_string())?;
    if target.metadata().map_err(|err| err.to_string())?.len() != spec.expected_size {
        target.set_len(spec.expected_size).map_err(|err| err.to_string())?;
    }
    if !fresh || item.size < DELTA_MIN_SIZE || item.block_hashes.is_empty() {
        return Ok(None);
    }
    let expected = parse_leaf_hashes(&item.block_hashes, item.size)?;
    if content_hash_from_leaves(item.size, &expected)? != spec.expected_hash {
        return Err("块哈希清单与文件总摘要不一致".into());
    }
    let Some(basis) = basis.filter(|entry| entry.kind == KIND_FILE && entry.size > 0) else { return Ok(None) };
    let Some(hash) = basis.content_hash else { return Ok(None) };
    let path = checked_join(root, &basis.path)?;
    let Ok(source) = File::open(&path) else { return Ok(None) };
    let Ok(Some(blocks)) = load_basis_blocks(runtime, &path, Some(&source), basis.size as u64, hash) else { return Ok(None) };
    let Ok(leaves) = verified_copy_leaves(&source, &target, item.size, &expected, &blocks, buffer) else { return Ok(None) };
    Ok((!leaves.is_empty()).then(|| IngestPrefill {
        basis_path: basis.path.clone(), basis_rev: basis.entry_rev, leaves: Some(leaves),
    }))
}

fn flatten_ranges(ranges: Vec<(u64, u64)>) -> Vec<u64> {
    let mut flat = Vec::with_capacity(ranges.len() * 2);
    for (s, e) in ranges {
        flat.push(s);
        flat.push(e);
    }
    flat
}

#[cfg(test)]
thread_local! {
    static PREFILL_HOOK: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

fn handle_prepare_uploads(
    runtime: &ServerRuntime,
    root: &Path,
    space_id: i64,
    conn_id: u64,
    conn_owned_tids: &Arc<Mutex<HashSet<String>>>,
    req: PrepareUploadsRequest,
) -> Result<(PreparedUploads, Vec<IngestSpec>), String> {
    if req.items.len() > MAX_BATCH_OPS {
        return Err("单批准备上传文件数超过上限".into());
    }
    let staging = stage_dir(root)?;
    let space_lock = runtime.space_lock(space_id);
    let space_guard = space_lock.lock().unwrap_or_else(|err| err.into_inner());
    let mut out: Vec<Option<PreparedItem>> = vec![None; req.items.len()];
    let mut specs = Vec::new();
    let mut spec_slots = Vec::new();

    let paths: Vec<_> = req.items.iter().map(|item| item.path.clone()).collect();
    let entries = runtime.store().entries_at_many(space_id, &paths)?;
    {
        let mut seen = HashSet::new();
        for (slot, item) in req.items.iter().enumerate() {
            validate_relative_path(&item.path)?;
            let hash = digest_from_slice(&item.content_hash)?;
            if !valid_transfer_id(&item.transfer_id) {
                return Err("transfer_id 格式非法".into());
            }
            if !seen.insert(&item.transfer_id) {
                return Err("批次中存在重复上传标识".into());
            }
            if let Some(live) = entries.get(&item.path) {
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
    }
    let fresh_sessions = runtime.store().prepare_ingest_batch(&specs)?;

    for spec in &specs {
        runtime.register_ingest_owner(&spec.transfer_id, conn_id);
        conn_owned_tids.lock().unwrap_or_else(|err| err.into_inner()).insert(spec.transfer_id.clone());
    }
    drop(space_guard);
    const GROUP_SIZE: usize = 64;
    let mut buffer = Vec::new();
    for ((group, slots), fresh) in specs.chunks(GROUP_SIZE).zip(spec_slots.chunks(GROUP_SIZE)).zip(fresh_sessions.chunks(GROUP_SIZE)) {
        let mut copies = Vec::with_capacity(group.len());
        for ((spec, &slot), &empty) in group.iter().zip(slots).zip(fresh) {
            let item = &req.items[slot];
            copies.push(prepare_upload_copy(runtime, root, spec, item, entries.get(&item.path), empty, &mut buffer)?);
        }
        #[cfg(test)]
        PREFILL_HOOK.with(|hook| {
            if let Some(callback) = hook.take() {
                callback();
            }
        });
        let missing = if copies.iter().all(Option::is_none) && fresh.iter().all(|empty| *empty) {
            group.iter().map(|spec| if spec.expected_size == 0 { Vec::new() } else { vec![(0, spec.expected_size)] }).collect()
        } else {
            let _guard = space_lock.lock().unwrap_or_else(|err| err.into_inner());
            runtime.store().apply_ingest_prefills(space_id, group, &copies)?
        };
        for ((spec, &slot), ranges) in group.iter().zip(slots).zip(missing) {
            out[slot] = Some(PreparedItem { transfer_id: spec.transfer_id.clone(), missing_ranges: flatten_ranges(ranges), skip_upload: false });
        }
    }
    Ok((PreparedUploads { items: out.into_iter().flatten().collect(), upload_id: 0 }, specs))
}

/// Validates a small-file pack header and inflates its payload. Every bound is
/// checked before decompression so a malicious frame cannot force a large
/// allocation: the declared size caps both the buffer and zstd's output.
fn inflate_small_pack(pack: &SmallPackUpload) -> Result<Vec<u8>, String> {
    if pack.codec != "zstd" {
        return Err(format!("不支持的打包压缩格式：{}", pack.codec));
    }
    if pack.entries.is_empty() {
        return Err("打包内容为空".into());
    }
    if pack.uncompressed_size == 0 || pack.uncompressed_size > SMALL_PACK_MAX_UNCOMPRESSED {
        return Err("打包解压尺寸超出允许范围".into());
    }
    if pack.payload.is_empty() {
        return Err("打包压缩数据为空".into());
    }
    let mut covered: Vec<(u64, u64)> = Vec::with_capacity(pack.entries.len());
    for entry in &pack.entries {
        if entry.size == 0 || entry.size > SMALL_PACK_MAX_FILE {
            return Err(format!("打包项 {} 的大小不满足小文件条件", entry.path));
        }
        let end = entry.offset.checked_add(entry.size).ok_or("打包项偏移溢出")?;
        if end > pack.uncompressed_size {
            return Err(format!("打包项 {} 超出声明的解压尺寸", entry.path));
        }
        covered.push((entry.offset, end));
    }
    covered.sort_unstable();
    if covered.windows(2).any(|w| w[0].1 > w[1].0) {
        return Err("打包项数据区间重叠".into());
    }
    zstd::bulk::decompress(&pack.payload, pack.uncompressed_size as usize)
        .map_err(|err| format!("打包数据解压失败：{err}"))
}

async fn recv_upload_stream(
    framed: &mut SyncFramed, runtime: &Arc<ServerRuntime>, batch: Arc<SharedUpload>, conn_id: u64, upload_id: u64,
) -> Result<UploadsFinished, String> {
    let space_id = batch.space;
    let mut writer = IngestWriter::default();
    let disk_slots = runtime.disk_slots.clone();
    loop {
        let frame = recv_msg(framed).await?.and_then(|env| env.payload).ok_or("上传流中途断开")?;
        match frame {
            ClientPayload::FinishUploads(req) => {
                let worker = runtime.clone();
                runtime.disk(move || writer.finish(&worker)).await?;
                if batch.owner != conn_id {
                    if !req.transfer_ids.is_empty() {
                        return Err("辅助流只能确认区间写入".into());
                    }
                    return Ok(UploadsFinished::default());
                }
                if upload_id != 0 {
                    runtime.uploads.lock().unwrap_or_else(|err| err.into_inner()).remove(&upload_id);
                }
                if Arc::strong_count(&batch) != 1 || req.transfer_ids.len() > batch.specs.len()
                    || req.transfer_ids.iter().any(|tid| !batch.specs.contains_key(tid)) {
                    return Err("上传批次仍在写入或包含未注册文件".into());
                }
                // Verify + fsync the files of the batch concurrently, at most
                // FINISH_CONCURRENCY at a time. Each file keeps its own `sync_all`, so
                // per-file durability is unchanged. Unlike the previous fixed waves of
                // 16, a slot frees up as soon as one file finishes instead of the whole
                // wave waiting for its slowest member.
                const FINISH_CONCURRENCY: usize = 16;
                // Overall deadline for verifying one batch. Beyond it the remaining
                // files are left unverified and the client retries them later.
                const FINISH_VERIFY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
                let gate = Arc::new(tokio::sync::Semaphore::new(FINISH_CONCURRENCY));
                type FinishOut = Result<(String, u64, Vec<Digest>), (String, String)>;
                let mut handles: Vec<tokio::task::JoinHandle<FinishOut>> = Vec::with_capacity(req.transfer_ids.len());
                for tid in &req.transfer_ids {
                    let permit_fut = gate.clone().acquire_owned();
                    let rt = runtime.store.clone();
                    let reader = runtime.reader();
                    let space_id_c = space_id;
                    let tid_c = tid.clone();
                    handles.push(tokio::spawn(async move {
                        let _permit = permit_fut.await.map_err(|_| (tid_c.clone(), "上传收尾限流器已关闭".to_string()))?;
                        let tid_task = tid_c.clone();
                        let verified = tokio::task::spawn_blocking(move || {
                            verify_staged_upload(&rt, reader.as_deref(), space_id_c, &tid_task)
                        })
                        .await
                        .map_err(|e| (tid_c.clone(), format!("上传收尾任务异常：{e}")))?;
                        match verified {
                            Ok((size, leaves)) => Ok((tid_c, size, leaves)),
                            Err(err) => Err((tid_c, err)),
                        }
                    }));
                }
                let mut results: Vec<UploadResult> = Vec::with_capacity(req.transfer_ids.len());
                let mut verified: Vec<(String, u64, Vec<Digest>)> = Vec::with_capacity(handles.len());
                // Every verifier gets its own deadline. A file whose content cannot
                // be hashed (e.g. it is still being written) must not hold the whole
                // batch hostage: it is reported as a failed transfer and the client
                // retries it, while the other files of the batch still commit.
                let verify_deadline = std::time::Instant::now() + FINISH_VERIFY_TIMEOUT;
                let mut handles_iter = handles.into_iter();
                while let Some(handle) = handles_iter.next() {
                    let remaining = verify_deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        for queued in handles_iter { queued.abort(); }
                        break;
                    }
                    match tokio::time::timeout(remaining, handle).await {
                        Ok(Ok(Ok((tid, size, leaves)))) => verified.push((tid, size, leaves)),
                        Ok(Ok(Err((tid, err)))) => {
                            discard_failed_upload(runtime, conn_id, &tid);
                            results.push(UploadResult { transfer_id: tid, ok: false, error: err });
                        }
                        Ok(Err(join_err)) => {
                            for queued in handles_iter { queued.abort(); }
                            return Err(format!("上传收尾任务异常：{join_err}"));
                        }
                        Err(_) => {
                            for queued in handles_iter { queued.abort(); }
                            break;
                        }
                    }
                }
                // Mark every verified file ready in ONE transaction. This runs after all
                // of them were fsynced above, so `state=1` still never precedes durable
                // content. A failure here leaves the whole batch at state=0 and is
                // reported to the client, which retries.
                let ready: Vec<IngestReady<'_>> = verified
                    .iter()
                    .map(|(tid, size, leaves)| IngestReady { transfer_id: tid, size: *size, leaves })
                    .collect();
                runtime.store().complete_ingest_batch(&ready)?;
                for (tid, _, _) in verified {
                    results.push(UploadResult { transfer_id: tid, ok: true, error:String::new() });
                }
                return Ok(UploadsFinished { results });
            }
            data => {
                let worker = runtime.clone();
                let shared = batch.clone();
                // Each chunk used to pay a spawn_blocking round-trip, which dominated
                // the receive loop for large transfers (128 MiB = 128 hops). Receive
                // and write a whole frame in one blocking task instead; the semaphore
                // still caps concurrent disk work at 16 across all connections.
                let permit = disk_slots.clone().acquire_owned().await.map_err(|err| err.to_string())?;
                writer = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    writer.receive(&worker, &shared, data)?;
                    Ok::<_, String>(writer)
                })
                .await
                .map_err(|err| format!("磁盘任务异常：{err}"))??;
            }
        }
    }
}

fn hash_staged_file_leaves(path: &Path, expected_size: u64) -> Result<(Digest, Vec<Digest>), String> {
    let file = File::open(path).map_err(|err| err.to_string())?;
    let leaves = hash_file_leaves_parallel(&file, expected_size)?;
    let hash = content_hash_from_leaves(expected_size, &leaves)?;
    Ok((hash, leaves))
}

/// Verifies one staged upload and makes its content durable: size, content hash
/// (from the leaf hashes recorded while writing, or by re-reading the file),
/// mtime, then `sync_all`. It does not write to the database apart from reads,
/// so the files of a batch are verified and flushed in parallel.
/// Returns the file size and its leaf hashes for the readiness transaction.
fn verify_staged_upload(
    store_arc: &Arc<Mutex<ServerStore>>,
    reader: Option<&ServerStoreReader>,
    space_id: i64,
    tid: &str,
) -> Result<(u64, Vec<Digest>), String> {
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

    // Reads only, so they go through the pooled read-only connections instead of
    // serializing every parallel verifier on the single writer lock.
    let cached_leaves = match reader {
        Some(r) => r.ingest_leaf_hashes_if_complete(tid)?,
        None => store_arc.lock().unwrap_or_else(|e| e.into_inner()).ingest_leaf_hashes_if_complete(tid)?,
    };
    let (computed, leaves) = match cached_leaves {
        Some(leaves) => {
            let h = content_hash_from_leaves(info.expected_size, &leaves)?;
            (h, leaves)
        }
        None => hash_staged_file_leaves(path, info.expected_size)?,
    };
    if computed != info.expected_hash {
        return Err("暂存内容摘要与声明不符".into());
    }
    Ok((info.expected_size, leaves))
}

/// Drops a failed finish without leaving a "complete" range table over corrupt
/// content (the next PrepareUploads would then return missing_ranges=[] and
/// loop forever). Detaches this connection's ownership first, then cleans the
/// session and `.part` only when no OTHER active connection still owns it.
fn discard_failed_upload(runtime: &ServerRuntime, conn_id: u64, tid: &str) {
    runtime.remove_connection_owners(conn_id, std::slice::from_ref(&tid.to_string()));
    if !runtime.has_ingest_owners(tid) {
        if let Ok(Some(info)) = match runtime.reader() {
            Some(r) => r.ingest_info(tid),
            None => runtime.store().ingest_info(tid),
        } {
            if is_expected_stage_part(Path::new(&info.temp_path), tid) {
                let _ = fs::remove_file(&info.temp_path);
            }
        }
        let _ = runtime.store().cleanup_ingest(tid);
    }
}

fn pull_batch_page(
    runtime: &ServerRuntime, space_id: i64, batch: &ClientBatch, items: Vec<AckItem>, minor: u32,
) -> Result<Option<ClientBatchResult>, String> {
    let mut ack = AckBatch { head_rev: 0, items };
    let mut size = ack.encoded_len() + 64;
    let mut events = Vec::new();
    let visit = |change: ChangeRecord| {
        let event = EventOp {
            rev: change.rev, kind: change.event_kind, entry: Some(entry_to_proto(&change.entry)),
            path: change.path, filter_version: change.filter_version,
            origin_client: change.origin_client, origin_device: change.origin_device,
        };
        let bytes = event.encoded_len() + 6;
        if !events.is_empty() && size + bytes > EVENTS_PAGE_BYTE_BUDGET {
            return false;
        }
        size += bytes;
        events.push(event);
        true
    };
    let state = match runtime.reader() {
        Some(reader) => reader.pull_changes(space_id, batch.client_cursor, batch.filter_version, minor < ATOMIC_PAGES_MINOR, visit)?,
        None => runtime.store().pull_changes(space_id, batch.client_cursor, batch.filter_version, minor < ATOMIC_PAGES_MINOR, visit)?,
    };
    let Some(state) = state else { return Ok(None) };
    let space = state.space;
    ack.head_rev = space.head_rev;
    if state.need_snapshot {
        events.clear();
    }
    let result = ClientBatchResult {
        ack: (space.filter_version == batch.filter_version).then_some(ack),
        events, head_rev: space.head_rev, filter_version: space.filter_version, need_snapshot: state.need_snapshot,
        filter_json: if state.need_snapshot { space.filter_json } else { String::new() },
    };
    if result.encoded_len() + 6 > MAX_STREAM_FRAME {
        return Err("同步确认或单条增量超出帧上限".into());
    }
    Ok(Some(result))
}

struct BatchPeer<'a> {
    client_id: &'a str,
    device_name: &'a str,
    conn_id: u64,
    minor: u32,
}

fn handle_client_batch_sync(
    runtime: &ServerRuntime,
    root: &Path,
    session_space_id: i64,
    peer: BatchPeer<'_>,
    batch: ClientBatch,
) -> Result<ClientBatchResult, String> {
    let BatchPeer { client_id, device_name, conn_id, minor } = peer;
    if batch.ops.len() > MAX_BATCH_OPS {
        return Err("单批操作数超过上限".into());
    }
    if batch.ops.is_empty() {
        if let Some(page) = pull_batch_page(runtime, session_space_id, &batch, Vec::new(), minor)? {
            return Ok(page);
        }
    }
    let space_lock = runtime.space_lock(session_space_id);
    let _guard = space_lock.lock().unwrap_or_else(|e| e.into_inner());
    if runtime.has_space_journals(session_space_id)? {
        runtime.recover_space_locked(session_space_id)?;
    }
    if batch.ops.is_empty() {
        return pull_batch_page(runtime, session_space_id, &batch, Vec::new(), minor)?.ok_or_else(|| "仍有待恢复的同步批次".into());
    }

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

    let results = if let Some(rb) = &recovery_batch {
        apply_batch_fs(root, rb, space_id, &runtime.self_expected)?;
        // Detach this connection from consumed ingest ownership; if another live
        // connection still shares a legacy transfer_id, retain its DB session.
        let retain_tids = runtime.remove_connection_owners(conn_id, &consumed_transfers);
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
        committed.results
    } else {
        Vec::new()
    };

    let ack_items = {
        let store = runtime.store();
        let fresh_by_op: HashMap<&str, (&PlannedOp, &hoping_sync_core::store::OpResult)> = planned
            .iter()
            .zip(results.iter())
            .map(|(p, r)| (p.op_id.as_str(), (p, r)))
            .collect();
        let mut lookup_paths = Vec::new();
        for op in &batch.ops {
            lookup_paths.push(op.path.clone());
        }
        lookup_paths.extend(planned.iter().filter(|item| item.path != item.request_path).map(|item| item.path.clone()));
        lookup_paths.extend(cached_results.values().map(|item| item.detail_path.clone()));
        lookup_paths.sort();
        lookup_paths.dedup();
        let entries_map = store.entries_at_many(space_id, &lookup_paths)?;
        let mut ack_items = Vec::with_capacity(batch.ops.len());
        let mut acked_op_ids = HashSet::with_capacity(batch.ops.len());
        for op in &batch.ops {
            if !acked_op_ids.insert(op.op_id.as_str()) {
                continue;
            }
            let (r, detail_path): (&hoping_sync_core::store::OpResult, String) =
                if let Some((p, r)) = fresh_by_op.get(op.op_id.as_str()).copied() {
                    (r, p.path.clone())
                } else if let Some(r) = cached_results.get(&op.op_id) {
                    (r, r.detail_path.clone())
                } else {
                    continue;
                };
            let current = entries_map.get(&detail_path);
            let server_entry = if detail_path != op.path { entries_map.get(&op.path).map(entry_to_proto) } else { None };
            ack_items.push(AckItem {
                op_id: r.op_id.clone(),
                outcome: r.outcome.clone(),
                server_entry_rev: current.as_ref().map_or(r.entry_rev, |e| e.entry_rev),
                detail_path,
                entry: current.map(entry_to_proto),
                request_path: op.path.clone(),
                server_entry,
            });
        }
        ack_items
    };
    pull_batch_page(runtime, space_id, &batch, ack_items, minor)?.ok_or_else(|| "仍有待恢复的同步批次".into())
}

/// 单个文件在读盘任务里产出的分片：数据块或收尾摘要。
enum DownloadPiece {
    Block(u64, Bytes),
    End(Vec<u8>),
}

/// 流式下发请求的文件。整批先在一个阻塞任务里完成路径、类型与范围预检，
/// 任一项非法则整批拒绝且未发出任何字节；随后每个文件在单个阻塞任务内
/// 顺序读完并通过有界通道交给 async 侧编码发送，128 MiB 下载的
/// spawn_blocking 往返由约 128 次降为 2 次，1 MiB 读缓冲跨文件复用。
async fn handle_download_files<S>(
    framed: &mut FramedStream<S>, runtime: &ServerRuntime, root: &Path, req: DownloadFilesRequest,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    struct DownloadSource {
        path: String,
        expected_hash: Vec<u8>,
        offset: u64,
        end: u64,
        size: u64,
        mtime_ns: i64,
        range_hash: bool,
        full_path: PathBuf,
    }
    let sources: Vec<DownloadSource> = runtime.disk({
        let root = root.to_path_buf();
        move || {
            let mut out = Vec::with_capacity(req.items.len());
            for item in req.items {
                let full_path = checked_join(&root, &item.path)?;
                let meta = fs::metadata(&full_path)
                    .map_err(|err| format!("打开下载文件失败 {}：{err}", item.path))?;
                if !meta.is_file() {
                    return Err(format!("下载目标不是普通文件：{}", item.path));
                }
                let size = meta.len();
                let end = if item.length == 0 && item.offset == 0 {
                    size
                } else {
                    item.offset.checked_add(item.length).ok_or("下载范围偏移溢出")?
                };
                if end > size || (item.offset > 0 && item.length == 0) {
                    return Err(format!("下载范围超出文件大小：{}", item.path));
                }
                let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
                out.push(DownloadSource {
                    path: item.path,
                    expected_hash: item.expected_hash,
                    offset: item.offset,
                    end,
                    size,
                    mtime_ns,
                    range_hash: item.length != 0,
                    full_path,
                });
            }
            Ok(out)
        }
    }).await?;

    let mut buffer = Vec::new();
    for (index, source) in sources.into_iter().enumerate() {
        let index = index as u32;
        send_msg_no_flush(framed, &ServerEnvelope { payload: Some(ServerPayload::DownloadFileStart(DownloadFileStart {
            index, path: source.path.clone(), size: source.size, mtime_ns: source.mtime_ns,
            content_hash: source.expected_hash.clone(), offset: source.offset,
        })) }).await?;

        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        // async fn `disk` 的 spawn 只有在 poll 时才发生；这里必须立即启动
        // 读盘任务，否则 `rx.recv()` 等一个永远不会产生的消息而互等死锁。
        let permit = runtime.disk_slots.clone().acquire_owned().await.map_err(|err| err.to_string())?;
        let reader = {
            let mut buffer = std::mem::take(&mut buffer);
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut file = File::open(&source.full_path)
                    .map_err(|err| format!("打开下载文件失败 {}：{err}", source.path))?;
                if source.offset > 0 {
                    file.seek(SeekFrom::Start(source.offset)).map_err(|err| err.to_string())?;
                }
                let mut hasher = source.range_hash.then(blake3::Hasher::new);
                buffer.resize(LEAF_SIZE as usize, 0);
                let mut offset = source.offset;
                while offset < source.end {
                    let count = (source.end - offset).min(LEAF_SIZE) as usize;
                    file.read_exact(&mut buffer[..count]).map_err(|err| err.to_string())?;
                    if let Some(hash) = &mut hasher {
                        hash.update(&buffer[..count]);
                    }
                    let block = Bytes::copy_from_slice(&buffer[..count]);
                    if tx.blocking_send(DownloadPiece::Block(offset, block)).is_err() {
                        return Err("下载发送端已断开，读盘任务终止".to_string());
                    }
                    offset += count as u64;
                }
                let content_hash = hasher.map_or(source.expected_hash, |hash| hash.finalize().as_bytes().to_vec());
                let _ = tx.blocking_send(DownloadPiece::End(content_hash));
                Ok(buffer)
            })
        };
        while let Some(piece) = rx.recv().await {
            let result = match piece {
                DownloadPiece::Block(offset, data) => send_msg_no_flush(framed, &ServerEnvelope {
                    payload: Some(ServerPayload::DownloadChunk(DownloadChunk { index, offset, data })),
                }).await,
                DownloadPiece::End(content_hash) => send_msg(framed, &ServerEnvelope {
                    payload: Some(ServerPayload::DownloadFileEnd(DownloadFileEnd { index, content_hash })),
                }).await,
            };
            if let Err(err) = result {
                drop(rx);
                let _ = reader.await;
                return Err(err);
            }
        }
        buffer = reader.await.map_err(|err| format!("磁盘任务异常：{err}"))??;
    }
    Ok(())
}

#[cfg(test)]
mod download_stream_tests {
    use super::*;

    fn make_runtime(data_dir: &Path) -> Arc<ServerRuntime> {
        crate::init_data_dir(data_dir, Some("127.0.0.1:0")).unwrap();
        ServerRuntime::open(data_dir).unwrap()
    }

    fn item(path: &str) -> DownloadItem {
        DownloadItem {
            path: path.into(),
            expected_hash: vec![0; 32],
            mtime_ns: 0,
            offset: 0,
            length: 0,
        }
    }

    #[tokio::test]
    async fn batch_with_missing_file_is_rejected_without_streaming_any_bytes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir_all(&root).unwrap();
        fs::write(root.join("a.txt"), b"visible content").unwrap();
        let runtime = make_runtime(&temp.path().join("data"));

        let (client_side, server_side) = tokio::io::duplex(64 * 1024);
        let mut framed = FramedStream::with_max_frame(server_side, MAX_STREAM_FRAME);
        let req = DownloadFilesRequest { items: vec![item("a.txt"), item("missing.bin")] };
        let err = handle_download_files(&mut framed, &runtime, &root, req).await.unwrap_err();
        assert!(err.contains("missing.bin"), "{err}");

        drop(framed);
        let peer = FramedStream::with_max_frame(client_side, MAX_STREAM_FRAME);
        let mut inner = peer.into_inner();
        let mut received = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut inner, &mut received).await.unwrap();
        assert!(received.is_empty(), "预检失败不得发出任何字节：{received:?}");
    }

    #[tokio::test]
    async fn disconnected_receiver_releases_blocked_reader() {
        let temp = tempfile::tempdir().unwrap();
        let runtime = make_runtime(&temp.path().join("data"));
        let available = runtime.disk_slots.available_permits();
        File::create(temp.path().join("file.bin")).unwrap().set_len(16 * LEAF_SIZE).unwrap();
        let (client_side, server_side) = tokio::io::duplex(4096);
        let mut framed = FramedStream::with_max_frame(server_side, MAX_STREAM_FRAME);
        let mut peer = FramedStream::with_max_frame(client_side, MAX_STREAM_FRAME);
        let req = DownloadFilesRequest { items: vec![item("file.bin")] };
        let download = handle_download_files(&mut framed, &runtime, temp.path(), req);
        let disconnect = async move {
            let start: ServerEnvelope = peer.recv().await.unwrap().unwrap();
            assert!(matches!(start.payload, Some(ServerPayload::DownloadFileStart(_))));
            drop(peer);
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(download, disconnect)
        }).await.unwrap();
        assert!(result.is_err());
        assert_eq!(runtime.disk_slots.available_permits(), available);
    }

    #[tokio::test]
    async fn streams_start_chunks_and_hash_end_for_valid_batch() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir_all(&root).unwrap();
        let body: Vec<u8> = (0..=64u8).collect();
        fs::write(root.join("a.txt"), &body).unwrap();
        let runtime = make_runtime(&temp.path().join("data"));

        let (client_side, server_side) = tokio::io::duplex(64 * 1024);
        let mut framed = FramedStream::with_max_frame(server_side, MAX_STREAM_FRAME);
        let mut peer = FramedStream::with_max_frame(client_side, MAX_STREAM_FRAME);

        let req = DownloadFilesRequest { items: vec![item("a.txt")] };
        tokio::time::timeout(std::time::Duration::from_secs(5), handle_download_files(&mut framed, &runtime, &root, req))
            .await.unwrap().unwrap();

        let start: ServerEnvelope = peer.recv().await.unwrap().unwrap();
        assert!(matches!(start.payload, Some(ServerPayload::DownloadFileStart(_))));
        let chunk: ServerEnvelope = peer.recv().await.unwrap().unwrap();
        match chunk.payload {
            Some(ServerPayload::DownloadChunk(c)) => assert_eq!(c.data.as_ref(), &body[..]),
            other => panic!("期望 DownloadChunk，实际 {other:?}"),
        }
        let end: ServerEnvelope = peer.recv().await.unwrap().unwrap();
        assert!(matches!(end.payload, Some(ServerPayload::DownloadFileEnd(_))));
    }
}

#[cfg(test)]
mod trash_prune_tests {
    use super::*;
    use std::time::Duration;

    fn set_times(path: &Path, secs: i64) {
        let then = UNIX_EPOCH + Duration::from_secs(secs.max(0) as u64);
        let file = File::open(path).unwrap();
        file.set_times(FileTimes::new().set_modified(then).set_accessed(then)).unwrap();
    }

    fn now_secs() -> i64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64
    }

    /// `<root>/.hoping-sync-trash/<batch>/<file>` holding `body`, the batch
    /// directory dated `deleted_at` and the file dated `file_mtime` — the real
    /// shape of a deletion, where the file keeps the mtime of its content.
    fn trash_batch(root: &Path, batch: &str, file: &str, body: &[u8], deleted_at: i64, file_mtime: i64) -> PathBuf {
        let dir = root.join(TRASH_DIR_NAME).join(batch);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(file);
        fs::write(&path, body).unwrap();
        set_times(&path, file_mtime);
        // Last on purpose: writing the file updates the directory's mtime.
        set_times(&dir, deleted_at);
        path
    }

    fn prune_trash(root: &Path, cutoff: i64, max_batches: usize) -> Result<usize, String> {
        remove_detached_trash(detach_expired_trash(root, cutoff, max_batches)?)
    }

    #[test]
    fn interrupted_detach_retries_without_removing_a_recreated_batch() {
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        let old = trash_batch(root.path(), "b-old", "file", b"old", now - 40 * DAY, now);
        let stale = detach_expired_trash(root.path(), now - 30 * DAY, 1).unwrap();
        assert!(!old.exists());
        assert!(stale[0].join("file").exists());
        let new = trash_batch(root.path(), "b-old", "file", b"new", now, now);
        assert_eq!(prune_trash(root.path(), now - 30 * DAY, 1).unwrap(), 1);
        assert_eq!(fs::read(new).unwrap(), b"new");
        assert!(!stale[0].exists());
    }

    const DAY: i64 = 86_400;

    #[test]
    fn removes_a_batch_deleted_before_the_cutoff_and_keeps_a_recent_one() {
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        let old = trash_batch(root.path(), "b-old", "a.txt", b"old", now - 40 * DAY, now - 50 * DAY);
        let recent = trash_batch(root.path(), "b-recent", "b.txt", b"recent", now - 2 * DAY, now - 3 * DAY);

        prune_trash(root.path(), now - 30 * DAY, 1000).unwrap();
        assert!(!old.exists(), "a batch deleted long ago is removed");
        assert!(recent.exists(), "a recent deletion is kept");
    }

    #[test]
    fn keeps_a_freshly_deleted_file_whose_content_is_old() {
        // The case against using file mtimes: last edited months ago, deleted today.
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        let path = trash_batch(root.path(), "b-fresh", "old-content.txt", b"old", now, now - 400 * DAY);

        prune_trash(root.path(), now - 30 * DAY, 1000).unwrap();
        assert!(path.exists(), "a file deleted today must survive even if its content is 400 days old");
    }

    #[test]
    fn a_future_file_timestamp_cannot_keep_a_batch_forever() {
        // The case against letting client-controlled mtimes decide: the file is
        // dated years ahead, but the deletion itself happened 60 days ago.
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        let path = trash_batch(root.path(), "b-future", "f.txt", b"x", now - 60 * DAY, now + 20 * 365 * DAY);

        prune_trash(root.path(), now - 30 * DAY, 1000).unwrap();
        assert!(!path.exists(), "a batch deleted 60 days ago must expire despite a future file mtime");
    }

    #[test]
    fn removes_an_old_empty_batch_but_keeps_a_recent_one() {
        // Left behind by a crash between "create directory" and "move file".
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        let old = root.path().join(TRASH_DIR_NAME).join("b-empty-old");
        let recent = root.path().join(TRASH_DIR_NAME).join("b-empty-recent");
        fs::create_dir_all(&old).unwrap();
        fs::create_dir_all(&recent).unwrap();
        set_times(&old, now - 40 * DAY);
        set_times(&recent, now - DAY);

        prune_trash(root.path(), now - 30 * DAY, 1000).unwrap();
        assert!(!old.exists(), "an old empty batch is removed");
        assert!(recent.exists(), "a recent empty batch is kept");
    }

    #[cfg(unix)]
    #[test]
    fn never_follows_symlinks_out_of_the_trash() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let victim = outside.path().join("victim.txt");
        fs::write(&victim, b"must survive").unwrap();
        let now = now_secs();

        let trash = root.path().join(TRASH_DIR_NAME);
        fs::create_dir_all(&trash).unwrap();
        // A symlink where a batch directory is expected, pointing outside.
        let link = trash.join("b-link");
        std::os::unix::fs::symlink(outside.path(), &link).unwrap();
        // A symlink inside a real, expired batch, pointing at a file outside.
        let stale = trash_batch(root.path(), "b-real", "old.txt", b"old", now - 40 * DAY, now - 40 * DAY);
        std::os::unix::fs::symlink(&victim, stale.parent().unwrap().join("escape.txt")).unwrap();
        // Creating the link bumped the directory's mtime; date the deletion itself.
        set_times(stale.parent().unwrap(), now - 40 * DAY);

        prune_trash(root.path(), now - 30 * DAY, 1000).unwrap();
        assert_eq!(fs::read(&victim).unwrap(), b"must survive", "the symlink target outside the trash must not be deleted");
        assert!(link.symlink_metadata().unwrap().file_type().is_symlink(), "a symlinked batch dir is left alone");
        assert!(!stale.exists(), "the expired real batch is still removed");
    }

    #[test]
    fn removes_at_most_the_requested_number_of_batches_per_call() {
        let root = tempfile::tempdir().unwrap();
        let now = now_secs();
        for i in 0..7 {
            trash_batch(root.path(), &format!("b-{i}"), "a.txt", b"old", now - 40 * DAY, now - 40 * DAY);
        }
        let left = || fs::read_dir(root.path().join(TRASH_DIR_NAME)).unwrap().count();
        assert_eq!(prune_trash(root.path(), now - 30 * DAY, 3).unwrap(), 3);
        assert_eq!(left(), 4);
        assert_eq!(prune_trash(root.path(), now - 30 * DAY, 3).unwrap(), 3);
        assert_eq!(prune_trash(root.path(), now - 30 * DAY, 3).unwrap(), 1, "the remainder goes in a later call");
        assert_eq!(left(), 0);
    }

    #[test]
    fn missing_trash_directory_is_not_an_error() {
        let root = tempfile::tempdir().unwrap();
        assert!(prune_trash(root.path(), 0, 1000).is_ok());
    }
}

#[cfg(test)]
mod finish_stage_tests {
    use super::*;
    use hoping_sync_core::hash::{content_hash_from_leaves, leaf_hash};
    use hoping_sync_core::store::IngestSpec;

    /// Opens two ingest sessions backed by real staging files: `good` holds the
    /// content its session declares, `bad` holds different bytes of the same size.
    fn staged_pair(store: &Arc<Mutex<ServerStore>>, dir: &Path) -> (String, String) {
        let good_bytes = b"staged content that matches its declared hash";
        let mut bad_bytes = *b"staged content that matches its declared hash";
        bad_bytes[0] ^= 0xff;
        let leaves = vec![leaf_hash(good_bytes)];
        let good_hash = content_hash_from_leaves(good_bytes.len() as u64, &leaves).unwrap();
        let mut guard = store.lock().unwrap();
        for (tid, body, declared) in [("tr-good", good_bytes, good_hash), ("tr-bad", &bad_bytes, good_hash)] {
            let part = dir.join(format!("{tid}.part"));
            fs::write(&part, body).unwrap();
            guard
                .open_ingest(&IngestSpec {
                    transfer_id: tid.into(),
                    space_id: 1,
                    target_path: format!("{tid}.bin"),
                    expected_size: body.len() as u64,
                    expected_hash: declared,
                    mtime_ns: 1,
                    temp_path: part.to_string_lossy().into_owned(),
                })
                .unwrap();
            // Record the bytes the server would have hashed while receiving them.
            guard
                .record_ingest_leaf_batches_multi(&[(tid.to_string(), vec![(0, body.len() as u64, leaf_hash(body))])])
                .unwrap();
        }
        ("tr-good".to_string(), "tr-bad".to_string())
    }

    #[test]
    fn verifier_accepts_matching_content_and_rejects_mismatch_without_marking_ready() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(ServerStore::open_memory().unwrap()));
        let (good, bad) = staged_pair(&store, dir.path());

        let (size, leaves) = verify_staged_upload(&store, None, 1, &good).unwrap();
        assert_eq!(size, b"staged content that matches its declared hash".len() as u64);
        assert_eq!(leaves.len(), 1);

        let err = verify_staged_upload(&store, None, 1, &bad).unwrap_err();
        assert!(err.contains("摘要"), "{err}");

        // Verifying never flips the readiness flag by itself.
        let guard = store.lock().unwrap();
        assert_eq!(guard.ingest_info(&good).unwrap().unwrap().state, 0);
        assert_eq!(guard.ingest_info(&bad).unwrap().unwrap().state, 0);
    }

    #[test]
    fn verifier_rejects_a_session_that_belongs_to_another_space() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Mutex::new(ServerStore::open_memory().unwrap()));
        let (good, _) = staged_pair(&store, dir.path());
        let err = verify_staged_upload(&store, None, 2, &good).unwrap_err();
        assert!(err.contains("Space"), "{err}");
    }
}

#[cfg(test)]
mod small_pack_tests {
    use super::*;

    fn entry(tid: &str, size: u64, offset: u64) -> SmallPackEntry {
        SmallPackEntry {
            transfer_id: tid.into(),
            path: format!("{tid}.txt"),
            size,
            mtime_ns: 1,
            content_hash: vec![0; 32],
            offset,
        }
    }

    fn pack(data: &[u8], entries: Vec<SmallPackEntry>, declared: u64) -> SmallPackUpload {
        SmallPackUpload {
            codec: "zstd".into(),
            uncompressed_size: declared,
            payload: Bytes::from(zstd::bulk::compress(data, 3).unwrap()),
            entries,
        }
    }

    #[test]
    fn valid_pack_inflates_to_original_bytes() {
        let data = b"hello small pack world";
        let p = pack(data, vec![entry("tr-a", 5, 0), entry("tr-b", 17, 5)], data.len() as u64);
        assert_eq!(inflate_small_pack(&p).unwrap(), data);
    }

    #[test]
    fn zip_bomb_with_tiny_declared_size_is_rejected_without_allocating() {
        // 64 MiB of zeros compresses to a few hundred bytes; declaring a small
        // size must fail rather than expand to the real payload size.
        let bomb = vec![0u8; 64 * 1024 * 1024];
        let compressed = zstd::bulk::compress(&bomb, 3).unwrap();
        assert!(compressed.len() < 4096);
        let p = SmallPackUpload {
            codec: "zstd".into(),
            uncompressed_size: 1024,
            payload: Bytes::from(compressed),
            entries: vec![entry("tr-a", 1024, 0)],
        };
        assert!(inflate_small_pack(&p).is_err());
    }

    #[test]
    fn oversized_missing_overlapping_and_unknown_codec_packs_are_rejected() {
        let data = b"abcdefghij";
        let full = data.len() as u64;
        // Declared size above the hard ceiling.
        let p = SmallPackUpload {
            codec: "zstd".into(),
            uncompressed_size: SMALL_PACK_MAX_UNCOMPRESSED + 1,
            payload: Bytes::from(zstd::bulk::compress(data, 3).unwrap()),
            entries: vec![entry("tr-a", full, 0)],
        };
        assert!(inflate_small_pack(&p).is_err());
        // Overlapping entries.
        let p = pack(data, vec![entry("tr-a", 6, 0), entry("tr-b", 6, 4)], full);
        assert!(inflate_small_pack(&p).unwrap_err().contains("重叠"));
        // Entry runs past the declared size.
        let p = pack(data, vec![entry("tr-a", 11, 0)], full);
        assert!(inflate_small_pack(&p).is_err());
        // Entry larger than the per-file limit.
        let p = SmallPackUpload {
            codec: "zstd".into(),
            uncompressed_size: SMALL_PACK_MAX_FILE + 1,
            payload: Bytes::from(vec![0]),
            entries: vec![entry("tr-a", SMALL_PACK_MAX_FILE + 1, 0)],
        };
        assert!(inflate_small_pack(&p).is_err());
        // Unsupported codec and empty pack.
        let mut p = pack(data, vec![entry("tr-a", full, 0)], full);
        p.codec = "gzip".into();
        assert!(inflate_small_pack(&p).is_err());
        let mut p = pack(data, vec![entry("tr-a", full, 0)], full);
        p.entries.clear();
        assert!(inflate_small_pack(&p).is_err());
    }

    #[test]
    fn truncated_payload_is_rejected() {
        let data = b"some content that is long enough to matter";
        let mut p = pack(data, vec![entry("tr-a", data.len() as u64, 0)], data.len() as u64);
        p.payload.truncate(p.payload.len() / 2);
        assert!(inflate_small_pack(&p).is_err());
    }
}

#[cfg(test)]
mod batch_recovery_tests {
    use super::*;
    use hoping_sync_core::hash::content_hash_bytes;
    use hoping_sync_core::store::{EntryValue, EVENT_UPSERT_FILE};

    const MTIME_NS: i64 = 1_767_758_028_000_000_000;

    fn make_runtime(temp: &Path, root: &Path) -> (Arc<ServerRuntime>, i64, String, String) {
        let (canonical, dev, ino) = crate::inspect_root(root).unwrap();
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", &canonical.to_string_lossy(), dev, ino, "{}", true).unwrap();
        let token = store.issue_space_token(space_id, "pc-test").unwrap();
        let identity = store.authenticate_token(&token, space_id).unwrap().unwrap();
        let runtime = Arc::new(ServerRuntime {
            data_dir: temp.to_path_buf(),
            store: Arc::new(Mutex::new(store)),
            space_locks: Mutex::new(HashMap::new()),
            self_expected: Arc::new(Mutex::new(SelfExpectMap::default())),
            space_signals: Mutex::new(HashMap::new()),
            watcher_stops: Mutex::new(HashMap::new()),
            reader: None,
            next_conn_id: AtomicU64::new(1),
            uploads: Mutex::default(),
            disk_slots: Arc::new(tokio::sync::Semaphore::new(16)),
            ingest_owners: Mutex::new(HashMap::new()),
            advertised_caps: AtomicU64::new(0),
        });
        (runtime, space_id, identity.client_id, identity.device_name)
    }

    fn stage_put(runtime: &ServerRuntime, stage_root: &Path, space_id: i64, tid: &str, target_path: &str, data: &[u8]) -> String {
        let part = stage_root.join(format!("{tid}.part"));
        fs::write(&part, data).unwrap();
        let mut store = runtime.store();
        store
            .open_ingest(&IngestSpec {
                transfer_id: tid.into(),
                space_id,
                target_path: target_path.into(),
                expected_size: data.len() as u64,
                expected_hash: content_hash_bytes(data),
                mtime_ns: MTIME_NS,
                temp_path: part.to_string_lossy().into_owned(),
            })
            .unwrap();
        store.mark_ingest_ready(tid).unwrap();
        part.to_string_lossy().into_owned()
    }

    fn put_planned(op_id: &str, path: &str, data: &[u8], expected_rev: Option<i64>) -> PlannedOp {
        PlannedOp {
            op_id: op_id.into(),
            request_path: path.into(),
            path: path.into(),
            expected_entry_rev: expected_rev,
            kind: PlannedKind::PutEntry {
                value: EntryValue { kind: KIND_FILE, size: data.len() as u64, mtime_ns: MTIME_NS, hash: Some(content_hash_bytes(data)) },
                event_kind: EVENT_UPSERT_FILE,
            },
        }
    }

    fn recovery_item(write_path: &str, staged: Option<String>) -> RecoveryItem {
        RecoveryItem { write_path: write_path.into(), staged_path: staged, is_delete: false, mtime_ns: MTIME_NS }
    }

    fn save_journal(
        runtime: &ServerRuntime,
        space_id: i64,
        client_id: &str,
        journal_id: &str,
        planned: Vec<PlannedOp>,
        items: Vec<RecoveryItem>,
        tids: Vec<String>,
    ) {
        let rb = RecoveryBatch {
            space_id,
            client_id: client_id.into(),
            filter_version: 1,
            planned,
            items,
            consumed_transfers: tids,
            trash_subfolder: journal_id.into(),
        };
        runtime.store().save_batch_journal(journal_id, space_id, &serde_json::to_string(&rb).unwrap()).unwrap();
    }

    fn client_op(op_id: &str, path: &str, tid: &str, data: &[u8]) -> ClientOp {
        ClientOp {
            op_id: op_id.into(),
            path: path.into(),
            op: op_kind::PUT,
            base_kind: 0,
            base_size: 0,
            base_hash: Vec::new(),
            size: data.len() as u64,
            mtime_ns: MTIME_NS,
            content_hash: content_hash_bytes(data).to_vec(),
            transfer_id: tid.into(),
        }
    }

    fn run_batch(runtime: &ServerRuntime, root: &Path, space_id: i64, client_id: &str, device: &str, ops: Vec<ClientOp>) -> Result<ClientBatchResult, String> {
        handle_client_batch_sync(
            runtime,
            root,
            space_id,
            BatchPeer { client_id, device_name: device, conn_id: 7, minor: PROTOCOL_MINOR },
            ClientBatch { client_cursor: 0, filter_version: 1, ops, wait_ms: 0 },
        )
    }

    #[test]
    fn concurrent_commit_during_delta_prefill_discards_stale_ranges() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        let (runtime, space, client, _) = make_runtime(temp.path(), &root);
        let mut data = vec![3; LEAF_SIZE as usize * 7 + 123];
        fs::write(root.join("basis"), &data).unwrap();
        runtime.store().commit_planned(space, &client, 1, &[put_planned("old", "basis", &data, None)]).unwrap();
        data[LEAF_SIZE as usize * 5] = 4;
        let item = PrepareItem {
            transfer_id: "copy".into(), path: "basis".into(), size: data.len() as u64, mtime_ns: MTIME_NS,
            content_hash: content_hash_bytes(&data).to_vec(),
            block_hashes: data.chunks(LEAF_SIZE as usize).flat_map(leaf_hash).collect(),
        };
        let owners = Arc::new(Mutex::new(HashSet::new()));
        let prepare = |item| handle_prepare_uploads(&runtime, &root, space, 7, &owners, PrepareUploadsRequest { items: vec![item] }).unwrap();
        let (first, specs) = prepare(item.clone());
        assert_eq!(first.items[0].missing_ranges, [5 * LEAF_SIZE, 6 * LEAF_SIZE]);
        let staged = fs::read(&specs[0].temp_path).unwrap();
        assert_eq!(&staged[..5 * LEAF_SIZE as usize], &data[..5 * LEAF_SIZE as usize]);
        assert_eq!(&staged[6 * LEAF_SIZE as usize..], &data[6 * LEAF_SIZE as usize..]);
        let writer = runtime.clone();
        let path = root.clone();
        PREFILL_HOOK.with(|hook| hook.set(Some(Box::new(move || {
            let lock = writer.space_lock(space);
            let _guard = lock.try_lock().expect("磁盘复制期间不应持有提交锁");
            fs::write(path.join("new"), b"changed").unwrap();
            fs::rename(path.join("new"), path.join("basis")).unwrap();
            writer.store().commit_planned(space, &client, 1, &[put_planned("new", "basis", b"changed", Some(1))]).unwrap();
        }))));
        let (second, specs) = prepare(PrepareItem { transfer_id: "retry".into(), ..item });
        assert_eq!(second.items[0].missing_ranges, [0, data.len() as u64]);
        assert_eq!(runtime.store().ingest_info("retry").unwrap().unwrap().received_bytes, 0);
        fs::write(&specs[0].temp_path, &data).unwrap();
        runtime.store().record_ingest_range("retry", 0, data.len() as u64).unwrap();
        verify_staged_upload(&runtime.store, None, space, "retry").unwrap();
    }

    #[test]
    fn prefill_hashes_actual_bytes_even_when_cached_leaves_match() {
        let source = tempfile::tempfile().unwrap();
        let target = tempfile::tempfile().unwrap();
        let expected = [leaf_hash(b"abc")];
        write_at_pos(&source, 0, b"xyz").unwrap();
        assert!(verified_copy_leaves(&source, &target, 3, &expected, &expected, &mut Vec::new()).is_err());
        assert_eq!(target.metadata().unwrap().len(), 0);
    }

    #[test]
    fn empty_pull_recovers_journal_and_pages_are_contiguous() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        let (runtime, space, client, device) = make_runtime(temp.path(), &root);
        let staged = stage_put(&runtime, temp.path(), space, "transfer", "a.txt", b"seed");
        save_journal(&runtime, space, &client, "journal", vec![put_planned("seed", "a.txt", b"seed", None)],
            vec![recovery_item("a.txt", Some(staged))], vec!["transfer".into()]);
        let mut batch = ClientBatch { filter_version: 1, ..Default::default() };
        assert!(pull_batch_page(&runtime, space, &batch, Vec::new(), 1).unwrap().is_none());
        let recovered = run_batch(&runtime, &root, space, &client, &device, Vec::new()).unwrap();
        assert_eq!(recovered.events.len(), 1);
        assert_eq!(recovered, pull_batch_page(&runtime, space, &batch, Vec::new(), 1).unwrap().unwrap());
        let path = "long-path-".repeat(18);
        let planned: Vec<_> = (0..7000).map(|index| {
            put_planned(&format!("op-{index}"), &format!("{path}{index}"), b"data", None)
        }).collect();
        runtime.store().commit_planned(space, &client, 1, &planned).unwrap();
        let mut pages = 0;
        while batch.client_cursor < 7001 {
            let peer = BatchPeer { client_id: &client, device_name: &device, conn_id: 7, minor: 1 };
            let page = handle_client_batch_sync(&runtime, &root, space, peer, batch.clone()).unwrap();
            assert!(!page.need_snapshot && !page.events.is_empty());
            assert!(page.encoded_len() <= EVENTS_PAGE_BYTE_BUDGET);
            assert_eq!(page.head_rev, 7001);
            for event in page.events {
                assert_eq!(event.rev, batch.client_cursor + 1);
                batch.client_cursor = event.rev;
            }
            pages += 1;
        }
        assert!(pages > 1);
        let overwrite = put_planned("newer", "a.txt", b"changed", Some(1));
        runtime.store().commit_planned(space, &client, 1, &[overwrite]).unwrap();
        batch.client_cursor = 0;
        let legacy = pull_batch_page(&runtime, space, &batch, Vec::new(), 1).unwrap().unwrap();
        assert!(legacy.need_snapshot && legacy.events.is_empty());
        assert_eq!(legacy.filter_json, "{}");
        let modern = pull_batch_page(&runtime, space, &batch, Vec::new(), PROTOCOL_MINOR).unwrap().unwrap();
        assert!(!modern.need_snapshot && modern.events.last().unwrap().rev < modern.head_rev);
        assert_eq!(modern.events[0].rev, 1);
    }

    #[test]
    fn batch_result_omits_redundant_server_entry_and_unchanged_filter_json() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        fs::create_dir(&root).unwrap();
        let (runtime, space_id, client, device) = make_runtime(temp.path(), &root);
        let submit = |ops| run_batch(&runtime, &root, space_id, &client, &device, ops).unwrap();
        let path = "note.txt";
        stage_put(&runtime, temp.path(), space_id, "one", path, b"original");
        let first = submit(vec![client_op("put", path, "one", b"original")]);
        assert!(first.filter_json.is_empty());
        let first = first.ack.unwrap().items.remove(0);
        assert!(first.entry.is_some() && first.server_entry.is_none());
        stage_put(&runtime, temp.path(), space_id, "two", path, b"edit");
        let conflict = client_op("conflict", path, "two", b"edit");
        for _ in 0..2 {
            let item = submit(vec![conflict.clone()]).ack.unwrap().items.remove(0);
            assert_ne!(item.detail_path, path);
            assert_eq!(item.server_entry, first.entry);
            assert_eq!(fs::read(root.join(item.detail_path)).unwrap(), b"edit");
        }
        let remove = ClientOp { op: op_kind::REMOVE, op_id: "remove".into(), path: path.into(), ..Default::default() };
        let pull = submit(vec![remove]).ack.unwrap().items.remove(0);
        assert_eq!(pull.outcome, "pull_server");
        assert!(pull.server_entry.is_none());
        assert_eq!(pull.server_entry.or(pull.entry), first.entry);
        let peer = BatchPeer { client_id: &client, device_name: &device, conn_id: 7, minor: PROTOCOL_MINOR };
        let stale = handle_client_batch_sync(&runtime, &root, space_id, peer, ClientBatch::default()).unwrap();
        assert!(stale.need_snapshot && stale.ack.is_none());
        assert_eq!(stale.filter_json, "{}");
        assert!(submit(Vec::new()).filter_json.is_empty());
    }

    #[tokio::test]
    async fn replayed_full_batch_saves_thirty_percent_on_the_wire() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let (runtime, space_id, client, device) = make_runtime(root, root);
        let ops: Vec<_> = (0..MAX_BATCH_OPS).map(|index| {
            client_op(&format!("op-{index}"), &format!("file-{index}.txt"), "", b"hello")
        }).collect();
        let planned: Vec<_> = ops.iter().map(|op| put_planned(&op.op_id, &op.path, b"hello", None)).collect();
        let committed = runtime.store().commit_planned(space_id, &client, 1, &planned).unwrap();
        let batch = ClientBatch { client_cursor: committed.head_rev, filter_version: 1, ops, wait_ms: 0 };
        let peer = BatchPeer { client_id: &client, device_name: &device, conn_id: 7, minor: PROTOCOL_MINOR };
        let mut result = handle_client_batch_sync(&runtime, root, space_id, peer, batch).unwrap();
        assert_eq!(result.ack.as_ref().unwrap().items.len(), MAX_BATCH_OPS);
        let mut compact = Vec::new();
        write_proto(&mut compact, &result, MAX_STREAM_FRAME).await.unwrap();
        for item in &mut result.ack.as_mut().unwrap().items {
            item.server_entry = item.entry.clone();
        }
        result.filter_json = "{}".into();
        let mut legacy = Vec::new();
        write_proto(&mut legacy, &result, MAX_STREAM_FRAME).await.unwrap();
        println!("2000 ack replay: {} -> {} bytes", legacy.len(), compact.len());
        assert!(compact.len() * 10 < legacy.len() * 7);
    }

    #[test]
    fn recover_now_heals_duplicate_path_and_stale_rev_journal() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let stage = temp.path().join("stage");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&stage).unwrap();
        let (runtime, space_id, client_id, device) = make_runtime(temp.path(), &root);
        let target_rel = "笔记/obsidian/笔记/工作/其它/Chromium优化方案.md";

        let seed = vec![put_planned("seed", target_rel, b"version-0", None)];
        runtime.store().commit_planned(space_id, &client_id, 1, &seed).unwrap();

        let s1 = stage_put(&runtime, &stage, space_id, "tr-1", target_rel, b"version-1-a");
        let s2 = stage_put(&runtime, &stage, space_id, "tr-2", target_rel, b"version-1-b");
        let s3 = stage_put(&runtime, &stage, space_id, "tr-3", "notes/other.txt", b"other-content");
        save_journal(
            &runtime,
            space_id,
            &client_id,
            "b-poison",
            vec![
                put_planned("op-a", target_rel, b"version-1-a", None),
                put_planned("op-b", target_rel, b"version-1-b", None),
                put_planned("op-c", "notes/other.txt", b"other-content", Some(999)),
            ],
            vec![recovery_item(target_rel, Some(s1)), recovery_item(target_rel, Some(s2)), recovery_item("notes/other.txt", Some(s3))],
            vec!["tr-1".into(), "tr-2".into(), "tr-3".into()],
        );

        runtime.recover_now().unwrap();
        assert!(runtime.store().batch_journals().unwrap().is_empty());
        let ids = vec!["op-a".to_string(), "op-b".to_string(), "op-c".to_string()];
        let done = runtime.store().processed_results(&client_id, &ids).unwrap();
        assert_eq!(done.len(), 3, "every recovered op_id must be ackable for client retries");
        assert_eq!(fs::read(root.join(target_rel)).unwrap(), b"version-1-b");
        let entry = runtime.store().entry_at(space_id, target_rel).unwrap().unwrap();
        assert_eq!(entry.content_hash, Some(content_hash_bytes(b"version-1-b")));

        let ack = run_batch(&runtime, &root, space_id, &client_id, &device, vec![client_op("op-next", "notes/next.txt", "tr-next", b"next")]).unwrap_err();
        assert!(ack.contains("暂存"), "missing upload should fail cleanly before batch commit: {ack}");
        assert!(runtime.store().batch_journals().unwrap().is_empty());
        stage_put(&runtime, &stage, space_id, "tr-next", "notes/next.txt", b"next");
        let ack = run_batch(&runtime, &root, space_id, &client_id, &device, vec![client_op("op-next", "notes/next.txt", "tr-next", b"next")]).unwrap();
        assert!(ack.ack.unwrap().items.iter().any(|i| i.op_id == "op-next"));
        assert!(runtime.store().batch_journals().unwrap().is_empty());
    }

    #[test]
    fn server_open_recovers_poison_journal_on_startup() {
        let temp = tempfile::tempdir().unwrap();
        let data_dir = temp.path().join("data");
        let root = temp.path().join("root");
        let stage = temp.path().join("stage");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&stage).unwrap();
        crate::init_data_dir(&data_dir, Some("127.0.0.1:0")).unwrap();

        {
            let (_, mut store) = crate::open_store(&data_dir).unwrap();
            let (canonical, dev, ino) = crate::inspect_root(&root).unwrap();
            let space_id = store.create_space("docs", &canonical.to_string_lossy(), dev, ino, "{}", true).unwrap();
            let token = store.issue_space_token(space_id, "pc-test").unwrap();
            let identity = store.authenticate_token(&token, space_id).unwrap().unwrap();

            let part1 = stage.join("tr-s1.part");
            let part2 = stage.join("tr-s2.part");
            fs::write(&part1, b"body-a").unwrap();
            fs::write(&part2, b"body-b").unwrap();
            for (tid, part, data) in [("tr-s1", &part1, b"body-a".as_slice()), ("tr-s2", &part2, b"body-b".as_slice())] {
                store
                    .open_ingest(&IngestSpec {
                        transfer_id: tid.into(),
                        space_id,
                        target_path: "a.md".into(),
                        expected_size: data.len() as u64,
                        expected_hash: content_hash_bytes(data),
                        mtime_ns: MTIME_NS,
                        temp_path: part.to_string_lossy().into_owned(),
                    })
                    .unwrap();
            }
            let rb = RecoveryBatch {
                space_id,
                client_id: identity.client_id.clone(),
                filter_version: 1,
                planned: vec![put_planned("op-dup", "a.md", b"body-a", Some(42)), put_planned("op-dup", "b.md", b"body-b", Some(43))],
                items: vec![
                    RecoveryItem { write_path: "a.md".into(), staged_path: Some(part1.to_string_lossy().into_owned()), is_delete: false, mtime_ns: MTIME_NS },
                    RecoveryItem { write_path: "b.md".into(), staged_path: Some(part2.to_string_lossy().into_owned()), is_delete: false, mtime_ns: MTIME_NS },
                ],
                consumed_transfers: vec!["tr-s1".into(), "tr-s2".into()],
                trash_subfolder: "b-start".into(),
            };
            store.save_batch_journal("b-start", space_id, &serde_json::to_string(&rb).unwrap()).unwrap();
        }

        let runtime = ServerRuntime::open(&data_dir).expect("startup must heal legacy journals instead of refusing to boot");
        assert!(runtime.store().batch_journals().unwrap().is_empty());
        assert_eq!(fs::read(root.join("a.md")).unwrap(), b"body-a");
        assert!(!root.join("b.md").exists(), "duplicate op_id second entry must not replay FS writes");
        drop(runtime);
    }

    #[test]
    fn client_batch_with_duplicate_paths_does_not_create_poison_journal() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let stage = temp.path().join("stage");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&stage).unwrap();
        let (runtime, space_id, client_id, device) = make_runtime(temp.path(), &root);

        stage_put(&runtime, &stage, space_id, "tr-a1", "same.md", b"content-a1");
        stage_put(&runtime, &stage, space_id, "tr-a2", "same.md", b"content-a2");
        let result = run_batch(
            &runtime,
            &root,
            space_id,
            &client_id,
            &device,
            vec![
                client_op("op-1", "same.md", "tr-a1", b"content-a1"),
                client_op("op-2", "same.md", "tr-a2", b"content-a2"),
                client_op("op-1", "same.md", "tr-a1", b"content-a1"),
            ],
        )
        .expect("duplicate paths in one batch must not self-CAS-fail");
        let ack = result.ack.unwrap();
        assert_eq!(ack.items.len(), 1);
        assert_eq!(ack.items[0].op_id, "op-1");
        assert!(runtime.store().batch_journals().unwrap().is_empty());

        let result2 = run_batch(&runtime, &root, space_id, &client_id, &device, vec![client_op("op-2", "same.md", "tr-a2", b"content-a2")]).unwrap();
        assert_eq!(result2.ack.unwrap().items.len(), 1);
        assert!(runtime.store().batch_journals().unwrap().is_empty());
    }

    #[test]
    fn recover_now_skips_vanished_staged_bytes_without_wedging_space() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("root");
        let stage = temp.path().join("stage");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&stage).unwrap();
        let (runtime, space_id, client_id, device) = make_runtime(temp.path(), &root);

        let gone_part = stage.join("tr-gone.part").to_string_lossy().into_owned();
        let s_ok = stage_put(&runtime, &stage, space_id, "tr-ok", "ok.md", b"ok-body");
        {
            let mut store = runtime.store();
            store
                .open_ingest(&IngestSpec {
                    transfer_id: "tr-gone".into(),
                    space_id,
                    target_path: "gone.md".into(),
                    expected_size: 9,
                    expected_hash: content_hash_bytes(b"gone-body"),
                    mtime_ns: MTIME_NS,
                    temp_path: gone_part.clone(),
                })
                .unwrap();
        }
        save_journal(
            &runtime,
            space_id,
            &client_id,
            "b-missing",
            vec![put_planned("op-gone", "gone.md", b"gone-body", None), put_planned("op-ok", "ok.md", b"ok-body", None)],
            vec![recovery_item("gone.md", Some(gone_part)), recovery_item("ok.md", Some(s_ok))],
            vec!["tr-gone".into(), "tr-ok".into()],
        );

        runtime.recover_now().unwrap();
        assert!(runtime.store().batch_journals().unwrap().is_empty());
        assert_eq!(fs::read(root.join("ok.md")).unwrap(), b"ok-body");
        let done = runtime.store().processed_results(&client_id, &["op-gone".to_string(), "op-ok".to_string()]).unwrap();
        assert!(done.contains_key("op-ok"));
        assert!(!done.contains_key("op-gone"), "unrestorable item must remain retryable");
        assert!(runtime.store().ingest_info("tr-gone").unwrap().is_none());

        stage_put(&runtime, &stage, space_id, "tr-gone-retry", "gone.md", b"gone-body");
        let retry = run_batch(&runtime, &root, space_id, &client_id, &device, vec![client_op("op-gone", "gone.md", "tr-gone-retry", b"gone-body")]).unwrap();
        assert_eq!(retry.ack.unwrap().items.len(), 1);
        assert_eq!(fs::read(root.join("gone.md")).unwrap(), b"gone-body");
    }
}
