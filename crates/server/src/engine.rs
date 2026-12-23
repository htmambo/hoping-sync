use crate::{open_store, verify_root_identity};
use crate::watcher::{self, SelfExpectMap};
use hoping_sync_core::hash::{content_hash_from_leaves, digest_from_slice, expected_leaves, hex_digest, leaf_hash, Digest, LEAF_SIZE};
use hoping_sync_core::merge::{ClientIntent, FileMeta};
use hoping_sync_core::rules::{
    checked_join, ensure_parent_dirs, system_time_from_nanos, system_time_to_nanos, validate_relative_path,
};
use hoping_sync_core::store::{
    ClientChangeInput, CommitOutcome, EntryRecord, IngestSpec, PlannedKind, PlannedOp, PrefillLeaf,
    ServerStore, ServerStoreReader,
    KIND_DELETED, KIND_DIR, KIND_FILE,
};
use hoping_sync_net::tls::{accept_tls, server_acceptor};
use hoping_sync_net::FramedStream;
use hoping_sync_proto::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

pub const STAGE_DIR_NAME: &str = ".hoping-sync-stage-srv";
const TRASH_DIR_NAME: &str = ".hoping-sync-trash";
const SNAPSHOT_PAGE_SIZE: usize = 1_000;
const MAX_BATCH_OPS: usize = 2_000;

type SyncFramed = FramedStream<tokio_rustls::TlsStream<TcpStream>>;

pub struct ServerRuntime {
    pub data_dir: PathBuf,
    pub store: Arc<Mutex<ServerStore>>,
    space_locks: std::sync::Mutex<HashMap<i64, Arc<Mutex<()>>>>,
    pub self_expected: Arc<Mutex<SelfExpectMap>>,
    space_signals: std::sync::Mutex<HashMap<i64, Arc<tokio::sync::watch::Sender<u64>>>>,
    watcher_stops: std::sync::Mutex<HashMap<i64, Arc<AtomicBool>>>,
    /// Query-only reader that opens fresh connections, bypassing the store mutex.
    /// `None` for in-memory stores (tests).
    reader: Option<Arc<ServerStoreReader>>,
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
        });
        runtime.recover_pending_batches(None)?;
        runtime.store().prune_file_blocks()?;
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
            store.commit_planned(batch.space_id, &batch.client_id, batch.filter_version, &batch.planned)?;
            for tid in &batch.consumed_transfers {
                store.cleanup_ingest(tid)?;
            }
            store.delete_pending_op(&journal_id)?;
            drop(store);
            self.signal_commit_for(batch.space_id);
        }
        Ok(())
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
    let file = OpenOptions::new().write(true).open(path).map_err(|err| format!("打开文件设置时间失败 {}：{err}", path.display()))?;
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(mtime_ns))).map_err(|err| err.to_string())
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

async fn handle_connection(stream: tokio_rustls::TlsStream<TcpStream>, runtime: Arc<ServerRuntime>) -> Result<(), String> {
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
                match handle_prepare_uploads(&runtime, &canonical_root, space.id, req) {
                    Ok(msg) => {
                        send_msg(&mut framed, &ServerEnvelope { payload: Some(ServerPayload::PreparedUploads(msg)) }).await?;
                        match recv_upload_stream(&mut framed, &runtime, space.id).await {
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
            ClientPayload::ClientBatch(batch) => {
                let result = handle_client_batch(&mut framed, &runtime, &canonical_root, space.id, &identity.client_id, &identity.device_name, batch).await;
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

fn handle_prepare_uploads(runtime: &ServerRuntime, root: &Path, space_id: i64, req: PrepareUploadsRequest) -> Result<PreparedUploads, String> {
    if req.items.len() > MAX_BATCH_OPS {
        return Err("单批准备上传文件数超过上限".into());
    }
    let staging = stage_dir(root)?;
    let mut out: Vec<Option<PreparedItem>> = vec![None; req.items.len()];
    let mut specs = Vec::new();
    let mut spec_slots = Vec::new();

    for (slot, item) in req.items.iter().enumerate() {
        validate_relative_path(&item.path)?;
        let hash = digest_from_slice(&item.content_hash)?;
        if item.transfer_id.is_empty() || item.transfer_id.len() > 128 || !item.transfer_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            return Err("transfer_id 格式非法".into());
        }
        let live_entry = runtime.store().entry_at(space_id, &item.path)?;
        if let Some(live) = live_entry {
            if live.kind == KIND_FILE && live.size >= 0 && live.size as u64 == item.size && live.content_hash == Some(hash) {
                out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: Vec::new(), skip_upload: true });
                continue;
            }
        }
        let temp_path = staging.join(format!("{}.part", item.transfer_id));
        {
            let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&temp_path).map_err(|err| err.to_string())?;
            if file.metadata().map_err(|err| err.to_string())?.len() != item.size {
                file.set_len(item.size).map_err(|err| err.to_string())?;
            }
        }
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

    // Single transaction creates all ingest sessions instead of one per file.
    runtime.store().open_ingest_batch(&specs)?;

    for (&slot, spec) in spec_slots.iter().zip(&specs) {
        let item = &req.items[slot];
        let hash = spec.expected_hash;
        let fresh = match runtime.reader() {
            Some(r) => r.ingest_info(&item.transfer_id)?,
            None => runtime.store().ingest_info(&item.transfer_id)?,
        }.is_some_and(|info| info.received_bytes == 0);

        // 1) Whole-file cross-path dedup ("instant upload"): server already stores identical content elsewhere.
        if fresh && item.size > 0 {
            let other = match runtime.reader() {
                Some(r) => r.find_live_file_by_hash(space_id, item.size, hash)?,
                None => runtime.store().find_live_file_by_hash(space_id, item.size, hash)?,
            };
            if let Some(other) = other {
                if other.path != item.path {
                    let basis_abs = checked_join(root, &other.path)?;
                    if basis_abs.is_file() {
                        let blocks = if !item.block_hashes.is_empty() {
                            parse_leaf_hashes(&item.block_hashes, item.size).ok().filter(|l| content_hash_from_leaves(item.size, l).ok() == Some(hash))
                        } else {
                            load_basis_blocks(runtime, &basis_abs, item.size, hash)?
                        };
                        if let Some(leaves) = blocks {
                            let all_indices: Vec<u64> = (0..expected_leaves(item.size)).collect();
                            if let Ok(records) = verified_copy_leaves(&basis_abs, &PathBuf::from(&spec.temp_path), item.size, &leaves, &all_indices) {
                                if runtime.store().prefill_ingest_leaves(&item.transfer_id, &records).is_ok() {
                                    out[slot] = Some(PreparedItem { transfer_id: item.transfer_id.clone(), missing_ranges: Vec::new(), skip_upload: false });
                                    continue;
                                }
                            }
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

async fn recv_upload_stream(framed: &mut SyncFramed, runtime: &ServerRuntime, space_id: i64) -> Result<UploadsFinished, String> {
    const FLUSH_BYTES: u64 = 8 * 1024 * 1024;
    // Per-transfer pending leaf records: (offset, size, leaf_hash).
    // Data bytes are discarded after hash + file write; only compact records are kept.
    let mut pending: std::collections::HashMap<String, Vec<(u64, u64, Digest)>> = std::collections::HashMap::new();
    let mut pending_bytes: std::collections::HashMap<String, u64> = std::collections::HashMap::new();

    loop {
        let env = recv_msg(framed).await?.ok_or("上传流中途断开")?;
        match env.payload {
            Some(ClientPayload::UploadChunk(chunk)) => {
                let info = match runtime.reader() {
                    Some(r) => r.ingest_info(&chunk.transfer_id)?,
                    None => runtime.store().ingest_info(&chunk.transfer_id)?,
                }.ok_or("上传会话不存在")?;
                if info.space_id != space_id {
                    return Err("上传会话不属于当前 Space".into());
                }
                // Write to file first (invariant: file write precedes SQLite commit).
                let mut file = OpenOptions::new().read(true).write(true).open(&info.temp_path).map_err(|err| err.to_string())?;
                file.seek(SeekFrom::Start(chunk.offset)).map_err(|err| err.to_string())?;
                file.write_all(&chunk.data).map_err(|err| err.to_string())?;
                // Compute leaf hash while data is in memory, then accumulate.
                let lhash = leaf_hash(&chunk.data);
                let chunk_size = chunk.data.len() as u64;
                let tid = chunk.transfer_id.clone();
                pending.entry(tid.clone()).or_default().push((chunk.offset, chunk_size, lhash));
                let total = pending_bytes.entry(tid.clone()).or_insert(0);
                *total += chunk_size;
                // Flush this transfer's batch when threshold is reached.
                if *total >= FLUSH_BYTES {
                    let batch = pending.remove(&tid).unwrap_or_default();
                    runtime.store().record_ingest_leaf_batch(&tid, &batch)?;
                    pending_bytes.remove(&tid);
                }
            }
            Some(ClientPayload::FinishUploads(req)) => {
                // Flush all remaining pending records before finishing.
                for (tid, batch) in pending.drain() {
                    runtime.store().record_ingest_leaf_batch(&tid, &batch)?;
                }
                pending_bytes.clear();
                let mut results = Vec::with_capacity(req.transfer_ids.len());
                for tid in req.transfer_ids {
                    match finish_one_upload(runtime, space_id, &tid) {
                        Ok(()) => results.push(UploadResult { transfer_id: tid, ok: true, error: String::new() }),
                        Err(err) => {
                            if let Ok(Some(info)) = match runtime.reader() {
                                Some(r) => r.ingest_info(&tid),
                                None => runtime.store().ingest_info(&tid),
                            } {
                                let _ = fs::remove_file(&info.temp_path);
                            }
                            let _ = runtime.store().cleanup_ingest(&tid);
                            results.push(UploadResult { transfer_id: tid, ok: false, error: err });
                        }
                    }
                }
                return Ok(UploadsFinished { results });
            }
            _ => return Err("上传阶段收到非上传数据帧".into()),
        }
    }
}

fn finish_one_upload(runtime: &ServerRuntime, space_id: i64, tid: &str) -> Result<(), String> {
    let info = match runtime.reader() {
        Some(r) => r.ingest_info(tid)?,
        None => runtime.store().ingest_info(tid)?,
    }.ok_or("上传会话不存在")?;
    if info.space_id != space_id {
        return Err("上传会话不属于当前 Space".into());
    }
    if !(match runtime.reader() {
        Some(r) => r.missing_ingest_ranges(tid)?,
        None => runtime.store().missing_ingest_ranges(tid)?,
    }).is_empty() {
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
    let computed = runtime.store().complete_ingest_hash(tid)?;
    if computed != info.expected_hash {
        return Err("暂存内容摘要与声明不符".into());
    }
    runtime.store().mark_ingest_ready(tid)
}

async fn handle_client_batch(
    framed: &mut SyncFramed,
    runtime: &ServerRuntime,
    root: &Path,
    session_space_id: i64,
    client_id: &str,
    device_name: &str,
    batch: ClientBatch,
) -> Result<ClientBatchResult, String> {
    if batch.ops.len() > MAX_BATCH_OPS {
        return Err("单批操作数超过上限".into());
    }
    if batch.wait_ms > 0 && batch.ops.is_empty() {
        let mut rx = runtime.subscribe_space_commits(session_space_id);
        let head_now = runtime.store().space_by_id(session_space_id)?.map_or(0, |s| s.head_rev);
        if head_now <= batch.client_cursor {
            let wait = std::time::Duration::from_millis(u64::from(batch.wait_ms.min(25_000)));
            let client_closed = tokio::select! {
                _ = tokio::time::timeout(wait, rx.changed()) => false,
                incoming = framed.recv::<ClientEnvelope>() => {
                    match incoming {
                        Ok(None) | Err(_) => true,
                        Ok(Some(_)) => false,
                    }
                }
            };
            if client_closed {
                return Err("长轮询期间客户端连接已断开".into());
            }
        }
    }
    runtime.recover_space(session_space_id)?;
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
        let mut store = runtime.store();
        let committed = store.commit_planned(space_id, client_id, batch.filter_version, &planned)?;
        for tid in &consumed_transfers {
            store.cleanup_ingest(tid)?;
        }
        store.delete_pending_op(&batch_id)?;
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
            let current = store.entry_at(space_id, &detail_path)?;
            let server_original = store.entry_at(space_id, &op.path)?;
            ack_items.push(AckItem {
                op_id: r.op_id.clone(),
                outcome: r.outcome.clone(),
                server_entry_rev: current.as_ref().map_or(r.entry_rev, |e| e.entry_rev),
                detail_path,
                entry: current.as_ref().map(entry_to_proto),
                request_path: op.path.clone(),
                server_entry: server_original.as_ref().map(entry_to_proto),
            });
        }
        let span = space_now.head_rev - batch.client_cursor;
        let need_snapshot = batch.client_cursor > space_now.head_rev || batch.client_cursor < 0 || span > 50_000;
        let events = if need_snapshot {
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
