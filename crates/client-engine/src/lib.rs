use hoping_sync_core::client_store::{
    BaseEntryUpdate, ClientStore, LocalEntryRecord, LocalOutboxOp,
};
use hoping_sync_core::hash::{content_hash_from_leaves, digest_from_hex, digest_from_slice, hex_digest, leaf_hash, ContentHasher, Digest, LEAF_SIZE};
use hoping_sync_core::rules::{
    ensure_parent_dirs, system_time_from_nanos, system_time_to_nanos, validate_relative_path, CompiledFilters, FilterRules,
};
use hoping_sync_core::store::{EntryRecord, EntryValue, KIND_DELETED, KIND_DIR, KIND_FILE};
use hoping_sync_net::tls::{client_connector, connect_tls};
use hoping_sync_net::FramedStream;
use hoping_sync_proto::*;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, FileTimes, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::TcpStream;
use tokio::runtime::Handle;
use tokio::sync::watch;
use walkdir::WalkDir;

type TlsFramed = FramedStream<tokio_rustls::TlsStream<TcpStream>>;
const LOCAL_STAGE_DIR: &str = ".hoping-sync-stage";
const LOCAL_TRASH_DIR: &str = ".hoping-sync-trash";
const OUTBOX_BATCH_LIMIT: usize = 400;

#[derive(Clone, Debug)]
pub struct ClientEngineConfig {
    pub data_dir: PathBuf,
    pub local_root: PathBuf,
    pub server_addr: String,
    pub server_ca_pem: Vec<u8>,
    pub auth_token: String,
    pub space_name: String,
    pub device_name: String,
    pub poll_interval_ms: u64,
    pub long_poll_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationItem {
    pub path: String,
    pub action: String,
    pub size: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationPreview {
    pub server_addr: String,
    pub space_name: String,
    pub upload_files: usize,
    pub download_files: usize,
    pub conflict_files: usize,
    pub unchanged_files: usize,
    pub upload_bytes: u64,
    pub download_bytes: u64,
    pub total_actions: usize,
    pub items: Vec<MigrationItem>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct SyncReport {
    pub uploaded_files: usize,
    pub downloaded_files: usize,
    pub deleted_files: usize,
    pub conflicts: usize,
    pub bytes_uploaded: u64,
    pub bytes_downloaded: u64,
    pub reused_bytes: u64,
    pub last_server_rev: i64,
    pub messages: Vec<String>,
}

struct Session {
    framed: TlsFramed,
    space_key: String,
    filter_version: u32,
    filter_json: String,
    need_snapshot: bool,
}

pub struct ClientEngine {
    config: ClientEngineConfig,
    store: ClientStore,
    root: PathBuf,
    local_identity: String,
    session: Option<Session>,
    failed_cooldown: HashMap<String, (String, Instant)>,
}

#[derive(Clone, Debug)]
struct LocalFile {
    record: LocalEntryRecord,
    hash: Digest,
}

#[derive(Clone, Debug)]
struct DownloadTask {
    path: String,
    size: u64,
    mtime_ns: i64,
    hash: Digest,
}

pub fn local_root_identity(root: &Path) -> Result<String, String> {
    let meta = root.metadata().map_err(|err| err.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(format!("{}:{}", meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok(format!("win:{}", meta.created().map(system_time_to_nanos).unwrap_or(0)))
    }
}

impl ClientEngine {
    pub fn new(config: ClientEngineConfig) -> Result<Self, String> {
        if !config.local_root.is_dir() {
            return Err(format!("本机同步目录不存在：{}", config.local_root.display()));
        }
        let root = config.local_root.canonicalize().map_err(|err| err.to_string())?;
        let local_identity = local_root_identity(&root)?;
        std::fs::create_dir_all(&config.data_dir).map_err(|err| err.to_string())?;
        let store = ClientStore::open(&config.data_dir.join("client_index.sqlite3"))?;
        Ok(Self { config, store, root, local_identity, session: None, failed_cooldown: HashMap::new() })
    }

    pub fn store(&self) -> &ClientStore {
        &self.store
    }

    pub async fn sync_once(&mut self) -> Result<SyncReport, String> {
        tokio::task::block_in_place(|| self.sync_with_wait_sync(0))
    }

    pub fn sync_once_sync(&mut self) -> Result<SyncReport, String> {
        self.sync_with_wait_sync(0)
    }

    fn sync_with_wait_sync(&mut self, wait_ms: u32) -> Result<SyncReport, String> {
        let rt = Handle::current();
        if self.session.is_none() {
            match connect_session(&self.store, &self.config, &self.local_identity, &rt) {
                Ok(session) => self.session = Some(session),
                Err(err) => {
                    self.session = None;
                    return Err(err);
                }
            }
        }
        let result = {
            let session = self.session.as_mut().unwrap();
            run_round(&mut self.store, &self.root, session, &mut self.failed_cooldown, wait_ms, &rt)
        };
        if result.is_err() {
            self.session = None;
        }
        result
    }

    pub async fn run_loop(&mut self, shutdown: watch::Receiver<bool>) -> Result<(), String> {
        self.run_loop_with(shutdown, |_| {}).await
    }

    pub async fn run_loop_with<F>(&mut self, mut shutdown: watch::Receiver<bool>, mut on_round: F) -> Result<(), String>
    where
        F: FnMut(&Result<SyncReport, String>),
    {
        let mut backoff_ms = 500u64;
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let wait_ms = self.config.long_poll_ms.min(25_000) as u32;
            let result = tokio::task::block_in_place(|| self.sync_with_wait_sync(wait_ms));
            on_round(&result);
            match result {
                Ok(_) => backoff_ms = 500,
                Err(err) => {
                    let wait = backoff_ms.min(30_000);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_millis(wait)) => {},
                        _ = shutdown.changed() => return Ok(()),
                    }
                    if !*shutdown.borrow() {
                        eprintln!("hoping-sync-client 同步暂未完成，{wait}ms 后重试：{err}");
                    }
                    backoff_ms = (backoff_ms * 2).min(30_000);
                    continue;
                }
            }
            if wait_ms == 0 {
                let interval = Duration::from_millis(self.config.poll_interval_ms.max(50));
                tokio::select! {
                    _ = tokio::time::sleep(interval) => {},
                    _ = shutdown.changed() => return Ok(()),
                }
            } else {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(5)) => {},
                    _ = shutdown.changed() => return Ok(()),
                }
            }
        }
    }

    pub async fn preview_migration(&self) -> Result<MigrationPreview, String> {
        tokio::task::block_in_place(|| self.preview_migration_sync())
    }

    pub fn preview_migration_sync(&self) -> Result<MigrationPreview, String> {
        let rt = Handle::current();
        let mut session = connect_session(&self.store, &self.config, &self.local_identity, &rt)?;
        let filter_rules: FilterRules = serde_json::from_str(&session.filter_json).unwrap_or_default();
        let rules = filter_rules.compile()?;
        let cached = self.store.all_local_entries(&session.space_key)?;
        let root_dev = {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                self.root.metadata().map_err(|err| err.to_string())?.dev()
            }
            #[cfg(not(unix))]
            { 0 }
        };
        let (local_map, _) = scan_local(&self.root, &rules, &cached, root_dev)?;
        let state = self.store.space_state(&session.space_key)?;
        let known_fv = state.map_or(session.filter_version as i64, |s| s.filter_version) as u32;
        let (_, _, _, entries) = fetch_snapshot(&mut session.framed, known_fv, &rt)?;
        let mut server_map = HashMap::new();
        for entry in entries {
            server_map.insert(entry.path.clone(), entry);
        }

        let mut preview = MigrationPreview {
            server_addr: self.config.server_addr.clone(),
            space_name: self.config.space_name.clone(),
            upload_files: 0,
            download_files: 0,
            conflict_files: 0,
            unchanged_files: 0,
            upload_bytes: 0,
            download_bytes: 0,
            total_actions: 0,
            items: Vec::new(),
        };
        let mut all_paths: Vec<String> = local_map.keys().cloned().collect();
        for key in server_map.keys() {
            if !all_paths.contains(key) {
                all_paths.push(key.clone());
            }
        }
        all_paths.sort();
        for path in all_paths {
            let local = local_map.get(&path);
            let server = server_map.get(&path);
            let (action, size) = match (local, server) {
                (Some(l), None) => {
                    preview.upload_files += 1;
                    preview.upload_bytes += l.record.size.max(0) as u64;
                    ("upload".to_string(), l.record.size.max(0) as u64)
                }
                (None, Some(s)) if s.kind == KIND_FILE => {
                    preview.download_files += 1;
                    let size = s.size.max(0) as u64;
                    preview.download_bytes += size;
                    ("download".to_string(), size)
                }
                (Some(l), Some(s)) if s.kind == KIND_FILE => {
                    if l.hash == s.content_hash.unwrap_or_default() {
                        preview.unchanged_files += 1;
                        continue;
                    }
                    preview.conflict_files += 1;
                    ("conflict".to_string(), l.record.size.max(0) as u64)
                }
                _ => continue,
            };
            preview.total_actions += 1;
            if preview.items.len() < 200 {
                preview.items.push(MigrationItem { path, action, size });
            }
        }
        Ok(preview)
    }
}


const CLIENT_DELTA_MIN_SIZE: u64 = 4 * 1024 * 1024;

fn hash_file_leaves(path: &Path, size: u64) -> Result<Vec<Digest>, String> {
    let mut file = File::open(path).map_err(|err| err.to_string())?;
    let before = file.metadata().map_err(|err| err.to_string())?;
    let before_mtime = system_time_to_nanos(before.modified().map_err(|err| err.to_string())?);
    let mut leaves = Vec::new();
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
    if after.len() != size || system_time_to_nanos(after.modified().map_err(|err| err.to_string())?) != before_mtime {
        return Err(format!("文件在计算块哈希期间发生变化：{}", path.display()));
    }
    Ok(leaves)
}

fn pack_hashes(leaves: &[Digest]) -> Vec<u8> {
    let mut out = Vec::with_capacity(leaves.len() * 32);
    for leaf in leaves {
        out.extend_from_slice(leaf);
    }
    out
}

fn hash_file(path: &Path, size: u64) -> Result<Digest, String> {
    let mut file = File::open(path).map_err(|err| err.to_string())?;
    let mut hasher = ContentHasher::new(size);
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        let n = file.read(&mut buf).map_err(|err| err.to_string())?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n])?;
    }
    hasher.finalize()
}

fn file_stamp(meta: &fs::Metadata, mtime_ns: i64) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        format!("{}:{}:{}", meta.ino(), meta.len(), mtime_ns)
    }
    #[cfg(not(unix))]
    {
        format!("{}:{}", meta.len(), mtime_ns)
    }
}

fn scan_local(root: &Path, rules: &CompiledFilters, cached: &[LocalEntryRecord], root_dev: u64) -> Result<(HashMap<String, LocalFile>, Vec<LocalEntryRecord>), String> {
    let cache_map: HashMap<&str, &LocalEntryRecord> = cached.iter().map(|r| (r.path.as_str(), r)).collect();
    let mut map = HashMap::new();
    let mut records = Vec::new();
    for entry in WalkDir::new(root)
        .follow_root_links(false)
        .into_iter()
        .filter_entry(|e| {
            if e.path() == root {
                return true;
            }
            let name = e.file_name().to_string_lossy();
            !rules.excludes(&name, e.file_type().is_dir())
        })
    {
        let entry = entry.map_err(|err| err.to_string())?;
        if entry.path() == root {
            continue;
        }
        if entry.file_type().is_symlink() {
            return Err(format!("同步目录包含符号链接：{}", entry.path().display()));
        }
        let rel = entry.path().strip_prefix(root).map_err(|err| err.to_string())?
            .to_str().ok_or("文件名不是 UTF-8")?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let name = entry.file_name().to_string_lossy();
        if rules.excludes(&name, entry.file_type().is_dir()) {
            continue;
        }
        let meta = entry.metadata().map_err(|err| err.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.dev() != root_dev {
                return Err(format!("禁止跨文件系统同步：{rel}"));
            }
        }
        if meta.is_dir() || !meta.is_file() {
            continue;
        }
        let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
        let stamp = file_stamp(&meta, mtime_ns);
        let hash = if let Some(old) = cache_map.get(rel.as_str()).copied() {
            if old.stamp == stamp {
                if let Some(h) = old.content_hash {
                    h
                } else {
                    hash_file(entry.path(), meta.len())?
                }
            } else {
                hash_file(entry.path(), meta.len())?
            }
        } else {
            hash_file(entry.path(), meta.len())?
        };
        let rec = LocalEntryRecord {
            path: rel.clone(),
            kind: KIND_FILE,
            size: meta.len() as i64,
            mtime_ns,
            stamp,
            content_hash: Some(hash),
            dirty: false,
        };
        records.push(rec.clone());
        map.insert(rel, LocalFile { record: rec, hash });
    }
    Ok((map, records))
}

fn hash_hex(digest: Digest) -> String {
    hex_digest(&digest)
}

fn op_digest_from_hex(text: &str) -> Result<Vec<u8>, String> {
    if text.is_empty() {
        Ok(Vec::new())
    } else {
        Ok(digest_from_hex(text)?.to_vec())
    }
}

fn opt_hash_hex(digest: Option<Digest>) -> String {
    digest.map(hash_hex).unwrap_or_default()
}

fn base_fields(base: Option<&EntryRecord>) -> (u32, u64, String) {
    match base {
        Some(entry) if entry.kind == KIND_FILE => (
            1,
            entry.size.max(0) as u64,
            opt_hash_hex(entry.content_hash),
        ),
        Some(entry) if entry.kind == KIND_DIR => (2, 0, String::new()),
        _ => (0, 0, String::new()),
    }
}

fn make_outbox_put(space_key: &str, local: &LocalFile, base: Option<&EntryRecord>) -> LocalOutboxOp {
    let hash = local.hash;
    let mtime = local.record.mtime_ns;
    let size = local.record.size.max(0) as u64;
    let (base_kind, base_size, base_hex) = base_fields(base);
    let mut id_material = Vec::new();
    id_material.extend_from_slice(space_key.as_bytes());
    id_material.push(0);
    id_material.extend_from_slice(local.record.path.as_bytes());
    id_material.extend_from_slice(&hash);
    id_material.extend_from_slice(&size.to_le_bytes());
    id_material.extend_from_slice(&mtime.to_le_bytes());
    let op_id = format!("op-{}", hex_digest(blake3::hash(&id_material).as_bytes()));
    let transfer_id = format!("tr-{}", hex_digest(blake3::hash(hash_hex(hash).as_bytes()).as_bytes()));
    LocalOutboxOp {
        op_id,
        space_id: space_key.to_string(),
        path: local.record.path.clone(),
        kind: "put".into(),
        size,
        mtime_ns: mtime,
        hash_hex: hash_hex(hash),
        base_kind,
        base_size,
        base_hash_hex: base_hex,
        transfer_id,
    }
}

fn make_outbox_remove(space_key: &str, path: &str, base: &EntryRecord) -> LocalOutboxOp {
    let base_hash = base.content_hash.unwrap_or([0u8; 32]);
    let (base_kind, base_size, base_hex) = base_fields(Some(base));
    let mut material = Vec::new();
    material.extend_from_slice(b"remove\0");
    material.extend_from_slice(path.as_bytes());
    material.extend_from_slice(&base_hash);
    let op_id = format!("op-{}", hex_digest(blake3::hash(&material).as_bytes()));
    LocalOutboxOp {
        op_id,
        space_id: space_key.to_string(),
        path: path.to_string(),
        kind: "remove".into(),
        size: base.size.max(0) as u64,
        mtime_ns: base.mtime_ns,
        hash_hex: String::new(),
        base_kind,
        base_size,
        base_hash_hex: base_hex,
        transfer_id: String::new(),
    }
}

fn connect_session(store: &ClientStore, cfg: &ClientEngineConfig, local_identity: &str, rt: &Handle) -> Result<Session, String> {
    let tcp = rt.block_on(TcpStream::connect(&cfg.server_addr)).map_err(|err| format!("连接服务端 {} 失败：{err}", cfg.server_addr))?;
    tcp.set_nodelay(true).ok();
    let connector = client_connector(&cfg.server_ca_pem)?;
    let tls = rt.block_on(connect_tls(&connector, tcp)).map_err(|err| format!("TLS 握手失败（请核对 CA 证书）：{err}"))?;
    let mut framed = FramedStream::with_max_frame(tls, MAX_STREAM_FRAME);
    let hello = Hello {
        min_major: PROTOCOL_MAJOR,
        max_major: PROTOCOL_MAJOR,
        max_minor: PROTOCOL_MINOR,
        client_id: store.client_id()?,
        device_name: cfg.device_name.clone(),
        space_name: cfg.space_name.clone(),
        last_server_rev: 0,
        filter_version: 0,
        capabilities: 0,
        auth_token: cfg.auth_token.clone(),
    };
    rt.block_on(framed.send(&ClientEnvelope { payload: Some(ClientPayload::Hello(hello)) })).map_err(|err| err.to_string())?;
    let env: ServerEnvelope = rt.block_on(framed.recv()).map_err(|err| err.to_string())?.ok_or("服务端在握手时关闭连接")?;
    match env.payload {
        Some(ServerPayload::Welcome(w)) => {
            let space_key = format!("{}#{}", cfg.server_addr, w.space_id);
            store.ensure_space(&space_key, w.filter_version as i64, local_identity)?;
            if let Some(state) = store.space_state(&space_key)? {
                if state.root_identity != local_identity {
                    return Err("本机同步目录标识已变化，请检查挂载或新建数据目录绑定".into());
                }
            }
            Ok(Session {
                framed,
                space_key,
                filter_version: w.filter_version,
                filter_json: w.filter_json,
                need_snapshot: false,
            })
        }
        Some(ServerPayload::Error(e)) => Err(format!("服务端拒绝连接（code={}）：{}", e.code, e.message)),
        _ => Err("服务端握手响应异常".into()),
    }
}

fn send_req(framed: &mut TlsFramed, payload: ClientPayload, rt: &Handle) -> Result<(), String> {
    rt.block_on(framed.send(&ClientEnvelope { payload: Some(payload) })).map_err(|err| err.to_string())
}

fn recv_res(framed: &mut TlsFramed, rt: &Handle) -> Result<ServerPayload, String> {
    let env: ServerEnvelope = rt.block_on(framed.recv()).map_err(|err| err.to_string())?.ok_or("服务端关闭了连接")?;
    match env.payload {
        Some(ServerPayload::Error(e)) => Err(format!("服务端返回错误（code={}）：{}", e.code, e.message)),
        Some(payload) => Ok(payload),
        None => Err("服务端返回空消息".into()),
    }
}

fn entry_from_proto(meta: &EntryMeta) -> Result<EntryRecord, String> {
    validate_relative_path(&meta.path)?;
    let hash = if meta.kind == KIND_FILE as u32 {
        if meta.content_hash.len() != 32 {
            return Err(format!("文件条目摘要长度非法：{}", meta.path));
        }
        Some(digest_from_slice(&meta.content_hash)?)
    } else {
        None
    };
    Ok(EntryRecord {
        path: meta.path.clone(),
        kind: meta.kind as i32,
        size: meta.size as i64,
        mtime_ns: meta.mtime_ns,
        content_hash: hash,
        entry_rev: meta.entry_rev,
    })
}

fn entry_value_from_record(entry: &EntryRecord) -> EntryValue {
    EntryValue {
        kind: entry.kind,
        size: entry.size.max(0) as u64,
        mtime_ns: entry.mtime_ns,
        hash: entry.content_hash,
    }
}

fn fetch_snapshot(framed: &mut TlsFramed, known_filter_version: u32, rt: &Handle) -> Result<(i64, u32, String, Vec<EntryRecord>), String> {
    send_req(framed, ClientPayload::GetSnapshot(GetSnapshotRequest { known_filter_version }), rt)?;
    let mut entries = Vec::new();
    let mut seen_fv: Option<u32> = None;
    loop {
        match recv_res(framed, rt)? {
            ServerPayload::SnapshotPage(page) => {
                if seen_fv.is_some_and(|prev| prev != page.filter_version) {
                    return Err("快照期间过滤版本发生变化".into());
                }
                seen_fv = Some(page.filter_version);
                let fv = page.filter_version;
                let json = page.filter_json;
                for meta in &page.entries {
                    entries.push(entry_from_proto(meta)?);
                }
                if page.done {
                    return Ok((page.head_rev, fv, json, entries));
                }
            }
            _ => return Err("快照请求返回了非快照消息".into()),
        }
    }
}

/// Pure snapshot merge planner: returns immediate base updates for converged
/// paths and download tasks for files that must be fetched from server. Paths
/// with local divergent edits keep their old base row so the normal diff step
/// generates per-path three-way Put operations afterward.
fn plan_snapshot_alignment(
    old_base: &HashMap<String, EntryRecord>,
    server: &HashMap<String, EntryRecord>,
    local: &HashMap<String, LocalFile>,
) -> (Vec<BaseEntryUpdate>, Vec<DownloadTask>) {
    let mut paths = HashSet::new();
    paths.extend(old_base.keys().cloned());
    paths.extend(server.keys().cloned());
    paths.extend(local.keys().cloned());

    let mut base_updates = Vec::new();
    let mut downloads = Vec::new();
    for path in paths {
        let b = old_base.get(&path);
        let s = server.get(&path);
        let l = local.get(&path);
        match s {
            Some(srv) if srv.kind == KIND_FILE => {
                let local_matches = l.is_some_and(|f| f.hash == srv.content_hash.unwrap_or_default() && f.record.size == srv.size);
                if local_matches {
                    base_updates.push(BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(srv)) });
                } else {
                    let local_clean_or_absent = match l {
                        None => b.is_none() || matches!(b.map(|x| x.kind), Some(KIND_DELETED)),
                        Some(f) => b.and_then(|be| be.content_hash).is_some_and(|bh| bh == f.hash) && b.is_some_and(|be| be.size == f.record.size),
                    };
                    if local_clean_or_absent {
                        downloads.push(DownloadTask {
                            path: path.clone(),
                            size: srv.size.max(0) as u64,
                            mtime_ns: srv.mtime_ns,
                            hash: srv.content_hash.unwrap_or_default(),
                        });
                        base_updates.push(BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(srv)) });
                    }
                    // Divergent local file: leave base_entries[path] untouched so
                    // diff vs base produces a Put with true ancestor hash.
                }
            }
            _ => {
                if b.is_some() {
                    base_updates.push(BaseEntryUpdate { path: path.clone(), delete: true, value: None });
                }
            }
        }
    }
    (base_updates, downloads)
}

fn local_trash_file(root: &Path, rel: &str) -> Result<(), String> {
    let src = hoping_sync_core::rules::checked_join(root, rel)?;
    if !src.exists() {
        return Ok(());
    }
    let trash_root = root.join(LOCAL_TRASH_DIR);
    if let Ok(meta) = fs::symlink_metadata(&trash_root) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err("本机回收目录异常".into());
        }
    } else {
        fs::create_dir(&trash_root).map_err(|err| err.to_string())?;
    }
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
    let dest = trash_root.join(format!("{stamp}")).join(rel);
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(|err| err.to_string())?;
    }
    fs::rename(&src, &dest).map_err(|err| format!("移入本机回收目录失败 {rel}：{err}"))
}

fn download_files(framed: &mut TlsFramed, root: &Path, tasks: &[DownloadTask], rt: &Handle) -> Result<u64, String> {
    if tasks.is_empty() {
        return Ok(0);
    }
    let stage_dir = root.join(LOCAL_STAGE_DIR);
    if let Ok(meta) = fs::symlink_metadata(&stage_dir) {
        if !meta.is_dir() || meta.file_type().is_symlink() {
            return Err("本机暂存目录异常".into());
        }
    } else {
        fs::create_dir(&stage_dir).map_err(|err| err.to_string())?;
    }
    let items: Vec<DownloadItem> = tasks.iter().map(|t| DownloadItem {
        path: t.path.clone(),
        expected_hash: t.hash.to_vec(),
        mtime_ns: t.mtime_ns,
    }).collect();
    send_req(framed, ClientPayload::DownloadFiles(DownloadFilesRequest { items }), rt)?;

    let mut bytes = 0u64;
    for (index, task) in tasks.iter().enumerate() {
        let index = index as u32;
        let start = match recv_res(framed, rt)? {
            ServerPayload::DownloadFileStart(s) if s.index == index => s,
            _ => return Err("下载流缺少文件头".into()),
        };
        if start.content_hash != task.hash.to_vec() || start.size != task.size {
            return Err(format!("下载文件头与请求不符：{}", task.path));
        }
        let stage_path = stage_dir.join(format!("dl-{index}-{}.part", uuid_like()));
        let mut file = OpenOptions::new().write(true).create(true).truncate(true).open(&stage_path).map_err(|err| err.to_string())?;
        let mut hasher = ContentHasher::new(task.size);
        let mut received = 0u64;
        loop {
            match recv_res(framed, rt)? {
                ServerPayload::DownloadChunk(c) if c.index == index => {
                    if c.offset != received {
                        return Err("下载块偏移不连续".into());
                    }
                    file.write_all(&c.data).map_err(|err| err.to_string())?;
                    hasher.update(&c.data)?;
                    received += c.data.len() as u64;
                }
                ServerPayload::DownloadFileEnd(end) if end.index == index => break,
                _ => return Err("下载流消息顺序异常".into()),
            }
        }
        if received != task.size {
            return Err(format!("下载字节数不完整：{}", task.path));
        }
        file.sync_all().map_err(|err| err.to_string())?;
        drop(file);
        if hasher.finalize()? != task.hash {
            let _ = fs::remove_file(&stage_path);
            return Err(format!("下载内容哈希校验失败：{}", task.path));
        }
        set_mtime(&stage_path, start.mtime_ns)?;
        let target = ensure_parent_dirs(root, &task.path)?;
        if let Ok(meta) = fs::symlink_metadata(&target) {
            if meta.is_dir() || meta.file_type().is_symlink() {
                return Err(format!("下载目标被目录或链接占用：{}", task.path));
            }
        }
        #[cfg(not(unix))]
        if target.exists() {
            fs::remove_file(&target).map_err(|err| err.to_string())?;
        }
        fs::rename(&stage_path, &target).map_err(|err| format!("本地原子落盘失败 {}：{err}", task.path))?;
        bytes += task.size;
    }
    Ok(bytes)
}

fn uuid_like() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let n = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("{:x}", n ^ std::process::id() as u128)
}

fn set_mtime(path: &Path, mtime_ns: i64) -> Result<(), String> {
    let file = OpenOptions::new().write(true).open(path).map_err(|err| err.to_string())?;
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(mtime_ns))).map_err(|err| err.to_string())
}

fn run_round(
    store: &mut ClientStore,
    root: &Path,
    session: &mut Session,
    failed_cooldown: &mut HashMap<String, (String, Instant)>,
    wait_ms: u32,
    rt: &Handle,
) -> Result<SyncReport, String> {
    let mut report = SyncReport::default();
    let space_key = session.space_key.clone();
    let mut state = store.space_state(&space_key)?.ok_or("本地 Space 状态未初始化")?;

    let filter_rules: FilterRules = serde_json::from_str(&session.filter_json).unwrap_or_default();
    let rules = filter_rules.compile()?;
    let cached_local = store.all_local_entries(&space_key)?;
    let root_dev = {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            root.metadata().map_err(|err| err.to_string())?.dev()
        }
        #[cfg(not(unix))]
        { 0 }
    };
    let (mut local_map, local_records) = scan_local(root, &rules, &cached_local, root_dev)?;
    store.replace_local_cache(&space_key, &local_records)?;

    let need_snapshot = !state.base_initialized || session.need_snapshot;
    if need_snapshot {
        let (snapshot_rev, fv, fj, entries) = fetch_snapshot(&mut session.framed, state.filter_version as u32, rt)?;
        let mut server_map = HashMap::new();
        for entry in entries {
            server_map.insert(entry.path.clone(), entry);
        }
        let old_base_map: HashMap<String, EntryRecord> = store.all_base_entries(&space_key)?.into_iter().map(|e| (e.path.clone(), e)).collect();

        // Handle server-side deletions against clean local copies immediately.
        let mut local_changes: Vec<(String, Option<LocalEntryRecord>)> = Vec::new();
        for (path, old) in &old_base_map {
            if !server_map.contains_key(path) {
                let clean_local = local_map.get(path).is_some_and(|lf| Some(lf.hash) == old.content_hash && lf.record.size == old.size);
                if clean_local || !local_map.contains_key(path) {
                    if clean_local {
                        local_trash_file(root, path)?;
                        report.deleted_files += 1;
                    }
                    local_changes.push((path.clone(), None));
                }
            }
        }

        let (mut base_updates, downloads) = plan_snapshot_alignment(&old_base_map, &server_map, &local_map);
        base_updates.retain(|u| !u.delete);
        for (path, _) in &local_changes {
            base_updates.push(BaseEntryUpdate { path: path.clone(), delete: true, value: None });
        }
        let mut local_updates: HashMap<String, Option<LocalEntryRecord>> = local_changes.into_iter().collect();
        for dl in &downloads {
            local_updates.insert(dl.path.clone(), Some(LocalEntryRecord {
                path: dl.path.clone(), kind: KIND_FILE, size: dl.size as i64, mtime_ns: dl.mtime_ns,
                stamp: String::new(), content_hash: Some(dl.hash), dirty: false,
            }));
        }
        report.bytes_downloaded += download_files(&mut session.framed, root, &downloads, rt)?;
        report.downloaded_files += downloads.len();

        // Fix stamp on downloaded entries so cached hashes are reused next scan.
        for (path, rec) in local_updates.iter_mut() {
            if let Some(r) = rec {
                if let Ok(meta) = fs::symlink_metadata(root.join(path)) {
                    r.mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
                    r.stamp = file_stamp(&meta, r.mtime_ns);
                }
            }
        }
        for (path, rec) in &local_updates {
            match rec {
                Some(r) if r.content_hash.is_some() => {
                    local_map.insert(path.clone(), LocalFile { record: r.clone(), hash: r.content_hash.unwrap() });
                }
                _ => {
                    local_map.remove(path);
                }
            }
        }
        let local_vec: Vec<(String, Option<LocalEntryRecord>)> = local_updates.into_iter().collect();
        store.commit_applied_events(&space_key, state.last_server_rev, snapshot_rev, &base_updates, &local_vec)?;
        state.last_server_rev = snapshot_rev;
        state.filter_version = fv as i64;
        state.base_initialized = true;
        session.filter_version = fv;
        session.filter_json = fj;
        session.need_snapshot = false;
    }

    // Build local diff -> persistent per-path outbox.
    let base_map: HashMap<String, EntryRecord> = store.all_base_entries(&space_key)?.into_iter().map(|e| (e.path.clone(), e)).collect();
    let mut dirty_paths = HashSet::new();
    for (path, local) in &local_map {
        let base = base_map.get(path);
        let same = base.is_some_and(|b| b.kind == KIND_FILE && b.content_hash == Some(local.hash) && b.size == local.record.size);
        if same {
            continue;
        }
        let op = make_outbox_put(&space_key, local, base);
        if let Some((last_op_id, when)) = failed_cooldown.get(&op.path) {
            if last_op_id == &op.op_id && when.elapsed() < Duration::from_secs(30) {
                continue;
            }
        }
        dirty_paths.insert(path.clone());
        store.enqueue_outbox(&op)?;
    }
    for (path, base) in &base_map {
        if base.kind == KIND_FILE && !local_map.contains_key(path) {
            let op = make_outbox_remove(&space_key, path, base);
            dirty_paths.insert(path.clone());
            store.enqueue_outbox(&op)?;
        }
    }
    let stale_outbox: Vec<String> = store.outbox_all()?.into_iter()
        .filter(|op| op.space_id == space_key && !dirty_paths.contains(&op.path))
        .map(|op| op.op_id)
        .collect();
    if !stale_outbox.is_empty() {
        store.ack_outbox(&stale_outbox)?;
    }

    let outbox = store.outbox_batch(OUTBOX_BATCH_LIMIT)?;
    let mut skip_upload_ids = HashSet::new();
    let mut ok_transfers = HashSet::new();
    let mut failed_transfers: HashMap<String, String> = HashMap::new();

    let puts: Vec<&LocalOutboxOp> = outbox.iter().filter(|op| op.kind == "put").collect();
    if !puts.is_empty() {
        let mut prep_items = Vec::with_capacity(puts.len());
        for op in &puts {
            let content_bytes = op_digest_from_hex(&op.hash_hex).unwrap_or_default();
            let expected_hash = digest_from_slice(&content_bytes).unwrap_or_default();
            let mut block_hashes = Vec::new();
            if op.size >= CLIENT_DELTA_MIN_SIZE {
                if let Ok(leaves) = hash_file_leaves(&root.join(&op.path), op.size) {
                    if content_hash_from_leaves(op.size, &leaves).ok() == Some(expected_hash) {
                        block_hashes = pack_hashes(&leaves);
                    }
                }
            }
            prep_items.push(PrepareItem {
                transfer_id: op.transfer_id.clone(),
                path: op.path.clone(),
                size: op.size,
                mtime_ns: op.mtime_ns,
                content_hash: content_bytes,
                block_hashes,
            });
        }
        send_req(&mut session.framed, ClientPayload::PrepareUploads(PrepareUploadsRequest { items: prep_items }), rt)?;
        let prepared = match recv_res(&mut session.framed, rt)? {
            ServerPayload::PreparedUploads(p) => p,
            _ => return Err("上传准备响应类型错误".into()),
        };
        let mut finish_ids = Vec::new();
        for item in prepared.items {
            if item.skip_upload {
                if let Some(op) = puts.iter().find(|op| op.transfer_id == item.transfer_id) {
                    report.reused_bytes += op.size;
                }
                skip_upload_ids.insert(item.transfer_id.clone());
                continue;
            }
            let mut needed: u64 = item.missing_ranges.chunks_exact(2).map(|p| p[1].saturating_sub(p[0])).sum();
            if let Some(op) = puts.iter().find(|op| op.transfer_id == item.transfer_id) {
                needed = needed.min(op.size);
                report.reused_bytes += op.size - needed;
            }
            finish_ids.push(item.transfer_id.clone());
            if item.missing_ranges.is_empty() {
                continue;
            }
            let local_op = puts.iter().find(|op| op.transfer_id == item.transfer_id).copied();
            let Some(op) = local_op else { continue };
            let full = root.join(&op.path);
            let mut file = File::open(&full).map_err(|err| format!("打开待上传文件失败 {}：{err}", op.path))?;
            let before = file.metadata().map_err(|err| err.to_string())?;
            let before_mtime = system_time_to_nanos(before.modified().map_err(|err| err.to_string())?);
            if before.len() != op.size || before_mtime != op.mtime_ns {
                return Err(format!("文件在上传前已变化：{}", op.path));
            }
            for pair in item.missing_ranges.chunks_exact(2) {
                let (start, end) = (pair[0], pair[1]);
                let mut offset = start;
                while offset < end {
                    let len = ((end - offset) as usize).min(WIRE_CHUNK_SIZE as usize);
                    let mut data = vec![0u8; len];
                    file.seek(SeekFrom::Start(offset)).map_err(|err| err.to_string())?;
                    file.read_exact(&mut data).map_err(|err| err.to_string())?;
                    report.bytes_uploaded += len as u64;
                    send_req(&mut session.framed, ClientPayload::UploadChunk(UploadChunk {
                        transfer_id: item.transfer_id.clone(),
                        offset,
                        data,
                    }), rt)?;
                    offset += len as u64;
                }
            }
            let after = file.metadata().map_err(|err| err.to_string())?;
            if after.len() != op.size || system_time_to_nanos(after.modified().map_err(|err| err.to_string())?) != op.mtime_ns {
                return Err(format!("文件在上传读取期间发生变化：{}", op.path));
            }
        }
        send_req(&mut session.framed, ClientPayload::FinishUploads(FinishUploadsRequest { transfer_ids: finish_ids }), rt)?;
        match recv_res(&mut session.framed, rt)? {
            ServerPayload::UploadsFinished(fin) => {
                for r in fin.results {
                    if r.ok {
                        ok_transfers.insert(r.transfer_id);
                    } else {
                        failed_transfers.insert(r.transfer_id, r.error);
                    }
                }
            }
            _ => return Err("上传完成响应类型错误".into()),
        }
    }

    let mut client_ops = Vec::new();
    for op in &outbox {
        if op.kind == "put" {
            if failed_transfers.contains_key(&op.transfer_id) {
                continue;
            }
            if !ok_transfers.contains(&op.transfer_id) && !skip_upload_ids.contains(&op.transfer_id) {
                continue;
            }
            client_ops.push(ClientOp {
                op_id: op.op_id.clone(),
                path: op.path.clone(),
                op: op_kind::PUT,
                base_kind: op.base_kind,
                base_size: op.base_size,
                base_hash: op_digest_from_hex(&op.base_hash_hex)?,
                size: op.size,
                mtime_ns: op.mtime_ns,
                content_hash: op_digest_from_hex(&op.hash_hex)?,
                transfer_id: op.transfer_id.clone(),
            });
        } else {
            client_ops.push(ClientOp {
                op_id: op.op_id.clone(),
                path: op.path.clone(),
                op: op_kind::REMOVE,
                base_kind: op.base_kind,
                base_size: op.base_size,
                base_hash: op_digest_from_hex(&op.base_hash_hex)?,
                size: 0,
                mtime_ns: 0,
                content_hash: Vec::new(),
                transfer_id: String::new(),
            });
        }
    }
    for (tid, err) in &failed_transfers {
        report.messages.push(format!("上传失败（transfer {tid}）：{err}"));
    }

    send_req(&mut session.framed, ClientPayload::ClientBatch(ClientBatch {
        client_cursor: state.last_server_rev,
        filter_version: session.filter_version,
        ops: client_ops,
        wait_ms,
    }), rt)?;
    let result = match recv_res(&mut session.framed, rt)? {
        ServerPayload::ClientBatchResult(r) => r,
        _ => return Err("同步提交响应类型错误".into()),
    };

    if result.need_snapshot || result.filter_version != session.filter_version {
        session.filter_version = result.filter_version;
        session.filter_json = result.filter_json;
        session.need_snapshot = true;
        report.last_server_rev = state.last_server_rev;
        return Ok(report);
    }

    let mut to_ack_outbox: Vec<String> = Vec::new();
    let mut base_updates: BTreeMap<String, BaseEntryUpdate> = BTreeMap::new();
    let mut local_updates: BTreeMap<String, Option<LocalEntryRecord>> = BTreeMap::new();
    let mut downloads: BTreeMap<String, DownloadTask> = BTreeMap::new();

    if let Some(ack) = result.ack {
        for item in &ack.items {
            to_ack_outbox.push(item.op_id.clone());
            failed_cooldown.remove(&item.request_path);
            match item.outcome.as_str() {
                "committed" | "deleted" | "already_converged" => {
                    report.uploaded_files += usize::from(item.outcome == "committed");
                    if item.detail_path != item.request_path {
                        // Conflict copy created: preserve both versions on client and base.
                        report.conflicts += 1;
                        report.messages.push(format!("冲突保留两份：{} 与 {}", item.request_path, item.detail_path));
                        if let Some(server_entry) = &item.server_entry {
                            if server_entry.kind == KIND_FILE as u32 {
                                let rec = entry_from_proto(server_entry)?;
                                downloads.insert(item.request_path.clone(), DownloadTask {
                                    path: item.request_path.clone(),
                                    size: server_entry.size,
                                    mtime_ns: server_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                });
                                base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                            }
                        }
                        if let Some(copy_entry) = &item.entry {
                            if copy_entry.kind == KIND_FILE as u32 {
                                let rec = entry_from_proto(copy_entry)?;
                                downloads.insert(item.detail_path.clone(), DownloadTask {
                                    path: item.detail_path.clone(),
                                    size: copy_entry.size,
                                    mtime_ns: copy_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                });
                                base_updates.insert(item.detail_path.clone(), BaseEntryUpdate { path: item.detail_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                            }
                        }
                    } else if item.outcome == "deleted" || item.entry.as_ref().is_none_or(|e| e.kind == KIND_DELETED as u32) {
                        base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: true, value: None });
                        local_updates.insert(item.request_path.clone(), None);
                    } else if let Some(entry_meta) = &item.entry {
                        let rec = entry_from_proto(entry_meta)?;
                        base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                    }
                }
                "pull_server" => {
                    if let Some(server_entry) = item.server_entry.as_ref().or(item.entry.as_ref()) {
                        if server_entry.kind == KIND_FILE as u32 {
                            let rec = entry_from_proto(server_entry)?;
                            let local_has = local_map.get(&item.request_path).is_some_and(|l| l.hash == rec.content_hash.unwrap_or_default());
                            if !local_has {
                                downloads.insert(item.request_path.clone(), DownloadTask {
                                    path: item.request_path.clone(),
                                    size: server_entry.size,
                                    mtime_ns: server_entry.mtime_ns,
                                    hash: rec.content_hash.unwrap_or_default(),
                                });
                            }
                            base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
                        } else {
                            base_updates.insert(item.request_path.clone(), BaseEntryUpdate { path: item.request_path.clone(), delete: true, value: None });
                        }
                    }
                }
                other => {
                    report.messages.push(format!("路径 {} 未提交：{other}", item.request_path));
                    failed_cooldown.insert(item.request_path.clone(), (item.op_id.clone(), Instant::now()));
                }
            }
        }
    }

    let mut cursor = state.last_server_rev;
    for event in &result.events {
        if event.rev <= cursor {
            continue;
        }
        if event.rev != cursor + 1 {
            session.need_snapshot = true;
            break;
        }
        let Some(meta) = &event.entry else {
            session.need_snapshot = true;
            break;
        };
        let path = event.path.clone();
        cursor = event.rev;
        if event.kind == event_kind::DELETE || meta.kind == KIND_DELETED as u32 {
            let clean_local = local_map.get(&path).is_some_and(|lf| {
                base_map.get(&path).and_then(|b| b.content_hash).is_some_and(|bh| bh == lf.hash)
            });
            if clean_local || !local_map.contains_key(&path) {
                if clean_local {
                    local_trash_file(root, &path)?;
                    report.deleted_files += 1;
                }
                local_updates.insert(path.clone(), None);
            }
            base_updates.insert(path, BaseEntryUpdate { path: event.path.clone(), delete: true, value: None });
            downloads.remove(&event.path);
        } else if meta.kind == KIND_FILE as u32 {
            let rec = entry_from_proto(meta)?;
            let target_hash = rec.content_hash.unwrap_or_default();
            let local_has = local_map.get(&path).is_some_and(|lf| lf.hash == target_hash);
            base_updates.insert(path.clone(), BaseEntryUpdate { path: path.clone(), delete: false, value: Some(entry_value_from_record(&rec)) });
            if !local_has {
                downloads.insert(path.clone(), DownloadTask {
                    path: path.clone(), size: meta.size, mtime_ns: meta.mtime_ns, hash: target_hash,
                });
            } else {
                downloads.remove(&path);
            }
        }
    }

    // Snapshot and base updates for downloads happen only after every byte is verified.
    report.bytes_downloaded += download_files(&mut session.framed, root, &downloads.values().cloned().collect::<Vec<_>>(), rt)?;
    report.downloaded_files += downloads.len();
    for dl in downloads.values() {
        if let Ok(meta) = fs::symlink_metadata(root.join(&dl.path)) {
            let mtime_ns = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
            local_updates.insert(dl.path.clone(), Some(LocalEntryRecord {
                path: dl.path.clone(), kind: KIND_FILE, size: dl.size as i64, mtime_ns,
                stamp: file_stamp(&meta, mtime_ns), content_hash: Some(dl.hash), dirty: false,
            }));
        }
    }

    let base_vec: Vec<BaseEntryUpdate> = base_updates.into_values().collect();
    let local_vec: Vec<(String, Option<LocalEntryRecord>)> = local_updates.into_iter().collect();
    store.commit_applied_events(&space_key, state.last_server_rev, cursor, &base_vec, &local_vec)?;
    if !to_ack_outbox.is_empty() {
        store.ack_outbox(&to_ack_outbox)?;
    }
    report.last_server_rev = cursor;
    Ok(report)
}

