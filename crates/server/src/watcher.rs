use crate::engine::ServerRuntime;
use hoping_sync_core::hash::{ContentHasher, Digest};
use hoping_sync_core::rules::{is_reserved, system_time_to_nanos, FilterRules, CompiledFilters};
use hoping_sync_core::store::{ExternalUpsert, EntryRecord, KIND_FILE};
use notify::{Config, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use std::collections::{BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};
use walkdir::WalkDir;

const DEBOUNCE_QUIET: Duration = Duration::from_millis(120);
const MAX_BATCH_HOLD: Duration = Duration::from_secs(1);
const IDLE_TICK: Duration = Duration::from_millis(200);
const EXPECT_TTL: Duration = Duration::from_secs(30);

#[derive(Clone, Debug)]
pub struct ExpectedState {
    /// Some((ino, size, mtime_ns)) for expected present file; None for expected absent path.
    pub expected: Option<(u64, u64, i64)>,
    pub expires: Instant,
}

pub type SelfExpectMap = HashMap<(i64, String), ExpectedState>;

fn metadata_ino(meta: &fs::Metadata) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        0
    }
}

pub fn expect_present(map: &Arc<Mutex<SelfExpectMap>>, space_id: i64, rel: &str, path: &Path, mtime_ns: i64) {
    if let Ok(meta) = fs::symlink_metadata(path) {
        let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
        if guard.len() >= 4096 {
            guard.retain(|_, v| v.expires > Instant::now());
        }
        guard.insert((space_id, rel.to_string()), ExpectedState {
            expected: Some((metadata_ino(&meta), meta.len(), mtime_ns)),
            expires: Instant::now() + EXPECT_TTL,
        });
    }
}

pub fn expect_absent(map: &Arc<Mutex<SelfExpectMap>>, space_id: i64, rel: &str) {
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if guard.len() >= 4096 {
        guard.retain(|_, v| v.expires > Instant::now());
    }
    guard.insert((space_id, rel.to_string()), ExpectedState { expected: None, expires: Instant::now() + EXPECT_TTL });
}

fn matches_expectation(map: &Arc<Mutex<SelfExpectMap>>, space_id: i64, rel: &str, meta: Option<&fs::Metadata>, mtime_ns: i64) -> bool {
    let key = (space_id, rel.to_string());
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    if guard.get(&key).is_some_and(|e| e.expires <= Instant::now()) {
        guard.remove(&key);
        return false;
    }
    let Some(state) = guard.get(&key) else { return false };
    let matched = match (&state.expected, meta) {
        (None, None) => true,
        (Some((ino, size, mt)), Some(m)) if m.is_file() => *ino == metadata_ino(m) && *size == m.len() && *mt == mtime_ns,
        _ => false,
    };
    if matched {
        guard.remove(&key);
    }
    matched
}

fn hash_stable(path: &Path, expected_size: u64, expected_mtime: i64) -> Option<Digest> {
    let before = fs::symlink_metadata(path).ok()?;
    if before.len() != expected_size || system_time_to_nanos(before.modified().ok()?) != expected_mtime {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let mut hasher = ContentHasher::new(expected_size);
    let mut buf = vec![0u8; 256 * 1024];
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]).ok()?,
            Err(_) => return None,
        }
    }
    let after = fs::symlink_metadata(path).ok()?;
    if after.len() != expected_size || system_time_to_nanos(after.modified().ok()?) != expected_mtime {
        return None;
    }
    hasher.finalize().ok()
}

fn add_event_paths(root: &Path, filters: &CompiledFilters, pending: &mut BTreeSet<String>, result: notify::Result<notify::Event>, overflow: &mut bool) {
    let Ok(event) = result else {
        *overflow = true;
        return;
    };
    if event.need_rescan() || event.paths.is_empty() {
        *overflow = true;
        return;
    }
    if let EventKind::Modify(kind) = event.kind {
        if matches!(kind, notify::event::ModifyKind::Metadata(_)) {
            let is_dir_meta = event.paths.iter().all(|p| p.symlink_metadata().is_ok_and(|m| m.is_dir()));
            if is_dir_meta {
                return;
            }
        }
    }
    for path in event.paths {
        let Ok(rel) = path.strip_prefix(root) else { continue };
        let name = rel.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
        if name.is_empty() || name.split('/').any(is_reserved) || filters.excludes_path(&name) {
            continue;
        }
        pending.insert(name);
    }
}

fn reduced_roots(pending: &BTreeSet<String>) -> Vec<String> {
    let mut out = Vec::new();
    for path in pending {
        let nested = path.match_indices('/').any(|(i, _)| pending.contains(&path[..i]));
        if !nested {
            out.push(path.clone());
        }
    }
    out
}

fn collect_subtree_files(root: &Path, target: &Path, filters: &CompiledFilters) -> Option<Vec<(String, fs::Metadata)>> {
    let mut out = Vec::new();
    if target.is_file() {
        let name = target.file_name()?.to_string_lossy();
        if filters.excludes(&name, false) {
            return Some(Vec::new());
        }
        let rel = target.strip_prefix(root).ok()?.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
        return Some(vec![(rel, fs::symlink_metadata(target).ok()?)]);
    }
    for entry in WalkDir::new(target)
        .follow_root_links(false)
        .into_iter()
        .filter_entry(|e| {
            e.path() == target || !filters.excludes(&e.file_name().to_string_lossy(), e.file_type().is_dir())
        })
    {
        let entry = entry.ok()?;
        if entry.file_type().is_symlink() {
            continue;
        }
        if entry.file_type().is_file() {
            let rel = entry.path().strip_prefix(root).ok()?.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
            out.push((rel, entry.metadata().ok()?));
        }
    }
    Some(out)
}

fn reconcile(runtime: &Arc<ServerRuntime>, space_id: i64, root: &Path, filters: &CompiledFilters, roots: &[String], self_map: &Arc<Mutex<SelfExpectMap>>) -> Result<BTreeSet<String>, String> {
    if runtime.space_root_checked(space_id).is_err() {
        return Err("同步根目录不可用，跳过本轮外部变更提交".into());
    }
    // Track entry_rev observed during scan so CAS re-check under space_lock can
    // drop entries concurrently modified by a ClientBatch commit after the scan.
    let mut candidates: Vec<(ExternalUpsert, Option<i64>)> = Vec::new();
    let mut deletes: Vec<(String, Option<i64>)> = Vec::new();
    let mut retry_paths: BTreeSet<String> = BTreeSet::new();

    for root_rel in roots {
        let root_abs = if root_rel.is_empty() { root.to_path_buf() } else { root.join(root_rel) };
        let db_entries: HashMap<String, EntryRecord> = runtime.store().live_entries_under(space_id, root_rel)?.into_iter().map(|e| (e.path.clone(), e)).collect();

        let meta = fs::symlink_metadata(&root_abs);
        if let Err(err) = &meta {
            if err.kind() == std::io::ErrorKind::NotFound {
                if matches_expectation(self_map, space_id, root_rel, None, 0) {
                    continue;
                }
                deletes.extend(db_entries.iter().map(|(k, e)| (k.clone(), Some(e.entry_rev))));
                continue;
            }
        }

        let Some(files) = collect_subtree_files(root, &root_abs, filters) else {
            continue;
        };
        let mut seen: BTreeSet<String> = BTreeSet::new();
        for (rel, m) in files {
            seen.insert(rel.clone());
            let mtime_ns = system_time_to_nanos(m.modified().map_err(|err| err.to_string())?);
            if matches_expectation(self_map, space_id, &rel, Some(&m), mtime_ns) {
                continue;
            }
            let db_entry = db_entries.get(&rel);
            if let Some(entry) = db_entry {
                if entry.kind == KIND_FILE && entry.size == m.len() as i64 && entry.mtime_ns == mtime_ns {
                    continue;
                }
            }
            match hash_stable(&root.join(&rel), m.len(), mtime_ns) {
                Some(hash) => {
                    let rev = db_entries.get(&rel).map(|e| e.entry_rev);
                    candidates.push((ExternalUpsert { path: rel, size: m.len(), mtime_ns, hash }, rev));
                }
                None => {
                    retry_paths.insert(rel);
                }
            }
        }
        for (path, db_entry) in &db_entries {
            if !seen.contains(path) {
                let full = root.join(path);
                if full.exists() && full.is_file() {
                    continue;
                }
                if !matches_expectation(self_map, space_id, path, None, 0) {
                    deletes.push((path.clone(), Some(db_entry.entry_rev)));
                }
            }
        }
    }

    if candidates.is_empty() && deletes.is_empty() {
        return Ok(retry_paths);
    }
    let lock = runtime.lock_space_for_watcher(space_id);
    let _guard = lock.lock().unwrap_or_else(|e| e.into_inner());
    let (fresh_candidates, fresh_deletes): (Vec<ExternalUpsert>, Vec<String>) = {
        let store = runtime.store();
        let candidates = candidates
            .into_iter()
            .filter(|(c, expected_rev)| {
                let db_rev = store.entry_at(space_id, &c.path).ok().flatten().map(|e| e.entry_rev);
                if db_rev != *expected_rev {
                    return false;
                }
                let p = root.join(&c.path);
                fs::symlink_metadata(&p).is_ok_and(|m| m.is_file() && m.len() == c.size && m.modified().ok().is_some_and(|t| system_time_to_nanos(t) == c.mtime_ns))
            })
            .map(|(c, _)| c)
            .collect();
        let deletes = deletes
            .into_iter()
            .filter(|(path, expected_rev)| {
                let db_rev = store.entry_at(space_id, path).ok().flatten().map(|e| e.entry_rev);
                db_rev == *expected_rev && !root.join(path).is_file()
            })
            .map(|(p, _)| p)
            .collect();
        (candidates, deletes)
    };
    let changed = {
        let mut store = runtime.store();
        let (_, changed) = store.apply_external_changes(space_id, &fresh_candidates, &fresh_deletes)?;
        changed
    };
    if changed > 0 {
        runtime.signal_commit_for(space_id);
    }
    Ok(retry_paths)
}

pub fn spawn_space_watcher(runtime: Weak<ServerRuntime>, space_id: i64, stop: Arc<AtomicBool>) {
    std::thread::spawn(move || {
        let Some(runtime_ref) = runtime.upgrade() else { return };
        let (root, filters) = {
            let store = runtime_ref.store();
            let Ok(Some(space)) = store.space_by_id(space_id) else { return };
            let root = PathBuf::from(&space.root_path);
            let rules: FilterRules = serde_json::from_str(&space.filter_json).unwrap_or_default();
            let Ok(compiled) = rules.compile() else { return };
            (root, compiled)
        };
        drop(runtime_ref);
        if root.parent().is_none() {
            return;
        }

        let (tx, rx) = mpsc::sync_channel::<notify::Result<notify::Event>>(4096);
        let overflow = Arc::new(AtomicBool::new(false));
        let overflow_cb = overflow.clone();
        let mut watcher = match RecommendedWatcher::new(
            move |res| {
                if tx.send(res).is_err() {
                    overflow_cb.store(true, Ordering::Relaxed);
                }
            },
            Config::default().with_follow_symlinks(false),
        ) {
            Ok(w) => w,
            Err(err) => {
                eprintln!("hoping-sync-server 无法创建目录监听：{err}");
                return;
            }
        };
        if let Err(err) = watcher.watch(&root, RecursiveMode::Recursive) {
            eprintln!("hoping-sync-server 无法监听 {}：{err}", root.display());
            return;
        }

        // Initial reconcile covers modifications made while server was offline.
        {
            if let Some(rt) = runtime.upgrade() {
                if let Err(err) = reconcile(&rt, space_id, &root, &filters, &["".to_string()], &rt.self_expected) {
                    eprintln!("hoping-sync-server 初始目录核对失败：{err}");
                }
            } else {
                return;
            }
        }

        let mut pending: BTreeSet<String> = BTreeSet::new();
        let mut last_event = Instant::now();
        let mut first_event: Option<Instant> = None;
        loop {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let wait = if pending.is_empty() {
                IDLE_TICK
            } else {
                DEBOUNCE_QUIET.saturating_sub(last_event.elapsed()).min(Duration::from_millis(30))
            };
            match rx.recv_timeout(wait) {
                Ok(ev) => {
                    let mut local_overflow = false;
                    add_event_paths(&root, &filters, &mut pending, ev, &mut local_overflow);
                    for other in rx.try_iter() {
                        add_event_paths(&root, &filters, &mut pending, other, &mut local_overflow);
                    }
                    if local_overflow {
                        overflow.store(true, Ordering::Relaxed);
                    }
                    let now = Instant::now();
                    if first_event.is_none() {
                        first_event = Some(now);
                    }
                    last_event = now;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }

            let batch_full = first_event.is_some_and(|t| t.elapsed() >= MAX_BATCH_HOLD);
            let quiet = last_event.elapsed() >= DEBOUNCE_QUIET;
            let rescan = overflow.load(Ordering::Relaxed);
            if rescan || (!pending.is_empty() && (quiet || batch_full)) {
                overflow.store(false, Ordering::Relaxed);
                let Some(rt) = runtime.upgrade() else { return };
                let roots = if rescan { vec!["".to_string()] } else { reduced_roots(&pending) };
                first_event = None;
                match reconcile(&rt, space_id, &root, &filters, &roots, &rt.self_expected) {
                    Ok(retry) => {
                        pending = retry;
                        if !pending.is_empty() {
                            last_event = Instant::now() - DEBOUNCE_QUIET;
                        }
                    }
                    Err(err) => {
                        eprintln!("hoping-sync-server 外部变更核对失败：{err}");
                        overflow.store(true, Ordering::Relaxed);
                    }
                }
                drop(rt);
            }
        }
    });
}
