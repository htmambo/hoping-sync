use crate::engine::ServerRuntime;
use hoping_sync_core::hash::{ContentHasher, Digest, LEAF_SIZE};
use hoping_sync_core::rules::{checked_join, is_reserved, system_time_to_nanos, FilterRules, CompiledFilters};
use hoping_sync_core::store::{EntryRecord, ExternalUpsert, KIND_DELETED, KIND_FILE};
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
const RESCAN_PERIOD: Duration = Duration::from_secs(300);
const EXPECT_TTL: Duration = Duration::from_secs(30);
/// Backoff before a path whose hash could not be computed is retried. A file
/// that is still being written always fails to hash (its mtime changes between
/// the two stat calls), so an immediate retry would spin at full CPU.
const RETRY_BACKOFF: Duration = Duration::from_millis(500);
/// Maximum backoff for a repeatedly failing path.
const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// After this many consecutive failures a path is dropped from the retry set.
/// The next filesystem event (or the periodic rescan) picks it up again, so a
/// path that cannot be hashed never blocks the others.
const RETRY_MAX_ATTEMPTS: u32 = 5;

/// Schedules retry attempts for paths whose hash could not be computed.
///
/// A file that is still being written always fails to hash, so retrying it
/// immediately would spin the watcher at full CPU. Each failure schedules the
/// next attempt with a growing backoff, and a path that keeps failing is
/// dropped after `RETRY_MAX_ATTEMPTS` so it can never starve the other paths.
#[derive(Default)]
struct RetryScheduler {
    state: HashMap<String, (u32, Instant)>,
}

impl RetryScheduler {
    fn is_ready(&self, path: &str, now: Instant) -> bool {
        self.state.get(path).is_none_or(|(_, ready_at)| now >= *ready_at)
    }

    fn next_retry_delay(&self, pending: &BTreeSet<String>, now: Instant) -> Option<Duration> {
        pending.iter().filter_map(|path| self.state.get(path))
            .map(|(_, ready_at)| ready_at.saturating_duration_since(now)).min()
    }

    fn take_ready(&self, pending: &mut BTreeSet<String>, now: Instant) -> BTreeSet<String> {
        if self.state.is_empty() {
            return std::mem::take(pending);
        }
        pending.extract_if(.., |path| self.is_ready(path, now)).collect()
    }

    /// Records the outcome of an attempt: the failed paths are rescheduled with
    /// a growing backoff and given up on after `RETRY_MAX_ATTEMPTS`.
    ///
    /// Only the paths in `failed` are touched. The state of the other pending
    /// paths is kept, so one path that keeps failing cannot reset the backoff
    /// of the others.
    fn update(&mut self, failed: BTreeSet<String>, now: Instant) -> BTreeSet<String> {
        let mut next = BTreeSet::new();
        for path in failed {
            let attempts = self.state.get(&path).map_or(1, |(n, _)| n + 1);
            if attempts >= RETRY_MAX_ATTEMPTS {
                self.state.remove(&path);
                eprintln!("hoping-sync-server 暂时放弃核对路径（重试 {attempts} 次）：{path}");
                continue;
            }
            let delay = RETRY_BACKOFF.saturating_mul(attempts).min(RETRY_BACKOFF_MAX);
            self.state.insert(path.clone(), (attempts, now + delay));
            next.insert(path);
        }
        next
    }

    /// Drops the retry state of the paths that are no longer pending.
    fn forget_missing(&mut self, pending: &BTreeSet<String>) {
        self.state.retain(|path, _| pending.contains(path));
    }

    /// Forgets a path so a later filesystem event starts it from a clean slate.
    fn forget(&mut self, path: &str) {
        self.state.remove(path);
    }
}

#[derive(Clone, Debug)]
pub struct ExpectedState {
    /// Some((ino, size, mtime_ns)) for expected present file; None for expected absent path.
    pub expected: Option<(u64, u64, i64)>,
    pub expires: Instant,
}

pub type SelfExpectMap = HashMap<i64, HashMap<String, ExpectedState>>;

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

fn expect(map: &Mutex<SelfExpectMap>, space_id: i64, rel: &str, expected: Option<(u64, u64, i64)>) {
    let mut guard = map.lock().unwrap_or_else(|err| err.into_inner());
    let space = guard.entry(space_id).or_default();
    let now = Instant::now();
    if space.len() >= 4096 && space.len().is_multiple_of(4096) {
        space.retain(|_, state| state.expires > now);
    }
    space.insert(rel.to_owned(), ExpectedState { expected, expires: now + EXPECT_TTL });
}

pub fn expect_present(map: &Arc<Mutex<SelfExpectMap>>, space_id: i64, rel: &str, meta: &fs::Metadata, mtime_ns: i64) {
    expect(map, space_id, rel, Some((metadata_ino(meta), meta.len(), mtime_ns)));
}

pub fn expect_absent(map: &Arc<Mutex<SelfExpectMap>>, space_id: i64, rel: &str) {
    expect(map, space_id, rel, None);
}

struct ObservedFile {
    path: String,
    stamp: (u64, u64, i64),
    expected_rev: Option<i64>,
}

fn filter_expected(map: &Mutex<SelfExpectMap>, space_id: i64, files: &mut Vec<ObservedFile>, deletes: &mut Vec<(String, i64)>) {
    let mut guard = map.lock().unwrap_or_else(|err| err.into_inner());
    let Some(space) = guard.get_mut(&space_id) else { return };
    let now = Instant::now();
    space.retain(|_, state| state.expires > now);
    if space.is_empty() {
        return;
    }
    let mut keep = |path: &str, stamp| {
        if space.get(path).is_some_and(|state| state.expected == stamp) {
            space.remove(path);
            return false;
        }
        true
    };
    files.retain(|file| keep(&file.path, Some(file.stamp)));
    deletes.retain(|(path, _)| keep(path, None));
}

fn hash_stable(path: &Path, expected_size: u64, expected_mtime: i64) -> Option<Digest> {
    let before = fs::symlink_metadata(path).ok()?;
    if !before.is_file() || before.len() != expected_size || system_time_to_nanos(before.modified().ok()?) != expected_mtime {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let mut hasher = ContentHasher::new(expected_size);
    let mut buf = vec![0u8; expected_size.clamp(1, LEAF_SIZE) as usize];
    loop {
        match file.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]).ok()?,
            Err(_) => return None,
        }
    }
    let after = fs::symlink_metadata(path).ok()?;
    if !after.is_file() || after.len() != expected_size || system_time_to_nanos(after.modified().ok()?) != expected_mtime {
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
    // Ignore Access(Open/Close) so our own hashing reads never enqueue new work.
    if matches!(event.kind, EventKind::Access(_)) {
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

fn collect_subtree_files(root: &Path, target: &Path, meta: fs::Metadata, filters: &CompiledFilters) -> Option<Vec<(String, fs::Metadata)>> {
    let mut out = Vec::new();
    if meta.is_file() {
        let name = target.file_name()?.to_string_lossy();
        if filters.excludes(&name, false) {
            return Some(Vec::new());
        }
        let rel = target.strip_prefix(root).ok()?.to_string_lossy().replace(std::path::MAIN_SEPARATOR, "/");
        return Some(vec![(rel, meta)]);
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

fn revision_matches(entry: Option<&EntryRecord>, expected: Option<i64>, scan_head: i64) -> bool {
    match entry {
        Some(current) if current.kind == KIND_DELETED => expected.is_none() && current.entry_rev <= scan_head,
        Some(current) => expected == Some(current.entry_rev),
        None => expected.is_none(),
    }
}

fn reconcile(runtime: &ServerRuntime, space_id: i64, root: &Path, filters: &CompiledFilters, roots: &[String]) -> Result<BTreeSet<String>, String> {
    let reader = runtime.reader();
    let space = match &reader {
        Some(reader) => reader.space_by_id(space_id)?,
        None => runtime.store().space_by_id(space_id)?,
    }.ok_or("Space 不存在")?;
    crate::verify_root_identity(root, space.root_dev, space.root_ino)?;
    let mut observed = Vec::new();
    let mut deletes = Vec::new();
    let mut retry_paths = BTreeSet::new();
    for root_rel in roots {
        if let Some((parent, _)) = root_rel.rsplit_once('/') {
            if checked_join(root, parent).is_err() {
                continue;
            }
        }
        let root_abs = root.join(root_rel);
        let entries = match &reader {
            Some(reader) => reader.live_entries_under(space_id, root_rel)?,
            None => runtime.store().live_entries_under(space_id, root_rel)?,
        };
        let files = match fs::symlink_metadata(&root_abs) {
            Ok(meta) if meta.is_dir() || meta.is_file() => collect_subtree_files(root, &root_abs, meta, filters),
            Ok(_) => continue,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound && !root_rel.is_empty() => Some(Vec::new()),
            Err(_) => None,
        };
        let Some(files) = files else {
            retry_paths.insert(root_rel.clone());
            continue;
        };
        let mut unseen: HashMap<_, _> = entries.into_iter().map(|entry| {
            (entry.path, (entry.entry_rev, entry.kind, entry.size, entry.mtime_ns))
        }).collect();
        for (path, meta) in files {
            let mtime = system_time_to_nanos(meta.modified().map_err(|err| err.to_string())?);
            let previous = unseen.remove(&path);
            if previous.is_some_and(|(_, kind, size, mt)| kind == KIND_FILE && size == meta.len() as i64 && mt == mtime) {
                continue;
            }
            observed.push(ObservedFile {
                path, stamp: (metadata_ino(&meta), meta.len(), mtime), expected_rev: previous.map(|record| record.0),
            });
        }
        deletes.extend(unseen.into_iter().map(|(path, record)| (path, record.0)));
    }
    filter_expected(&runtime.self_expected, space_id, &mut observed, &mut deletes);
    let mut candidates = Vec::new();
    for ObservedFile { path, stamp: (_, size, mtime_ns), expected_rev } in observed {
        if let Some(hash) = hash_stable(&root.join(&path), size, mtime_ns) {
            candidates.push((ExternalUpsert { path, size, mtime_ns, hash }, expected_rev));
        } else {
            retry_paths.insert(path);
        }
    }
    if candidates.is_empty() && deletes.is_empty() {
        return Ok(retry_paths);
    }
    let paths: Vec<_> = candidates.iter().map(|(file, _)| file.path.clone())
        .chain(deletes.iter().map(|(path, _)| path.clone())).collect();
    let lock = runtime.lock_space_for_watcher(space_id);
    let _guard = lock.lock().unwrap_or_else(|err| err.into_inner());
    if runtime.has_space_journals(space_id)? {
        return Err("空间有待恢复的同步批次，稍后重扫".into());
    }
    crate::verify_root_identity(root, space.root_dev, space.root_ino)?;
    let current = match reader {
        Some(reader) => reader.entries_at_many(space_id, &paths)?,
        None => runtime.store().entries_at_many(space_id, &paths)?,
    };
    let fresh_candidates: Vec<_> = candidates.into_iter().filter_map(|(file, expected)| {
        if !revision_matches(current.get(&file.path), expected, space.head_rev) {
            return None;
        }
        if fs::symlink_metadata(root.join(&file.path)).is_ok_and(|meta| meta.is_file() && meta.len() == file.size
            && meta.modified().is_ok_and(|time| system_time_to_nanos(time) == file.mtime_ns)) {
            Some(file)
        } else {
            retry_paths.insert(file.path);
            None
        }
    }).collect();
    let fresh_deletes: Vec<_> = deletes.into_iter().filter_map(|(path, expected)| {
        if !revision_matches(current.get(&path), Some(expected), space.head_rev) {
            return None;
        }
        match fs::symlink_metadata(root.join(&path)) {
            Ok(meta) if meta.is_dir() => Some(path),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Some(path),
            _ => None,
        }
    }).collect();
    if !fresh_candidates.is_empty() || !fresh_deletes.is_empty() {
        let (_, changed) = runtime.store().apply_external_changes(space_id, &fresh_candidates, &fresh_deletes)?;
        if changed > 0 {
            runtime.signal_commit_for(space_id);
        }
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
                if let Err(mpsc::TrySendError::Full(_)) = tx.try_send(res) {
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

        let mut pending = BTreeSet::new();
        let mut retry = RetryScheduler::default();
        let mut first_event = None;
        let mut last_event = Instant::now();
        let mut periodic = last_event + RESCAN_PERIOD;
        let mut rescan_after = last_event;
        overflow.store(true, Ordering::Relaxed);
        loop {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let now = Instant::now();
            let wait = if overflow.load(Ordering::Relaxed) {
                rescan_after.saturating_duration_since(now)
            } else if let Some(first) = first_event {
                (last_event + DEBOUNCE_QUIET).min(first + MAX_BATCH_HOLD).saturating_duration_since(now)
            } else if pending.is_empty() {
                periodic.saturating_duration_since(now)
            } else {
                retry.next_retry_delay(&pending, now).unwrap_or_default()
            };
            if !wait.is_zero() {
                match rx.recv_timeout(wait.clamp(Duration::from_millis(10), IDLE_TICK)) {
                    Ok(event) => {
                        let mut touched = BTreeSet::new();
                        let mut rescan = false;
                        for event in std::iter::once(event).chain(rx.try_iter().take(4095)) {
                            add_event_paths(&root, &filters, &mut touched, event, &mut rescan);
                        }
                        if !touched.is_empty() {
                            last_event = Instant::now();
                            first_event.get_or_insert(last_event);
                            for path in touched {
                                retry.forget(&path);
                                pending.insert(path);
                            }
                        }
                        if rescan {
                            overflow.store(true, Ordering::Relaxed);
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => (),
                    Err(RecvTimeoutError::Disconnected) => return,
                }
            }
            let now = Instant::now();
            if now < rescan_after {
                continue;
            }
            let rescan = overflow.swap(false, Ordering::Relaxed) || (pending.is_empty() && now >= periodic);
            let roots = if rescan {
                pending.clear();
                vec![String::new()]
            } else {
                if pending.is_empty() || first_event.is_some_and(|first| now < first + MAX_BATCH_HOLD && now < last_event + DEBOUNCE_QUIET) {
                    continue;
                }
                let ready = retry.take_ready(&mut pending, now);
                if ready.is_empty() {
                    continue;
                }
                reduced_roots(&ready)
            };
            first_event = None;
            let Some(runtime_ref) = runtime.upgrade() else { return };
            match reconcile(&runtime_ref, space_id, &root, &filters, &roots) {
                Ok(failed) => {
                    let finished = Instant::now();
                    pending.extend(retry.update(failed, finished));
                    retry.forget_missing(&pending);
                    if rescan {
                        periodic = finished + RESCAN_PERIOD;
                    }
                }
                Err(err) => {
                    eprintln!("hoping-sync-server 外部变更核对失败：{err}");
                    rescan_after = Instant::now() + Duration::from_secs(5);
                    overflow.store(true, Ordering::Relaxed);
                }
            }
        }
    });
}


#[cfg(test)]
mod tests {
    use super::*;

    fn paths(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn open_and_access_events_do_not_retrigger_watcher_reconcile() {
        let root = std::path::Path::new("/tmp/watcher-events-test");
        let filters = FilterRules::default().compile().unwrap();
        let mut pending = BTreeSet::new();
        let mut overflow = false;
        for kind in [
            EventKind::Access(notify::event::AccessKind::Open(notify::event::AccessMode::Any)),
            EventKind::Access(notify::event::AccessKind::Close(notify::event::AccessMode::Read)),
            EventKind::Access(notify::event::AccessKind::Close(notify::event::AccessMode::Write)),
        ] {
            let ev = Ok(notify::Event::new(kind).add_path(root.join("a.txt")));
            add_event_paths(root, &filters, &mut pending, ev, &mut overflow);
            assert!(pending.is_empty(), "access event must not schedule a reconcile");
        }
        assert!(!overflow);

        for kind in [
            EventKind::Create(notify::event::CreateKind::File),
            EventKind::Modify(notify::event::ModifyKind::Data(notify::event::DataChange::Any)),
            EventKind::Remove(notify::event::RemoveKind::File),
        ] {
            let ev = Ok(notify::Event::new(kind).add_path(root.join("a.txt")));
            add_event_paths(root, &filters, &mut pending, ev, &mut overflow);
            assert!(pending.contains("a.txt"), "mutating event must schedule a reconcile");
            pending.clear();
        }
    }

    #[test]
    fn a_path_that_never_hashes_is_eventually_given_up_on() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["busy.bin"]);
        let now = Instant::now();

        // The first attempt is allowed immediately.
        assert!(scheduler.is_ready(pending.first().unwrap(), now));

        // Every failure reschedules the path with a growing backoff, so the
        // next attempt is NOT ready right away. After RETRY_MAX_ATTEMPTS the
        // path is dropped for good, so it can never spin the watcher.
        let mut rescheduled = 0u32;
        loop {
            let next = scheduler.update(pending.clone(), now);
            if next.is_empty() {
                // The path was given up on.
                break;
            }
            rescheduled += 1;
            assert!(
                rescheduled < RETRY_MAX_ATTEMPTS,
                "the path must be given up on after {RETRY_MAX_ATTEMPTS} attempts"
            );
            assert!(
                !scheduler.is_ready(pending.first().unwrap(), now),
                "the path must not be retried immediately (attempt {rescheduled})"
            );
            assert!(scheduler.next_retry_delay(&pending, now).unwrap() > Duration::ZERO);
        }
        assert_eq!(rescheduled, RETRY_MAX_ATTEMPTS - 1);
        assert!(scheduler.is_ready(pending.first().unwrap(), now), "a dropped path must not block the loop");
        assert_eq!(scheduler.next_retry_delay(&pending, now), None);
    }

    #[test]
    fn a_path_that_succeeds_is_forgotten_and_never_given_up_on() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["ok.bin"]);
        let now = Instant::now();

        // Fail once, then succeed: the success must clear the retry state.
        scheduler.update(pending.clone(), now);
        assert!(!scheduler.is_ready(pending.first().unwrap(), now));

        // The path is no longer pending, so its state is dropped.
        let still_pending = scheduler.update(BTreeSet::new(), now);
        assert!(still_pending.is_empty());
        scheduler.forget_missing(&still_pending);
        assert!(scheduler.is_ready(pending.first().unwrap(), now));
        assert_eq!(scheduler.next_retry_delay(&pending, now), None);
    }

    #[test]
    fn one_failing_path_does_not_block_the_others() {
        let mut scheduler = RetryScheduler::default();
        let now = Instant::now();
        let failed = paths(&["bad.bin"]);
        let other = paths(&["good.bin"]);

        scheduler.update(failed.clone(), now);
        assert!(!scheduler.is_ready(failed.first().unwrap(), now));
        assert!(scheduler.is_ready(other.first().unwrap(), now), "an unrelated path must stay ready");
    }

    #[test]
    fn a_fresh_event_resets_the_retry_budget() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["busy.bin"]);
        let now = Instant::now();

        scheduler.update(pending.clone(), now);
        assert!(!scheduler.is_ready(pending.first().unwrap(), now));

        // A new filesystem event means the file may have settled.
        scheduler.forget("busy.bin");
        assert!(scheduler.is_ready(pending.first().unwrap(), now));
    }

    #[test]
    fn forgetting_one_path_keeps_the_backoff_of_the_others() {
        let mut scheduler = RetryScheduler::default();
        let now = Instant::now();
        let busy = paths(&["busy.bin"]);
        let other = paths(&["other.bin"]);

        scheduler.update(busy.clone(), now);
        scheduler.update(other.clone(), now);
        assert!(!scheduler.is_ready(busy.first().unwrap(), now));
        assert!(!scheduler.is_ready(other.first().unwrap(), now));

        // A new event for one path must not clear the backoff of the other:
        // otherwise a permanently unhashable file could keep the watcher
        // retrying forever through the other path's events.
        scheduler.forget("busy.bin");
        assert!(scheduler.is_ready(busy.first().unwrap(), now));
        assert!(
            !scheduler.is_ready(other.first().unwrap(), now),
            "the untouched path must keep its backoff"
        );
    }

    #[test]
    fn retry_mixed_backoff_never_spins_and_does_not_block_ready_paths() {
        let mut scheduler = RetryScheduler::default();
        let mut pending = paths(&["slow", "fresh"]);
        let now = Instant::now();
        assert_eq!(scheduler.next_retry_delay(&pending, now), None);
        scheduler.state.insert("slow".into(), (3, now + RETRY_BACKOFF_MAX));
        assert_eq!(scheduler.next_retry_delay(&pending, now), Some(RETRY_BACKOFF_MAX));
        let ready = scheduler.take_ready(&mut pending, now + DEBOUNCE_QUIET);
        assert_eq!(ready, paths(&["fresh"]));
        scheduler.forget_missing(&pending);
        assert_eq!(pending, paths(&["slow"]));
        assert_eq!(scheduler.next_retry_delay(&pending, now + DEBOUNCE_QUIET), Some(RETRY_BACKOFF_MAX - DEBOUNCE_QUIET));
        assert_eq!(scheduler.next_retry_delay(&pending, now + RETRY_BACKOFF_MAX), Some(Duration::ZERO));
        assert_eq!(scheduler.take_ready(&mut pending, now + RETRY_BACKOFF_MAX), paths(&["slow"]));
    }

    #[test]
    fn mixed_retry_reconciles_ready_files_and_allows_external_recreation() {
        let temp = tempfile::tempdir().unwrap();
        let data = temp.path().join("data");
        crate::init_data_dir(&data, Some("127.0.0.1:0")).unwrap();
        let runtime = ServerRuntime::open(&data).unwrap();
        let root = temp.path().join("files");
        fs::create_dir(&root).unwrap();
        let (root, dev, ino) = crate::inspect_root(&root).unwrap();
        let id = runtime.store().create_space("docs", &root.to_string_lossy(), dev, ino, "{}", true).unwrap();
        let filters = FilterRules::default().compile().unwrap();
        let mut scheduler = RetryScheduler::default();
        let now = Instant::now();
        scheduler.state.insert("slow".into(), (3, now + RETRY_BACKOFF_MAX));
        let mut pending = paths(&["slow", "fresh"]);
        let roots = reduced_roots(&scheduler.take_ready(&mut pending, now + DEBOUNCE_QUIET));
        let scan = || assert!(reconcile(&runtime, id, &root, &filters, &roots).unwrap().is_empty());
        let entry = || runtime.reader().unwrap().entry_at(id, "fresh").unwrap().unwrap();
        fs::write(root.join("fresh"), b"first").unwrap();
        scan();
        let first = entry();
        assert_eq!(first.entry_rev, 1);
        fs::remove_file(root.join("fresh")).unwrap();
        scan();
        let deleted = entry();
        assert_eq!(deleted.kind, KIND_DELETED);
        assert!(!revision_matches(Some(&deleted), None, first.entry_rev));
        fs::write(root.join("fresh"), b"again").unwrap();
        scan();
        scan();
        let latest = entry();
        assert_eq!(latest.entry_rev, 3);
        assert_eq!(latest.kind, KIND_FILE);
        assert!(!revision_matches(Some(&latest), Some(first.entry_rev), first.entry_rev));
        runtime.store().save_batch_journal("pending", id, "{}").unwrap();
        fs::write(root.join("fresh"), b"uncommitted").unwrap();
        assert!(reconcile(&runtime, id, &root, &filters, &roots).unwrap_err().contains("待恢复"));
        assert_eq!(entry().entry_rev, latest.entry_rev);
    }

    #[test]
    fn the_backoff_grows_and_is_capped() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["busy.bin"]);
        let now = Instant::now();

        let mut delays = Vec::new();
        for _ in 0..(RETRY_MAX_ATTEMPTS - 1) {
            scheduler.update(pending.clone(), now);
            delays.push(scheduler.next_retry_delay(&pending, now).unwrap());
        }
        assert!(delays.windows(2).all(|w| w[0] <= w[1]), "the backoff must not shrink: {delays:?}");
        assert!(delays.iter().all(|d| *d <= RETRY_BACKOFF_MAX), "the backoff must stay capped: {delays:?}");
    }
}
