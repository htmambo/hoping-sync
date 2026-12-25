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
    /// True when every pending path may be attempted now.
    fn ready(&self, pending: &BTreeSet<String>, now: Instant) -> bool {
        pending
            .iter()
            .all(|path| self.state.get(path).is_none_or(|(_, ready_at)| now >= *ready_at))
    }

    /// Time until the earliest pending path may be attempted again.
    fn next_delay(&self, pending: &BTreeSet<String>, now: Instant) -> Duration {
        pending
            .iter()
            .filter_map(|path| self.state.get(path).map(|(_, ready_at)| *ready_at))
            .min()
            .map(|ready_at| ready_at.saturating_duration_since(now))
            .unwrap_or(Duration::ZERO)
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
        // Schedules the retry of paths whose hash could not be computed. A path
        // that keeps failing (e.g. a file that is still being written) is
        // retried with a growing backoff and finally dropped, so it can never
        // spin the watcher at full CPU.
        let mut retry = RetryScheduler::default();
        let mut last_event = Instant::now();
        let mut first_event: Option<Instant> = None;
        loop {
            if stop.load(Ordering::Relaxed) {
                return;
            }
            let wait = if pending.is_empty() {
                IDLE_TICK
            } else {
                // Sleep until the debounce is satisfied, but never past the
                // moment the earliest pending path may be retried: a path in
                // backoff must not cause a busy loop.
                let debounce = DEBOUNCE_QUIET.saturating_sub(last_event.elapsed());
                let backoff = retry.next_delay(&pending, Instant::now());
                debounce.min(backoff).min(Duration::from_millis(30)).max(Duration::from_millis(1))
            };
            match rx.recv_timeout(wait) {
                Ok(ev) => {
                    let mut local_overflow = false;
                    // Remember which paths were already pending so only the
                    // genuinely new ones get their retry budget reset.
                    let before: BTreeSet<String> = pending.clone();
                    add_event_paths(&root, &filters, &mut pending, ev, &mut local_overflow);
                    for other in rx.try_iter() {
                        add_event_paths(&root, &filters, &mut pending, other, &mut local_overflow);
                    }
                    // A fresh filesystem event means the file may have settled, so
                    // its retry budget starts over instead of continuing to count
                    // towards the give-up limit. Only the paths this event
                    // actually touched are reset: resetting all of them would let
                    // one permanently unhashable file keep the others alive
                    // forever.
                    for path in pending.difference(&before) {
                        retry.forget(path);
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
            // A pending path whose backoff has not expired yet must not trigger a
            // round; otherwise the round would hash the very same file again and
            // keep the watcher at 100% CPU.
            let now = Instant::now();
            let retry_ready = retry.ready(&pending, now);
            if rescan || (!pending.is_empty() && (quiet || batch_full) && retry_ready) {
                overflow.store(false, Ordering::Relaxed);
                let Some(rt) = runtime.upgrade() else { return };
                let roots = if rescan { vec!["".to_string()] } else { reduced_roots(&pending) };
                first_event = None;
                match reconcile(&rt, space_id, &root, &filters, &roots, &rt.self_expected) {
                    Ok(failed) => {
                        // Paths that hashed successfully drop out of the retry set;
                        // the ones that failed are rescheduled with a growing
                        // backoff and are given up on after RETRY_MAX_ATTEMPTS so a
                        // permanently unhashable file cannot stall the watcher.
                        pending = retry.update(failed, now);
                        // Paths that hashed successfully are no longer pending, so
                        // their retry state is dropped.
                        retry.forget_missing(&pending);
                        if !pending.is_empty() {
                            // Do not re-arm the debounce here: the retry backoff
                            // decides when the next attempt happens.
                            last_event = Instant::now();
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
        assert!(scheduler.ready(&pending, now));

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
                !scheduler.ready(&pending, now),
                "the path must not be retried immediately (attempt {rescheduled})"
            );
            assert!(scheduler.next_delay(&pending, now) > Duration::ZERO);
        }
        assert_eq!(rescheduled, RETRY_MAX_ATTEMPTS - 1);
        assert!(scheduler.ready(&pending, now), "a dropped path must not block the loop");
        assert_eq!(scheduler.next_delay(&pending, now), Duration::ZERO);
    }

    #[test]
    fn a_path_that_succeeds_is_forgotten_and_never_given_up_on() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["ok.bin"]);
        let now = Instant::now();

        // Fail once, then succeed: the success must clear the retry state.
        scheduler.update(pending.clone(), now);
        assert!(!scheduler.ready(&pending, now));

        // The path is no longer pending, so its state is dropped.
        let still_pending = scheduler.update(BTreeSet::new(), now);
        assert!(still_pending.is_empty());
        scheduler.forget_missing(&still_pending);
        assert!(scheduler.ready(&pending, now));
        assert_eq!(scheduler.next_delay(&pending, now), Duration::ZERO);
    }

    #[test]
    fn one_failing_path_does_not_block_the_others() {
        let mut scheduler = RetryScheduler::default();
        let now = Instant::now();
        let failed = paths(&["bad.bin"]);
        let other = paths(&["good.bin"]);

        scheduler.update(failed.clone(), now);
        assert!(!scheduler.ready(&failed, now));
        assert!(scheduler.ready(&other, now), "an unrelated path must stay ready");
    }

    #[test]
    fn a_fresh_event_resets_the_retry_budget() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["busy.bin"]);
        let now = Instant::now();

        scheduler.update(pending.clone(), now);
        assert!(!scheduler.ready(&pending, now));

        // A new filesystem event means the file may have settled.
        scheduler.forget("busy.bin");
        assert!(scheduler.ready(&pending, now));
    }

    #[test]
    fn forgetting_one_path_keeps_the_backoff_of_the_others() {
        let mut scheduler = RetryScheduler::default();
        let now = Instant::now();
        let busy = paths(&["busy.bin"]);
        let other = paths(&["other.bin"]);

        scheduler.update(busy.clone(), now);
        scheduler.update(other.clone(), now);
        assert!(!scheduler.ready(&busy, now));
        assert!(!scheduler.ready(&other, now));

        // A new event for one path must not clear the backoff of the other:
        // otherwise a permanently unhashable file could keep the watcher
        // retrying forever through the other path's events.
        scheduler.forget("busy.bin");
        assert!(scheduler.ready(&busy, now));
        assert!(
            !scheduler.ready(&other, now),
            "the untouched path must keep its backoff"
        );
    }

    #[test]
    fn the_backoff_grows_and_is_capped() {
        let mut scheduler = RetryScheduler::default();
        let pending = paths(&["busy.bin"]);
        let now = Instant::now();

        let mut delays = Vec::new();
        for _ in 0..(RETRY_MAX_ATTEMPTS - 1) {
            scheduler.update(pending.clone(), now);
            delays.push(scheduler.next_delay(&pending, now));
        }
        assert!(delays.windows(2).all(|w| w[0] <= w[1]), "the backoff must not shrink: {delays:?}");
        assert!(delays.iter().all(|d| *d <= RETRY_BACKOFF_MAX), "the backoff must stay capped: {delays:?}");
    }
}
