use super::*;
use hoping_sync_core::rules::checked_join;

const MAX_PATHS: usize = 4096;
const RECONCILE_PERIOD: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Changes {
    pub ready: bool,
    pub rescan: bool,
    pub paths: HashSet<String>,
}

impl Changes {
    pub fn record(&mut self, path: Option<&str>) {
        let limit_ok = self.paths.len() < MAX_PATHS;
        if let Some(path) = path.filter(|path| !path.is_empty() && limit_ok) {
            self.paths.insert(path.to_owned());
        } else {
            self.rescan = true;
        }
    }

    pub fn take(&mut self) -> Option<HashSet<String>> {
        let paths = std::mem::take(&mut self.paths);
        let rescan = std::mem::take(&mut self.rescan);
        (self.ready && !rescan).then_some(paths)
    }
}

pub(super) struct LiveIndex {
    pub space: String,
    pub filter: u32,
    pub cursor: i64,
    pub checked: Instant,
    pub local: HashMap<String, LocalFile>,
    pub base: HashMap<String, EntryRecord>,
}

impl LiveIndex {
    pub fn valid(&self, session: &Session, cursor: i64) -> bool {
        self.space == session.space_key && self.cursor == cursor && self.filter == session.filter_version
            && self.checked.elapsed() < RECONCILE_PERIOD
    }
}

pub(super) fn scan_roots(root: &Path, paths: &HashSet<String>, rules: &CompiledFilters) -> Option<Vec<PathBuf>> {
    if paths.len() > MAX_PATHS {
        return None;
    }
    let mut roots = Vec::new();
    for path in paths {
        if path.match_indices('/').any(|(index, _)| paths.contains(&path[..index])) || rules.excludes_path(path) {
            continue;
        }
        let full = checked_join(root, path).ok()?;
        match fs::symlink_metadata(&full) {
            Ok(_) => roots.push(full),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(_) => return None,
        }
    }
    Some(roots)
}

pub(super) fn affected(path: &str, changes: &HashSet<String>) -> bool {
    changes.contains(path) || path.match_indices('/').any(|(index, _)| changes.contains(&path[..index]))
}
