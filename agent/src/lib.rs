//! Shared path tracking for the desktop watcher and the Linux NAS agent.
use notify::{event::AccessKind, Event, EventKind};
use std::{collections::BTreeSet, path::Path};

pub const MAX_PATHS: usize = 50_000;
pub const PROTOCOL: &str = "1";

#[derive(Default)]
pub struct Changes {
    pub paths: BTreeSet<String>,
    pub rescan: bool,
}

impl Changes {
    pub fn record(&mut self, root: &Path, event: notify::Result<Event>) -> bool {
        let Ok(event) = event else {
            self.rescan = true;
            return true;
        };
        if event.need_rescan() || event.paths.is_empty() {
            self.rescan = true;
            return true;
        }
        if let EventKind::Access(kind) = event.kind {
            if !matches!(kind, AccessKind::Close(notify::event::AccessMode::Write)) {
                return false;
            }
        }
        let mut dirty = false;
        for path in event.paths {
            let Some(name) = path.strip_prefix(root).ok().and_then(Path::to_str) else {
                self.rescan = true;
                return true;
            };
            let name = name.replace(std::path::MAIN_SEPARATOR, "/");
            if name.is_empty() || self.paths.len() >= MAX_PATHS {
                self.rescan = true;
                return true;
            }
            if !name.split('/').any(|part| part.starts_with('.')) {
                self.paths.insert(name);
                dirty = true;
            }
        }
        dirty
    }

    /// A move can produce entries for a directory and all its children.
    pub fn roots(&self) -> impl Iterator<Item = &str> {
        self.paths.iter().filter_map(|path| {
            let nested = path
                .match_indices('/')
                .any(|(i, _)| self.paths.contains(&path[..i]));
            (!nested).then_some(path.as_str())
        })
    }
}
