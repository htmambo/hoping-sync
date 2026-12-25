//! Shared path tracking for the desktop watcher and the Linux NAS agent.
use notify::{
    event::{AccessKind, ModifyKind},
    Event, EventKind,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, path::Path};

pub const MAX_PATHS: usize = 50_000;
pub const PROTOCOL: &str = "1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Filters {
    pub dot_files: bool,
    pub dot_dirs: bool,
    pub system: bool,
    pub temporary: bool,
    pub empty: bool,
    pub exclude: Vec<String>,
}

// Existing tasks and older clients excluded all dot-prefixed names.
impl Default for Filters {
    fn default() -> Self {
        Self {
            dot_files: true,
            dot_dirs: true,
            system: false,
            temporary: false,
            empty: false,
            exclude: Vec::new(),
        }
    }
}

pub fn reserved(name: &str) -> bool {
    const PREFIX: &str = ".hoping-sync-";
    matches!(name, "" | "." | "..")
        || name
            .get(..PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
}

pub struct Rules {
    filters: Filters,
    patterns: Vec<glob::Pattern>,
}

impl Filters {
    pub fn compile(&self) -> Result<Rules, String> {
        if self.exclude.len() > 100 {
            return Err("自定义过滤规则最多 100 条".into());
        }
        let mut patterns = Vec::new();
        for text in &self.exclude {
            if text.is_empty()
                || text.len() > 255
                || text.contains(['/', '\\'])
                || text.chars().any(char::is_control)
            {
                return Err(format!("请填写文件或目录名称，每条最多 255 字节：{text}"));
            }
            patterns.push(glob::Pattern::new(text).map_err(|_| format!("无效的过滤规则：{text}"))?);
        }
        Ok(Rules {
            filters: self.clone(),
            patterns,
        })
    }
}

impl Rules {
    // A removed path has no type. Keep the reset if either type was visible.
    pub fn excludes_path(&self, path: &str) -> bool {
        let mut parts = path.rsplit('/');
        let name = parts.next().unwrap_or_default();
        (self.excludes(name, true) && self.excludes(name, false))
            || parts.any(|part| self.excludes(part, true))
    }

    pub fn excludes(&self, name: &str, directory: bool) -> bool {
        let filters = &self.filters;
        let skip_dot = if directory {
            filters.dot_dirs
        } else {
            filters.dot_files
        };
        if reserved(name) || skip_dot && name.starts_with('.') {
            return true;
        }
        if filters.system
            && (name.starts_with("._")
                || matches!(
                    name.to_ascii_lowercase().as_str(),
                    ".ds_store"
                        | ".appledouble"
                        | ".spotlight-v100"
                        | ".trashes"
                        | ".fseventsd"
                        | "thumbs.db"
                        | "desktop.ini"
                        | "icon\r"
                        | "$recycle.bin"
                        | "system volume information"
                ))
        {
            return true;
        }
        if filters.temporary && !directory {
            let lower = name.to_ascii_lowercase();
            if name.starts_with("~$")
                || name.starts_with(".~lock.")
                || name.ends_with('~')
                || [".swp", ".swo", ".swn", ".swm", ".tmp"]
                    .iter()
                    .any(|ext| lower.ends_with(ext))
            {
                return true;
            }
        }
        self.patterns.iter().any(|rule| rule.matches(name))
    }
}

#[derive(Default, Clone)]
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
            // Restoring a directory's mtime produces IN_ATTRIB, not a change
            // to its children. Recording it would rescan the whole subtree.
            if matches!(event.kind, EventKind::Modify(ModifyKind::Metadata(_)))
                && path.symlink_metadata().is_ok_and(|meta| meta.is_dir())
            {
                continue;
            }
            let Some(name) = path.strip_prefix(root).ok().and_then(Path::to_str) else {
                self.rescan = true;
                return true;
            };
            let name = name.replace(std::path::MAIN_SEPARATOR, "/");
            if name.is_empty() || self.paths.len() >= MAX_PATHS {
                self.rescan = true;
                return true;
            }
            if !name.split('/').any(reserved) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use notify::event::AccessMode;
    use notify::EventKind;

    #[test]
    fn open_and_read_close_events_do_not_feed_watcher_loop() {
        let root = Path::new("/tmp/agent-filter-test");
        let mut changes = Changes::default();
        for kind in [
            EventKind::Access(AccessKind::Open(AccessMode::Any)),
            EventKind::Access(AccessKind::Close(AccessMode::Read)),
        ] {
            let event = Event::new(kind).add_path(root.join("doc.txt"));
            assert!(!changes.record(root, Ok(event)));
            assert!(changes.paths.is_empty());
            assert!(!changes.rescan);
        }
        let write_close = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Write)))
            .add_path(root.join("doc.txt"));
        assert!(changes.record(root, Ok(write_close)));
        assert!(changes.paths.contains("doc.txt"));
    }

    #[test]
    fn reserved_paths_and_directory_metadata_are_ignored() {
        let root = Path::new("/tmp/agent-filter-test");
        let mut changes = Changes::default();
        let internal = Event::new(EventKind::Modify(ModifyKind::Data(notify::event::DataChange::Any)))
            .add_path(root.join(".hoping-sync-stage/part"));
        assert!(!changes.record(root, Ok(internal)));
        assert!(changes.paths.is_empty());
    }
}
