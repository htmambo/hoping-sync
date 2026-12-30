use glob::Pattern;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use unicode_normalization::UnicodeNormalization;

pub const RESERVED_PREFIX: &str = ".hoping-sync-";
pub const MAX_RELATIVE_PATH_BYTES: usize = 4096;

pub fn is_reserved(name: &str) -> bool {
    matches!(name, "" | "." | "..")
        || name
            .get(..RESERVED_PREFIX.len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(RESERVED_PREFIX))
}

pub fn is_windows_reserved(part: &str) -> bool {
    if part.contains(['<', '>', '"', '|', '?', '*']) || part.ends_with(['.', ' ']) {
        return true;
    }
    let stem = part.split('.').next().unwrap_or_default().as_bytes();
    [b"AUX", b"PRN", b"NUL", b"CON"].iter().any(|reserved| stem.eq_ignore_ascii_case(*reserved))
        || (stem.len() == 4 && stem[3].is_ascii_digit()
            && (stem[..3].eq_ignore_ascii_case(b"COM") || stem[..3].eq_ignore_ascii_case(b"LPT")))
}

pub fn validate_relative_path(path: &str) -> Result<(), String> {
    if path.is_empty() || path.len() > MAX_RELATIVE_PATH_BYTES {
        return Err(format!("路径为空或超过 {MAX_RELATIVE_PATH_BYTES} 字节上限"));
    }
    if path.starts_with('/') || path.ends_with('/') || path.contains(['\\', ':']) {
        return Err(format!("路径包含非法分隔符或字符：{path}"));
    }
    for part in path.split('/') {
        if part.is_empty()
            || matches!(part, "." | "..")
            || is_reserved(part)
            || part.len() > 255
            || part.chars().any(char::is_control)
            || is_windows_reserved(part)
        {
            return Err(format!("非法或系统保留路径组件「{part}」：{path}"));
        }
    }
    Ok(())
}

pub fn path_norm(path: &str) -> String {
    path.nfc().collect::<String>().to_lowercase()
}

pub fn conflict_name(
    path: &str,
    device: &str,
    hash_hex: &str,
    reserved: &mut BTreeSet<String>,
) -> Result<String, String> {
    validate_relative_path(path)?;
    let clean_device: String = device
        .chars()
        .filter(|c| c.is_alphanumeric() || *c == '-' || *c == '_')
        .take(32)
        .collect();
    let device = if clean_device.is_empty() { "Client" } else { &clean_device };
    let (parent, filename) = match path.rfind('/') {
        Some(index) => (&path[..=index], &path[index + 1..]),
        None => ("", path),
    };
    let (stem, extension) = match filename.rfind('.').filter(|&i| i > 0) {
        Some(dot) if filename.len() - dot <= 32 => (&filename[..dot], &filename[dot..]),
        _ => (filename, ""),
    };
    let short_hash = hash_hex.get(..hash_hex.len().min(10)).unwrap_or(hash_hex);
    for number in 1u32.. {
        let suffix = if number == 1 { String::new() } else { format!("-{number}") };
        let label = format!("（冲突-{device}-{short_hash}{suffix}）{extension}");
        let budget = 255usize.saturating_sub(label.len());
        let trimmed = &stem[..stem.floor_char_boundary(budget)];
        let candidate = format!("{parent}{trimmed}{label}");
        if reserved.insert(candidate.clone()) {
            return Ok(candidate);
        }
    }
    Err("无法分配冲突文件名".into())
}

fn yes() -> bool { true }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct FilterRules {
    #[serde(default = "yes")]
    pub dot_files: bool,
    #[serde(default = "yes")]
    pub dot_dirs: bool,
    pub system: bool,
    pub temporary: bool,
    pub empty: bool,
    pub exclude: Vec<String>,
}

impl Default for FilterRules {
    fn default() -> Self {
        Self { dot_files: true, dot_dirs: true, system: false, temporary: false, empty: false, exclude: Vec::new() }
    }
}

pub struct CompiledFilters {
    rules: FilterRules,
    patterns: Vec<Pattern>,
}

impl FilterRules {
    pub fn compile(&self) -> Result<CompiledFilters, String> {
        if self.exclude.len() > 100 {
            return Err("自定义排除规则最多 100 条".into());
        }
        let mut patterns = Vec::new();
        for text in &self.exclude {
            if text.is_empty() || text.len() > 255 || text.contains(['/', '\\']) || text.chars().any(char::is_control) {
                return Err(format!("排除规则格式无效：{text}"));
            }
            patterns.push(Pattern::new(text).map_err(|err| format!("无效排除规则 {text}：{err}"))?);
        }
        Ok(CompiledFilters { rules: self.clone(), patterns })
    }
}

impl CompiledFilters {
    pub fn excludes_path(&self, path: &str) -> bool {
        let mut parts = path.rsplit('/');
        let name = parts.next().unwrap_or_default();
        self.common_exclusion(name)
            || (self.rules.dot_dirs && name.starts_with('.') && (self.rules.dot_files || self.temporary_file(name)))
            || parts.any(|part| self.excludes(part, true))
    }

    pub fn excludes(&self, name: &str, directory: bool) -> bool {
        let skip_dot = if directory { self.rules.dot_dirs } else { self.rules.dot_files };
        (skip_dot && name.starts_with('.')) || (!directory && self.temporary_file(name)) || self.common_exclusion(name)
    }

    fn common_exclusion(&self, name: &str) -> bool {
        is_reserved(name)
            || (self.rules.system && (name.starts_with("._") || [
                ".ds_store", ".appledouble", ".spotlight-v100", ".trashes", ".fseventsd", "thumbs.db",
                "desktop.ini", "icon\r", "$recycle.bin", "system volume information",
            ].iter().any(|system| name.eq_ignore_ascii_case(system))))
            || self.patterns.iter().any(|rule| rule.matches(name))
    }

    fn temporary_file(&self, name: &str) -> bool {
        self.rules.temporary && (name.starts_with("~$") || name.starts_with(".~lock.") || name.ends_with('~')
            || name.as_bytes().last_chunk::<4>().is_some_and(|suffix| {
                [b".swp", b".swo", b".swn", b".swm", b".tmp"].iter().any(|ext| suffix.eq_ignore_ascii_case(*ext))
            }))
    }
}

pub fn checked_join(root: &std::path::Path, relative: &str) -> Result<std::path::PathBuf, String> {
    walk_relative(root, relative, false)
}

pub fn ensure_parent_dirs(root: &std::path::Path, relative: &str) -> Result<std::path::PathBuf, String> {
    walk_relative(root, relative, true)
}

fn walk_relative(root: &std::path::Path, relative: &str, create: bool) -> Result<std::path::PathBuf, String> {
    validate_relative_path(relative)?;
    let mut current = root.to_path_buf();
    let mut parts = relative.split('/').peekable();
    while let Some(part) = parts.next() {
        current.push(part);
        let parent = parts.peek().is_some();
        match std::fs::symlink_metadata(&current) {
            Ok(meta) if meta.file_type().is_symlink() => return Err(format!("拒绝路径中的符号链接：{relative}")),
            Ok(meta) if parent && !meta.is_dir() => return Err(format!("路径父组件不是目录：{relative}")),
            Ok(_) => (),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if create && parent {
                    match std::fs::create_dir(&current) {
                        Ok(()) => (),
                        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                            if !std::fs::symlink_metadata(&current).is_ok_and(|meta| meta.is_dir()) {
                                return Err(format!("并发创建后目录类型异常：{}", current.display()));
                            }
                        }
                        Err(err) => return Err(format!("创建目录失败 {}：{err}", current.display())),
                    }
                }
            }
            Err(err) => return Err(format!("检查路径失败 {relative}：{err}")),
        }
    }
    Ok(current)
}

pub fn system_time_to_nanos(t: std::time::SystemTime) -> i64 {
    match t.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => d.as_nanos().min(i64::MAX as u128) as i64,
        Err(err) => -(err.duration().as_nanos().min(i64::MAX as u128) as i64),
    }
}

pub fn system_time_from_nanos(ns: i64) -> std::time::SystemTime {
    if ns >= 0 {
        std::time::UNIX_EPOCH + std::time::Duration::from_nanos(ns as u64)
    } else {
        std::time::UNIX_EPOCH - std::time::Duration::from_nanos(ns.unsigned_abs())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_traversal_hidden_internal_and_windows_names() {
        for bad in ["", "/a", "a/", "../a", "a/./b", "a\\b", "a:b", ".hoping-sync-stage/x", "con", "COM1.txt", "aux.txt", "a. ", "a\0b"] {
            assert!(validate_relative_path(bad).is_err(), "should reject {bad:?}");
        }
        for good in ["目录/文 件.txt", ".config/env", "a（冲突-pc-0123456789）.txt", "normal-file.zip"] {
            assert!(validate_relative_path(good).is_ok(), "should allow {good}");
        }
    }

    #[test]
    fn conflict_names_avoid_collisions_and_normalize_paths() {
        let mut reserved = BTreeSet::new();
        let first = conflict_name("dir/a.txt", "pc-1", "0123456789abcdef", &mut reserved).unwrap();
        let second = conflict_name("dir/a.txt", "pc-1", "0123456789abcdef", &mut reserved).unwrap();
        assert_ne!(first, second);
        assert!(first.starts_with("dir/") && first.ends_with(".txt"));
        assert_eq!(path_norm("A/é"), path_norm("a/\u{e9}"));
    }

    #[test]
    fn filters_cover_dot_system_temp_and_globs() {
        let rules = FilterRules { dot_files: true, dot_dirs: true, system: true, temporary: true, empty: false, exclude: vec!["*.bak".into()] }.compile().unwrap();
        assert!(rules.excludes(".hidden", false));
        assert!(rules.excludes(".DS_Store", false));
        assert!(rules.excludes("a.swp", false));
        assert!(rules.excludes("x.bak", false));
        assert!(!rules.excludes("normal.txt", false));
        assert!(rules.excludes_path(".hoping-sync-trash/a"));
    }

    #[test]
    fn single_pass_filters_match_file_and_directory_intersection() {
        for flags in 0..16 {
            let rules = FilterRules {
                dot_files: flags & 1 != 0, dot_dirs: flags & 2 != 0, system: flags & 4 != 0,
                temporary: flags & 8 != 0, empty: false, exclude: (0..100).map(|index| format!("*.ext{index}")).collect(),
            }.compile().unwrap();
            for path in [".dot", ".dot.TMP", "dir/foo.ext99", "test/.~lock.abc", "a/._b", "Thumbs.db", "文.tmp", "doc/abc", ".skip/file"] {
                let mut parts = path.rsplit('/');
                let name = parts.next().unwrap();
                let original = (rules.excludes(name, true) && rules.excludes(name, false)) || parts.any(|part| rules.excludes(part, true));
                assert_eq!(rules.excludes_path(path), original, "{flags} {path}");
            }
        }
    }

    #[test]
    fn single_pass_parent_creation_checks_every_component() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        for depth in 0..=12 {
            let rel = format!("{}company.txt", "dir/".repeat(depth));
            assert_eq!(ensure_parent_dirs(root, &rel).unwrap(), checked_join(root, &rel).unwrap());
        }
        std::fs::write(root.join("plain"), b"file").unwrap();
        for invalid in ["../file", "/file", "plain/child", "COM1", "con.txt", "lpt9.x", "cOm0.txt"] {
            assert!(ensure_parent_dirs(root, invalid).is_err());
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(root.join("dir"), root.join("link")).unwrap();
            assert!(ensure_parent_dirs(root, "link").is_err());
            assert!(ensure_parent_dirs(root, "link/child").is_err());
        }
    }

    #[test]
    fn concurrent_ensure_parent_dirs_handles_simultaneous_mkdir() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for thread_idx in 0..8 {
                let root_ref = &root;
                handles.push(scope.spawn(move || {
                    for round in 0..20 {
                        let rel = format!("shared/sub{}/thread-{thread_idx}/f-{round}.txt", thread_idx % 2);
                        let target = ensure_parent_dirs(root_ref, &rel).unwrap();
                        std::fs::write(&target, b"ok").unwrap();
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
        });
        assert!(root.join("shared").is_dir());
    }
}
