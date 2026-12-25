use super::{check, DigestProgress, FileState, Result, ScanProgress, Snapshot};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata},
    io::{Read, Seek, Write},
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};
use walkdir::WalkDir;

pub(super) struct Local {
    pub root: PathBuf,
    identity: String,
    _lock: File,
    stage: Option<PathBuf>,
}

#[cfg(unix)]
impl Drop for Local {
    fn drop(&mut self) {
        let _ = self._lock.unlock();
    }
}

fn error(err: impl std::fmt::Display) -> String {
    err.to_string()
}

fn modified(meta: &Metadata) -> Result<i128> {
    let time = meta.modified().map_err(error)?;
    Ok(match time.duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(before) => -(before.duration().as_nanos() as i128),
    })
}

#[cfg(unix)]
pub(super) fn identity(meta: &Metadata) -> Result<String> {
    use std::os::unix::fs::MetadataExt;
    Ok(format!("{}:{}", meta.dev(), meta.ino()))
}

#[cfg(windows)]
pub(super) fn identity(meta: &Metadata) -> Result<String> {
    use std::os::windows::fs::MetadataExt;
    Ok(format!("win:{}", meta.creation_time()))
}

#[cfg(unix)]
fn stamp(meta: &Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!(
        "{}:{}:{}:{}:{}",
        meta.ino(),
        meta.mtime(),
        meta.mtime_nsec(),
        meta.ctime(),
        meta.ctime_nsec()
    )
}

#[cfg(windows)]
fn stamp(_: &Metadata) -> String {
    String::new()
}

fn hash(path: &Path, cancel: &AtomicBool, mut progress: impl FnMut(u64)) -> Result<String> {
    let mut input = File::open(path).map_err(error)?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0; 256 * 1024];
    loop {
        check(cancel)?;
        let count = input.read(&mut buffer).map_err(error)?;
        if count == 0 {
            break;
        }
        digest.update(&buffer[..count]);
        progress(count as u64);
    }
    Ok(super::hex_digest(&digest.finalize()))
}

fn checked(path: &Path, expected: &str) -> Result<()> {
    match path.symlink_metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && expected == "-" => Ok(()),
        Ok(meta)
            if meta.is_file()
                && expected != "-"
                && hash(path, &AtomicBool::new(false), |_| {})? == expected =>
        {
            Ok(())
        }
        _ => Err(format!("文件在扫描后变化：{}", path.display())),
    }
}

fn copy_new(from: &Path, to: &Path) -> Result<()> {
    let mut input = File::open(from).map_err(error)?;
    let mut temp = tempfile::Builder::new()
        .prefix(".hoping-sync-copy-")
        .tempfile_in(to.parent().unwrap())
        .map_err(error)?;
    std::io::copy(&mut input, &mut temp).map_err(error)?;
    temp.flush().map_err(error)?;
    temp.as_file()
        .set_modified(input.metadata().map_err(error)?.modified().map_err(error)?)
        .map_err(error)?;
    temp.as_file().sync_all().map_err(error)?;
    temp.persist_noclobber(to).map_err(error)?;
    Ok(())
}

impl Local {
    pub fn open(
        path: &str,
        previous: Option<&Snapshot>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<(Self, Snapshot)> {
        let root = crate::sync::directory(path)?;
        #[cfg(unix)]
        let lock = File::open(&root).map_err(error)?;
        #[cfg(windows)]
        let lock = {
            use std::os::windows::fs::OpenOptionsExt;
            File::options()
                .read(true)
                .custom_flags(0x02000000)
                .share_mode(1)
                .open(&root)
                .map_err(error)?
        };
        #[cfg(unix)]
        lock.try_lock()
            .map_err(|_| "另一客户端正在同步，请稍后重试")?;
        let meta = lock.metadata().map_err(error)?;
        let id = identity(&meta)?;
        if previous.is_some_and(|old| old.identity != id) {
            return Err("本机目录标识已变化，请检查挂载".into());
        }
        let mut snapshot;
        let rules = scan.filters.compile()?;
        let mut roots = Vec::new();
        if let (Some(changes), Some(old)) = (scan.local_changes, previous) {
            snapshot = old.clone();
            for name in changes.roots() {
                check(scan.cancel)?;
                snapshot.reset_path(name);
                if rules.excludes_path(name) {
                    continue;
                }
                let path = root.join(name);
                match path.symlink_metadata() {
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => return Err(error(err)),
                    Ok(meta) if rules.excludes(name.rsplit('/').next().unwrap(), meta.is_dir()) => {
                        continue
                    }
                    Ok(_) => (),
                }
                if dunce::canonicalize(&path).map_err(error)? != path {
                    return Err(format!("禁止符号链接：{name}"));
                }
                snapshot.add_parents(name);
                roots.push(path);
            }
        } else {
            snapshot = Snapshot {
                identity: id.clone(),
                ..Default::default()
            };
            roots.push(root.clone());
        }
        for start in roots {
            for entry in WalkDir::new(start)
                .follow_root_links(false)
                .into_iter()
                .filter_entry(|entry| {
                    entry.path() == root
                        || !rules.excludes(
                            &entry.file_name().to_string_lossy(),
                            entry.file_type().is_dir(),
                        )
                })
            {
                check(scan.cancel)?;
                let entry = entry.map_err(error)?;
                if entry.path() == root {
                    continue;
                }
                let path = entry.path();
                let name = path
                    .strip_prefix(&root)
                    .map_err(error)?
                    .to_str()
                    .ok_or("文件名不是 UTF-8")?
                    .replace(std::path::MAIN_SEPARATOR, "/");
                let info = entry.metadata().map_err(error)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if info.dev() != meta.dev() {
                        return Err(format!("禁止跨文件系统：{name}"));
                    }
                }
                if dunce::canonicalize(path).map_err(error)? != path
                    || entry.file_type().is_symlink()
                {
                    return Err(format!("禁止符号链接：{name}"));
                }
                scan.entry(&name);
                if scan.track_times {
                    snapshot.modified.insert(name.clone(), modified(&info)?);
                }
                if info.is_dir() {
                    snapshot.folders.insert(name);
                    continue;
                }
                if !info.is_file() {
                    return Err(format!("不是普通文件：{name}"));
                }
                let stamp = stamp(&info);
                let size = info.len();
                let cached = previous
                    .and_then(|old| old.files.get(&name))
                    .filter(|file| !stamp.is_empty() && file.stamp == stamp && file.size == size);
                let hash = cached.map_or_else(String::new, |file| file.hash.clone());
                snapshot.files.insert(name, FileState { hash, size, stamp });
            }
        }
        Ok((
            Self {
                root,
                identity: id,
                _lock: lock,
                stage: None,
            },
            snapshot,
        ))
    }

    pub fn ensure_hashes(
        &self,
        snapshot: &mut Snapshot,
        paths: &[String],
        scan: &mut ScanProgress<'_>,
    ) -> Result<()> {
        let pending = paths
            .iter()
            .filter(|name| snapshot.files[*name].hash.is_empty())
            .cloned()
            .collect::<Vec<_>>();
        let bytes = pending.iter().map(|name| snapshot.files[name].size).sum();
        let mut digest = DigestProgress::new(pending.len(), bytes);
        for (index, name) in pending.iter().enumerate() {
            check(scan.cancel)?;
            let path = self.root.join(name);
            if dunce::canonicalize(&path).map_err(error)? != path
                || !path.symlink_metadata().map_err(error)?.is_file()
            {
                return Err(format!("扫描期间路径已变化：{name}"));
            }
            let size = snapshot.files[name].size;
            digest.update(
                scan,
                name,
                index + 1,
                index == 0 || size >= 32 * 1024 * 1024,
            );
            let cancel = scan.cancel;
            let hash = hash(&path, cancel, |count| {
                digest.done = digest.done.saturating_add(count);
                digest.update(scan, name, index + 1, false);
            })?;
            snapshot.files.get_mut(name).unwrap().hash = hash;
        }
        Ok(())
    }

    fn resolve(&self, relative: &str) -> Result<PathBuf> {
        if identity(&self.root.symlink_metadata().map_err(error)?)? != self.identity
            || dunce::canonicalize(&self.root).map_err(error)? != self.root
        {
            return Err("同步目录已改变".into());
        }
        let mut path = self.root.clone();
        for part in relative.split('/') {
            if part.is_empty() || matches!(part, "." | "..") || part.contains(['\\', ':']) {
                return Err("路径无效".into());
            }
            path.push(part);
            match path.symlink_metadata() {
                Ok(meta)
                    if meta.is_symlink() || dunce::canonicalize(&path).map_err(error)? != path =>
                {
                    return Err(format!("拒绝重定向路径：{relative}"))
                }
                Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(error(err)),
                _ => (),
            }
        }
        Ok(path)
    }

    pub fn matches_state(&self, path: &str, file: &FileState) -> Result<bool> {
        match self.resolve(path)?.symlink_metadata() {
            Ok(meta) => Ok(meta.is_file()
                && meta.len() == file.size
                && !file.stamp.is_empty()
                && stamp(&meta) == file.stamp),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(error(err)),
        }
    }

    pub fn verify(&self, path: &str, expected: &str) -> Result<()> {
        checked(&self.resolve(path)?, expected)
    }

    pub fn modified(&self, path: &str, directory: bool) -> Result<i128> {
        let meta = self.resolve(path)?.symlink_metadata().map_err(error)?;
        if (directory && !meta.is_dir()) || (!directory && !meta.is_file()) {
            return Err(format!("路径类型已变化：{path}"));
        }
        modified(&meta)
    }

    pub fn fork(&self, path: &str, expected: &str, saved: &str) -> Result<()> {
        self.verify(path, expected)?;
        copy_new(&self.resolve(path)?, &self.resolve(saved)?)?;
        self.verify(saved, expected)
    }

    fn archive(&self, path: &str, expected: &str, trash: bool) -> Result<String> {
        self.verify(path, expected)?;
        let folder = self.resolve(if trash {
            ".hoping-sync-trash"
        } else {
            ".hoping-sync-versions"
        })?;
        fs::create_dir_all(&folder).map_err(error)?;
        let batch = tempfile::Builder::new()
            .prefix("version-")
            .tempdir_in(folder)
            .map_err(error)?
            .keep();
        let saved = batch.join(path);
        fs::create_dir_all(saved.parent().unwrap()).map_err(error)?;
        let from = self.resolve(path)?;
        if trash {
            fs::rename(from, &saved).map_err(error)?;
        } else {
            copy_new(&from, &saved)?;
        }
        checked(&saved, expected)?;
        Ok(saved.display().to_string())
    }

    pub fn trash(&self, path: &str, expected: &str) -> Result<String> {
        self.archive(path, expected, true)
    }

    pub fn remove_empty_dir(&self, path: &str) -> Result<bool> {
        let directory = self.resolve(path)?;
        match fs::remove_dir(directory) {
            Ok(()) => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(true),
            Err(err) if err.kind() == std::io::ErrorKind::DirectoryNotEmpty => Ok(false),
            Err(err) => Err(format!("无法移除空目录 {path}：{err}")),
        }
    }

    pub fn stage_dir(&mut self) -> Result<PathBuf> {
        let path = self.root.join(".hoping-sync-stage");
        match path.symlink_metadata() {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    fs::DirBuilder::new()
                        .mode(0o700)
                        .create(&path)
                        .map_err(error)?;
                }
                #[cfg(not(unix))]
                fs::create_dir(&path).map_err(error)?;
            }
            Err(err) => return Err(error(err)),
            Ok(meta) if !meta.is_dir() || meta.is_symlink() => {
                return Err("暂存路径不是普通目录".into())
            }
            Ok(_) => (),
        }
        if dunce::canonicalize(&path).map_err(error)? != path {
            return Err("暂存目录已改变".into());
        }
        self.stage = Some(path.clone());
        Ok(path)
    }

    pub fn pack(&self, id: &str, paths: &[String]) -> Result<()> {
        let folder = self.root.join(".hoping-sync-bundles");
        fs::create_dir_all(&folder).map_err(error)?;
        let archive = folder.join(format!("{id}.tar"));
        if archive.is_file() {
            return Ok(());
        }
        let mut list = tempfile::NamedTempFile::new().map_err(error)?;
        for path in paths {
            write!(list, "{path}\0").map_err(error)?;
        }
        let status = crate::platform::tar()
            .arg("-cf")
            .arg(&archive)
            .arg("-C")
            .arg(&self.root)
            .arg("--null")
            .arg("-T")
            .arg(list.path())
            .status()
            .map_err(error)?;
        if status.success() {
            Ok(())
        } else {
            Err("本机小文件打包失败".into())
        }
    }

    pub fn unpack(&self, id: &str) -> Result<()> {
        let stage = self.stage.as_ref().ok_or("没有暂存目录")?;
        let archive = stage.join(".bundles").join(format!("{id}.tar"));
        let status = crate::platform::tar()
            .arg("-xf")
            .arg(archive)
            .arg("-C")
            .arg(stage)
            .status()
            .map_err(error)?;
        if status.success() {
            Ok(())
        } else {
            Err("本机小文件解包失败".into())
        }
    }

    pub fn split_file(&self, path: &str, id: &str, chunk_size: u64) -> Result<Vec<String>> {
        let source = self.resolve(path)?;
        let size = source.metadata().map_err(error)?.len();
        let count = size.div_ceil(chunk_size).max(1);
        let names = (0..count)
            .map(|index| format!("x{index:08}"))
            .collect::<Vec<_>>();
        let folder = self.root.join(".hoping-sync-chunks").join(id);
        fs::create_dir_all(&folder).map_err(error)?;
        if names.iter().all(|name| folder.join(name).is_file()) {
            return Ok(names);
        }
        for (index, name) in names.iter().enumerate() {
            let mut input = File::open(&source).map_err(error)?;
            input
                .seek(std::io::SeekFrom::Start(index as u64 * chunk_size))
                .map_err(error)?;
            let mut bytes = Vec::new();
            input
                .take(chunk_size)
                .read_to_end(&mut bytes)
                .map_err(error)?;
            let mut temp = tempfile::NamedTempFile::new_in(&folder).map_err(error)?;
            temp.write_all(&bytes).map_err(error)?;
            let chunk = folder.join(name);
            if chunk.exists() {
                fs::remove_file(&chunk).map_err(error)?;
            }
            temp.persist(chunk).map_err(|err| error(err.error))?;
        }
        Ok(names)
    }

    pub fn assemble_file(&self, path: &str, id: &str, names: &[String]) -> Result<()> {
        let stage = self.stage.as_ref().ok_or("没有暂存目录")?;
        let folder = stage.join(".chunks").join(id);
        let destination = stage.join(path);
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent).map_err(error)?;
        }
        let temp = stage.join(format!(".assemble-{id}"));
        let mut output = File::create(&temp).map_err(error)?;
        for name in names {
            let mut input = File::open(folder.join(name)).map_err(error)?;
            std::io::copy(&mut input, &mut output).map_err(error)?;
        }
        output.sync_all().map_err(error)?;
        drop(output);
        if destination.exists() {
            fs::remove_file(&destination).map_err(error)?;
        }
        fs::rename(temp, destination).map_err(error)?;
        Ok(())
    }

    pub fn finish(&mut self) -> Result<()> {
        if let Some(path) = self.stage.take() {
            if dunce::canonicalize(&path).map_err(error)? != path {
                return Err("暂存目录已改变".into());
            }
            fs::remove_dir_all(path).map_err(error)?;
        }
        for name in [".hoping-sync-bundles", ".hoping-sync-chunks"] {
            match fs::remove_dir_all(self.root.join(name)) {
                Ok(()) => (),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
                Err(err) => return Err(error(err)),
            }
        }
        Ok(())
    }

    pub fn stage(
        &self,
        target: &mut Self,
        paths: &[String],
        cancel: &AtomicBool,
        progress: &mut dyn FnMut(usize, &str),
    ) -> Result<()> {
        let stage = target.stage_dir()?;
        for (index, path) in paths.iter().enumerate() {
            check(cancel)?;
            progress(index, path);
            let dest = stage.join(path);
            fs::create_dir_all(dest.parent().unwrap()).map_err(error)?;
            if dest.symlink_metadata().is_ok() {
                fs::remove_file(&dest).map_err(error)?;
            }
            copy_new(&self.resolve(path)?, &dest)?;
        }
        Ok(())
    }

    pub fn commit(&self, path: &str, old: &str, incoming: &str) -> Result<()> {
        let stage = self.stage.as_ref().ok_or("没有暂存目录")?.join(path);
        if dunce::canonicalize(&stage).map_err(error)? != stage {
            return Err("暂存目录已改变".into());
        }
        checked(&stage, incoming)?;
        self.verify(path, old)?;
        let dest = self.resolve(path)?;
        if old == "-" {
            fs::create_dir_all(dest.parent().unwrap()).map_err(error)?;
            fs::hard_link(stage, self.resolve(path)?).map_err(error)?;
        } else {
            self.archive(path, old, false)?;
            self.verify(path, old)?;
            fs::rename(stage, dest).map_err(error)?;
        }
        Ok(())
    }
}
