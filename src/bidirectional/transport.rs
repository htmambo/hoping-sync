use super::{
    check, endpoint, local::Local, DigestProgress, FileState, Result, ScanProgress, Snapshot,
    SyncJob,
};
use crate::platform;
use std::{
    io::{BufRead, BufReader, Read, Seek, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::atomic::AtomicBool,
    thread,
    time::Duration,
};
use tempfile::{NamedTempFile, TempDir};

const HELPER: &str = include_str!("endpoint.sh");

#[cfg(all(test, target_os = "linux"))]
#[test]
fn remote_protocol_stages_uploads_and_downloads_through_rsync() {
    use std::fs;
    let temp = tempfile::tempdir().unwrap();
    let client = temp.path().join("client");
    let hub = temp.path().join("远端 folder");
    fs::create_dir(&client).unwrap();
    fs::create_dir(&hub).unwrap();
    fs::write(client.join("upload"), "new").unwrap();
    fs::write(hub.join("upload"), "old").unwrap();
    fs::write(hub.join("文档 1"), "download").unwrap();
    let cancel = AtomicBool::new(false);
    let mut messages = Vec::new();
    let mut report = |message| messages.push(message);
    let mut scan = ScanProgress::new(&cancel, true, &mut report);
    let (mut local, before) =
        Peer::open(client.to_str().unwrap(), None, false, None, &mut scan).unwrap();
    scan.begin("NAS", hub.to_str().unwrap());
    let mut command = Command::new("/usr/bin/bash");
    command.args(["-c", HELPER]);
    let (remote, snapshot) = Remote::start(
        command,
        hub.to_str().unwrap(),
        format!("env:{}/", hub.display()),
        None,
        "/usr/bin/env".into(),
        None,
        &mut scan,
    )
    .unwrap();
    assert!(messages
        .iter()
        .any(|message| message.contains("NAS · 第 1 项\n")));
    assert!(messages
        .iter()
        .any(|message| message.contains("NAS · 计算摘要 1/2\n")));
    let mut peer = Peer::Nas(remote);
    local.stage(&mut peer, &["upload".into()], &cancel).unwrap();
    peer.stage(&mut local, &["文档 1".into()], &cancel).unwrap();
    assert_eq!(fs::read(hub.join("upload")).unwrap(), b"old");
    peer.commit(
        "upload",
        &snapshot.files["upload"].hash,
        &before.files["upload"].hash,
    )
    .unwrap();
    local
        .commit("文档 1", "-", &snapshot.files["文档 1"].hash)
        .unwrap();
    assert_eq!(fs::read(hub.join("upload")).unwrap(), b"new");
    assert_eq!(fs::read(client.join("文档 1")).unwrap(), b"download");
    let saved = peer.trash("upload", &before.files["upload"].hash).unwrap();
    assert_eq!(fs::read(hub.join(saved)).unwrap(), b"new");
}

pub(super) enum Peer {
    Local(Local),
    Nas(Remote),
}

pub(super) struct Remote {
    child: Child,
    input: Option<ChildStdin>,
    output: Option<BufReader<ChildStdout>>,
    root: String,
    _socket: Option<TempDir>,
    shell: String,
}

impl Drop for Remote {
    fn drop(&mut self) {
        self.input.take();
        self.output.take();
        let _ = self.child.wait();
    }
}

fn error(err: std::io::Error) -> String {
    err.to_string()
}

impl Peer {
    pub(super) fn open(
        path: &str,
        nas: Option<&SyncJob>,
        background: bool,
        previous: Option<&Snapshot>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<(Self, Snapshot)> {
        let Some(job) = nas else {
            let (peer, snapshot) = Local::open(path, previous, scan)?;
            return Ok((Self::Local(peer), snapshot));
        };
        let path = path.trim_end_matches('/');
        if path.is_empty() || path.chars().any(char::is_control) {
            return Err("无效同步目录".into());
        }
        let address = endpoint(&job.host, &job.user, job.port, path)?;
        let root = format!("{address}:{path}/");
        let mut command = Command::new(platform::ssh());
        command.args(platform::ssh_options(job.port, background));
        platform::ssh_env(&mut command);
        #[cfg(unix)]
        let (socket, shell) = {
            let private = tempfile::tempdir_in("/tmp").map_err(error)?;
            let control = private.path().join("sync");
            command.args(["-M", "-S"]).arg(&control);
            (
                Some(private),
                format!(
                    "{} -oProxyCommand=false -S {}",
                    platform::remote_shell(job.port, true),
                    control.display()
                ),
            )
        };
        #[cfg(windows)]
        let (socket, shell) = (None, platform::remote_shell(job.port, true));
        command.arg(address).arg(format!(
            "/usr/bin/bash --noprofile --norc -c '{}'",
            HELPER.replace('\'', "'\\''")
        ));
        let (remote, snapshot) = Remote::start(command, path, root, socket, shell, previous, scan)?;
        Ok((Self::Nas(remote), snapshot))
    }

    pub(super) fn verify(&mut self, path: &str, hash: &str) -> Result<()> {
        match self {
            Self::Local(peer) => peer.verify(path, hash),
            Self::Nas(peer) => peer.verify(path, hash),
        }
    }

    pub(super) fn fork(&self, path: &str, hash: &str, saved: &str) -> Result<()> {
        match self {
            Self::Local(peer) => peer.fork(path, hash, saved),
            Self::Nas(_) => Err("只能拆分本机冲突".into()),
        }
    }

    pub(super) fn trash(&mut self, path: &str, hash: &str) -> Result<String> {
        match self {
            Self::Local(peer) => peer.trash(path, hash),
            Self::Nas(peer) => peer.request(&["trash", path, hash]),
        }
    }

    pub(super) fn commit(&mut self, path: &str, old: &str, hash: &str) -> Result<()> {
        match self {
            Self::Local(peer) => peer.commit(path, old, hash),
            Self::Nas(peer) => peer.commit(path, old, hash),
        }
    }

    pub(super) fn stage(
        &mut self,
        target: &mut Peer,
        paths: &[String],
        cancel: &AtomicBool,
    ) -> Result<()> {
        check(cancel)?;
        match (self, target) {
            (Self::Local(from), Self::Local(to)) => from.stage(to, paths, cancel),
            (Self::Local(from), Self::Nas(to)) => {
                let stage = to.request(&["stage"])?;
                if !stage.strip_prefix(".hoping-sync-stage-").is_some_and(|id| {
                    id.len() == 12 && id.bytes().all(|byte| byte.is_ascii_alphanumeric())
                }) {
                    return Err("无效暂存目录".into());
                }
                to.transfer(
                    &format!("{}/", platform::rsync_path(&from.root)?),
                    &format!("{}{stage}/", to.root),
                    paths,
                    cancel,
                )
            }
            (Self::Nas(from), Self::Local(to)) => {
                let dest = platform::rsync_path(&to.stage_dir()?)?;
                from.transfer(&from.root, &format!("{dest}/"), paths, cancel)
            }
            _ => Err("不支持 NAS 之间直接传输".into()),
        }
    }
}

impl Remote {
    fn start(
        mut command: Command,
        path: &str,
        root: String,
        socket: Option<TempDir>,
        shell: String,
        previous: Option<&Snapshot>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<(Self, Snapshot)> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(error)?;
        let mut peer = Self {
            input: child.stdin.take(),
            output: child.stdout.take().map(BufReader::new),
            child,
            root,
            _socket: socket,
            shell,
        };
        let identity = peer
            .request(&[path])
            .map_err(|err| format!("{path}：{err}"))?;
        if previous.is_some_and(|old| old.identity != identity) {
            return Err("同步目录标识已改变，请检查挂载，确认后重建任务".into());
        }
        let mut snapshot = Snapshot {
            identity,
            ..Default::default()
        };
        let mut pending = Vec::new();
        let mut bytes = 0u64;
        (scan.report)(format!("{} · NAS · 读取目录\n{path}", scan.phase));
        loop {
            check(scan.cancel)?;
            let kind = peer.field()?;
            if kind == "end" {
                break;
            }
            let name = peer.field()?;
            let device = peer.field()?;
            let size = peer.field()?.parse::<u64>().map_err(|_| "无效文件大小")?;
            let stamp = peer.field()?;
            if !snapshot.identity.starts_with(&format!("{device}:"))
                || name.chars().any(char::is_control)
                || name
                    .split('/')
                    .any(|part| part.is_empty() || part.starts_with('.'))
            {
                return Err(format!("拒绝跨设备或特殊路径：{name}"));
            }
            scan.entry(&name);
            match kind.as_str() {
                "d" => {
                    snapshot.folders.insert(name);
                }
                "f" => {
                    let cached = previous
                        .and_then(|old| old.files.get(&name))
                        .filter(|file| {
                            file.size == size && file.stamp == stamp && !stamp.is_empty()
                        });
                    let hash = if let Some(file) = cached {
                        file.hash.clone()
                    } else {
                        pending.push(name.clone());
                        bytes = bytes.saturating_add(size);
                        String::new()
                    };
                    snapshot.files.insert(name, FileState { hash, size, stamp });
                }
                _ => return Err(format!("请先移出符号链接或特殊文件：{name}")),
            }
        }
        let mut index = 0;
        let mut digest = DigestProgress::new(pending.len(), bytes);
        for batch in pending.chunks(128) {
            check(scan.cancel)?;
            let mut fields = vec!["hash"];
            fields.extend(batch.iter().map(String::as_str));
            fields.push("");
            peer.send(&fields)?;
            for path in batch {
                check(scan.cancel)?;
                index += 1;
                let file = snapshot.files.get_mut(path).unwrap();
                digest.update(
                    scan,
                    path,
                    index,
                    index == 1 || file.size >= 32 * 1024 * 1024,
                );
                let record = peer.field()?;
                let (hash, name) = record.split_once("  ./").ok_or("摘要格式错误")?;
                if name != path
                    || hash.len() != 64
                    || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err(format!("摘要与路径不符：{path}"));
                }
                file.hash = hash.into();
                digest.done = digest.done.saturating_add(file.size);
            }
            if peer.field()? != "ok" {
                return Err("未完成文件校验".into());
            }
        }
        Ok((peer, snapshot))
    }

    fn failure(&mut self) -> String {
        self.input.take();
        self.output.take();
        let mut details = String::new();
        if let Some(stderr) = self.child.stderr.take() {
            let _ = stderr.take(8192).read_to_string(&mut details);
        }
        format!("同步中断，请检查权限、SSH 和目录状态：{}", details.trim())
    }

    fn send(&mut self, fields: &[&str]) -> Result<()> {
        let mut buffer = fields.join("\0");
        buffer.push('\0');
        self.input
            .as_mut()
            .unwrap()
            .write_all(buffer.as_bytes())
            .map_err(|_| self.failure())
    }

    fn field(&mut self) -> Result<String> {
        let mut bytes = Vec::new();
        self.output
            .as_mut()
            .unwrap()
            .read_until(0, &mut bytes)
            .map_err(error)?;
        if bytes.pop() != Some(0) {
            return Err(self.failure());
        }
        String::from_utf8(bytes).map_err(|_| "文件名不是有效 UTF-8".into())
    }

    pub(super) fn request(&mut self, fields: &[&str]) -> Result<String> {
        self.send(fields)?;
        self.field()
    }

    pub(super) fn verify(&mut self, path: &str, hash: &str) -> Result<()> {
        if self.request(&["verify", path, hash])? != "ok" {
            return Err("校验失败".into());
        }
        Ok(())
    }

    pub(super) fn commit(&mut self, path: &str, old: &str, hash: &str) -> Result<()> {
        if self.request(&["commit", path, old, hash])? != "ok" {
            return Err("写入失败".into());
        }
        Ok(())
    }

    fn transfer(
        &self,
        source: &str,
        dest: &str,
        paths: &[String],
        cancel: &AtomicBool,
    ) -> Result<()> {
        check(cancel)?;
        let mut list = NamedTempFile::new().map_err(error)?;
        for path in paths {
            write!(list, "{path}\0").map_err(error)?;
        }
        let mut command = platform::rsync();
        command
            .env("LC_ALL", "C.UTF-8")
            .env_remove("RSYNC_RSH")
            .env_remove("RSYNC_OLD_ARGS")
            .args(["--secluded-args", "--from0", "--files-from"])
            .arg(platform::rsync_path(list.path())?)
            .args([
                "--ignore-times",
                "--no-whole-file",
                "--copy-dest=..",
                "--timeout=180",
                "--perms",
                "--chmod=Du=rwx,Dgo=,Fu=rw,Fgo=",
            ]);
        command.arg("-e").arg(&self.shell);
        let mut errors = tempfile::tempfile().map_err(error)?;
        let mut child = command
            .arg("--")
            .arg(source)
            .arg(dest)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(errors.try_clone().map_err(error)?)
            .spawn()
            .map_err(error)?;
        loop {
            if let Some(status) = child.try_wait().map_err(error)? {
                if status.success() {
                    return Ok(());
                }
                errors.rewind().map_err(error)?;
                let mut message = String::new();
                let _ = errors.take(8192).read_to_string(&mut message);
                return Err(format!("rsync 暂存失败（{status}）：{message}"));
            }
            if let Err(err) = check(cancel) {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err);
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}
