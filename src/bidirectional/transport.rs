use super::{
    check, endpoint, local::Local, DigestProgress, FileState, Result, ScanProgress, Snapshot,
    SyncJob,
};
use crate::platform;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    io::{BufRead, BufReader, Read, Seek, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};
use tempfile::{NamedTempFile, TempDir};

const HELPER: &str = include_str!("endpoint.sh");
const AGENTS: &[(&str, &[u8])] = include!(concat!(env!("OUT_DIR"), "/agents.rs"));

#[derive(Clone, Debug)]
pub(super) struct CommitPlan {
    pub path: String,
    pub old: String,
    pub file: FileState,
}

enum WorkerEvent {
    Started(String),
    Progress(String, FileProgress),
    Completed(String),
    Finished(Result<()>),
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct FileProgress {
    pub transferred: u64,
    pub percent: u64,
    pub rate: String,
    pub elapsed: Duration,
    pub remaining: Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum StageUpdate {
    Count {
        completed: usize,
        path: String,
    },
    File {
        completed: usize,
        path: String,
        progress: FileProgress,
    },
}

fn parse_duration(text: &str) -> Option<Duration> {
    let parts = text.split(':').collect::<Vec<_>>();
    let (hours, minutes, seconds) = match parts.as_slice() {
        [minutes, seconds] => (
            0,
            minutes.parse::<u64>().ok()?,
            seconds.parse::<u64>().ok()?,
        ),
        [hours, minutes, seconds] => (
            hours.parse::<u64>().ok()?,
            minutes.parse::<u64>().ok()?,
            seconds.parse::<u64>().ok()?,
        ),
        _ => return None,
    };
    if minutes >= 60 || seconds >= 60 {
        return None;
    }
    Some(Duration::from_secs(hours * 3600 + minutes * 60 + seconds))
}

fn parse_file_progress(line: &str) -> Option<FileProgress> {
    let mut fields = line.split_whitespace();
    let transferred = fields.next()?.replace(',', "");
    let transferred = transferred.strip_suffix('B')?.parse().ok()?;
    let percent = fields.next()?.strip_suffix('%')?.parse().ok()?;
    let rate = fields.next()?.to_owned();
    let elapsed = parse_duration(fields.next()?)?;
    let remaining = if percent >= 100 {
        Duration::ZERO
    } else {
        match fields.next() {
            Some(text) => parse_duration(text)?,
            None => Duration::ZERO,
        }
    };
    Some(FileProgress {
        transferred,
        percent,
        rate,
        elapsed,
        remaining,
    })
}

fn agent_cursor(text: &str) -> Result<(&str, u64)> {
    text.split_once(':')
        .filter(|(epoch, _)| epoch.len() == 32 && epoch.bytes().all(|b| b.is_ascii_hexdigit()))
        .and_then(|(epoch, seq)| Some((epoch, seq.parse().ok()?)))
        .ok_or_else(|| "NAS Agent 返回了无效的变更序号".into())
}

#[cfg(all(test, target_os = "linux"))]
fn test_endpoint(temp: &TempDir) -> Command {
    let mut command = Command::new("/usr/bin/bash");
    let fixture = HELPER.replace("$HOME/.local/bin", "$TEST_BIN");
    command
        .args(["-c", &fixture])
        .env("TEST_BIN", temp.path().join("bin"))
        .env("XDG_STATE_HOME", temp.path().join("state"));
    command
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn agent_install_upgrade_restart_and_independent_incremental_queries() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let temp = tempfile::tempdir().unwrap();
    let hub = temp.path().join("测试 hub");
    let agent = temp.path().join("bin/hoping-sync-agent");
    fs::create_dir_all(hub.join("old")).unwrap();
    fs::write(hub.join("old/item"), "hello").unwrap();
    fs::write(hub.join("another"), "one").unwrap();
    let query = |previous: Option<&Snapshot>| -> Result<(Snapshot, bool, usize)> {
        let cancel = AtomicBool::new(false);
        let mut discard = |_| {};
        let mut scan = ScanProgress::new(&cancel, false, &mut discard);
        if let Some(base) = previous {
            scan.cursor = &base.cursor;
        }
        let mut peer = Remote::start(
            test_endpoint(&temp),
            hub.to_str().unwrap(),
            String::new(),
            None,
            String::new(),
            previous.map(|p| p.identity.as_str()),
            &mut scan,
        )?;
        let snapshot = peer.snapshot(previous, &mut scan)?;
        Ok((snapshot, scan.remote_delta, scan.entries))
    };
    let (first, delta, count) = query(None).unwrap();
    assert!(!delta && count == 3);
    assert!(agent.exists());
    let (idle, delta, count) = query(Some(&first)).unwrap();
    assert!(delta && count == 0);
    assert_eq!(idle.cursor, first.cursor);
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    scan.cursor = &first.cursor;
    let mut peer = Remote::start(
        test_endpoint(&temp),
        hub.to_str().unwrap(),
        String::new(),
        None,
        String::new(),
        Some(&first.identity),
        &mut scan,
    )
    .unwrap();
    assert!(peer.idle(scan.remote_delta, scan.cursor).unwrap());
    drop(peer);
    fs::rename(hub.join("old"), hub.join("new")).unwrap();
    fs::write(hub.join("another"), "two").unwrap();
    let mut updated = first.clone();
    for _ in 0..50 {
        thread::sleep(Duration::from_millis(20));
        let (snapshot, delta, _) = query(Some(&first)).unwrap();
        assert!(delta);
        updated = snapshot;
        if updated.files.contains_key("new/item")
            && updated.files["another"].stamp != first.files["another"].stamp
        {
            break;
        }
    }
    assert_ne!(updated.files["another"].stamp, first.files["another"].stamp);
    assert!(!updated.files.contains_key("old/item"));
    assert_eq!(fs::read_to_string(hub.join("new/item")).unwrap(), "hello");
    assert_eq!(query(Some(&first)).unwrap().0, updated);
    fs::remove_file(hub.join("new/item")).unwrap();
    for _ in 0..50 {
        thread::sleep(Duration::from_millis(20));
        let (snapshot, delta, _) = query(Some(&updated)).unwrap();
        assert!(delta);
        if !snapshot.files.contains_key("new/item") {
            updated = snapshot;
            break;
        }
    }
    assert!(!updated.files.contains_key("new/item"));
    // Replace the executable while its watcher is still live, simulating an upgrade.
    let replace = |version: &str, protocol: &str| {
        let script = temp.path().join("version");
        fs::write(&script, format!("#!/bin/sh\nif [ \"$1\" = --version ]; then echo 'hoping-sync-agent {version} {protocol}'; else exec \"$TEST_BIN/saved\" \"$@\"; fi\n")).unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o700)).unwrap();
        fs::rename(script, &agent).unwrap();
    };
    replace("0.0.1", "1");
    let old = fs::read(&agent).unwrap();
    let mut child = test_endpoint(&temp)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    write!(
        child.stdin.take().unwrap(),
        "{}\0{}\01\0-\0{{}}\03\0{}\0bad",
        hub.display(),
        env!("CARGO_PKG_VERSION"),
        "0".repeat(64)
    )
    .unwrap();
    let failed = child.wait_with_output().unwrap();
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stderr).contains("校验失败"));
    assert_eq!(fs::read(&agent).unwrap(), old);
    let (restarted, delta, _) = query(Some(&updated)).unwrap();
    assert!(!delta);
    assert_ne!(restarted.cursor, updated.cursor);
    assert_eq!(updated, restarted);
    fs::copy(&agent, agent.with_file_name("saved")).unwrap();
    replace("99.0.0", "1");
    let newer = fs::read(&agent).unwrap();
    assert_eq!(query(Some(&restarted)).unwrap().0, restarted);
    assert_eq!(fs::read(&agent).unwrap(), newer);
    // The live watcher was started through the wrapper via exec saved, so its current_exe
    // tracks the saved inode. Rotate saved's inode to trigger its normal self-exit before
    // endpoint.sh reinstalls a fresh $agent inode, avoiding two inode identities deadlocking.
    let saved_path = temp.path().join("bin/saved");
    fs::copy(&saved_path, temp.path().join("bin/saved.next")).unwrap();
    fs::rename(temp.path().join("bin/saved.next"), &saved_path).unwrap();
    fs::write(&agent, "#!/bin/sh\nexit 1\n").unwrap();
    assert_eq!(query(Some(&restarted)).unwrap().0, restarted);
    replace("99.0.0", "99");
    assert!(query(None).unwrap_err().contains("协议不兼容"));
    assert!(fs::read_to_string(&agent).unwrap().contains("99.0.0 99"));
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn incremental_removal_cleans_up_the_nas_tree() {
    use super::{synchronize, Poll, Run, SyncMode};
    use hoping_sync_agent::Changes;
    use std::fs;

    let temp = tempfile::tempdir().unwrap();
    let client = temp.path().join("client");
    let hub = temp.path().join("hub");
    for root in [&client, &hub] {
        fs::create_dir_all(root.join("tree/sub")).unwrap();
        fs::write(root.join("tree/sub/file"), "before").unwrap();
    }
    let job = SyncJob {
        name: "test".into(),
        sync_mode: SyncMode::Automatic,
        filters: Default::default(),
        device: "client".into(),
        local: client.display().to_string(),
        other: hub.display().to_string(),
        nas: true,
        host: "192.0.2.1".into(),
        user: "test".into(),
        port: 22,
        delete_propagation: true,
        watch: true,
        pack_small_files: false,
        chunk_large_files: false,
        minutes: 5,
        audit_hours: 24,
    };
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    let connect = |scan: &mut ScanProgress<'_>| {
        Remote::start(
            test_endpoint(&temp),
            &job.other,
            format!("env:{}/", hub.display()),
            None,
            "/usr/bin/env".into(),
            None,
            scan,
        )
        .unwrap()
    };
    let (local_peer, mut local_snap) = Local::open(&job.local, None, &mut scan).unwrap();
    let local_paths: Vec<String> = local_snap.files.keys().cloned().collect();
    local_peer.ensure_hashes(&mut local_snap, &local_paths, &mut scan).unwrap();
    drop(local_peer);
    let mut remote_peer = connect(&mut scan);
    let mut remote_snap = remote_peer.snapshot(None, &mut scan).unwrap();
    let remote_paths: Vec<String> = remote_snap.files.keys().cloned().collect();
    remote_peer.ensure_hashes(&mut remote_snap, &remote_paths, &mut scan).unwrap();
    drop(remote_peer);
    let base = [local_snap, remote_snap];
    fs::remove_dir_all(client.join("tree")).unwrap();
    let mut changes = Changes::default();
    changes.paths.insert("tree".into());
    scan.cursor = &base[1].cursor;
    let remote = connect(&mut scan);
    assert!(scan.remote_delta);
    let poll = Poll {
        remote,
        delta: scan.remote_delta,
    };
    let (next, report) = synchronize(
        &job,
        Some(&base),
        None,
        Run::Background(&changes, Some(Box::new(poll))),
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!((report.recycled, report.removed_dirs), (1, 2));
    assert!(!hub.join("tree").exists());
    assert!(next
        .iter()
        .all(|side| side.folders.is_empty() && side.files.is_empty()));

    fs::create_dir_all(client.join("tree/new")).unwrap();
    fs::write(client.join("tree/new/item"), "new").unwrap();
    let timestamp = std::time::UNIX_EPOCH + Duration::new(1_600_000_001, 123_456_789);
    for path in ["tree/new/item", "tree/new", "tree"] {
        fs::File::open(client.join(path))
            .unwrap()
            .set_modified(timestamp)
            .unwrap();
    }
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    scan.cursor = &next[1].cursor;
    let poll = Poll {
        remote: connect(&mut scan),
        delta: scan.remote_delta,
    };
    let (_, report) = synchronize(
        &job,
        Some(&next),
        None,
        Run::Background(&changes, Some(Box::new(poll))),
        &cancel,
        |_| {},
    )
    .unwrap();
    assert_eq!(report.uploaded, 1);
    for path in ["tree/new/item", "tree/new", "tree"] {
        assert_eq!(
            hub.join(path).metadata().unwrap().modified().unwrap(),
            timestamp,
            "{path}"
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn nas_filters_and_time_only_updates_work_with_hidden_paths() {
    use std::fs;
    let temp = tempfile::tempdir().unwrap();
    let client = temp.path().join("client");
    let hub = temp.path().join("hub");
    let file = ".config/.文 档";
    for root in [&client, &hub] {
        fs::create_dir_all(root.join(".config")).unwrap();
        for name in [file, ".DS_Store", ".config/~$temp.xlsx", "skip.bak"] {
            fs::write(root.join(name), "data").unwrap();
        }
    }
    let time = std::time::UNIX_EPOCH + Duration::new(1_500_000_001, 123_456);
    for path in [file, ".config"] {
        fs::File::open(client.join(path))
            .unwrap()
            .set_modified(time)
            .unwrap();
    }
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, true, &mut discard);
    scan.track_times = true;
    scan.filters = super::Filters {
        dot_dirs: false,
        dot_files: false,
        temporary: true,
        system: true,
        empty: false,
        exclude: vec!["*.bak".into()],
    };
    let connect = |scan: &mut ScanProgress<'_>| {
        Remote::start(
            test_endpoint(&temp),
            hub.to_str().unwrap(),
            String::new(),
            None,
            String::new(),
            None,
            scan,
        )
        .unwrap()
    };
    let (local, before) = Local::open(client.to_str().unwrap(), None, &mut scan).unwrap();
    let mut remote = connect(&mut scan);
    let snapshot = remote.snapshot(None, &mut scan).unwrap();
    assert_eq!(snapshot.files.len(), 1);
    assert_eq!(snapshot.files[file], before.files[file]);
    let base = [before, snapshot];
    remote
        .sync_times(
            &local,
            &base,
            &[file.to_owned()],
            &std::collections::BTreeSet::from([".config".into()]),
            &cancel,
        )
        .unwrap();
    drop(remote);
    for path in [file, ".config"] {
        assert_eq!(hub.join(path).metadata().unwrap().modified().unwrap(), time);
    }
    fs::write(hub.join(".config/.new"), "update").unwrap();
    fs::write(hub.join(".ignored.swp"), "temp").unwrap();
    scan.cursor = &base[1].cursor;
    for _ in 0..50 {
        thread::sleep(Duration::from_millis(20));
        let next = connect(&mut scan)
            .snapshot(Some(&base[1]), &mut scan)
            .unwrap();
        assert!(scan.remote_delta);
        assert!(!next.files.contains_key(".ignored.swp"));
        if next.files.contains_key(".config/.new") {
            return;
        }
    }
    panic!("missing incremental update to a dotfile");
}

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
    fs::write(client.join("upload-2"), "new-2").unwrap();
    fs::write(hub.join("upload"), "old").unwrap();
    fs::write(hub.join("文档 1"), "download").unwrap();
    fs::write(hub.join("文档 2"), "download-2").unwrap();
    let cancel = AtomicBool::new(false);
    let mut messages = Vec::new();
    let mut report = |message| messages.push(message);
    let mut scan = ScanProgress::new(&cancel, true, &mut report);
    let (mut local, mut before) =
        Peer::open(client.to_str().unwrap(), None, false, None, &mut scan).unwrap();
    let paths = before.files.keys().cloned().collect::<Vec<_>>();
    local.ensure_hashes(&mut before, &paths, &mut scan).unwrap();
    scan.begin("NAS", hub.to_str().unwrap());
    let mut remote = Remote::start(
        test_endpoint(&temp),
        hub.to_str().unwrap(),
        format!("env:{}/", hub.display()),
        None,
        "/usr/bin/env".into(),
        None,
        &mut scan,
    )
    .unwrap();
    let mut snapshot = remote.snapshot(None, &mut scan).unwrap();
    let paths = snapshot.files.keys().cloned().collect::<Vec<_>>();
    remote
        .ensure_hashes(&mut snapshot, &paths, &mut scan)
        .unwrap();
    assert!(messages
        .iter()
        .any(|message| message.contains("NAS · 第 1 项\n")));
    assert!(messages
        .iter()
        .any(|message| message.contains("NAS · 计算摘要 1/3\n")));
    let mut peer = Peer::Nas(remote);
    let mut transfers = Vec::new();
    local
        .stage(
            &mut peer,
            &["upload".into(), "upload-2".into()],
            &cancel,
            &mut |completed, path| transfers.push(format!("上传 {completed} {path}")),
        )
        .unwrap();
    peer.stage(
        &mut local,
        &["文档 1".into(), "文档 2".into()],
        &cancel,
        &mut |completed, path| transfers.push(format!("下载 {completed} {path}")),
    )
    .unwrap();
    assert!(local.commit("文档 1", "-", "wrong").is_err());
    peer.stage(&mut local, &["文档 1".into()], &cancel, &mut |_, _| {})
        .unwrap();
    assert_eq!(transfers.len(), 4);
    for suffix in [" upload", " upload-2", " 文档 1", " 文档 2"] {
        assert!(transfers.iter().any(|row| row.ends_with(suffix)));
    }
    assert_eq!(fs::read(hub.join("upload")).unwrap(), b"old");
    peer.commit_batch(&[
        CommitPlan {
            path: "upload".into(),
            old: snapshot.files["upload"].hash.clone(),
            file: before.files["upload"].clone(),
        },
        CommitPlan {
            path: "upload-2".into(),
            old: "-".into(),
            file: before.files["upload-2"].clone(),
        },
    ])
    .unwrap();
    peer.verify_batch(&[
        CommitPlan {
            path: "文档 1".into(),
            old: "-".into(),
            file: snapshot.files["文档 1"].clone(),
        },
        CommitPlan {
            path: "文档 2".into(),
            old: "-".into(),
            file: snapshot.files["文档 2"].clone(),
        },
    ])
    .unwrap();
    local
        .commit("文档 1", "-", &snapshot.files["文档 1"].hash)
        .unwrap();
    local
        .commit("文档 2", "-", &snapshot.files["文档 2"].hash)
        .unwrap();
    assert_eq!(fs::read(hub.join("upload")).unwrap(), b"new");
    assert_eq!(fs::read(hub.join("upload-2")).unwrap(), b"new-2");
    assert_eq!(fs::read(client.join("文档 1")).unwrap(), b"download");
    assert_eq!(fs::read(client.join("文档 2")).unwrap(), b"download-2");
    for direction in ["up", "down"] {
        for index in 0..4 {
            fs::write(
                if direction == "up" { &client } else { &hub }
                    .join(format!("{direction}-pack-{index}")),
                format!("{direction}-{index}"),
            )
            .unwrap();
        }
    }
    local
        .stage_packed(
            &mut peer,
            "aaaaaaaaaaaaaaaa",
            &(0..4)
                .map(|index| format!("up-pack-{index}"))
                .collect::<Vec<_>>(),
            &cancel,
        )
        .unwrap();
    peer.stage_packed(
        &mut local,
        "bbbbbbbbbbbbbbbb",
        &(0..4)
            .map(|index| format!("down-pack-{index}"))
            .collect::<Vec<_>>(),
        &cancel,
    )
    .unwrap();
    for index in 0..4 {
        assert_eq!(
            fs::read_to_string(hub.join(format!(".hoping-sync-stage/up-pack-{index}"))).unwrap(),
            format!("up-{index}")
        );
        assert_eq!(
            fs::read_to_string(client.join(format!(".hoping-sync-stage/down-pack-{index}")))
                .unwrap(),
            format!("down-{index}")
        );
    }
    let upload_content = vec![42; 5 * 1024 * 1024 + 17];
    let download_content = vec![84; 5 * 1024 * 1024 + 19];
    fs::write(client.join("chunk-upload"), &upload_content).unwrap();
    fs::write(hub.join("chunk-download"), &download_content).unwrap();
    local
        .stage_chunks(
            &mut peer,
            "chunk-upload",
            "cccccccccccccccc",
            1024 * 1024,
            upload_content.len() as u64,
            &cancel,
        )
        .unwrap();
    peer.stage_chunks(
        &mut local,
        "chunk-download",
        "dddddddddddddddd",
        1024 * 1024,
        download_content.len() as u64,
        &cancel,
    )
    .unwrap();
    assert_eq!(
        fs::read(hub.join(".hoping-sync-stage/chunk-upload")).unwrap(),
        upload_content
    );
    assert_eq!(
        fs::read(client.join(".hoping-sync-stage/chunk-download")).unwrap(),
        download_content
    );
    peer.finish().unwrap();
    local.finish().unwrap();
    assert!(!hub.join(".hoping-sync-stage").exists());
    assert!(!client.join(".hoping-sync-stage").exists());
    let saved = peer.trash("upload", &before.files["upload"].hash).unwrap();
    assert_eq!(fs::read(hub.join(saved)).unwrap(), b"new");
    fs::create_dir_all(hub.join("-目录/子 目录")).unwrap();
    fs::write(hub.join("-目录/.hidden"), "keep").unwrap();
    assert!(peer.remove_empty_dir("-目录/子 目录").unwrap());
    assert!(!hub.join("-目录/子 目录").exists());
    assert!(!peer.remove_empty_dir("-目录").unwrap());
    assert_eq!(fs::read(hub.join("-目录/.hidden")).unwrap(), b"keep");
    assert!(peer.remove_empty_dir("-目录/子 目录").unwrap());
    assert!(peer.remove_empty_dir("../client").is_err());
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
    parallel_shell: Option<String>,
    identity: String,
    cursor: String,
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
        let mut remote =
            Remote::connect(job, background, previous.map(|s| s.identity.as_str()), scan)?;
        let snapshot = remote.snapshot(previous, scan)?;
        Ok((Self::Nas(remote), snapshot))
    }
}

impl Remote {
    pub(super) fn connect(
        job: &SyncJob,
        background: bool,
        identity: Option<&str>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<Self> {
        let path = &job.other;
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
            "/usr/bin/bash --noprofile --norc -c '{}' {}",
            HELPER.replace('\'', "'\\''"),
            platform::NAS_HELPER_MARKER
        ));
        let mut remote = Self::start(command, path, root, socket, shell, identity, scan)?;
        remote.parallel_shell = Some(platform::remote_shell(job.port, true));
        Ok(remote)
    }
}

impl Peer {
    fn pack(&mut self, id: &str, paths: &[String]) -> Result<()> {
        match self {
            Self::Local(peer) => peer.pack(id, paths),
            Self::Nas(peer) => peer.pack(id, paths),
        }
    }

    fn unpack(&mut self, id: &str) -> Result<()> {
        match self {
            Self::Local(peer) => peer.unpack(id),
            Self::Nas(peer) => peer.unpack(id),
        }
    }

    fn split_file(
        &mut self,
        path: &str,
        id: &str,
        chunk_size: u64,
        size: u64,
    ) -> Result<Vec<String>> {
        match self {
            Self::Local(peer) => peer.split_file(path, id, chunk_size),
            Self::Nas(peer) => peer.split_file(path, id, chunk_size, size),
        }
    }

    fn assemble_file(&mut self, path: &str, id: &str, names: &[String]) -> Result<()> {
        match self {
            Self::Local(peer) => peer.assemble_file(path, id, names),
            Self::Nas(peer) => peer.assemble_file(path, id),
        }
    }

    fn transfer_artifacts(
        &mut self,
        target: &mut Peer,
        source_folder: &str,
        dest_folder: &str,
        names: &[String],
        cancel: &AtomicBool,
    ) -> Result<()> {
        match (self, target) {
            (Self::Local(from), Self::Nas(to)) => {
                let stage = to.request(&["stage"])?;
                if stage != ".hoping-sync-stage" {
                    return Err("无效暂存目录".into());
                }
                if to.request(&["artifact_dir", dest_folder])? != "ok" {
                    return Err("NAS 加速暂存目录创建失败".into());
                }
                let source = platform::rsync_path(&from.root.join(source_folder))?;
                to.transfer(
                    &format!("{source}/"),
                    &format!("{}{stage}/{dest_folder}/", to.root),
                    names,
                    cancel,
                    &mut |_| {},
                )
            }
            (Self::Nas(from), Self::Local(to)) => {
                let dest = to.stage_dir()?.join(dest_folder);
                std::fs::create_dir_all(&dest).map_err(error)?;
                from.transfer(
                    &format!("{}{source_folder}/", from.root),
                    &format!("{}/", platform::rsync_path(&dest)?),
                    names,
                    cancel,
                    &mut |_| {},
                )
            }
            _ => Err("加速传输仅支持 NAS 任务".into()),
        }
    }

    pub(super) fn stage_packed(
        &mut self,
        target: &mut Peer,
        id: &str,
        paths: &[String],
        cancel: &AtomicBool,
    ) -> Result<()> {
        self.pack(id, paths)?;
        self.transfer_artifacts(
            target,
            ".hoping-sync-bundles",
            ".bundles",
            &[format!("{id}.tar")],
            cancel,
        )?;
        target.unpack(id)
    }

    pub(super) fn stage_chunks(
        &mut self,
        target: &mut Peer,
        path: &str,
        id: &str,
        chunk_size: u64,
        size: u64,
        cancel: &AtomicBool,
    ) -> Result<()> {
        let names = self.split_file(path, id, chunk_size, size)?;
        self.transfer_artifacts(
            target,
            &format!(".hoping-sync-chunks/{id}"),
            &format!(".chunks/{id}"),
            &names,
            cancel,
        )?;
        target.assemble_file(path, id, &names)
    }

    pub(super) fn ensure_hashes(
        &mut self,
        snapshot: &mut Snapshot,
        paths: &[String],
        scan: &mut ScanProgress<'_>,
    ) -> Result<()> {
        match self {
            Self::Local(peer) => peer.ensure_hashes(snapshot, paths, scan),
            Self::Nas(peer) => peer.ensure_hashes(snapshot, paths, scan),
        }
    }

    pub(super) fn verify_current(&mut self, path: &str, file: &FileState) -> Result<()> {
        let unchanged = match self {
            Self::Local(peer) => peer.matches_state(path, file)?,
            Self::Nas(peer) => peer.matches_state(path, file)?,
        };
        if unchanged {
            Ok(())
        } else {
            self.verify(path, &file.hash)
        }
    }

    pub(super) fn verify_batch(&mut self, plans: &[CommitPlan]) -> Result<()> {
        if let Self::Nas(peer) = self {
            return peer.verify_batch(plans);
        }
        for plan in plans {
            self.verify_current(&plan.path, &plan.file)?;
        }
        Ok(())
    }

    pub(super) fn commit_batch(&mut self, plans: &[CommitPlan]) -> Result<()> {
        if let Self::Nas(peer) = self {
            return peer.commit_batch(plans);
        }
        for plan in plans {
            self.commit(&plan.path, &plan.old, &plan.file.hash)?;
        }
        Ok(())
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

    pub(super) fn remove_empty_dir(&mut self, path: &str) -> Result<bool> {
        match self {
            Self::Local(peer) => peer.remove_empty_dir(path),
            Self::Nas(peer) => match peer.request(&["rmdir", path])?.as_str() {
                "removed" => Ok(true),
                "kept" => Ok(false),
                _ => Err(format!("NAS 移除空目录响应异常：{path}")),
            },
        }
    }

    pub(super) fn commit(&mut self, path: &str, old: &str, hash: &str) -> Result<()> {
        match self {
            Self::Local(peer) => peer.commit(path, old, hash),
            Self::Nas(peer) => peer.commit(path, old, hash),
        }
    }

    pub(super) fn finish(&mut self) -> Result<()> {
        match self {
            Self::Local(peer) => peer.finish(),
            Self::Nas(peer) => match peer.request(&["finish"])?.as_str() {
                "ok" => Ok(()),
                _ => Err("NAS 暂存清理响应异常".into()),
            },
        }
    }

    #[cfg(test)]
    pub(super) fn stage(
        &mut self,
        target: &mut Peer,
        paths: &[String],
        cancel: &AtomicBool,
        progress: &mut dyn FnMut(usize, &str),
    ) -> Result<()> {
        self.stage_detailed(target, paths, cancel, &mut |update| {
            if let StageUpdate::Count { completed, path } = update {
                progress(completed, &path);
            }
        })
    }

    pub(super) fn stage_detailed(
        &mut self,
        target: &mut Peer,
        paths: &[String],
        cancel: &AtomicBool,
        progress: &mut dyn FnMut(StageUpdate),
    ) -> Result<()> {
        check(cancel)?;
        match (self, target) {
            (Self::Local(from), Self::Local(to)) => {
                from.stage(to, paths, cancel, &mut |completed, path| {
                    progress(StageUpdate::Count {
                        completed,
                        path: path.into(),
                    });
                })
            }
            (Self::Local(from), Self::Nas(to)) => {
                let stage = to.request(&["stage"])?;
                if stage != ".hoping-sync-stage" {
                    return Err("无效暂存目录".into());
                }
                to.transfer(
                    &format!("{}/", platform::rsync_path(&from.root)?),
                    &format!("{}{stage}/", to.root),
                    paths,
                    cancel,
                    progress,
                )
            }
            (Self::Nas(from), Self::Local(to)) => {
                let dest = platform::rsync_path(&to.stage_dir()?)?;
                from.transfer(&from.root, &format!("{dest}/"), paths, cancel, progress)
            }
            _ => Err("不支持 NAS 之间直接传输".into()),
        }
    }
}

impl Remote {
    pub(super) fn sync_times(
        &mut self,
        local: &Local,
        current: &super::Baseline,
        files: &[String],
        dirs: &std::collections::BTreeSet<String>,
        cancel: &AtomicBool,
    ) -> Result<()> {
        let items = files
            .iter()
            .map(|path| (path, false))
            .chain(dirs.iter().rev().map(|path| (path, true)));
        let mut batch = Vec::new();
        for (path, directory) in items {
            check(cancel)?;
            let modified = local.modified(path, directory)?;
            let expected = if directory {
                "dir"
            } else {
                if current[0].modified[path] != modified {
                    return Err(format!("本机文件时间已变化：{path}"));
                }
                &current[1].files[path].stamp
            };
            let sign = if modified < 0 { "-" } else { "" };
            let nanos = modified.unsigned_abs();
            let time = format!(
                "{sign}{}.{:09}",
                nanos / 1_000_000_000,
                nanos % 1_000_000_000
            );
            batch.push((path, expected, time));
            if batch.len() == 64 {
                self.send_times(&batch)?;
                batch.clear();
            }
        }
        if !batch.is_empty() {
            self.send_times(&batch)?;
        }
        Ok(())
    }

    fn send_times(&mut self, batch: &[(&String, &str, String)]) -> Result<()> {
        let mut fields = vec!["times"];
        for (path, expected, time) in batch {
            fields.extend([path.as_str(), *expected, time.as_str()]);
        }
        fields.push("");
        if self.request(&fields)? != "ok" {
            return Err("NAS 修改时间写入失败".into());
        }
        Ok(())
    }

    fn ensure_agent(&mut self, scan: &mut ScanProgress<'_>) -> Result<()> {
        let version = env!("CARGO_PKG_VERSION");
        (scan.report)(format!("NAS · 检查 Agent {version}"));
        let filters = serde_json::to_string(&scan.filters).map_err(|err| err.to_string())?;
        let mut status =
            self.request(&[version, hoping_sync_agent::PROTOCOL, scan.cursor, &filters])?;
        if status == "install" {
            let arch = self.field()?;
            let old = self.field()?;
            let (_, bytes) = AGENTS
                .iter()
                .find(|(target, _)| *target == arch)
                .ok_or_else(|| {
                    format!("当前客户端未内置 Linux {arch} 的 NAS Agent，请使用包含该架构的客户端")
                })?;
            let action = match old.as_str() {
                "missing" => "安装".into(),
                "unreadable" => "替换无法运行的".into(),
                _ => format!("升级 {old} →"),
            };
            (scan.report)(format!("NAS · {action} Agent {version} ({arch})"));
            let checksum = super::hex_digest(&Sha256::digest(bytes));
            self.send(&[&bytes.len().to_string(), &checksum])?;
            for chunk in bytes.chunks(65536) {
                check(scan.cancel)?;
                self.input
                    .as_mut()
                    .unwrap()
                    .write_all(chunk)
                    .map_err(|_| self.failure())?;
            }
            status = self.field()?;
        }
        if status != "ready" {
            return Err("NAS Agent 安装响应异常".into());
        }
        (scan.report)("NAS · 正在确认目录监听状态".into());
        Ok(())
    }

    fn start(
        mut command: Command,
        path: &str,
        root: String,
        socket: Option<TempDir>,
        shell: String,
        previous: Option<&str>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<Self> {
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
            parallel_shell: None,
            identity: String::new(),
            cursor: String::new(),
        };
        let identity = peer
            .request(&[path])
            .map_err(|err| format!("{path}：{err}"))?;
        if previous.is_some_and(|old| old != identity) {
            return Err("同步目录标识已改变，请检查挂载，确认后重建任务".into());
        }
        peer.identity = identity;
        peer.ensure_agent(scan)?;
        peer.cursor = peer.field()?;
        let mode = peer.field()?;
        let (epoch, latest) = agent_cursor(&peer.cursor)?;
        match mode.as_str() {
            "full" => scan.remote_delta = false,
            "delta" if scan.cursor != "-" => {
                let (old_epoch, since) = agent_cursor(scan.cursor)?;
                if epoch != old_epoch || since > latest {
                    return Err("NAS Agent 变更序号不连续".into());
                }
                scan.remote_delta = true;
            }
            _ => return Err("NAS Agent 响应异常，请检查版本".into()),
        };
        Ok(peer)
    }

    pub(super) fn idle(&mut self, delta: bool, cursor: &str) -> Result<bool> {
        if !delta || cursor != self.cursor {
            return Ok(false);
        }
        if self.field()? != "end" {
            return Err("NAS Agent 返回了序号以外的变更".into());
        }
        Ok(true)
    }

    pub(super) fn snapshot(
        &mut self,
        previous: Option<&Snapshot>,
        scan: &mut ScanProgress<'_>,
    ) -> Result<Snapshot> {
        let peer = self;
        let mut snapshot = if scan.remote_delta {
            previous.ok_or("增量同步缺少原始基线")?.clone()
        } else {
            Snapshot {
                identity: peer.identity.clone(),
                last_full: scan.now,
                ..Default::default()
            }
        };
        snapshot.cursor = peer.cursor.clone();
        let mode = if scan.remote_delta {
            "查询变更"
        } else {
            "完整核对"
        };
        (scan.report)(format!("{} · NAS · {mode}\n{}", scan.phase, peer.root));
        loop {
            check(scan.cancel)?;
            let kind = peer.field()?;
            if kind == "end" {
                break;
            }
            let name = peer.field()?;
            if name.chars().any(char::is_control)
                || name.split('/').any(hoping_sync_agent::reserved)
            {
                return Err(format!("拒绝特殊路径：{name}"));
            }
            if kind == "reset" && scan.remote_delta {
                snapshot.reset_path(&name);
                continue;
            }
            let device = peer.field()?;
            let size = peer.field()?.parse::<u64>().map_err(|_| "无效文件大小")?;
            let stamp = peer.field()?;
            if !snapshot.identity.starts_with(&format!("{device}:")) {
                return Err(format!("拒绝跨设备或特殊路径：{name}"));
            }
            scan.entry(&name);
            if scan.remote_delta {
                snapshot.add_parents(&name);
            }
            if scan.track_times {
                snapshot
                    .modified
                    .insert(name.clone(), super::stamp_time(&stamp)?);
            }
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
                    let hash = cached.map_or_else(String::new, |file| file.hash.clone());
                    snapshot.files.insert(name, FileState { hash, size, stamp });
                }
                _ => return Err(format!("请先移出符号链接或特殊文件：{name}")),
            }
        }
        Ok(snapshot)
    }

    pub(super) fn ensure_hashes(
        &mut self,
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
        let mut index = 0;
        let mut digest = DigestProgress::new(pending.len(), bytes);
        for batch in pending.chunks(128) {
            check(scan.cancel)?;
            let mut fields = vec!["hash"];
            fields.extend(batch.iter().map(String::as_str));
            fields.push("");
            self.send(&fields)?;
            for path in batch {
                check(scan.cancel)?;
                index += 1;
                let size = snapshot.files[path].size;
                digest.update(scan, path, index, index == 1 || size >= 32 * 1024 * 1024);
                let record = self.field()?;
                let (hash, name) = record.split_once("  ./").ok_or("摘要格式错误")?;
                if name != path
                    || hash.len() != 64
                    || !hash.bytes().all(|byte| byte.is_ascii_hexdigit())
                {
                    return Err(format!("摘要与路径不符：{path}"));
                }
                snapshot.files.get_mut(path).unwrap().hash = hash.into();
                digest.done = digest.done.saturating_add(size);
            }
            if self.field()? != "ok" {
                return Err("未完成文件校验".into());
            }
        }
        Ok(())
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

    fn pack(&mut self, id: &str, paths: &[String]) -> Result<()> {
        let mut fields = vec!["pack", id];
        fields.extend(paths.iter().map(String::as_str));
        fields.push("");
        if self.request(&fields)? != "ok" {
            return Err("NAS 小文件打包响应异常".into());
        }
        Ok(())
    }

    fn unpack(&mut self, id: &str) -> Result<()> {
        if self.request(&["unpack", id])? != "ok" {
            return Err("NAS 小文件解包响应异常".into());
        }
        Ok(())
    }

    fn split_file(
        &mut self,
        path: &str,
        id: &str,
        chunk_size: u64,
        size: u64,
    ) -> Result<Vec<String>> {
        if self.request(&["split", path, id, &chunk_size.to_string()])? != "ok" {
            return Err("NAS 大文件分块响应异常".into());
        }
        let count = size.div_ceil(chunk_size).max(1);
        Ok((0..count).map(|index| format!("x{index:08}")).collect())
    }

    fn assemble_file(&mut self, path: &str, id: &str) -> Result<()> {
        if self.request(&["assemble", path, id])? != "ok" {
            return Err("NAS 大文件合并响应异常".into());
        }
        Ok(())
    }

    fn verify_batch(&mut self, plans: &[CommitPlan]) -> Result<()> {
        let mut fields = vec!["states"];
        fields.extend(plans.iter().map(|plan| plan.path.as_str()));
        fields.push("");
        self.send(&fields)?;
        let mut changed = Vec::new();
        for plan in plans {
            let size = self.field()?;
            let unchanged = if size == "missing" {
                false
            } else {
                let stamp = self.field()?;
                !plan.file.stamp.is_empty()
                    && size.parse::<u64>().ok() == Some(plan.file.size)
                    && stamp == plan.file.stamp
            };
            if !unchanged {
                changed.push(plan);
            }
        }
        for plan in changed {
            self.verify(&plan.path, &plan.file.hash)?;
        }
        Ok(())
    }

    fn commit_batch(&mut self, plans: &[CommitPlan]) -> Result<()> {
        let mut fields = vec!["commit_batch"];
        for plan in plans {
            fields.extend([
                plan.path.as_str(),
                plan.old.as_str(),
                plan.file.hash.as_str(),
            ]);
        }
        fields.push("");
        if self.request(&fields)? != "ok" {
            return Err("批量写入失败".into());
        }
        Ok(())
    }

    fn matches_state(&mut self, path: &str, file: &FileState) -> Result<bool> {
        if file.stamp.is_empty() {
            return Ok(false);
        }
        let size = self.request(&["state", path])?;
        if size == "missing" {
            return Ok(false);
        }
        let stamp = self.field()?;
        Ok(size.parse::<u64>().ok() == Some(file.size) && stamp == file.stamp)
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
        progress: &mut dyn FnMut(StageUpdate),
    ) -> Result<()> {
        check(cancel)?;
        if paths.is_empty() {
            return Ok(());
        }
        let worker_count = paths.len().min(4);
        let mut groups = vec![Vec::new(); worker_count];
        for (index, path) in paths.iter().enumerate() {
            groups[index % worker_count].push(path.clone());
        }
        let shell = self.parallel_shell.as_ref().unwrap_or(&self.shell);
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            let (sender, receiver) = mpsc::channel();
            let mut handles = Vec::new();
            for group in groups {
                let events = sender.clone();
                let source = source.to_owned();
                let dest = dest.to_owned();
                let shell = shell.clone();
                let cancel = &*cancel;
                let stop = &stop;
                handles.push(scope.spawn(move || {
                    let result = transfer_worker(
                        &source,
                        &dest,
                        &shell,
                        &group,
                        cancel,
                        stop,
                        events.clone(),
                    );
                    let _ = events.send(WorkerEvent::Finished(result));
                }));
            }
            drop(sender);
            let mut failure = None;
            let mut completed_paths = HashSet::new();
            for event in receiver {
                match event {
                    WorkerEvent::Started(path) => progress(StageUpdate::Count {
                        completed: completed_paths.len(),
                        path,
                    }),
                    WorkerEvent::Progress(path, file) => progress(StageUpdate::File {
                        completed: completed_paths.len(),
                        path,
                        progress: file,
                    }),
                    WorkerEvent::Completed(path) => {
                        completed_paths.insert(path);
                    }
                    WorkerEvent::Finished(Ok(())) => (),
                    WorkerEvent::Finished(Err(err)) => {
                        if failure.is_none() {
                            failure = Some(err);
                            stop.store(true, Ordering::Relaxed);
                        }
                    }
                }
            }
            for handle in handles {
                if handle.join().is_err() && failure.is_none() {
                    failure = Some("并行传输线程异常".into());
                }
            }
            failure.map_or(Ok(()), Err)
        })
    }
}

fn transfer_worker(
    source: &str,
    dest: &str,
    shell: &str,
    paths: &[String],
    cancel: &AtomicBool,
    stop: &AtomicBool,
    events: mpsc::Sender<WorkerEvent>,
) -> Result<()> {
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
            "--times",
            "--no-whole-file",
            "--partial",
            "--compress",
            "--skip-compress=apk/7z/avi/bz2/deb/dmg/flac/gz/heic/iso/jpeg/jpg/m4a/m4v/mkv/mov/mp3/mp4/ogg/ogv/png/rar/tbz/tgz/webm/webp/xz/zip/zst",
            "--copy-dest=..",
            "--timeout=180",
            "--perms",
            "--chmod=Du=rwx,Dgo=,Fu=rw,Fgo=",
            "--outbuf=L",
            "--out-format=%n",
            "--info=progress1",
        ]);
    command.arg("-e").arg(shell);
    let mut errors = tempfile::tempfile().map_err(error)?;
    let mut child = command
        .arg("--")
        .arg(source)
        .arg(dest)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(errors.try_clone().map_err(error)?)
        .spawn()
        .map_err(error)?;
    let output = child.stdout.take().unwrap();
    let (sender, receiver) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut reader = BufReader::new(output);
        let mut buffer = [0; 4096];
        let mut record = Vec::new();
        loop {
            match reader.read(&mut buffer) {
                Ok(0) => {
                    if !record.is_empty() {
                        let _ = sender.send(Ok(String::from_utf8_lossy(&record).into_owned()));
                    }
                    break;
                }
                Ok(count) => {
                    for byte in &buffer[..count] {
                        if matches!(byte, b'\r' | b'\n') {
                            if record.is_empty() {
                                continue;
                            }
                            let text = String::from_utf8_lossy(&record).into_owned();
                            record.clear();
                            if sender.send(Ok(text)).is_err() {
                                return;
                            }
                        } else {
                            record.push(*byte);
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    let _ = sender.send(Err(err));
                    break;
                }
            }
        }
    });
    let result = (|| {
        let mut pending: HashSet<&str> = paths.iter().map(String::as_str).collect();
        let mut active: Option<String> = None;
        loop {
            for name in receiver.try_iter() {
                let name = match name.map_err(error) {
                    Ok(name) => name,
                    Err(err) => {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(err);
                    }
                };
                if let Some(file) = parse_file_progress(&name) {
                    let Some(path) = active.clone() else {
                        continue;
                    };
                    if file.percent >= 100 {
                        pending.remove(path.as_str());
                        active = None;
                        let _ = events.send(WorkerEvent::Completed(path));
                    } else {
                        let _ = events.send(WorkerEvent::Progress(path, file));
                    }
                } else if pending.contains(name.as_str()) {
                    active = Some(name.clone());
                    let _ = events.send(WorkerEvent::Started(name));
                }
            }
            if let Some(status) = child.try_wait().map_err(error)? {
                if status.success() {
                    return Ok(());
                }
                errors.rewind().map_err(error)?;
                let mut message = String::new();
                let _ = errors.take(8192).read_to_string(&mut message);
                return Err(format!("rsync 暂存失败（{status}）：{message}"));
            }
            if cancel.load(Ordering::Relaxed) || stop.load(Ordering::Relaxed) {
                let _ = child.kill();
                let _ = child.wait();
                return Err("已停止，已完成的文件保留".into());
            }
            thread::sleep(Duration::from_millis(50));
        }
    })();
    let _ = reader.join();
    result
}

#[cfg(test)]
mod file_progress_tests {
    use super::*;

    #[test]
    fn parses_live_rsync_records() {
        assert_eq!(
            parse_file_progress("      1,048,576B 100%    106KB/s    0:00:09 (xfr#1, to-chk=0/1)"),
            Some(FileProgress {
                transferred: 1_048_576,
                percent: 100,
                rate: "106KB/s".into(),
                elapsed: Duration::from_secs(9),
                remaining: Duration::ZERO,
            })
        );
        assert_eq!(
            parse_file_progress("         32,768B   3%       0B/s    0:00:00  "),
            Some(FileProgress {
                transferred: 32_768,
                percent: 3,
                rate: "0B/s".into(),
                elapsed: Duration::ZERO,
                remaining: Duration::ZERO,
            })
        );
        assert!(parse_file_progress("folder/file.txt").is_none());
        assert_eq!(parse_duration("1:02:03"), Some(Duration::from_secs(3723)));
        assert!(parse_duration("0:60:00").is_none());
    }
}
