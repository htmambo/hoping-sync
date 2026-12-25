use super::*;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::{fs, path::PathBuf};
use tempfile::TempDir;

fn setup() -> (TempDir, PathBuf, PathBuf, SyncJob) {
    let root = tempfile::tempdir().unwrap();
    let base = root.path().canonicalize().unwrap();
    let left = base.join("本机");
    let right = base.join("对端 2");
    fs::create_dir(&left).unwrap();
    fs::create_dir(&right).unwrap();
    let job = SyncJob {
        name: "测试".into(),
        filters: Default::default(),
        sync_mode: SyncMode::Manual,
        device: "hoping-pc1".into(),
        local: left.display().to_string(),
        other: right.display().to_string(),
        nas: false,
        host: String::new(),
        user: String::new(),
        port: 22,
        delete_propagation: false,
        watch: false,
        pack_small_files: false,
        chunk_large_files: false,
        minutes: 5,
        audit_hours: 24,
    };
    (root, left, right, job)
}

fn run(job: &SyncJob, old: Option<&Baseline>) -> (Baseline, Report) {
    synchronize(job, old, None, Run::Apply, &AtomicBool::new(false), |_| {}).unwrap()
}

#[test]
fn task_filters_treat_dot_files_and_directories_independently() {
    let (_temp, left, right, mut job) = setup();
    job.filters = Filters {
        system: true,
        temporary: true,
        dot_files: false,
        dot_dirs: true,
        empty: true,
        exclude: vec!["*.bak".into(), "cache?".into()],
    };
    fs::create_dir(left.join(".config")).unwrap();
    fs::create_dir(left.join("cache1")).unwrap();
    fs::create_dir(left.join(".hoping-sync-trash")).unwrap();
    for name in [
        ".env",
        ".config/settings",
        ".config/.secret",
        "cache1/data",
        "skip.bak",
        ".DS_Store",
        "._doc",
        "Thumbs.db",
        "desktop.ini",
        "Icon\r",
        "~$book.xlsx",
        "~$doc.docx",
        "file.tmp",
        ".doc.swp",
        "doc.swo",
        "doc~",
        ".hoping-sync-trash/item",
    ] {
        fs::write(left.join(name), "content").unwrap();
    }
    fs::write(right.join(".gitignore"), "right").unwrap();
    fs::write(right.join("empty"), "").unwrap();
    let (base, report) = run(&job, None);
    assert_eq!((report.uploaded, report.downloaded), (1, 1));
    assert!(right.join(".env").exists());
    assert!(left.join(".gitignore").exists());
    assert!(!right.join("Icon\r").exists());
    assert!(!left.join("empty").exists());
    job.filters.dot_dirs = false;
    job.filters.dot_files = true;
    job.delete_propagation = true;
    fs::remove_file(left.join(".env")).unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!((report.uploaded, report.recycled), (1, 0));
    assert!(right.join(".env").exists());
    assert!(right.join(".config/settings").exists());
    assert!(!right.join(".config/.secret").exists());
    assert!(!right.join(".hoping-sync-trash/item").exists());
    job.filters.dot_files = false;
    let (_, report) = run(&job, Some(&base));
    assert_eq!((report.uploaded, report.downloaded), (1, 1));
    assert_eq!(fs::read(left.join(".env")).unwrap(), b"content");
}

#[test]
fn filtering_zero_bytes_does_not_recycle_or_overwrite_the_other_copy() {
    let (_temp, left, right, mut job) = setup();
    job.delete_propagation = true;
    job.filters.empty = true;
    fs::write(left.join("file"), "keep").unwrap();
    let (base, _) = run(&job, None);
    fs::write(left.join("file"), "").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!(
        (report.uploaded, report.downloaded, report.recycled),
        (0, 0, 0)
    );
    assert_eq!(fs::read(right.join("file")).unwrap(), b"keep");
    assert!(fs::read(left.join("file")).unwrap().is_empty());
    let base: Baseline = serde_json::from_str(&serde_json::to_string(&base).unwrap()).unwrap();
    fs::write(left.join("file"), "edited").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!((report.conflicts, report.uploaded), (0, 1));
    assert_eq!(fs::read(right.join("file")).unwrap(), b"edited");
    fs::write(left.join("file"), "").unwrap();
    let (base, _) = run(&job, Some(&base));
    fs::remove_file(left.join("file")).unwrap();
    let (_, report) = run(&job, Some(&base));
    assert_eq!(report.recycled, 0);
    assert_eq!(fs::read(right.join("file")).unwrap(), b"edited");
}

#[test]
fn local_incremental_scan_replaces_only_reported_subtrees() {
    let (_temp, left, _, job) = setup();
    fs::create_dir(left.join("data")).unwrap();
    fs::write(left.join("data/document"), "test").unwrap();
    fs::write(left.join("data-other"), "protected").unwrap();
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    let (_, old) = Peer::open(&job.local, None, false, None, &mut scan).unwrap();
    fs::rename(left.join("data"), left.join("renamed")).unwrap();
    let mut changes = Changes::default();
    changes
        .paths
        .extend(["data".into(), "renamed".into(), "renamed/document".into()]);
    scan.begin("本机", &job.local);
    scan.local_changes = Some(&changes);
    let (_, next) = Peer::open(&job.local, None, true, Some(&old), &mut scan).unwrap();
    assert_eq!(scan.entries, 2);
    assert!(!next.folders.contains("data"));
    assert_eq!(next.files["data-other"], old.files["data-other"]);
    assert_eq!(next.files["renamed/document"], old.files["data/document"]);
    scan.local_changes = None;
    let (_, full) = Peer::open(&job.local, None, true, None, &mut scan).unwrap();
    assert_eq!(next, full);
}

#[test]
fn local_background_scans_only_watched_paths_on_both_sides() {
    let (_temp, left, right, mut job) = setup();
    job.watch = true;
    for root in [&left, &right] {
        fs::write(root.join("a-stable"), "same").unwrap();
    }
    let (base, _) = run(&job, None);
    fs::write(left.join("z-local"), "local").unwrap();
    fs::write(right.join("z-remote"), "remote").unwrap();
    let mut changes = Changes::default();
    changes.paths.extend(["z-local".into(), "z-remote".into()]);
    let mut phases = Vec::new();
    let (next, report) = synchronize(
        &job,
        Some(&base),
        None,
        Run::Background(&changes, None),
        &AtomicBool::new(false),
        |phase| phases.push(phase),
    )
    .unwrap();
    assert_eq!((report.uploaded, report.downloaded), (1, 1));
    assert_eq!(fs::read(right.join("z-local")).unwrap(), b"local");
    assert_eq!(fs::read(left.join("z-remote")).unwrap(), b"remote");
    assert!(phases.contains(&"扫描中 · 本机 · 第 1 项\nz-local".into()));
    assert!(phases.contains(&"扫描中 · 对端 · 第 1 项\nz-remote".into()));
    assert!(phases.iter().all(|phase| !phase.contains("a-stable")));
    assert_eq!(next[0].files["a-stable"], base[0].files["a-stable"]);
}

#[test]
fn interrupted_batch_keeps_committed_files_and_resumes_the_remainder() {
    let (_temp, left, right, job) = setup();
    for index in 0..130 {
        fs::write(left.join(format!("file-{index:03}")), index.to_string()).unwrap();
    }
    let cancel = AtomicBool::new(false);
    let mut checkpoints = 0;
    let result = synchronize(&job, None, None, Run::Apply, &cancel, |phase| {
        if phase == "校验并写入中…" {
            checkpoints += 1;
            if checkpoints == 2 {
                cancel.store(true, Ordering::Relaxed);
            }
        }
    });
    assert!(result.is_err());
    for index in 0..128 {
        assert_eq!(
            fs::read_to_string(right.join(format!("file-{index:03}"))).unwrap(),
            index.to_string()
        );
    }
    assert!(!right.join("file-128").exists());
    assert!(right.join(".hoping-sync-stage").is_dir());

    cancel.store(false, Ordering::Relaxed);
    let (_, report) = run(&job, None);
    assert_eq!(report.uploaded, 2);
    assert_eq!(report.downloaded, 0);
    assert_eq!(fs::read_to_string(right.join("file-129")).unwrap(), "129");
    assert!(!right.join(".hoping-sync-stage").exists());
}

#[test]
fn transfer_batches_bound_file_count_and_bytes() {
    let paths = (0..130)
        .map(|index| format!("file-{index}"))
        .collect::<Vec<_>>();
    let files = paths
        .iter()
        .map(|path| {
            (
                path.clone(),
                FileState {
                    hash: "hash".into(),
                    size: 64 * 1024 * 1024,
                    stamp: String::new(),
                },
            )
        })
        .collect();
    let snapshot = Snapshot {
        files,
        ..Default::default()
    };
    assert_eq!(transfer_batch_end(&paths, &snapshot, 0, false), 2);
    assert_eq!(transfer_batch_end(&paths, &snapshot, 2, false), 4);
    assert_eq!(transfer_batch_end(&paths, &snapshot, 0, true), 1);

    let small = Snapshot {
        files: snapshot
            .files
            .iter()
            .map(|(path, file)| {
                (
                    path.clone(),
                    FileState {
                        size: 1,
                        ..file.clone()
                    },
                )
            })
            .collect(),
        ..Default::default()
    };
    assert_eq!(transfer_batch_end(&paths, &small, 0, false), 128);
    assert_eq!(transfer_batch_end(&paths, &small, 128, false), 130);
    assert_eq!(transfer_batch_end(&paths, &small, 0, true), 64);
    assert_eq!(transfer_batch_end(&paths, &small, 64, true), 128);
}

#[test]
fn acceleration_artifacts_roundtrip() {
    let (_root, left, _right, job) = setup();
    let small = (0..4)
        .map(|index| format!("small-{index}"))
        .collect::<Vec<_>>();
    for (index, path) in small.iter().enumerate() {
        fs::write(left.join(path), index.to_string()).unwrap();
    }
    let content = vec![123; 5 * 1024 * 1024 + 123];
    fs::write(left.join("large"), &content).unwrap();
    let scan_cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&scan_cancel, false, &mut discard);
    let (source, _) = Peer::open(&job.local, None, false, None, &mut scan).unwrap();
    let (mut target, _) = Peer::open(&job.other, None, false, None, &mut scan).unwrap();
    let stage = match &mut target {
        Peer::Local(peer) => peer.stage_dir().unwrap(),
        _ => unreachable!(),
    };
    let source = match &source {
        Peer::Local(peer) => peer,
        _ => unreachable!(),
    };
    source.pack("0123456789abcdef", &small).unwrap();
    fs::create_dir_all(stage.join(".bundles")).unwrap();
    fs::copy(
        source
            .root
            .join(".hoping-sync-bundles/0123456789abcdef.tar"),
        stage.join(".bundles/0123456789abcdef.tar"),
    )
    .unwrap();
    let target_local = match &target {
        Peer::Local(peer) => peer,
        _ => unreachable!(),
    };
    target_local.unpack("0123456789abcdef").unwrap();
    for (index, path) in small.iter().enumerate() {
        assert_eq!(
            fs::read_to_string(stage.join(path)).unwrap(),
            index.to_string()
        );
    }

    let names = source
        .split_file("large", "fedcba9876543210", 1024 * 1024)
        .unwrap();
    for name in &names {
        let folder = stage.join(".chunks/fedcba9876543210");
        fs::create_dir_all(&folder).unwrap();
        fs::copy(
            source
                .root
                .join(".hoping-sync-chunks/fedcba9876543210")
                .join(name),
            folder.join(name),
        )
        .unwrap();
    }
    target_local
        .assemble_file("large", "fedcba9876543210", &names)
        .unwrap();
    assert_eq!(fs::read(stage.join("large")).unwrap(), content);
}

#[test]
fn estimates_only_with_measured_progress() {
    let mut digest = DigestProgress::new(4, 400);
    let elapsed = Duration::from_secs(25);
    assert!(digest.estimate(elapsed).is_empty());
    digest.done = 100;
    assert!(digest.estimate(Duration::from_millis(300)).is_empty());
    assert_eq!(digest.estimate(elapsed), " · 本阶段预计还需 1 分 15 秒");
    digest.done = 200;
    assert_eq!(digest.estimate(elapsed), " · 本阶段预计还需 25 秒");
    digest.done = 400;
    assert!(digest.estimate(elapsed).is_empty());
}

#[test]
fn both_directions_and_one_sided_edits() {
    let (_root, left, right, job) = setup();
    fs::create_dir(left.join("sub")).unwrap();
    fs::write(left.join("sub/测试"), vec![123; 600000]).unwrap();
    fs::write(right.join("empty"), "").unwrap();
    fs::write(right.join(".hidden"), "hidden").unwrap();
    let mut phases = Vec::new();
    let (base, report) = synchronize(
        &job,
        None,
        None,
        Run::Apply,
        &AtomicBool::new(false),
        |phase| phases.push(phase),
    )
    .unwrap();
    assert!(phases
        .iter()
        .any(|phase| phase == "扫描中 · 本机 · 计算摘要 1/1\nsub/测试"));
    assert!(phases
        .iter()
        .any(|phase| phase == "扫描中 · 对端 · 计算摘要 1/1\nempty"));
    assert!(phases.contains(&"本机 → 对端 · 已完成 0/1 个文件 · 剩余 1\n正在传输：sub/测试".into()));
    assert!(phases.contains(&"对端 → 本机 · 已完成 0/1 个文件 · 剩余 1\n正在传输：empty".into()));
    assert_eq!(phases.last().unwrap(), "校验并写入中…");
    assert_eq!((report.uploaded, report.downloaded), (1, 1));
    assert_eq!(fs::read(right.join("sub/测试")).unwrap().len(), 600000);
    assert!(!left.join(".hidden").exists());
    fs::write(right.join("sub/测试"), "new").unwrap();
    fs::write(left.join("empty"), "local").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!((report.uploaded, report.downloaded), (1, 1));
    assert_eq!(fs::read(left.join("sub/测试")).unwrap(), b"new");
    assert_eq!(fs::read(right.join("empty")).unwrap(), b"local");
    assert!(left.join(".hoping-sync-versions").exists());
    assert_eq!(run(&job, Some(&base)).1.bytes, 0);
}

#[test]
fn conflicting_versions_converge_without_duplicate_copies() {
    let (_root, left, right, job) = setup();
    fs::write(left.join("file"), "one").unwrap();
    let (base, _) = run(&job, None);
    fs::write(left.join("file"), "local").unwrap();
    fs::write(right.join("file"), "other").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!(report.conflicts, 1);
    let saved = base[0]
        .files
        .keys()
        .find(|name| name.contains("冲突-hoping-pc1"))
        .unwrap();
    for folder in [&left, &right] {
        assert_eq!(fs::read(folder.join("file")).unwrap(), b"other");
        assert_eq!(fs::read(folder.join(saved)).unwrap(), b"local");
    }
    let (base, report) = run(&job, Some(&base));
    assert_eq!(
        (base[0].files.len(), report.conflicts, report.bytes),
        (2, 0, 0)
    );
    fs::write(left.join("file"), "same").unwrap();
    fs::write(right.join("file"), "same").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!(
        (base[0].files.len(), report.conflicts, report.bytes),
        (2, 0, 0)
    );
}

#[test]
fn restores_by_default_and_recycles_only_unchanged_files() {
    let (_root, left, right, mut job) = setup();
    fs::write(left.join("same"), "one").unwrap();
    let (base, _) = run(&job, None);
    fs::remove_file(left.join("same")).unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!(report.protected_deletions, 1);
    assert!(left.join("same").exists());
    job.delete_propagation = true;
    fs::remove_file(right.join("same")).unwrap();
    fs::write(left.join("same"), "modified").unwrap();
    let (base, report) = run(&job, Some(&base));
    assert_eq!(report.protected_deletions, 1);
    assert_eq!(fs::read(right.join("same")).unwrap(), b"modified");
    fs::remove_file(right.join("same")).unwrap();
    let (_, report) = run(&job, Some(&base));
    assert_eq!(report.recycled, 1);
    assert!(!left.join("same").exists());
    let saved = left
        .join(".hoping-sync-trash")
        .read_dir()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(fs::read(saved.join("same")).unwrap(), b"modified");
}

#[test]
fn deleting_a_shared_tree_removes_empty_directories_in_both_directions() {
    let (_root, left, right, mut job) = setup();
    job.delete_propagation = true;
    for root in [&left, &right] {
        fs::create_dir_all(root.join("保留/删除/空目录")).unwrap();
    }
    fs::create_dir(left.join("保留/删除/sub")).unwrap();
    fs::write(left.join("保留/删除/sub/file"), "one").unwrap();
    fs::create_dir(right.join("反向")).unwrap();
    fs::write(right.join("反向/file"), "two").unwrap();
    let (base, _) = run(&job, None);
    fs::remove_dir_all(left.join("保留/删除")).unwrap();
    fs::remove_dir_all(right.join("反向")).unwrap();
    let cancel = AtomicBool::new(false);
    let (preview, plan) =
        synchronize(&job, Some(&base), None, Run::Preview, &cancel, |_| {}).unwrap();
    assert!(right.join("保留/删除/sub/file").exists());
    assert!(left.join("反向/file").exists());
    let (next, report) = synchronize(
        &job,
        Some(&base),
        Some(&preview),
        Run::Apply,
        &cancel,
        |_| {},
    )
    .unwrap();
    assert!(!right.join("保留/删除").exists());
    assert!(!left.join("反向").exists());
    assert_eq!(report.recycled, 2);
    assert_eq!(report.removed_dirs, 4);
    assert_eq!(plan.planned_dirs, 4);
    assert!(plan
        .messages
        .iter()
        .any(|line| line.contains("对端目录：保留/删除/sub")));
    for snapshot in &next {
        assert_eq!(snapshot.folders, BTreeSet::from(["保留".to_owned()]));
    }
    assert_eq!(run(&job, Some(&next)).0, next);
}

#[test]
fn preserve_nonempty_unshared_and_intentionally_empty_directories() {
    let (_root, left, right, mut job) = setup();
    job.delete_propagation = true;
    for folder in ["hidden", "changed", "new", "empty"] {
        fs::create_dir(left.join(folder)).unwrap();
        fs::write(left.join(folder).join("file"), "one").unwrap();
    }
    fs::create_dir(right.join("unshared")).unwrap();
    let (base, _) = run(&job, None);
    for folder in ["hidden", "changed", "new"] {
        fs::remove_dir_all(left.join(folder)).unwrap();
    }
    fs::remove_file(left.join("empty/file")).unwrap();
    fs::write(right.join("hidden/.hidden"), "keep").unwrap();
    fs::write(right.join("changed/file"), "edited").unwrap();
    fs::write(right.join("new/other"), "added").unwrap();
    let (next, report) = run(&job, Some(&base));
    assert_eq!(report.removed_dirs, 0);
    assert_eq!(fs::read(right.join("hidden/.hidden")).unwrap(), b"keep");
    assert!(next[1].folders.contains("hidden"));
    assert!(right.join("unshared").is_dir());
    for root in [&left, &right] {
        assert_eq!(fs::read(root.join("changed/file")).unwrap(), b"edited");
        assert_eq!(fs::read(root.join("new/other")).unwrap(), b"added");
        assert!(root.join("empty").is_dir());
        assert!(!root.join("empty/file").exists());
    }
    job.delete_propagation = false;
    fs::remove_dir(left.join("empty")).unwrap();
    assert_eq!(run(&job, Some(&next)).1.removed_dirs, 0);
    assert!(right.join("empty").is_dir());
}

#[test]
fn apply_reuses_preview_digests() {
    let (_root, left, right, job) = setup();
    fs::write(left.join("a"), "content").unwrap();
    fs::write(right.join("a"), "other").unwrap();
    let cancel = AtomicBool::new(false);
    let (preview, _) = synchronize(&job, None, None, Run::Preview, &cancel, |_| {}).unwrap();
    let mut phases = Vec::new();
    synchronize(&job, None, Some(&preview), Run::Apply, &cancel, |phase| {
        phases.push(phase)
    })
    .unwrap();
    assert!(phases.iter().all(|phase| !phase.contains("计算摘要")));
    assert_eq!(fs::read(right.join("a")).unwrap(), b"other");
    assert_eq!(fs::read(left.join("a")).unwrap(), b"other");
}

#[test]
fn one_sided_preview_defers_digests_until_apply() {
    let (_root, left, right, job) = setup();
    fs::write(left.join("a"), "content").unwrap();
    let cancel = AtomicBool::new(false);
    let mut preview_phases = Vec::new();
    let (preview, report) = synchronize(&job, None, None, Run::Preview, &cancel, |phase| {
        preview_phases.push(phase)
    })
    .unwrap();
    assert_eq!(report.uploaded, 1);
    assert!(preview_phases
        .iter()
        .all(|phase| !phase.contains("计算摘要")));
    assert!(preview[0].files["a"].hash.is_empty());

    let mut apply_phases = Vec::new();
    synchronize(&job, None, Some(&preview), Run::Apply, &cancel, |phase| {
        apply_phases.push(phase)
    })
    .unwrap();
    assert!(apply_phases.iter().any(|phase| phase.contains("计算摘要")));
    assert_eq!(fs::read(right.join("a")).unwrap(), b"content");
}

#[test]
fn preview_never_writes_or_applies_changed_files() {
    let (root, left, right, mut job) = setup();
    fs::write(left.join("a"), "before").unwrap();
    let cancel = AtomicBool::new(false);
    let mut phases = Vec::new();
    let (preview, _) = synchronize(&job, None, None, Run::Preview, &cancel, |phase| {
        phases.push(phase)
    })
    .unwrap();
    assert!(phases
        .iter()
        .any(|phase| phase == "只读扫描中 · 本机 · 第 1 项\na"));
    assert!(phases
        .iter()
        .all(|phase| phase.starts_with("只读扫描中") || phase.starts_with("比对中")));
    assert!(!right.join("a").exists());
    fs::write(left.join("a"), "after").unwrap();
    assert!(synchronize(&job, None, Some(&preview), Run::Apply, &cancel, |_| {}).is_err());
    assert!(!right.join("a").exists());
    #[cfg(unix)]
    {
        symlink(&left, right.join("link")).unwrap();
        assert!(synchronize(&job, None, None, Run::Apply, &cancel, |_| {}).is_err());
    }
    job.other = job.local.clone();
    assert!(job.validate(&root.path().join("data")).is_err());
}

#[test]
fn directory_replacement_never_propagates_a_deletion() {
    let (_root, left, right, mut job) = setup();
    job.delete_propagation = true;
    fs::write(left.join("same"), "keep").unwrap();
    let (base, _) = run(&job, None);
    fs::remove_file(left.join("same")).unwrap();
    fs::create_dir(left.join("same")).unwrap();
    let cancel = AtomicBool::new(false);
    assert!(synchronize(&job, Some(&base), None, Run::Apply, &cancel, |_| {}).is_err());
    assert_eq!(fs::read(right.join("same")).unwrap(), b"keep");
    fs::rename(&left, left.with_file_name("old")).unwrap();
    fs::create_dir(&left).unwrap();
    assert!(synchronize(&job, Some(&base), None, Run::Apply, &cancel, |_| {}).is_err());
    assert_eq!(fs::read(right.join("same")).unwrap(), b"keep");
}

#[test]
#[cfg(unix)]
fn rejects_redirected_parent_after_scan() {
    let (root, left, right, _) = setup();
    fs::create_dir(left.join("sub")).unwrap();
    fs::write(left.join("sub/file"), "unchanged").unwrap();
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    let (mut source, snapshot) =
        Peer::open(left.to_str().unwrap(), None, false, None, &mut scan).unwrap();
    let (mut target, _) =
        Peer::open(right.to_str().unwrap(), None, false, None, &mut scan).unwrap();
    source
        .stage(&mut target, &["sub/file".into()], &cancel, &mut |_, _| {})
        .unwrap();
    symlink(root.path(), right.join("sub")).unwrap();
    assert!(target
        .commit("sub/file", "-", &snapshot.files["sub/file"].hash)
        .is_err());
    assert!(!root.path().join("file").exists());
}

#[test]
fn clients_share_a_hub_but_keep_independent_history() {
    let (_root, left, hub, first) = setup();
    let right = left.parent().unwrap().join("另一台电脑");
    fs::create_dir(&right).unwrap();
    let second = SyncJob {
        local: right.display().to_string(),
        device: "hoping-pc2".into(),
        ..first.clone()
    };
    let name = "方案 'demo' [1] $x.txt";
    fs::write(left.join(name), "one").unwrap();
    let (first_base, _) = run(&first, None);
    let (second_base, _) = run(&second, None);
    assert_eq!(fs::read(right.join(name)).unwrap(), b"one");
    fs::write(right.join(name), "two").unwrap();
    let (second_base, _) = run(&second, Some(&second_base));
    let (first_base, report) = run(&first, Some(&first_base));
    assert_eq!(report.downloaded, 1);
    assert_eq!(fs::read(left.join(name)).unwrap(), b"two");
    fs::write(left.join(name), "new from first").unwrap();
    fs::write(right.join(name), "new from second").unwrap();
    let (first_base, _) = run(&first, Some(&first_base));
    let (preview, report) = synchronize(
        &second,
        Some(&second_base),
        None,
        Run::Preview,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    assert_eq!(report.conflicts, 1);
    assert_eq!(fs::read(right.join(name)).unwrap(), b"new from second");
    assert_eq!(right.read_dir().unwrap().count(), 1);
    let (second_base, report) = synchronize(
        &second,
        Some(&second_base),
        Some(&preview),
        Run::Apply,
        &AtomicBool::new(false),
        |_| {},
    )
    .unwrap();
    assert_eq!(report.conflicts, 1);
    let saved = second_base[0]
        .files
        .keys()
        .find(|file| file.contains("冲突-hoping-pc2"))
        .unwrap();
    assert!(saved.ends_with(".txt"));
    run(&first, Some(&first_base));
    for folder in [&left, &right, &hub] {
        assert_eq!(fs::read(folder.join(name)).unwrap(), b"new from first");
        assert_eq!(fs::read(folder.join(saved)).unwrap(), b"new from second");
    }
    assert!(!hub.join(".hoping-sync-stage").exists());
}

#[test]
fn case_conflict_is_rejected_before_writes() {
    let (_root, left, right, job) = setup();
    fs::write(left.join("a.txt"), "one").unwrap();
    fs::write(right.join("A.txt"), "two").unwrap();
    let cancel = AtomicBool::new(false);
    assert!(synchronize(&job, None, None, Run::Apply, &cancel, |_| {}).is_err());
    assert_eq!(fs::read(left.join("a.txt")).unwrap(), b"one");
    assert_eq!(fs::read(right.join("A.txt")).unwrap(), b"two");
}

#[test]
fn concurrent_client_must_wait_for_hub_lock() {
    let (_root, left, hub, job) = setup();
    let cancel = AtomicBool::new(false);
    let mut discard = |_| {};
    let mut scan = ScanProgress::new(&cancel, false, &mut discard);
    let (lock, _) = Peer::open(hub.to_str().unwrap(), None, false, None, &mut scan).unwrap();
    fs::write(left.join("file"), "data").unwrap();
    let err = synchronize(&job, None, None, Run::Apply, &cancel, |_| {}).unwrap_err();
    assert!(err.contains("另一客户端"), "{err}");
    assert!(!hub.join("file").exists());
    drop(lock);
    assert_eq!(run(&job, None).1.uploaded, 1);
}
