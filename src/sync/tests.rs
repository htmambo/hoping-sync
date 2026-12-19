use super::*;
use std::{fs, os::unix::fs::symlink};
use tempfile::TempDir;

fn fixture() -> (TempDir, Job) {
    let root = tempfile::tempdir().unwrap();
    let local = root.path().join("原始 文件");
    let other = root.path().join("副本");
    fs::create_dir(&local).unwrap();
    fs::create_dir(&other).unwrap();
    let job = Job {
        local: local.display().to_string(),
        other: other.display().to_string(),
        mode: Mode::Local,
        host: "192.0.2.1".into(),
        user: "demo".into(),
        port: 22,
    };
    (root, job)
}

#[test]
fn copies_only_new_previewed_regular_files() {
    let (_root, job) = fixture();
    let source = Path::new(&job.local);
    let target = Path::new(&job.other);
    fs::create_dir(source.join("相册")).unwrap();
    for name in [
        "相册/ 春天 01.jpg",
        "重复",
        "抢先创建",
        ".隐藏",
        "-option",
        "[1]*?",
    ] {
        fs::write(source.join(name), "abc").unwrap();
    }
    symlink("重复", source.join("链接")).unwrap();
    fs::write(target.join("重复"), "保留旧文件").unwrap();
    fs::write(target.join("仅目标有"), "保留").unwrap();
    let plan = Plan::preview(job.clone()).unwrap();
    assert_eq!(plan.summary().count, 4);
    assert_eq!(plan.summary().bytes, 12);
    assert_eq!(target.read_dir().unwrap().count(), 2);
    fs::write(target.join("抢先创建"), "不能覆盖").unwrap();
    fs::write(source.join("预览后新增"), "xyz").unwrap();
    let mut counts = Vec::new();
    let result = plan
        .transfer(job.clone(), |summary| counts.push(summary.count))
        .unwrap();
    assert!(counts.starts_with(&[0, 1]));
    assert_eq!(result.count, 3);
    for name in ["相册/ 春天 01.jpg", "-option", "[1]*?"] {
        assert_eq!(fs::read(target.join(name)).unwrap(), b"abc");
    }
    assert_eq!(
        fs::read_to_string(target.join("重复")).unwrap(),
        "保留旧文件"
    );
    assert_eq!(
        fs::read_to_string(target.join("抢先创建")).unwrap(),
        "不能覆盖"
    );
    assert!(target.join("仅目标有").exists());
    for name in [".隐藏", "链接", "预览后新增"] {
        assert!(!target.join(name).exists());
    }
    assert_eq!(Plan::preview(job.clone()).unwrap().summary().count, 1);
}

#[test]
fn rejects_nested_paths_and_stale_jobs() {
    let (_root, mut job) = fixture();
    fs::write(Path::new(&job.local).join("file"), "value").unwrap();
    let mut expired = Plan::preview(job.clone()).unwrap();
    expired.created -= Duration::from_secs(660);
    assert!(expired.transfer(job.clone(), |_| {}).is_err());
    let plan = Plan::preview(job.clone()).unwrap();
    job.other = format!("{}/nested", job.local);
    fs::create_dir(&job.other).unwrap();
    assert!(plan.transfer(job.clone(), |_| {}).is_err());
    assert!(job.command(None).is_err());
    job.other = job.local.clone();
    assert!(job.command(None).is_err());
}

#[test]
fn checks_download_and_upload_arguments_without_network() {
    let (_root, mut job) = fixture();
    job.mode = Mode::Download;
    assert_eq!(job.tray_label(), "↓ 下载 · 原始 文件");
    job.other = "/vol1/1000/My Photos".into();
    let command = job.command(None).unwrap();
    let args: Vec<_> = command
        .get_args()
        .map(|arg| arg.to_str().unwrap())
        .collect();
    assert!(args.contains(&"--dry-run"));
    assert!(args.contains(&"--secluded-args"));
    assert!(args
        .iter()
        .any(|arg| arg.contains("StrictHostKeyChecking=yes")));
    assert_eq!(args[args.len() - 2], "demo@192.0.2.1:/vol1/1000/My Photos/");
    job.mode = Mode::Upload;
    assert_eq!(job.tray_label(), "↑ 上传 · 原始 文件");
    let command = job.command(Some(Path::new("/tmp/list"))).unwrap();
    assert_eq!(
        command.get_args().last().unwrap(),
        "demo@192.0.2.1:/vol1/1000/My Photos/"
    );
    for invalid in ["/", "../x", "/foo/../bar", ""] {
        job.other = invalid.into();
        assert!(job.command(None).is_err());
    }
    job.other = "/vol1".into();
    job.user = "-bad".into();
    assert!(job.command(None).is_err());
}

#[test]
fn refuses_escaped_or_unsafe_paths() {
    for name in ["../outside", "/bin", "escaped\\#012name"] {
        assert!(parse(&format!("<f+++++++++ 1 0 {name}")).is_err());
    }
    assert!(parse("<f.st...... 1 0 file").is_err());
    assert!(parse("cd+++++++++ 4 0 folder/").unwrap().is_none());
}

#[test]
fn rejects_replaced_source_directory() {
    let (root, job) = fixture();
    let sub = Path::new(&job.local).join("sub");
    fs::create_dir(&sub).unwrap();
    fs::write(sub.join("file"), "data").unwrap();
    let plan = Plan::preview(job.clone()).unwrap();
    let outside = root.path().join("outside");
    fs::rename(&sub, &outside).unwrap();
    symlink(&outside, &sub).unwrap();
    assert!(plan.transfer(job.clone(), |_| {}).is_err());
    assert!(!Path::new(&job.other).join("sub/file").exists());
}
