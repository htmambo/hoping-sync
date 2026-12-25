use std::{
    path::{Path, PathBuf},
    process::Command,
};

pub const NAS_HELPER_MARKER: &str = "hoping-sync-nas-helper";

pub fn cleanup_orphan_nas_helpers() {
    #[cfg(unix)]
    if let Err(err) = Command::new("/usr/bin/pkill")
        .args(["-TERM", "-P", "1", "-f", NAS_HELPER_MARKER])
        .status()
    {
        eprintln!("清理上次遗留的 NAS 会话失败：{err}");
    }
}

pub fn tar() -> Command {
    #[cfg(windows)]
    let path = r"C:\msys64\usr\bin\tar.exe";
    #[cfg(unix)]
    let path = "/usr/bin/tar";
    Command::new(path)
}

pub fn rsync() -> Command {
    #[cfg(target_os = "macos")]
    let paths = ["/opt/homebrew/bin/rsync", "/usr/local/bin/rsync"];
    #[cfg(target_os = "linux")]
    let paths = ["/usr/bin/rsync", "/usr/local/bin/rsync"];
    #[cfg(windows)]
    let paths = [r"C:\msys64\usr\bin\rsync.exe"];
    Command::new(
        paths
            .into_iter()
            .find(|path| Path::new(path).is_file())
            .unwrap_or("rsync"),
    )
}

pub fn rsync_path(path: &Path) -> Result<String, String> {
    let path = dunce::simplified(path).to_str().ok_or("目录名不是 UTF-8")?;
    #[cfg(windows)]
    {
        let bytes = path.as_bytes();
        if bytes.len() < 3 || bytes[1] != b':' || !bytes[0].is_ascii_alphabetic() {
            return Err("Windows 下 rsync 需要本地盘符路径".into());
        }
        Ok(format!(
            "/{}{}",
            (bytes[0] as char).to_ascii_lowercase(),
            path[2..].replace('\\', "/")
        ))
    }
    #[cfg(unix)]
    Ok(path.to_string())
}

pub fn ssh() -> PathBuf {
    #[cfg(windows)]
    {
        PathBuf::from(r"C:\msys64\usr\bin\ssh.exe")
    }
    #[cfg(unix)]
    {
        PathBuf::from("/usr/bin/ssh")
    }
}

pub fn ssh_options(port: u16, background: bool) -> Vec<String> {
    let mut options = vec![
        "-T".into(),
        "-F".into(),
        "/dev/null".into(),
        "-p".into(),
        port.to_string(),
        "-oStrictHostKeyChecking=yes".into(),
        "-oConnectTimeout=10".into(),
        "-oServerAliveInterval=20".into(),
        "-oNumberOfPasswordPrompts=1".into(),
        "-oClearAllForwardings=yes".into(),
    ];
    if background || cfg!(windows) {
        options.push("-oBatchMode=yes".into());
    }
    if let Some(path) = std::env::var_os("HOPING_SYNC_SSH_KNOWN_HOSTS") {
        options.push(format!("-oUserKnownHostsFile={}", path.to_string_lossy()));
    }
    if let Some(path) = std::env::var_os("HOPING_SYNC_SSH_IDENTITY") {
        options.push("-i".into());
        options.push(path.to_string_lossy().into_owned());
        options.push("-oIdentitiesOnly=yes".into());
    }
    options
}

pub fn ssh_env(command: &mut Command) {
    if cfg!(target_os = "linux") && Path::new("/usr/bin/ksshaskpass").is_file() {
        command
            .env("SSH_ASKPASS", "/usr/bin/ksshaskpass")
            .env("SSH_ASKPASS_REQUIRE", "force");
    }
}

pub fn remote_shell(port: u16, background: bool) -> String {
    format!("/usr/bin/ssh {}", ssh_options(port, background).join(" "))
}
