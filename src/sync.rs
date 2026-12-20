use crate::platform;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{BufRead, BufReader, Seek, Write},
    net::Ipv4Addr,
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use tempfile::NamedTempFile;

#[cfg(all(test, unix))]
mod tests;

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Upload,
    Download,
    Local,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Job {
    mode: Mode,
    local: String,
    other: String,
    host: String,
    user: String,
    port: u16,
}

#[derive(Serialize, Clone, PartialEq)]
pub struct Entry {
    path: String,
    bytes: u64,
}

#[derive(Default, Serialize)]
pub struct Summary {
    pub count: usize,
    bytes: u64,
    entries: Vec<Entry>,
}

pub struct Plan {
    job: Job,
    files: Vec<Entry>,
    created: Instant,
}

pub(crate) fn directory(name: &str) -> Result<PathBuf, String> {
    let path = Path::new(name);
    if !path.is_absolute() || !path.is_dir() || path.is_symlink() || name.contains('\0') {
        return Err("请选取已存在的本地目录，不支持符号链接".into());
    }
    let canonical = dunce::canonicalize(path).map_err(|err| err.to_string())?;
    if canonical != dunce::simplified(path) || canonical.parent().is_none() {
        return Err("请使用目录的真实路径，不能选择根目录或经过符号链接".into());
    }
    Ok(canonical)
}

pub(crate) fn endpoint(host: &str, user: &str, port: u16, path: &str) -> Result<String, String> {
    let host: Ipv4Addr = host.parse().map_err(|_| "请输入 NAS 的 IPv4 地址")?;
    if port == 0
        || user.is_empty()
        || user.starts_with('-')
        || !user
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err("请检查 SSH 用户名和端口".into());
    }
    let remote = path.trim_end_matches('/');
    if !remote.starts_with('/')
        || remote.chars().any(char::is_control)
        || remote[1..]
            .split('/')
            .any(|part| matches!(part, "" | "." | ".."))
    {
        return Err("NAS 目录必须是完整的绝对路径，不能为根目录或包含 ..".into());
    }
    Ok(format!("{user}@{host}"))
}

impl Job {
    pub fn tray_label(&self) -> String {
        let direction = match self.mode {
            Mode::Upload => "↑ 上传",
            Mode::Download => "↓ 下载",
            Mode::Local => "本地复制",
        };
        let folder = Path::new(&self.local)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("单向补传");
        format!("{direction} · {folder}")
    }

    fn command(&self, list: Option<&Path>) -> Result<Command, String> {
        let local = directory(&self.local)?;
        let mut command = platform::rsync();
        command.args([
            "--times",
            "--ignore-existing",
            "--exclude=.*",
            "--secluded-args",
            "--outbuf=L",
            "--out-format=%i %l %b %n",
            "--timeout=180",
        ]);
        if self.mode != Mode::Upload {
            command.arg("--omit-dir-times");
        }
        command
            .env("LC_ALL", "C.UTF-8")
            .env_remove("RSYNC_RSH")
            .env_remove("RSYNC_OLD_ARGS");
        if let Some(file) = list {
            command
                .arg("--from0")
                .arg("--files-from")
                .arg(platform::rsync_path(file)?);
        } else {
            command.args(["--dry-run", "--recursive"]);
        }
        let other = if self.mode == Mode::Local {
            let target = directory(&self.other)?;
            if target.starts_with(&local) || local.starts_with(&target) {
                return Err("两个本地目录不能相同或互相包含".into());
            }
            format!("{}/", platform::rsync_path(&target)?)
        } else {
            let address = endpoint(&self.host, &self.user, self.port, &self.other)?;
            let remote = self.other.trim_end_matches('/');
            command
                .arg("-e")
                .arg(platform::remote_shell(self.port, false));
            platform::ssh_env(&mut command);
            format!("{address}:{remote}/")
        };
        let local = format!("{}/", platform::rsync_path(&local)?);
        command.arg("--");
        if self.mode == Mode::Download {
            command.args([other, local]);
        } else {
            command.args([local, other]);
        }
        Ok(command)
    }
}

fn parse(line: &str) -> Result<Option<Entry>, String> {
    let mut fields = line.splitn(4, ' ');
    match fields.next() {
        Some(">f+++++++++" | "<f+++++++++") => (),
        Some(code) if code.starts_with(">f") || code.starts_with("<f") => {
            return Err("发现非新增文件，请检查目录".into())
        }
        _ => return Ok(None),
    }
    let bytes = fields
        .next()
        .and_then(|text| text.parse().ok())
        .ok_or("文件大小解析失败")?;
    let name = fields.nth(1).ok_or("路径解析失败")?;
    if name.is_empty()
        || name.contains("\\#")
        || name.chars().any(char::is_control)
        || !Path::new(name)
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(format!("路径包含特殊转义或非法组件，已停止：{name}"));
    }
    Ok(Some(Entry {
        path: name.into(),
        bytes,
    }))
}

fn run(mut command: Command, mut report: impl FnMut(Entry)) -> Result<(), String> {
    let mut errors = tempfile::tempfile().map_err(|err| err.to_string())?;
    let stderr: File = errors.try_clone().map_err(|err| err.to_string())?;
    let mut process = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(stderr)
        .spawn()
        .map_err(|err| format!("无法启动 rsync：{err}"))?;
    let lines = BufReader::new(process.stdout.take().unwrap()).lines();
    let mut failure = None;
    for line in lines {
        match line
            .map_err(|err| err.to_string())
            .and_then(|text| parse(&text))
        {
            Ok(Some(entry)) => report(entry),
            Ok(None) => (),
            Err(err) => {
                failure = Some(err);
                let _ = process.kill();
                break;
            }
        }
    }
    let status = process.wait().map_err(|err| err.to_string())?;
    if let Some(err) = failure {
        return Err(err);
    }
    if !status.success() {
        errors.rewind().map_err(|err| err.to_string())?;
        let message = BufReader::new(errors)
            .lines()
            .map_while(Result::ok)
            .take(8)
            .collect::<Vec<_>>()
            .join("\n");
        return Err(format!(
            "rsync 未完成（{status}），请核对目录、权限和 SSH 主机记录。\n{message}"
        ));
    }
    Ok(())
}

impl Plan {
    pub fn preview(job: Job) -> Result<Self, String> {
        let mut files = Vec::new();
        run(job.command(None)?, |file| files.push(file))?;
        Ok(Self {
            job,
            files,
            created: Instant::now(),
        })
    }

    pub fn summary(&self) -> Summary {
        Summary {
            count: self.files.len(),
            bytes: self.files.iter().map(|file| file.bytes).sum(),
            entries: self.files.clone(),
        }
    }

    pub fn transfer(self, job: Job, mut progress: impl FnMut(Summary)) -> Result<Summary, String> {
        if self.job != job
            || self.files.is_empty()
            || self.created.elapsed() > Duration::from_secs(600)
        {
            return Err("预览已过期、为空或参数已更改，请重新预览".into());
        }
        if job.mode == Mode::Download {
            let current = Self::preview(job.clone())?;
            if current.files != self.files {
                return Err("远端文件或本机目标已变化，请重新预览".into());
            }
        }
        let mut list = NamedTempFile::new().map_err(|err| err.to_string())?;
        for file in &self.files {
            if job.mode != Mode::Download {
                let path = Path::new(&job.local).join(&file.path);
                if !dunce::canonicalize(&path)
                    .is_ok_and(|actual| actual == dunce::simplified(&path))
                    || !path
                        .symlink_metadata()
                        .is_ok_and(|meta| meta.is_file() && meta.len() == file.bytes)
                {
                    return Err(format!("来源路径或大小已变化，请重新预览：{}", file.path));
                }
            }
            write!(list, "{}\0", file.path).map_err(|err| err.to_string())?;
        }
        let mut summary = Summary::default();
        let mut last = Instant::now();
        let command = job.command(Some(list.path()))?;
        progress(Summary::default());
        run(command, |file| {
            summary.count += 1;
            summary.bytes += file.bytes;
            if summary.count == 1 || last.elapsed() > Duration::from_millis(250) {
                progress(Summary {
                    count: summary.count,
                    bytes: summary.bytes,
                    entries: vec![file],
                });
                last = Instant::now();
            }
        })?;
        Ok(summary)
    }
}
