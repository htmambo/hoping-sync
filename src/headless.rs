use crate::bidirectional::{synchronize, Baseline, Report, Run, SyncJob, SyncMode};
use clap::{Args, Parser, Subcommand};
use hoping_sync_agent::{Changes, Filters};
use hoping_sync_client_engine::{ClientEngine, ClientEngineConfig};
use hoping_sync_core::client_store::ClientStore;
use hoping_sync_proto::{PROTOCOL_MAJOR, PROTOCOL_MINOR};
use notify::{Config, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex,
};
use std::thread;
use std::time::{Duration, Instant};

pub const DB_FILE_NAME: &str = "client_index.sqlite3";

#[derive(Parser, Debug)]
#[command(name = "hoping-sync-client", version, about = "hoping-sync 客户端（无头模式）")]
pub struct HeadlessCli {
    #[command(subcommand)]
    pub command: Option<HeadlessCommand>,
}

#[derive(Subcommand, Debug)]
pub enum HeadlessCommand {
    /// 初始化本地客户端索引数据库与 client_id
    Init {
        #[arg(long)]
        data_dir: PathBuf,
    },
    /// 查看本地索引、游标与待上报队列状态
    Status {
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// 使用服务端签发的注册文件执行一次同步
    SyncOnce {
        #[arg(long)]
        bundle: PathBuf,
        #[arg(long)]
        local_root: PathBuf,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value_t = 0)]
        download_limit_kbps: u64,
    },
    /// 使用服务端签发的注册文件持续运行同步，直到收到 Ctrl+C
    Run {
        #[arg(long)]
        bundle: PathBuf,
        #[arg(long)]
        local_root: PathBuf,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long, default_value = "1000")]
        poll_ms: u64,
        #[arg(long, default_value_t = 0)]
        download_limit_kbps: u64,
    },
    /// 使用 NAS Agent 引擎只读预览与 Linux NAS 目录的差异
    AgentPreview(AgentSyncArgs),
    /// 使用 NAS Agent 引擎（SSH + rsync + Agent）执行一次双向同步
    AgentSyncOnce(AgentSyncArgs),
    /// 持续运行 NAS Agent 双向同步（本机 notify + NAS Agent inotify 增量）
    AgentRun {
        #[command(flatten)]
        args: AgentSyncArgs,
        #[arg(long, default_value_t = 1000)]
        poll_ms: u64,
    },
    /// 打印程序与协议版本
    ProtocolVersion,
}

#[derive(Args, Clone, Debug)]
pub struct AgentSyncArgs {
    #[arg(long)]
    pub local_root: PathBuf,
    #[arg(long)]
    pub nas_root: PathBuf,
    #[arg(long)]
    pub host: String,
    #[arg(long)]
    pub user: String,
    #[arg(long, default_value_t = 22)]
    pub port: u16,
    #[arg(long, default_value = "hoping-pc")]
    pub device: String,
    #[arg(long, default_value = "NAS Agent")]
    pub name: String,
    #[arg(long)]
    pub delete_propagation: bool,
    #[arg(long)]
    pub pack_small_files: bool,
    #[arg(long)]
    pub chunk_large_files: bool,
    #[arg(long)]
    pub data_dir: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct AgentBaselineFile {
    fingerprint: String,
    baseline: Baseline,
}

#[derive(Deserialize)]
struct EnrollmentFile {
    server_addr: String,
    space_name: String,
    device_name: String,
    auth_token: String,
    ca_pem: String,
}

fn load_engine_config(bundle: &Path, local_root: PathBuf, data_dir: PathBuf, poll_ms: u64, download_limit_kbps: u64) -> Result<ClientEngineConfig, String> {
    let text = std::fs::read_to_string(bundle).map_err(|err| format!("读取注册文件 {} 失败：{err}", bundle.display()))?;
    let file: EnrollmentFile = serde_json::from_str(&text).map_err(|err| format!("注册文件格式无效：{err}"))?;
    Ok(ClientEngineConfig {
        data_dir,
        local_root,
        server_addr: file.server_addr,
        server_ca_pem: file.ca_pem.into_bytes(),
        auth_token: file.auth_token,
        space_name: file.space_name,
        device_name: file.device_name,
        poll_interval_ms: poll_ms,
        transfer_streams: 4,
        download_limit_kbps,
        long_poll_ms: if poll_ms > 0 { poll_ms.clamp(50, 15_000) } else { 0 },
    })
}

pub fn banner() -> String {
    format!("hoping-sync-client {} protocol {}.{}", env!("CARGO_PKG_VERSION"), PROTOCOL_MAJOR, PROTOCOL_MINOR)
}

fn agent_job(args: &AgentSyncArgs) -> Result<(SyncJob, String, PathBuf), String> {
    std::fs::create_dir_all(&args.data_dir).map_err(|err| format!("创建数据目录失败：{err}"))?;
    let local = dunce::canonicalize(&args.local_root)
        .map_err(|err| format!("本机目录无效：{err}"))?
        .to_string_lossy()
        .into_owned();
    let job = SyncJob {
        name: args.name.clone(),
        filters: Filters::default(),
        sync_mode: SyncMode::Manual,
        device: args.device.clone(),
        local,
        other: args.nas_root.to_string_lossy().into_owned(),
        nas: true,
        user: args.user.clone(),
        host: args.host.clone(),
        port: args.port,
        delete_propagation: args.delete_propagation,
        watch: true,
        pack_small_files: args.pack_small_files,
        chunk_large_files: args.chunk_large_files,
        minutes: 5,
        audit_hours: 24,
    };
    job.validate(&args.data_dir)?;
    let fingerprint = format!(
        "{}|{}@{}:{}|{}|{}",
        job.local, job.user, job.host, job.port, job.other, job.device
    );
    let baseline_path = args.data_dir.join("agent_baseline.json");
    Ok((job, fingerprint, baseline_path))
}

fn load_agent_baseline(path: &Path, fingerprint: &str) -> Option<Baseline> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str::<AgentBaselineFile>(&text).ok())
        .filter(|file| file.fingerprint == fingerprint)
        .map(|file| file.baseline)
}

fn save_agent_baseline(path: &Path, fingerprint: &str, baseline: &Baseline) -> Result<(), String> {
    let tmp = path.with_extension("json.tmp");
    let text = serde_json::to_string(&AgentBaselineFile { fingerprint: fingerprint.to_owned(), baseline: baseline.clone() })
        .map_err(|err| err.to_string())?;
    std::fs::write(&tmp, text).map_err(|err| format!("写入同步基线失败：{err}"))?;
    std::fs::rename(&tmp, path).map_err(|err| format!("保存同步基线失败：{err}"))
}

fn agent_report_json(report: &Report) -> Result<String, String> {
    let summary = report.summary();
    let mut value = serde_json::to_value(report).map_err(|err| err.to_string())?;
    if let Some(map) = value.as_object_mut() {
        let uploaded = map.get("uploaded").cloned().unwrap_or(json!(0));
        let downloaded = map.get("downloaded").cloned().unwrap_or(json!(0));
        let recycled = map.get("recycled").cloned().unwrap_or(json!(0));
        let bytes = map.get("bytes").cloned().unwrap_or(json!(0));
        map.insert("uploaded_files".into(), uploaded);
        map.insert("downloaded_files".into(), downloaded);
        map.insert("deleted_files".into(), recycled);
        map.insert("bytes_transferred".into(), bytes);
        map.insert("summary".into(), json!(summary));
    }
    serde_json::to_string_pretty(&value).map_err(|err| err.to_string())
}

fn agent_progress_logger() -> impl FnMut(String) {
    let mut last = Instant::now() - Duration::from_secs(2);
    move |text: String| {
        if last.elapsed() >= Duration::from_millis(1000) {
            eprintln!("[NAS Agent] {}", text.replace('\n', " · "));
            last = Instant::now();
        }
    }
}

fn run_agent_sync(args: AgentSyncArgs, preview: bool) -> Result<String, String> {
    let (job, fingerprint, baseline_path) = agent_job(&args)?;
    let previous = load_agent_baseline(&baseline_path, &fingerprint);
    let cancel = AtomicBool::new(false);
    let (next, report) = synchronize(
        &job,
        previous.as_ref(),
        None,
        if preview { Run::Preview } else { Run::Apply },
        &cancel,
        agent_progress_logger(),
    )?;
    if !preview {
        save_agent_baseline(&baseline_path, &fingerprint, &next)?;
    }
    agent_report_json(&report)
}

fn retryable_network_error(err: &str) -> bool {
    let lower = err.to_lowercase();
    err.trim_end().ends_with("目录状态：")
        || [
            "broken pipe", "connection aborted", "connection closed", "connection refused",
            "connection reset", "connection timed out", "error in rsync protocol data stream",
            "exit code: 10", "exit code: 12", "exit code: 30", "exit code: 255", "host is down",
            "kex_exchange_identification", "network is unreachable", "no route to host",
            "operation timed out", "resource temporarily unavailable", "ssh_exchange_identification",
            "temporary failure", "timed out", "timeout", "unexpectedly closed", "连接", "同步中断",
        ]
        .iter()
        .any(|text| lower.contains(text))
}

fn run_agent_loop(args: AgentSyncArgs, poll_ms: u64) -> Result<String, String> {
    crate::platform::cleanup_orphan_nas_helpers();
    let (job, fingerprint, baseline_path) = agent_job(&args)?;
    let mut previous = load_agent_baseline(&baseline_path, &fingerprint);
    let cancel = Arc::new(AtomicBool::new(false));
    let queue: Arc<(Mutex<Changes>, Condvar)> = Arc::new((Mutex::new(Changes::default()), Condvar::new()));
    let signal_cancel = cancel.clone();
    let signal_queue = queue.clone();
    thread::spawn(move || {
        if let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() {
            rt.block_on(hoping_sync_net::shutdown_signal());
        }
        signal_cancel.store(true, Ordering::Relaxed);
        signal_queue.1.notify_all();
    });
    let local_root = PathBuf::from(&job.local);
    let watch_root = local_root.clone();
    let watch_queue = queue.clone();
    let mut watcher = RecommendedWatcher::new(
        move |event| {
            let mut guard = watch_queue.0.lock().unwrap();
            if guard.record(&watch_root, event) {
                watch_queue.1.notify_all();
            }
        },
        Config::default().with_follow_symlinks(false),
    )
    .map_err(|err| format!("启动本机监听失败：{err}"))?;
    watcher
        .watch(&local_root, RecursiveMode::Recursive)
        .map_err(|err| format!("监听本机目录失败：{err}"))?;

    let mut checkpoint = None;
    let mut failures = 0usize;
    loop {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if previous.is_none() {
            let (next, report) = synchronize(&job, None, None, Run::Apply, &cancel, agent_progress_logger())?;
            save_agent_baseline(&baseline_path, &fingerprint, &next)?;
            checkpoint = report.checkpoint;
            previous = Some(next);
            continue;
        }
        let local_changes = {
            let mut guard = queue.0.lock().map_err(|_| "监听队列锁冲突")?;
            std::mem::take(&mut *guard)
        };
        let mut poll_box = None;
        if local_changes.paths.is_empty() && !local_changes.rescan {
            let mut idle = false;
            if let Some(cp) = &checkpoint {
                match cp.poll(&job, &cancel, &mut |_| {}) {
                    Ok(Some(mut response)) => match response.idle(cp) {
                        Ok(true) => idle = true,
                        Ok(false) => poll_box = Some(Box::new(response)),
                        Err(err) => {
                            if !retryable_network_error(&err) || failures >= 6 {
                                if cancel.load(Ordering::Relaxed) { break; }
                                return Err(err);
                            }
                            failures += 1;
                        }
                    },
                    Ok(None) => {}
                    Err(err) => {
                        if cancel.load(Ordering::Relaxed) {
                            break;
                        }
                        if !retryable_network_error(&err) || failures >= 6 {
                            return Err(err);
                        }
                        failures += 1;
                    }
                }
            }
            if idle {
                let guard = queue.0.lock().map_err(|_| "监听队列锁冲突")?;
                let _ = queue.1
                    .wait_timeout_while(guard, Duration::from_millis(poll_ms.clamp(100, 60_000)), |_| {
                        !cancel.load(Ordering::Relaxed)
                    });
                continue;
            }
        }
        match synchronize(&job, previous.as_ref(), None, Run::Background(&local_changes, poll_box), &cancel, agent_progress_logger()) {
            Ok((next, report)) => {
                save_agent_baseline(&baseline_path, &fingerprint, &next)?;
                if report.checkpoint.is_some() {
                    checkpoint = report.checkpoint;
                }
                previous = Some(next);
                failures = 0;
            }
            Err(err) => {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                let mut guard = queue.0.lock().map_err(|_| "监听队列锁冲突")?;
                for path in &local_changes.paths {
                    guard.paths.insert(path.clone());
                }
                guard.rescan |= local_changes.rescan || local_changes.paths.is_empty();
                drop(guard);
                if !retryable_network_error(&err) || failures >= 6 {
                    return Err(err);
                }
                let delay = [5u64, 10, 20, 40, 60, 60][failures.min(5)];
                failures += 1;
                let started = Instant::now();
                while started.elapsed() < Duration::from_secs(delay) && !cancel.load(Ordering::Relaxed) {
                    thread::sleep(Duration::from_millis(200));
                }
            }
        }
    }
    Ok("NAS Agent 同步已安全退出".into())
}

pub fn execute(command: HeadlessCommand) -> Result<String, String> {
    match command {
        HeadlessCommand::Init { data_dir } => {
            std::fs::create_dir_all(&data_dir).map_err(|err| format!("创建数据目录失败：{err}"))?;
            let db_path = db_path_for(&data_dir);
            let store = ClientStore::open(&db_path)?;
            let client_id = store.client_id()?;
            Ok(format!("已初始化 hoping-sync-client\n数据目录：{}\nclient_id：{client_id}", data_dir.display()))
        }
        HeadlessCommand::Status { data_dir, json } => {
            let db_path = db_path_for(&data_dir);
            if !db_path.is_file() {
                return Err(format!("客户端索引尚未初始化（缺少 {}），请先运行 init", db_path.display()));
            }
            let store = ClientStore::open(&db_path)?;
            let spaces = store.space_count()?;
            let pending = store.outbox_count()?;
            let client_id = store.client_id()?;
            if json {
                serde_json::to_string_pretty(&json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "protocol_major": PROTOCOL_MAJOR,
                    "protocol_minor": PROTOCOL_MINOR,
                    "client_id": client_id,
                    "spaces": spaces,
                    "pending_outbox": pending,
                    "data_dir": data_dir.display().to_string(),
                }))
                .map_err(|err| err.to_string())
            } else {
                Ok(format!("{}\nclient_id：{client_id}\nSpace 数量：{spaces}\n待上报变更：{pending}", banner()))
            }
        }
        HeadlessCommand::SyncOnce { bundle, local_root, data_dir, download_limit_kbps } => {
            let cfg = load_engine_config(&bundle, local_root, data_dir, 1000, download_limit_kbps)?;
            let mut engine = ClientEngine::new(cfg)?;
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|err| err.to_string())?;
            let report = rt.block_on(engine.sync_once())?;
            serde_json::to_string_pretty(&report).map_err(|err| err.to_string())
        }
        HeadlessCommand::Run { bundle, local_root, data_dir, poll_ms, download_limit_kbps } => {
            let cfg = load_engine_config(&bundle, local_root, data_dir, poll_ms, download_limit_kbps)?;
            let mut engine = ClientEngine::new(cfg)?;
            let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|err| err.to_string())?;
            rt.block_on(async move {
                let (tx, rx) = tokio::sync::watch::channel(false);
                tokio::spawn(async move {
                    hoping_sync_net::shutdown_signal().await;
                    let _ = tx.send(true);
                });
                engine.run_loop(rx).await
            })?;
            Ok("hoping-sync-client 已安全退出".into())
        }
        HeadlessCommand::AgentPreview(args) => run_agent_sync(args, true),
        HeadlessCommand::AgentSyncOnce(args) => run_agent_sync(args, false),
        HeadlessCommand::AgentRun { args, poll_ms } => run_agent_loop(args, poll_ms),
        HeadlessCommand::ProtocolVersion => Ok(banner()),
    }
}

pub fn db_path_for(data_dir: &Path) -> PathBuf {
    data_dir.join(DB_FILE_NAME)
}

pub fn try_early(raw: &[OsString]) -> Option<Result<String, String>> {
    if raw.iter().skip(1).any(|arg| arg == "--protocol-version") {
        return Some(Ok(banner()));
    }
    if raw.len() == 2 && (raw[1] == "--version" || raw[1] == "-V") {
        return Some(Ok(format!("hoping-sync-client {}", env!("CARGO_PKG_VERSION"))));
    }
    let headless_subcommand = raw
        .get(1)
        .and_then(|arg| arg.to_str())
        .is_some_and(|arg| matches!(arg, "init" | "status" | "protocol-version" | "sync-once" | "run" | "agent-preview" | "agent-sync-once" | "agent-run"));
    if !headless_subcommand {
        return None;
    }
    Some(match HeadlessCli::try_parse_from(raw) {
        Ok(cli) => match cli.command {
            Some(command) => execute(command),
            None => Err("缺少子命令".into()),
        },
        Err(err) if matches!(err.kind(), clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion) => Ok(err.to_string()),
        Err(err) => Err(err.to_string()),
    })
}

#[cfg(feature = "gui")]
pub fn early_exit_if_requested() {
    let raw: Vec<OsString> = std::env::args_os().collect();
    if let Some(result) = try_early(&raw) {
        match result {
            Ok(text) => println!("{text}"),
            Err(err) => {
                eprintln!("{err}");
                std::process::exit(1);
            }
        }
        std::process::exit(0);
    }
}

#[cfg(not(feature = "gui"))]
pub fn run_without_gui() -> ! {
    let raw: Vec<OsString> = std::env::args_os().collect();
    if let Some(result) = try_early(&raw) {
        finish(result)
    }
    match HeadlessCli::try_parse_from(&raw) {
        Ok(cli) => match cli.command {
            Some(command) => finish(execute(command)),
            None => {
                eprintln!("无头构建（--no-default-features）需要子命令：init / status / sync-once / run / agent-preview / agent-sync-once / agent-run / protocol-version，或用 --help 查看参数");
                std::process::exit(2);
            }
        },
        Err(err) if matches!(err.kind(), clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion) => {
            print!("{err}");
            std::process::exit(0);
        },
        Err(err) => {
            eprint!("{err}");
            std::process::exit(2);
        }
    }
}

#[cfg(not(feature = "gui"))]
fn finish(result: Result<String, String>) -> ! {
    match result {
        Ok(text) => {
            println!("{text}");
            std::process::exit(0);
        }
        Err(err) => {
            eprintln!("hoping-sync-client 错误：{err}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn headless_init_and_status_lifecycle() {
        let dir = tempdir().unwrap();
        let data = dir.path().join("client-data");
        let init_out = execute(HeadlessCommand::Init { data_dir: data.clone() }).unwrap();
        assert!(init_out.contains("client_id"));
        assert!(db_path_for(&data).is_file());

        let json_out = execute(HeadlessCommand::Status { data_dir: data.clone(), json: true }).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json_out).unwrap();
        assert_eq!(value["spaces"], 0);
        assert_eq!(value["pending_outbox"], 0);
        assert_eq!(value["protocol_major"], PROTOCOL_MAJOR);

        let missing = execute(HeadlessCommand::Status { data_dir: data.join("missing"), json: false });
        assert!(missing.is_err());
    }

    #[test]
    fn agent_subcommand_help_exits_successfully() {
        let raw: Vec<OsString> = ["hoping-sync-client", "agent-sync-once", "--help"].into_iter().map(OsString::from).collect();
        let out = try_early(&raw).unwrap().unwrap();
        assert!(out.contains("--local-root"));
        assert!(out.contains("--nas-root"));
    }
}
