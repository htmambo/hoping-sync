use clap::{Parser, Subcommand};
use hoping_sync_client_engine::{ClientEngine, ClientEngineConfig};
use hoping_sync_core::client_store::ClientStore;
use hoping_sync_proto::{PROTOCOL_MAJOR, PROTOCOL_MINOR};
use serde::Deserialize;
use serde_json::json;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

pub const DB_FILE_NAME: &str = "client_index.sqlite3";

#[derive(Parser, Debug)]
#[command(
    name = "hoping-sync-client",
    version,
    about = "hoping-sync 客户端（无头模式）"
)]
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
    /// 打印程序与协议版本
    ProtocolVersion,
}

#[derive(Deserialize)]
struct EnrollmentFile {
    server_addr: String,
    #[serde(default)]
    server_addrs: Vec<String>,
    space_name: String,
    device_name: String,
    auth_token: String,
    ca_pem: String,
}

fn load_engine_config(
    bundle: &Path,
    local_root: PathBuf,
    data_dir: PathBuf,
    poll_ms: u64,
    download_limit_kbps: u64,
) -> Result<ClientEngineConfig, String> {
    let text = std::fs::read_to_string(bundle)
        .map_err(|err| format!("读取注册文件 {} 失败：{err}", bundle.display()))?;
    let file: EnrollmentFile =
        serde_json::from_str(&text).map_err(|err| format!("注册文件格式无效：{err}"))?;
    Ok(ClientEngineConfig {
        data_dir,
        local_root,
        server_addr: file.server_addr,
        server_addrs: file.server_addrs,
        bundle_path: Some(bundle.to_path_buf()),
        server_ca_pem: file.ca_pem.into_bytes(),
        auth_token: file.auth_token,
        space_name: file.space_name,
        device_name: file.device_name,
        poll_interval_ms: poll_ms,
        transfer_streams: 4,
        download_limit_kbps,
        long_poll_ms: if poll_ms > 0 {
            poll_ms.clamp(50, 15_000)
        } else {
            0
        },
    })
}

pub fn banner() -> String {
    format!(
        "hoping-sync-client {} protocol {}.{}",
        env!("CARGO_PKG_VERSION"),
        PROTOCOL_MAJOR,
        PROTOCOL_MINOR
    )
}

pub fn execute(command: HeadlessCommand) -> Result<String, String> {
    match command {
        HeadlessCommand::Init { data_dir } => {
            std::fs::create_dir_all(&data_dir).map_err(|err| format!("创建数据目录失败：{err}"))?;
            let db_path = db_path_for(&data_dir);
            let store = ClientStore::open(&db_path)?;
            let client_id = store.client_id()?;
            Ok(format!(
                "已初始化 hoping-sync-client\n数据目录：{}\nclient_id：{client_id}",
                data_dir.display()
            ))
        }
        HeadlessCommand::Status { data_dir, json } => {
            let db_path = db_path_for(&data_dir);
            if !db_path.is_file() {
                return Err(format!(
                    "客户端索引尚未初始化（缺少 {}），请先运行 init",
                    db_path.display()
                ));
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
                Ok(format!(
                    "{}\nclient_id：{client_id}\nSpace 数量：{spaces}\n待上报变更：{pending}",
                    banner()
                ))
            }
        }
        HeadlessCommand::SyncOnce {
            bundle,
            local_root,
            data_dir,
            download_limit_kbps,
        } => {
            let cfg = load_engine_config(&bundle, local_root, data_dir, 1000, download_limit_kbps)?;
            let mut engine = ClientEngine::new(cfg)?;
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|err| err.to_string())?;
            let report = rt.block_on(engine.sync_once())?;
            serde_json::to_string_pretty(&report).map_err(|err| err.to_string())
        }
        HeadlessCommand::Run {
            bundle,
            local_root,
            data_dir,
            poll_ms,
            download_limit_kbps,
        } => {
            let cfg =
                load_engine_config(&bundle, local_root, data_dir, poll_ms, download_limit_kbps)?;
            let mut engine = ClientEngine::new(cfg)?;
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .map_err(|err| err.to_string())?;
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
        return Some(Ok(format!(
            "hoping-sync-client {}",
            env!("CARGO_PKG_VERSION")
        )));
    }
    let headless_subcommand = raw.get(1).and_then(|arg| arg.to_str()).is_some_and(|arg| {
        matches!(
            arg,
            "init" | "status" | "protocol-version" | "sync-once" | "run"
        )
    });
    if !headless_subcommand {
        return None;
    }
    Some(match HeadlessCli::try_parse_from(raw) {
        Ok(cli) => match cli.command {
            Some(command) => execute(command),
            None => Err("缺少子命令".into()),
        },
        Err(err)
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) =>
        {
            Ok(err.to_string())
        }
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
                eprintln!("无头构建（--no-default-features）需要子命令：init / status / sync-once / run / protocol-version，或用 --help 查看参数");
                std::process::exit(2);
            }
        },
        Err(err)
            if matches!(
                err.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) =>
        {
            print!("{err}");
            std::process::exit(0);
        }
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
        let init_out = execute(HeadlessCommand::Init {
            data_dir: data.clone(),
        })
        .unwrap();
        assert!(init_out.contains("client_id"));
        assert!(db_path_for(&data).is_file());

        let json_out = execute(HeadlessCommand::Status {
            data_dir: data.clone(),
            json: true,
        })
        .unwrap();
        let value: serde_json::Value = serde_json::from_str(&json_out).unwrap();
        assert_eq!(value["spaces"], 0);
        assert_eq!(value["pending_outbox"], 0);
        assert_eq!(value["protocol_major"], PROTOCOL_MAJOR);

        let missing = execute(HeadlessCommand::Status {
            data_dir: data.join("missing"),
            json: false,
        });
        assert!(missing.is_err());
    }
}
