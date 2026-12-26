use clap::{Parser, Subcommand, ValueEnum};
use hoping_sync_core::rules::FilterRules;
use hoping_sync_net::tls::{ca_cert_path, ca_fingerprint_hex};
use hoping_sync_server::engine::{serve_tcp, ServerRuntime};
use hoping_sync_server::{database_path, default_data_dir, init_data_dir, inspect_root, open_store, protocol_banner};
use serde::Serialize;
use serde_json::json;
use std::path::{Path, PathBuf};
use tokio::sync::watch;

#[derive(Parser)]
#[command(name = "hoping-sync-server", version, about = "hoping-sync 中心同步服务端")]
struct Cli {
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Init {
        #[arg(long)]
        listen: Option<String>,
    },
    Space {
        #[command(subcommand)]
        command: SpaceCommand,
    },
    Client {
        #[command(subcommand)]
        command: ClientCommand,
    },
    /// 启动 TLS 同步服务端常驻监听
    Serve {
        #[arg(long)]
        bind: Option<String>,
    },
    Status {
        #[arg(long)]
        json: bool,
    },
    ProtocolVersion,
}

#[derive(Subcommand)]
enum SpaceCommand {
    Add {
        #[arg(long)]
        name: String,
        #[arg(long)]
        root: PathBuf,
        #[arg(long)]
        delete_propagation: bool,
        #[arg(long)]
        filter_json: Option<String>,
    },
    List,
    /// 修改已存在 Space 的删除策略（无需重建 Space，无需重启 serve，也不移动现有文件）
    SetPolicy {
        #[arg(long)]
        name: String,
        #[arg(long, value_enum)]
        policy: DeletePolicyArg,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum DeletePolicyArg {
    /// 保护删除（默认）：客户端删除本地文件时从服务端拉回恢复
    Protect,
    /// 传播删除：客户端删除未改动文件时移入回收目录并同步删除给其他客户端
    Propagate,
}

#[derive(Subcommand)]
enum ClientCommand {
    /// 为指定 Space 签发一次性展示的访问令牌（可输出加密注册文件）
    Invite {
        #[arg(long)]
        space: String,
        #[arg(long, default_value = "Client")]
        device: String,
        /// 客户端连接地址（写入注册文件），默认取服务端监听配置
        #[arg(long)]
        server_addr: Option<String>,
        /// 同一服务端的额外候选连接地址（逗号分隔，主地址不可达时自动切换）
        #[arg(long, value_delimiter = ',')]
        server_addrs: Vec<String>,
        /// 注册文件输出路径（权限 0600）
        #[arg(long)]
        out: Option<PathBuf>,
    },
    Revoke {
        #[arg(long)]
        client_id: String,
    },
}

#[derive(Serialize)]
pub struct EnrollmentBundle {
    pub server_addr: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub server_addrs: Vec<String>,
    pub space_name: String,
    pub device_name: String,
    pub auth_token: String,
    pub ca_pem: String,
    pub ca_sha256: String,
}

fn run_serve(data_dir: &Path, bind: Option<String>) -> Result<(), String> {
    let (config, _) = open_store(data_dir)?;
    let listen = bind.unwrap_or(config.listen);
    let runtime = ServerRuntime::open(data_dir)?;
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|err| err.to_string())?;
    rt.block_on(async move {
        let listener = tokio::net::TcpListener::bind(&listen).await.map_err(|err| format!("绑定 {listen} 失败：{err}"))?;
        let addr = listener.local_addr().map_err(|err| err.to_string())?;
        eprintln!("hoping-sync-server 正在监听 TLS 地址 {addr}（数据目录 {}）", data_dir.display());
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            hoping_sync_net::shutdown_signal().await;
            let _ = tx.send(true);
        });
        serve_tcp(runtime, listener, rx).await.map(|_| ())
    })
}

fn run() -> Result<String, String> {
    let cli = Cli::parse();
    let data_dir = cli.data_dir.unwrap_or_else(default_data_dir);
    match cli.command {
        Command::Init { listen } => {
            let config = init_data_dir(&data_dir, listen.as_deref())?;
            let fp = ca_fingerprint_hex(&data_dir)?;
            Ok(format!(
                "已初始化 hoping-sync-server\n配置：{}\n数据库：{}\nCA 证书：{}\nCA SHA-256：{}\n监听：{}",
                hoping_sync_server::config_path(&data_dir).display(),
                database_path(&data_dir).display(),
                ca_cert_path(&data_dir).display(),
                fp,
                config.listen
            ))
        }
        Command::Serve { bind } => {
            run_serve(&data_dir, bind)?;
            Ok("服务端已退出".into())
        }
        Command::Space { command } => match command {
            SpaceCommand::Add { name, root, delete_propagation, filter_json } => {
                let (_, mut store) = open_store(&data_dir)?;
                let (canonical, dev, ino) = inspect_root(&root)?;
                let filters = match filter_json {
                    Some(raw) => {
                        let parsed: FilterRules = serde_json::from_str(&raw).map_err(|err| format!("过滤规则 JSON 无效：{err}"))?;
                        parsed.compile()?;
                        raw
                    }
                    None => serde_json::to_string(&FilterRules { dot_files: true, dot_dirs: true, system: true, temporary: true, ..Default::default() })
                        .map_err(|err| err.to_string())?,
                };
                let id = store.create_space(&name, &canonical.to_string_lossy(), dev, ino, &filters, delete_propagation)?;
                Ok(format!("已创建 Space #{id}「{name}」\n目录：{}\n删除传播：{}", canonical.display(), if delete_propagation { "开启" } else { "关闭（保护删除）" }))
            }
            SpaceCommand::List => {
                let (_, store) = open_store(&data_dir)?;
                let spaces = store.list_spaces()?;
                if spaces.is_empty() {
                    return Ok("暂无 Space".into());
                }
                Ok(spaces
                    .iter()
                    .map(|s| format!("#{}\t{}\trev={}\tfilter_v={}\tdelete={}\t{}", s.id, s.name, s.head_rev, s.filter_version, if s.delete_propagation { "propagate" } else { "protect" }, s.root_path))
                    .collect::<Vec<_>>()
                    .join("\n"))
            }
            SpaceCommand::SetPolicy { name, policy } => {
                let (_, mut store) = open_store(&data_dir)?;
                let space = store.space_by_name(&name)?.ok_or_else(|| format!("Space「{name}」不存在，可用 space list 查看已有 Space"))?;
                let new_flag = matches!(policy, DeletePolicyArg::Propagate);
                if space.delete_propagation == new_flag {
                    return Ok(format!("Space「{name}」当前已是「{}」策略，无需修改", if new_flag { "传播删除" } else { "保护删除" }));
                }
                let updated = store.set_delete_propagation(space.id, new_flag)?;
                Ok(format!(
                    "已更新 Space「{}」删除策略：{} → {}\n说明：立即对下一轮同步生效（运行中的服务端无需重启、无需重建 Space）；现有文件与同步历史版本/墓碑保持不变。",
                    updated.name,
                    if space.delete_propagation { "传播删除" } else { "保护删除" },
                    if updated.delete_propagation { "传播删除（删除进 .hoping-sync-trash 回收目录）" } else { "保护删除（误删自动拉回）" }
                ))
            }
        },
        Command::Client { command } => match command {
            ClientCommand::Invite { space, device, server_addr, server_addrs, out } => {
                let (config, _) = open_store(&data_dir)?;
                let runtime = ServerRuntime::open(&data_dir)?;
                let token = runtime.issue_token(&space, &device)?;
                let addr = server_addr.unwrap_or(config.listen);
                let mut extra_addrs: Vec<String> = Vec::new();
                for candidate in server_addrs {
                    let trimmed = candidate.trim();
                    if !trimmed.is_empty() && trimmed != addr && !extra_addrs.iter().any(|item| item == trimmed) {
                        extra_addrs.push(trimmed.to_owned());
                    }
                }
                let bundle = EnrollmentBundle {
                    server_addr: addr,
                    server_addrs: extra_addrs,
                    space_name: space.clone(),
                    device_name: device.clone(),
                    auth_token: token,
                    ca_pem: std::fs::read_to_string(ca_cert_path(&data_dir)).map_err(|err| err.to_string())?,
                    ca_sha256: ca_fingerprint_hex(&data_dir)?,
                };
                let token_display = bundle.auth_token.clone();
                if let Some(out_path) = out {
                    let text = serde_json::to_string_pretty(&bundle).map_err(|err| err.to_string())?;
                    std::fs::write(&out_path, text).map_err(|err| format!("写入注册文件失败：{err}"))?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        std::fs::set_permissions(&out_path, std::fs::Permissions::from_mode(0o600)).map_err(|err| err.to_string())?;
                    }
                    Ok(format!("已签发 Space「{space}」的客户端令牌并写入 {}（0600）\nCA SHA-256：{}", out_path.display(), bundle.ca_sha256))
                } else {
                    Ok(format!("Space「{space}」客户端令牌（仅显示一次，请妥善保存）：\n{token_display}\nCA 证书：{}\nCA SHA-256：{}", ca_cert_path(&data_dir).display(), bundle.ca_sha256))
                }
            }
            ClientCommand::Revoke { client_id } => {
                let (_, store) = open_store(&data_dir)?;
                store.revoke_client(&client_id)?;
                Ok(format!("已吊销客户端 {client_id}（已有连接将在下次鉴权或断开后失效）"))
            }
        },
        Command::Status { json } => {
            let (config, store) = open_store(&data_dir)?;
            let spaces = store.list_spaces()?;
            let clients = store.client_count()?;
            if json {
                let items: Vec<_> = spaces
                    .iter()
                    .map(|s| json!({
                        "id": s.id,
                        "name": s.name,
                        "root": s.root_path,
                        "head_rev": s.head_rev,
                        "filter_version": s.filter_version,
                        "delete_propagation": s.delete_propagation,
                    }))
                    .collect();
                Ok(serde_json::to_string_pretty(&json!({
                    "version": env!("CARGO_PKG_VERSION"),
                    "protocol_major": hoping_sync_proto::PROTOCOL_MAJOR,
                    "protocol_minor": hoping_sync_proto::PROTOCOL_MINOR,
                    "listen": config.listen,
                    "clients": clients,
                    "spaces": items,
                })).map_err(|err| err.to_string())?)
            } else {
                Ok(format!("{}\n监听：{}\n已注册客户端：{clients}\nSpace 数量：{}", protocol_banner(), config.listen, spaces.len()))
            }
        }
        Command::ProtocolVersion => Ok(protocol_banner()),
    }
}

fn main() {
    match run() {
        Ok(output) => println!("{output}"),
        Err(err) => {
            eprintln!("hoping-sync-server 错误：{err}");
            std::process::exit(1);
        }
    }
}
