use clap::{Parser, Subcommand};
use hoping_sync_core::rules::FilterRules;
use hoping_sync_server::{database_path, default_data_dir, init_data_dir, inspect_root, open_store, protocol_banner};
use serde_json::json;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "hoping-sync-server", version, about = "hoping-sync 中心同步服务端")]
struct Cli {
    /// 服务端数据目录（保存 server.toml 与 server.sqlite3）
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 初始化数据目录、配置文件和元数据库（重复执行幂等）
    Init {
        #[arg(long)]
        listen: Option<String>,
    },
    /// 管理同步空间（Space）
    Space {
        #[command(subcommand)]
        command: SpaceCommand,
    },
    /// 打印服务端与 Space 元数据状态
    Status {
        #[arg(long)]
        json: bool,
    },
    /// 打印程序与协议版本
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
}

fn run() -> Result<String, String> {
    let cli = Cli::parse();
    let data_dir = cli.data_dir.unwrap_or_else(default_data_dir);
    match cli.command {
        Command::Init { listen } => {
            let config = init_data_dir(&data_dir, listen.as_deref())?;
            Ok(format!(
                "已初始化 hoping-sync-server\n配置：{}\n数据库：{}\n监听：{}",
                hoping_sync_server::config_path(&data_dir).display(),
                database_path(&data_dir).display(),
                config.listen
            ))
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
