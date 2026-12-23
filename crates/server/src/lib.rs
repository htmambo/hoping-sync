pub mod engine;
pub mod watcher;

use hoping_sync_core::store::ServerStore;
use hoping_sync_proto::{PROTOCOL_MAJOR, PROTOCOL_MINOR};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const DEFAULT_LISTEN: &str = "0.0.0.0:8443";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub data_dir: PathBuf,
    #[serde(default = "default_listen")]
    pub listen: String,
    #[serde(default)]
    pub durability_strict: bool,
}

fn default_listen() -> String {
    DEFAULT_LISTEN.into()
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self { data_dir: PathBuf::new(), listen: DEFAULT_LISTEN.into(), durability_strict: false }
    }
}

pub fn default_data_dir() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".local/share/hoping-sync-server")
}

pub fn config_path(data_dir: &Path) -> PathBuf {
    data_dir.join("server.toml")
}

pub fn database_path(data_dir: &Path) -> PathBuf {
    data_dir.join("server.sqlite3")
}

pub fn protocol_banner() -> String {
    format!("hoping-sync-server {} protocol {}.{}", env!("CARGO_PKG_VERSION"), PROTOCOL_MAJOR, PROTOCOL_MINOR)
}

fn create_private_dir(path: &Path) -> Result<(), String> {
    std::fs::create_dir_all(path).map_err(|err| format!("创建目录 {} 失败：{err}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).map_err(|err| err.to_string())?;
    }
    Ok(())
}

pub fn init_data_dir(data_dir: &Path, listen: Option<&str>) -> Result<ServerConfig, String> {
    create_private_dir(data_dir)?;
    let cfg_path = config_path(data_dir);
    let config = if cfg_path.is_file() {
        load_config(data_dir)?
    } else {
        let config = ServerConfig {
            data_dir: data_dir.to_path_buf(),
            listen: listen.unwrap_or(DEFAULT_LISTEN).to_string(),
            durability_strict: false,
        };
        let text = toml::to_string_pretty(&config).map_err(|err| err.to_string())?;
        let temp = data_dir.join(format!(".server.toml.{}.tmp", std::process::id()));
        std::fs::write(&temp, text).map_err(|err| err.to_string())?;
        std::fs::rename(&temp, &cfg_path).map_err(|err| err.to_string())?;
        config
    };
    let _store = ServerStore::open(&database_path(data_dir), config.durability_strict)?;
    hoping_sync_net::tls::ensure_server_pki(data_dir)?;
    Ok(config)
}

pub fn load_config(data_dir: &Path) -> Result<ServerConfig, String> {
    let path = config_path(data_dir);
    let text = std::fs::read_to_string(&path).map_err(|err| format!("读取 {} 失败（请先运行 init）：{err}", path.display()))?;
    let mut config: ServerConfig = toml::from_str(&text).map_err(|err| format!("解析 {} 失败：{err}", path.display()))?;
    if config.data_dir.as_os_str().is_empty() {
        config.data_dir = data_dir.to_path_buf();
    }
    Ok(config)
}

pub fn open_store(data_dir: &Path) -> Result<(ServerConfig, ServerStore), String> {
    let config = load_config(data_dir)?;
    let store = ServerStore::open(&database_path(data_dir), config.durability_strict)?;
    Ok((config, store))
}

pub fn inspect_root(path: &Path) -> Result<(PathBuf, i64, i64), String> {
    if !path.is_dir() {
        return Err(format!("同步根目录不存在或不是目录：{}", path.display()));
    }
    let canonical = path.canonicalize().map_err(|err| format!("解析目录 {} 失败：{err}", path.display()))?;
    if canonical.parent().is_none() {
        return Err("不允许以文件系统根目录作为 Space".into());
    }
    let meta = canonical.metadata().map_err(|err| err.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((canonical, meta.dev() as i64, meta.ino() as i64))
    }
    #[cfg(not(unix))]
    {
        Ok((canonical, 0, 0))
    }
}

pub fn verify_root_identity(path: &Path, expected_dev: i64, expected_ino: i64) -> Result<PathBuf, String> {
    let (canonical, dev, ino) = inspect_root(path)?;
    if dev != expected_dev || ino != expected_ino {
        return Err(format!("Space 根目录标识已改变，请检查挂载或存储设备：{}", canonical.display()));
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn init_is_idempotent_and_root_identity_is_checked() {
        let temp = tempdir().unwrap();
        let data = temp.path().join("server-data");
        let root = temp.path().join("space-root");
        std::fs::create_dir(&root).unwrap();
        let first = init_data_dir(&data, Some("127.0.0.1:9443")).unwrap();
        let second = init_data_dir(&data, Some("127.0.0.1:1111")).unwrap();
        assert_eq!(first, second, "existing config must not be overwritten by init");

        let (canonical, dev, ino) = inspect_root(&root).unwrap();
        assert_eq!(verify_root_identity(&root, dev, ino).unwrap(), canonical);
        assert!(verify_root_identity(&root, dev + 1, ino).is_err());
        assert!(inspect_root(&root.join("missing")).is_err());
        assert!(inspect_root(Path::new("/")).is_err());
    }
}
