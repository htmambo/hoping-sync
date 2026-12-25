use std::{
    net::Ipv4Addr,
    path::{Path, PathBuf},
};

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

#[cfg(test)]
mod tests {
    #[test]
    fn validates_nas_ipv4_endpoint_and_absolute_root() {
        assert!(super::endpoint("192.168.1.2", "user", 22, "/srv/docs").is_ok());
        assert!(super::endpoint("nas.local", "user", 22, "/srv/docs").is_err());
        assert!(super::endpoint("192.168.1.2", "user", 22, "/srv/../etc").is_err());
    }
}
