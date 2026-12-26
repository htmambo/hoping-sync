use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::{self, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

pub const SERVER_TLS_NAME: &str = "hoping-sync-server";

pub fn ca_cert_path(data_dir: &Path) -> PathBuf {
    data_dir.join("ca.pem")
}

pub fn ca_key_path(data_dir: &Path) -> PathBuf {
    data_dir.join("ca-key.pem")
}

pub fn server_cert_path(data_dir: &Path) -> PathBuf {
    data_dir.join("server.pem")
}

pub fn server_key_path(data_dir: &Path) -> PathBuf {
    data_dir.join("server-key.pem")
}

fn write_private(path: &Path, text: &str) -> Result<(), String> {
    fs::write(path, text).map_err(|err| format!("写入 {} 失败：{err}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(|err| err.to_string())?;
    }
    Ok(())
}

/// Generates a local CA plus a server leaf certificate once. Existing files are
/// reused so reconnecting clients keep trusting the same pinned CA.
pub fn ensure_server_pki(data_dir: &Path) -> Result<(), String> {
    let paths = [ca_cert_path(data_dir), ca_key_path(data_dir), server_cert_path(data_dir), server_key_path(data_dir)];
    let present = paths.iter().filter(|p| p.is_file()).count();
    if present == paths.len() {
        return Ok(());
    }
    if present != 0 {
        return Err("TLS 证书文件不完整，为避免覆盖已授权 CA 请检查数据目录".into());
    }
    fs::create_dir_all(data_dir).map_err(|err| err.to_string())?;

    let ca_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let mut ca_params = CertificateParams::new(vec!["hoping-sync-ca".to_string()]).map_err(|err| err.to_string())?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::DigitalSignature, KeyUsagePurpose::CrlSign];
    let ca_cert = ca_params.self_signed(&ca_key).map_err(|err| err.to_string())?;

    let server_key = KeyPair::generate().map_err(|err| err.to_string())?;
    let mut server_params = CertificateParams::new(vec![SERVER_TLS_NAME.to_string()]).map_err(|err| err.to_string())?;
    server_params.is_ca = IsCa::ExplicitNoCa;
    server_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .map_err(|err| err.to_string())?;

    write_private(&ca_cert_path(data_dir), &ca_cert.pem())?;
    write_private(&ca_key_path(data_dir), &ca_key.serialize_pem())?;
    write_private(&server_cert_path(data_dir), &server_cert.pem())?;
    write_private(&server_key_path(data_dir), &server_key.serialize_pem())?;
    Ok(())
}

#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    // ring is the selected provider feature; upstream deprecates its constructor
    // only to steer builds toward aws-lc-rs for post-quantum key exchange.
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn server_acceptor(data_dir: &Path) -> Result<TlsAcceptor, String> {
    let cert_file = fs::File::open(server_cert_path(data_dir)).map_err(|err| err.to_string())?;
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut BufReader::new(cert_file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| format!("解析 server.pem 失败：{err}"))?;
    let key_file = fs::File::open(server_key_path(data_dir)).map_err(|err| err.to_string())?;
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut BufReader::new(key_file))
        .map_err(|err| err.to_string())?
        .ok_or_else(|| "server-key.pem 中没有私钥".to_string())?;
    let config = ServerConfig::builder_with_provider(crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|err| err.to_string())?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| err.to_string())?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub fn client_connector(ca_pem: &[u8]) -> Result<TlsConnector, String> {
    let mut roots = RootCertStore::empty();
    let certs = rustls_pemfile::certs(&mut &ca_pem[..]).collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?;
    if certs.is_empty() {
        return Err("CA PEM 中没有证书".into());
    }
    for cert in certs {
        roots.add(cert).map_err(|err| format!("无效的 CA 证书：{err}"))?;
    }
    let config = ClientConfig::builder_with_provider(crypto_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|err| err.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

pub fn server_tls_name() -> Result<ServerName<'static>, String> {
    ServerName::try_from(SERVER_TLS_NAME.to_string()).map_err(|err| err.to_string())
}

pub fn ca_fingerprint_hex(data_dir: &Path) -> Result<String, String> {
    let pem = fs::read(ca_cert_path(data_dir)).map_err(|err| err.to_string())?;
    ca_pem_fingerprint_hex(&pem)
}

pub fn ca_pem_fingerprint_hex(pem: &[u8]) -> Result<String, String> {
    let certs = rustls_pemfile::certs(&mut &pem[..]).collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?;
    let first = certs.into_iter().next().ok_or("ca.pem 为空")?;
    Ok(hex_lower(&Sha256::digest(first.as_ref())))
}

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(char::from(b"0123456789abcdef"[usize::from(b >> 4)]));
        out.push(char::from(b"0123456789abcdef"[usize::from(b & 0x0f)]));
    }
    out
}

pub async fn accept_tls(acceptor: &TlsAcceptor, stream: TcpStream) -> io::Result<tokio_rustls::TlsStream<TcpStream>> {
    let tls = acceptor.accept(stream).await?;
    Ok(tls.into())
}

pub async fn connect_tls(connector: &TlsConnector, stream: TcpStream) -> io::Result<tokio_rustls::TlsStream<TcpStream>> {
    let name = server_tls_name().map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let tls = connector.connect(name, stream).await?;
    Ok(tls.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn pinned_ca_accepts_server_and_unrelated_ca_fails() {
        let dir = tempdir().unwrap();
        ensure_server_pki(dir.path()).unwrap();
        ensure_server_pki(dir.path()).unwrap();
        let acceptor = server_acceptor(dir.path()).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            for _ in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let _ = accept_tls(&acceptor, socket).await;
            }
        });

        let ca = fs::read(ca_cert_path(dir.path())).unwrap();
        let connector = client_connector(&ca).unwrap();
        let s1 = connect_tls(&connector, TcpStream::connect(addr).await.unwrap()).await;
        assert!(s1.is_ok(), "expected pinned CA handshake to succeed: {s1:?}");

        let other_dir = tempdir().unwrap();
        ensure_server_pki(other_dir.path()).unwrap();
        let wrong = client_connector(&fs::read(ca_cert_path(other_dir.path())).unwrap()).unwrap();
        let s2 = connect_tls(&wrong, TcpStream::connect(addr).await.unwrap()).await;
        assert!(s2.is_err(), "unrelated CA must be rejected");
        task.await.unwrap();
    }
}
