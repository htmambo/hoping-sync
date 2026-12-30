use hoping_sync_client_engine::{space_key_for_server, ClientEngine, ClientEngineConfig, SyncReport};
use hoping_sync_core::client_store::{ClientStore, LocalOutboxOp};
use hoping_sync_core::hash::{hex_digest, leaf_hash, ContentHasher, LEAF_SIZE};
use hoping_sync_core::store::{IngestSpec, PrefillLeaf};
use hoping_sync_proto::CAP_ZSTD_SMALL;
use hoping_sync_server::engine::{serve_tcp, ServerRuntime, STAGE_DIR_NAME};
use hoping_sync_server::{init_data_dir, inspect_root, open_store};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

struct TestServer {
    addr: std::net::SocketAddr,
    ca_pem: Vec<u8>,
    data_dir: PathBuf,
    sync_root: PathBuf,
    runtime: Arc<ServerRuntime>,
    shutdown: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

use std::sync::Arc;

impl TestServer {
    async fn start(delete_propagation: bool) -> Self {
        let base = tempdir().unwrap().keep();
        Self::start_in(&base, delete_propagation).await
    }

    async fn start_in(base: &Path, delete_propagation: bool) -> Self {
        Self::start_with_caps(base, delete_propagation, CAP_ZSTD_SMALL | hoping_sync_proto::CAP_RANGE_DOWNLOAD).await
    }

    async fn start_with_caps(base: &Path, delete_propagation: bool, caps: u64) -> Self {
        let data_dir = base.join("server-data");
        let sync_root = base.join("server-root");
        fs::create_dir_all(&sync_root).unwrap();
        init_data_dir(&data_dir, Some("127.0.0.1:0")).unwrap();
        let (_, mut store) = open_store(&data_dir).unwrap();
        let (canonical, dev, ino) = inspect_root(&sync_root).unwrap();
        store.create_space("docs", &canonical.to_string_lossy(), dev, ino, "{}", delete_propagation).unwrap();
        drop(store);

        let runtime = ServerRuntime::open(&data_dir).unwrap();
        runtime.set_advertised_capabilities(caps);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown, rx) = watch::channel(false);
        let server_runtime = runtime.clone();
        let handle = tokio::spawn(async move {
            serve_tcp(server_runtime, listener, rx).await.unwrap();
        });
        let ca_pem = fs::read(data_dir.join("ca.pem")).unwrap();
        Self { addr, ca_pem, data_dir, sync_root, runtime, shutdown, handle }
    }

    fn issue_token(&self, device: &str) -> String {
        self.runtime.issue_token("docs", device).unwrap()
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.handle).await;
    }
}

fn make_client(temp: &TempDir, name: &str, server: &TestServer, token: &str) -> ClientEngine {
    make_client_with_streams(temp, name, server, token, 4)
}

fn make_client_with_streams(temp: &TempDir, name: &str, server: &TestServer, token: &str, transfer_streams: usize) -> ClientEngine {
    let local_root = temp.path().join(format!("{name}-root"));
    let data_dir = temp.path().join(format!("{name}-data"));
    fs::create_dir_all(&local_root).unwrap();
    ClientEngine::new(ClientEngineConfig {
        data_dir,
        local_root,
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token.to_string(),
        space_name: "docs".into(),
        device_name: name.into(),
        poll_interval_ms: 100,
        transfer_streams,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    })
    .unwrap()
}

fn tree_files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in walkdir::WalkDir::new(root).into_iter().filter_entry(|e| {
        e.path() == root || !e.file_name().to_string_lossy().starts_with(".hoping-sync-")
    }) {
        let entry = entry.unwrap();
        if entry.file_type().is_file() {
            let rel = entry.path().strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/");
            out.insert(rel, fs::read(entry.path()).unwrap());
        }
    }
    out
}

async fn converge(client_a: &mut ClientEngine, client_b: &mut ClientEngine) {
    for _ in 0..4 {
        let ra = client_a.sync_once().await.unwrap();
        let rb = client_b.sync_once().await.unwrap();
        if ra.uploaded_files == 0 && ra.downloaded_files == 0 && ra.conflicts == 0
            && rb.uploaded_files == 0 && rb.downloaded_files == 0 && rb.conflicts == 0
        {
            return;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_exchange_large_and_nested_files_and_converge_conflicts() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("pc-a");
    let token_b = server.issue_token("pc-b");
    let mut a = make_client(&temp, "pc-a", &server, &token_a);
    let mut b = make_client(&temp, "pc-b", &server, &token_b);

    let a_root = temp.path().join("pc-a-root");
    fs::create_dir_all(a_root.join("docs/sub")).unwrap();
    fs::write(a_root.join("docs/你好.txt"), "你好，世界！".as_bytes()).unwrap();
    let big: Vec<u8> = (0..(2 * 1024 * 1024 + 321_123)).map(|i| (i % 251) as u8).collect();
    fs::write(a_root.join("big.bin"), &big).unwrap();
    fs::write(a_root.join("docs/sub/empty.txt"), b"").unwrap();

    let ra = a.sync_once().await.unwrap();
    assert!(ra.uploaded_files >= 3, "{ra:?}");
    assert_eq!(fs::read(server.sync_root.join("big.bin")).unwrap(), big);
    assert_eq!(fs::read(server.sync_root.join("docs/你好.txt")).unwrap(), "你好，世界！".as_bytes());

    let rb = b.sync_once().await.unwrap();
    assert_eq!(rb.downloaded_files, ra.uploaded_files);
    assert_eq!(tree_files(&temp.path().join("pc-b-root")), tree_files(&a_root));

    // Concurrent divergent edit on both clients -> conflict copy keeps both versions.
    fs::write(a_root.join("docs/你好.txt"), "A 的版本").unwrap();
    fs::write(temp.path().join("pc-b-root/docs/你好.txt"), "B 的版本").unwrap();
    a.sync_once().await.unwrap();
    let rb2 = b.sync_once().await.unwrap();
    assert_eq!(rb2.conflicts, 1, "{rb2:?}");

    converge(&mut a, &mut b).await;
    let files_a = tree_files(&a_root);
    let files_b = tree_files(&temp.path().join("pc-b-root"));
    let files_srv = tree_files(&server.sync_root);
    assert_eq!(files_a, files_b, "clients must converge after conflict");
    assert_eq!(files_a, files_srv, "clients must match server tree");
    let values: Vec<&[u8]> = files_a.values().map(Vec::as_slice).collect();
    assert!(values.contains(&&b"A \xe7\x9a\x84\xe7\x89\x88\xe6\x9c\xac"[..]) || values.iter().any(|v| *v == "A 的版本".as_bytes()));
    assert!(values.iter().any(|v| *v == "B 的版本".as_bytes()));
    assert!(files_a.keys().any(|k| k.contains("冲突")));
    assert!(tree_files(&server.sync_root).keys().all(|k| !k.starts_with(STAGE_DIR_NAME)));

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upload_resumes_only_missing_ranges_and_enforces_tokens() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("pc-a");

    let mut bad = make_client(&temp, "bad", &server, "hs1_wrongtoken");
    let err = bad.sync_once().await.unwrap_err();
    assert!(err.contains("令牌") || err.contains("code=3"), "{err}");

    let mut client = make_client(&temp, "pc-a", &server, &token_a);
    let local_root = temp.path().join("pc-a-root");
    let total_size = 8 * 1024 * 1024 + 512u64;
    let data: Vec<u8> = (0..total_size).map(|i| (i % 253) as u8).collect();
    fs::write(local_root.join("video-like.bin"), &data).unwrap();

    let mut hasher = ContentHasher::new(total_size);
    hasher.update(&data).unwrap();
    let expected_hash = hasher.finalize().unwrap();
    let space_key_prefix = space_key_for_server(&server.ca_pem, 1).unwrap();
    let local_client_id = client.store().client_id().unwrap();
    let mut tr_material = Vec::new();
    tr_material.extend_from_slice(space_key_prefix.as_bytes());
    tr_material.push(0);
    tr_material.extend_from_slice(local_client_id.as_bytes());
    tr_material.push(0);
    tr_material.extend_from_slice(b"video-like.bin");
    tr_material.extend_from_slice(&expected_hash);
    let transfer_id = format!("tr-{}", hex_digest(blake3::hash(&tr_material).as_bytes()));

    // Seed the first 3 leaves on the server as if a previous attempt wrote them.
    let seed_leaves = 3usize;
    let seed_bytes = seed_leaves * LEAF_SIZE as usize;
    // 服务端以规范化后的同步根目录作为暂存目录，测试播种上传会话时必须用同一路径，
    // 否则 temp_path 字符串不一致会被判定为“同一 transfer_id 对应了不同内容”。
    let staging = hoping_sync_server::engine::stage_dir(&server.sync_root).unwrap().canonicalize().unwrap();
    let part_path = staging.join(format!("{transfer_id}.part"));
    {
        let mut f = fs::OpenOptions::new().write(true).create_new(true).open(&part_path).unwrap();
        f.write_all(&data[..seed_bytes]).unwrap();
        f.set_len(total_size).unwrap();
    }
    {
        let mut store = server.runtime.store();
        store.open_ingest(&IngestSpec {
            transfer_id: transfer_id.clone(),
            space_id: 1,
            target_path: "video-like.bin".into(),
            expected_size: total_size,
            expected_hash,
            mtime_ns: 1,
            temp_path: part_path.to_string_lossy().into_owned(),
        }).unwrap();
        for idx in 0..seed_leaves {
            let s = idx * LEAF_SIZE as usize;
            store.record_ingest_leaf(&transfer_id, s as u64, &data[s..s + LEAF_SIZE as usize]).unwrap();
        }
    }

    let report: SyncReport = client.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 1, "{report:?}");
    assert_eq!(report.bytes_uploaded, total_size - seed_bytes as u64, "must resume only missing bytes");
    assert_eq!(fs::read(server.sync_root.join("video-like.bin")).unwrap(), data);

    // Revoked token fails on a fresh session.
    let token_client_id = server.runtime.store().authenticate_token(&token_a, 1).unwrap().unwrap().client_id;
    server.runtime.store().revoke_client(&token_client_id).unwrap();
    let mut revoked = make_client(&temp, "revoked-new", &server, &token_a);
    assert!(revoked.sync_once().await.is_err());

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_prepare_after_instant_prefill_resumes_without_clobber_error() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let mut client = make_client(&temp, "pc-a", &server, &token);
    let local_root = temp.path().join("pc-a-root");

    let total_size = 5 * LEAF_SIZE + 77_777;
    let data: Vec<u8> = (0..total_size).map(|i| ((i * 7 + 13) % 251) as u8).collect();
    fs::write(local_root.join("basis.bin"), &data).unwrap();
    let first = client.sync_once().await.unwrap();
    assert_eq!(first.uploaded_files, 1, "{first:?}");

    let hash_of = |bytes: &[u8]| {
        let mut hasher = ContentHasher::new(bytes.len() as u64);
        hasher.update(bytes).unwrap();
        hasher.finalize().unwrap()
    };
    let local_client_id = client.store().client_id().unwrap();
    let tid_for = |path: &str, hash: &[u8]| {
        let space_key = space_key_for_server(&server.ca_pem, 1).unwrap();
        let mut material = Vec::new();
        material.extend_from_slice(space_key.as_bytes());
        material.push(0);
        material.extend_from_slice(local_client_id.as_bytes());
        material.push(0);
        material.extend_from_slice(path.as_bytes());
        material.extend_from_slice(hash);
        format!("tr-{}", hex_digest(blake3::hash(&material).as_bytes()))
    };

    // 同上：暂存路径需与服务端使用的规范化根目录保持一致。
    let staging = hoping_sync_server::engine::stage_dir(&server.sync_root).unwrap().canonicalize().unwrap();
    let seed_session = |path: &str, tid: &str| {
        let part_path = staging.join(format!("{tid}.part"));
        fs::write(&part_path, &data).unwrap();
        server.runtime.store().open_ingest(&IngestSpec {
            transfer_id: tid.to_string(),
            space_id: 1,
            target_path: path.to_string(),
            expected_size: total_size,
            expected_hash: hash_of(&data),
            mtime_ns: 1,
            temp_path: part_path.to_string_lossy().into_owned(),
        }).unwrap();
    };

    // Leftover from a previous unified PrepareUploads that prefilled cross-path dedup
    // but never reached FinishUploads/ClientBatch.
    let expected_hash = hash_of(&data);
    let prefilled_tid = tid_for("prefilled-copy.bin", &expected_hash);
    seed_session("prefilled-copy.bin", &prefilled_tid);
    let prefill_leaves: Vec<PrefillLeaf> = {
        let mut out = Vec::new();
        let mut offset = 0u64;
        while offset < total_size {
            let len = LEAF_SIZE.min(total_size - offset);
            let s = offset as usize;
            out.push(PrefillLeaf { offset, len, hash: leaf_hash(&data[s..s + len as usize]) });
            offset += len;
        }
        out
    };
    server.runtime.store().prefill_ingest_leaves(&prefilled_tid, &prefill_leaves).unwrap();

    // Leftover partial upload progress for the same content (basis.bin exists for cross-path dedup).
    let seed_bytes = 2 * LEAF_SIZE;
    let partial_tid = tid_for("partial-copy.bin", &expected_hash);
    {
        let part_path = staging.join(format!("{partial_tid}.part"));
        let mut f = fs::File::create(&part_path).unwrap();
        f.write_all(&data[..seed_bytes as usize]).unwrap();
        f.set_len(total_size).unwrap();
        let mut store = server.runtime.store();
        store.open_ingest(&IngestSpec {
            transfer_id: partial_tid.clone(),
            space_id: 1,
            target_path: "partial-copy.bin".into(),
            expected_size: total_size,
            expected_hash,
            mtime_ns: 1,
            temp_path: part_path.to_string_lossy().into_owned(),
        }).unwrap();
        for idx in 0..2u64 {
            let s = (idx * LEAF_SIZE) as usize;
            store.record_ingest_leaf(&partial_tid, idx * LEAF_SIZE, &data[s..s + LEAF_SIZE as usize]).unwrap();
        }
    }

    fs::write(local_root.join("prefilled-copy.bin"), &data).unwrap();
    fs::write(local_root.join("partial-copy.bin"), &data).unwrap();
    let other_data: Vec<u8> = (0..(3 * 1024 * 1024 + 31)).map(|i| (i % 199) as u8).collect();
    fs::write(local_root.join("fresh-other.bin"), &other_data).unwrap();

    // Exercises both the unified PrepareUploads and any multi-stream helper PrepareUploads.
    let report = client.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 3, "{report:?}");
    assert_eq!(
        report.bytes_uploaded,
        (total_size - seed_bytes) + other_data.len() as u64,
        "prefilled session must send 0 bytes and partial session must send only missing tail: {report:?}"
    );
    assert_eq!(fs::read(server.sync_root.join("prefilled-copy.bin")).unwrap(), data);
    assert_eq!(fs::read(server.sync_root.join("partial-copy.bin")).unwrap(), data);
    assert_eq!(fs::read(server.sync_root.join("fresh-other.bin")).unwrap(), other_data);
    assert!(server.runtime.store().ingest_info(&prefilled_tid).unwrap().is_none());
    assert!(server.runtime.store().ingest_info(&partial_tid).unwrap().is_none());

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_deletion_restores_local_and_propagated_delete_recycles_remote() {
    let temp = tempdir().unwrap();
    let protected_server = TestServer::start(false).await;
    let token = protected_server.issue_token("pc-a");
    let mut a = make_client(&temp, "pa", &protected_server, &token);
    let root_a = temp.path().join("pa-root");
    fs::write(root_a.join("keep.txt"), b"keep me").unwrap();
    a.sync_once().await.unwrap();

    fs::remove_file(root_a.join("keep.txt")).unwrap();
    let rep = a.sync_once().await.unwrap();
    assert_eq!(rep.downloaded_files, 1, "{rep:?}");
    assert_eq!(rep.deleted_files, 0, "protected delete is restored, not deleted: {rep:?}");
    assert_eq!(fs::read(root_a.join("keep.txt")).unwrap(), b"keep me");
    assert_eq!(fs::read(protected_server.sync_root.join("keep.txt")).unwrap(), b"keep me");
    protected_server.stop().await;

    let del_server = TestServer::start(true).await;
    let token_a = del_server.issue_token("pc-a");
    let token_b = del_server.issue_token("pc-b");
    let mut ca = make_client(&temp, "da", &del_server, &token_a);
    let mut cb = make_client(&temp, "db", &del_server, &token_b);
    let ra = temp.path().join("da-root");
    let rb = temp.path().join("db-root");
    fs::write(ra.join("drop.txt"), b"delete me").unwrap();
    ca.sync_once().await.unwrap();
    cb.sync_once().await.unwrap();

    fs::remove_file(ra.join("drop.txt")).unwrap();
    let rca = ca.sync_once().await.unwrap();
    assert_eq!(rca.deleted_files, 1, "{rca:?}");
    assert!(rca.items.iter().any(|i| i.path == "drop.txt" && i.direction == "del_up"), "{rca:?}");
    assert!(!del_server.sync_root.join("drop.txt").exists());
    let rcb = cb.sync_once().await.unwrap();
    assert_eq!(rcb.deleted_files, 1, "{rcb:?}");
    assert!(rcb.items.iter().any(|i| i.path == "drop.txt" && i.direction == "del_down" && i.source == "pc-a"), "{rcb:?}");
    assert!(!rb.join("drop.txt").exists(), "remote propagated delete must remove clean local file; report={rcb:?}");
    assert!(!tree_files(&rb).contains_key("drop.txt"));
    assert!(fs::read_dir(rb.join(".hoping-sync-trash")).unwrap().count() >= 1, "client keeps deleted file in local trash");
    assert!(fs::read_dir(del_server.sync_root.join(".hoping-sync-trash")).unwrap().count() >= 1, "server keeps deleted file in trash");
    del_server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_run_loop_auto_syncs_and_survives_server_restart() {
    let temp = tempdir().unwrap();
    let base = temp.path();
    let data_dir = base.join("server-data");
    let sync_root = base.join("server-root");
    fs::create_dir_all(&sync_root).unwrap();
    init_data_dir(&data_dir, Some("127.0.0.1:0")).unwrap();
    let (_, mut store) = open_store(&data_dir).unwrap();
    let (canonical, dev, ino) = inspect_root(&sync_root).unwrap();
    store.create_space("docs", &canonical.to_string_lossy(), dev, ino, "{}", true).unwrap();
    drop(store);

    let runtime = ServerRuntime::open(&data_dir).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (srv_stop, srv_rx) = watch::channel(false);
    let rt1 = runtime.clone();
    let srv_task = tokio::spawn(async move { serve_tcp(rt1, listener, srv_rx).await.unwrap() });
    let ca_pem = fs::read(data_dir.join("ca.pem")).unwrap();
    let token_a = runtime.issue_token("docs", "daemon-a").unwrap();
    let token_b = runtime.issue_token("docs", "daemon-b").unwrap();

    let mk = |name: &str, token: &str| {
        let local_root = base.join(format!("{name}-root"));
        fs::create_dir_all(&local_root).unwrap();
        ClientEngine::new(ClientEngineConfig {
            data_dir: base.join(format!("{name}-data")),
            local_root,
            server_addr: addr.to_string(),
            server_addrs: Vec::new(),
            bundle_path: None,
            server_ca_pem: ca_pem.clone(),
            auth_token: token.to_string(),
            space_name: "docs".into(),
            device_name: name.into(),
            poll_interval_ms: 50,
        transfer_streams: 4,
        download_limit_kbps: 0,
            long_poll_ms: 2_000,
        }).unwrap()
    };
    let mut da = mk("daemon-a", &token_a);
    let mut db = mk("daemon-b", &token_b);
    let da_local = base.join("daemon-a-root").join("live.txt");
    let db_local = base.join("daemon-b-root").join("live.txt");
    fs::write(&da_local, b"round 1").unwrap();

    let (ca_stop, ca_rx) = watch::channel(false);
    let (cb_stop, cb_rx) = watch::channel(false);
    let ta = tokio::spawn(async move { da.run_loop(ca_rx).await });
    let tb = tokio::spawn(async move { db.run_loop(cb_rx).await });

    tokio::time::timeout(Duration::from_secs(10), async {
        while fs::read(&db_local).ok().as_deref() != Some(b"round 1") {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("daemon loops should auto-sync without manual calls");

    let _ = ca_stop.send(true);
    let _ = cb_stop.send(true);
    ta.await.unwrap().unwrap();
    tb.await.unwrap().unwrap();
    let _ = srv_stop.send(true);
    srv_task.await.unwrap();

    // Rebind the exact same server address from a fresh runtime on existing data dir.
    let runtime2 = ServerRuntime::open(&data_dir).unwrap();
    let listener2 = TcpListener::bind(addr).await.unwrap();
    let (srv_stop2, srv_rx2) = watch::channel(false);
    let srv_task2 = tokio::spawn(async move { serve_tcp(runtime2.clone(), listener2, srv_rx2).await.unwrap() });

    let mut a2 = mk("daemon-a", &token_a);
    let mut b2 = mk("daemon-b", &token_b);
    fs::write(&da_local, b"after restart").unwrap();
    a2.sync_once().await.unwrap();
    b2.sync_once().await.unwrap();
    assert_eq!(fs::read(&db_local).unwrap(), b"after restart");
    assert_eq!(fs::read(sync_root.join("live.txt")).unwrap(), b"after restart");

    let _ = srv_stop2.send(true);
    srv_task2.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_commits_do_not_echo_via_watcher() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("pc-a");
    let mut a = make_client(&temp, "pc-a", &server, &token_a);
    let root = temp.path().join("pc-a-root");
    fs::create_dir_all(root.join("nested/deep")).unwrap();
    fs::write(root.join("nested/deep/a.txt"), b"payload one").unwrap();

    a.sync_once().await.unwrap();
    let head_after_upload = server.runtime.store().space_by_id(1).unwrap().unwrap().head_rev;
    assert_eq!(head_after_upload, 1, "one file upload produces one revision");

    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let head_settled = server.runtime.store().space_by_id(1).unwrap().unwrap().head_rev;
    assert_eq!(head_settled, head_after_upload, "watcher must not re-emit protocol upload");

    fs::remove_file(root.join("nested/deep/a.txt")).unwrap();
    a.sync_once().await.unwrap();
    let head_after_del = server.runtime.store().space_by_id(1).unwrap().unwrap().head_rev;
    assert_eq!(head_after_del, head_after_upload + 1, "delete produces one revision and trash moves stay silent");
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let head_del_settled = server.runtime.store().space_by_id(1).unwrap().unwrap().head_rev;
    assert_eq!(head_del_settled, head_after_del, "trash move inside server root must not trigger extra revisions");

    let idle = a.sync_once().await.unwrap();
    assert_eq!(idle.uploaded_files, 0);
    assert_eq!(idle.downloaded_files, 0);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn external_smb_changes_push_via_long_poll_to_online_client() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("pc-a");
    let local_root = temp.path().join("pc-a-root");
    let data_dir = temp.path().join("pc-a-data");
    fs::create_dir_all(&local_root).unwrap();
    let mut client = ClientEngine::new(ClientEngineConfig {
        data_dir: data_dir.clone(),
        local_root: local_root.clone(),
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token_a.clone(),
        space_name: "docs".into(),
        device_name: "pc-a".into(),
        poll_interval_ms: 50,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 2_000,
    }).unwrap();

    // Establish baseline session once, then run continuous long-poll loop.
    client.sync_once().await.unwrap();
    let (stop, rx) = watch::channel(false);
    let handle = tokio::spawn(async move {
        client.run_loop(rx).await.unwrap();
        client
    });

    // 1. External create directly in server directory (like SMB write).
    tokio::time::sleep(Duration::from_millis(300)).await;
    fs::create_dir_all(server.sync_root.join("nas")).unwrap();
    fs::write(server.sync_root.join("nas/from-nas.txt"), b"written via smb").unwrap();
    let start = Instant::now();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs::read(local_root.join("nas/from-nas.txt")).ok().as_deref() != Some(b"written via smb") {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }).await.expect("external server create must push to online client promptly");
    assert!(start.elapsed() < Duration::from_secs(3), "push latency was {:?}", start.elapsed());

    // 2. External modify.
    fs::write(server.sync_root.join("nas/from-nas.txt"), b"second version via smb").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs::read(local_root.join("nas/from-nas.txt")).ok().as_deref() != Some(b"second version via smb") {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }).await.expect("external server modify must push to online client");

    // 3. Client local change while loop is blocked on long-poll still uploads within window.
    fs::write(local_root.join("local-made.txt"), b"client local change").unwrap();
    tokio::time::timeout(Duration::from_secs(6), async {
        while fs::read(server.sync_root.join("local-made.txt")).ok().as_deref() != Some(b"client local change") {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("local client change must upload within long-poll cap");

    // 4. External delete on server removes clean local copy.
    fs::remove_file(server.sync_root.join("nas/from-nas.txt")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while local_root.join("nas/from-nas.txt").exists() {
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }).await.expect("external server delete must propagate to clean client file");

    let _ = stop.send(true);
    let mut client = handle.await.unwrap();
    // Settle pending local outbox/cursors once more after loop stop.
    let _ = client.sync_once().await;
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_file_block_delta_and_cross_path_instant_upload() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let mut client = make_client(&temp, "pc-a", &server, &token);
    let root = temp.path().join("pc-a-root");

    let leaf_count = 20u64;
    let total = leaf_count * LEAF_SIZE;
    let mut data = vec![0u8; total as usize];
    for i in 0..leaf_count {
        let start = (i * LEAF_SIZE) as usize;
        let byte = (i * 37 % 240 + 5) as u8;
        for b in &mut data[start..start + LEAF_SIZE as usize] {
            *b = byte;
        }
    }
    let big_path = root.join("big.bin");
    fs::write(&big_path, &data).unwrap();

    let first = client.sync_once().await.unwrap();
    assert_eq!(first.uploaded_files, 1);
    assert_eq!(first.bytes_uploaded, total, "initial upload without basis sends all bytes");
    assert_eq!(first.reused_bytes, 0);

    // Modify exactly two 1 MiB leaves on client A.
    let l2 = (2 * LEAF_SIZE) as usize;
    let l10 = (10 * LEAF_SIZE) as usize;
    for b in &mut data[l2..l2 + LEAF_SIZE as usize] { *b = 231; }
    for b in &mut data[l10..l10 + LEAF_SIZE as usize] { *b = 217; }
    fs::write(&big_path, &data).unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(10);
    fs::File::open(&big_path).unwrap().set_times(std::fs::FileTimes::new().set_modified(later)).unwrap();

    let delta = client.sync_once().await.unwrap();
    assert_eq!(delta.uploaded_files, 1, "{delta:?}");
    assert_eq!(delta.bytes_uploaded, 2 * LEAF_SIZE, "only two changed 1 MiB blocks should cross network: {delta:?}");
    assert_eq!(delta.reused_bytes, total - 2 * LEAF_SIZE);
    assert_eq!(fs::read(server.sync_root.join("big.bin")).unwrap(), data, "server file must have verified merged blocks");

    // Put identical content at another path: whole-file dedup ("instant upload") sends zero network bytes.
    fs::create_dir_all(root.join("copies")).unwrap();
    fs::write(root.join("copies/big-copy.bin"), &data).unwrap();
    let instant = client.sync_once().await.unwrap();
    assert_eq!(instant.uploaded_files, 1, "{instant:?}");
    assert_eq!(instant.bytes_uploaded, 0, "identical content already on server must need zero network bytes: {instant:?}");
    assert_eq!(instant.reused_bytes, total);
    assert_eq!(fs::read(server.sync_root.join("copies/big-copy.bin")).unwrap(), data);

    // Same content at another path on second client also instant-uploads with zero network bytes.
    let token_b = server.issue_token("pc-b");
    let mut b = make_client(&temp, "pc-b", &server, &token_b);
    b.sync_once().await.unwrap();
    let b_root = temp.path().join("pc-b-root");
    fs::create_dir_all(b_root.join("copy2")).unwrap();
    fs::write(b_root.join("copy2/from-b.bin"), &data).unwrap();
    let cross_client = b.sync_once().await.unwrap();
    assert_eq!(cross_client.bytes_uploaded, 0, "{cross_client:?}");
    assert_eq!(fs::read(server.sync_root.join("copy2/from-b.bin")).unwrap(), data);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn same_batch_duplicate_content_paths_and_multi_stream_transfer() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("multi-a");
    let mut a = make_client(&temp, "multi-a", &server, &token_a);
    let a_root = temp.path().join("multi-a-root");

    // Three different paths with identical brand-new content in ONE batch.
    let shared: Vec<u8> = (0..(2 * 1024 * 1024 + 99)).map(|i| (i % 239) as u8).collect();
    for p in ["dup/a.bin", "dup/sub/b.bin", "c.bin"] {
        let full = a_root.join(p);
        fs::create_dir_all(full.parent().unwrap()).unwrap();
        fs::write(full, &shared).unwrap();
    }
    let first = a.sync_once().await.unwrap();
    assert_eq!(first.uploaded_files, 3, "{first:?}");
    for p in ["dup/a.bin", "dup/sub/b.bin", "c.bin"] {
        assert_eq!(fs::read(server.sync_root.join(p)).unwrap(), shared);
    }

    // Add 16 distinct files to exercise multi-stream parallel upload and download.
    let mut expected_files = tree_files(&server.sync_root);
    let mut expected_bytes = 0u64;
    for idx in 0..16 {
        let size = if idx % 3 == 0 { 2 * 1024 * 1024 + idx * 37 } else { 64 * 1024 + idx * 101 };
        let bytes: Vec<u8> = (0..size).map(|i| ((i + idx * 17) % 251) as u8).collect();
        expected_bytes += size as u64;
        let rel = format!("parallel/f-{idx:02}.dat");
        fs::create_dir_all(a_root.join("parallel")).unwrap();
        fs::write(a_root.join(&rel), &bytes).unwrap();
        expected_files.insert(rel, bytes);
    }
    let up = a.sync_once().await.unwrap();
    assert_eq!(up.uploaded_files, 16, "{up:?}");
    // Small files now travel as zstd packs, so the wire total is at most the raw
    // total; the 2 MiB files are too large to pack and still count in full.
    let packable_bytes: u64 = expected_files.values().filter(|b| b.len() as u64 <= hoping_sync_proto::SMALL_PACK_MAX_FILE).map(|b| b.len() as u64).sum();
    assert!(
        up.bytes_uploaded <= expected_bytes && up.bytes_uploaded >= expected_bytes - packable_bytes,
        "uploaded bytes must be bounded by raw size, got {} (raw {}, packable {}): {up:?}",
        up.bytes_uploaded, expected_bytes, packable_bytes
    );
    for (rel, bytes) in &expected_files {
        assert_eq!(&fs::read(server.sync_root.join(rel)).unwrap(), bytes);
    }

    // Second client pulls all distinct files via multi-stream downloads.
    let token_b = server.issue_token("multi-b");
    let mut b = make_client(&temp, "multi-b", &server, &token_b);
    let down = b.sync_once().await.unwrap();
    assert_eq!(down.downloaded_files, expected_files.len(), "{down:?}");
    assert_eq!(tree_files(&temp.path().join("multi-b-root")), expected_files);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn local_watcher_interrupts_long_long_poll_for_fast_local_upload() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("local-wake");
    let local_root = temp.path().join("wake-root");
    fs::create_dir_all(&local_root).unwrap();
    let mut client = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("wake-data"),
        local_root: local_root.clone(),
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token.clone(),
        space_name: "docs".into(),
        device_name: "wake-pc".into(),
        poll_interval_ms: 50,
        long_poll_ms: 15_000, // Without local watcher wakeup this would block ~15s.
        transfer_streams: 4,
        download_limit_kbps: 0,
    }).unwrap();
    client.sync_once().await.unwrap();

    let (stop, rx) = watch::channel(false);
    let handle = tokio::spawn(async move { client.run_loop(rx).await.unwrap() });
    tokio::time::sleep(Duration::from_millis(700)).await; // Let loop enter idle long-poll.

    let t0 = Instant::now();
    fs::write(local_root.join("instant-local.txt"), b"instant local upload via watcher").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs::read(server.sync_root.join("instant-local.txt")).ok().as_deref() != Some(b"instant local upload via watcher") {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }).await.expect("local watcher must interrupt 15s long-poll and upload within 5s");
    let elapsed_ms = t0.elapsed().as_millis();
    assert!(elapsed_ms < 4000, "local upload took {elapsed_ms}ms; expected well under long-poll cap");

    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle).await.unwrap().unwrap();
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_files_does_not_wake_local_watcher_but_writing_does() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("read-no-wake");
    let local_root = temp.path().join("read-root");
    fs::create_dir_all(local_root.join("sub")).unwrap();
    fs::write(local_root.join("sub/seed.txt"), b"seed content").unwrap();
    let mut client = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("read-data"),
        local_root: local_root.clone(),
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token,
        space_name: "docs".into(),
        device_name: "read-pc".into(),
        poll_interval_ms: 50,
        long_poll_ms: 15_000,
        transfer_streams: 4,
        download_limit_kbps: 0,
    }).unwrap();

    let (stop, rx) = watch::channel(false);
    let rounds = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = rounds.clone();
    let handle = tokio::spawn(async move {
        client.run_loop_with(rx, move |res| {
            assert!(res.is_ok(), "round failed: {res:?}");
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }).await.unwrap();
    });

    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(rounds.load(std::sync::atomic::Ordering::Relaxed), 1);

    let root_for_reader = local_root.clone();
    let reader = std::thread::spawn(move || {
        for _ in 0..15 {
            let _ = fs::read(root_for_reader.join("sub/seed.txt"));
            for entry in fs::read_dir(root_for_reader.join("sub")).unwrap() {
                let _ = fs::read(entry.unwrap().path());
            }
            std::thread::sleep(Duration::from_millis(80));
        }
    });
    reader.join().unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(rounds.load(std::sync::atomic::Ordering::Relaxed), 1, "pure reads must not trigger sync rounds or reconnects");

    fs::write(local_root.join("written.txt"), b"real write wakes long-poll").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while fs::read(server.sync_root.join("written.txt")).ok().as_deref() != Some(b"real write wakes long-poll") {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }).await.expect("real write must still wake long-poll and upload");

    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(5), handle).await.unwrap().unwrap();
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_policy_change_takes_effect_on_running_server_without_restart() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(false).await; // initially protect deletion
    let token_a = server.issue_token("pa");
    let token_b = server.issue_token("pb");
    let mut a = make_client(&temp, "pa", &server, &token_a);
    let mut b = make_client(&temp, "pb", &server, &token_b);
    let ra = temp.path().join("pa-root");
    let rb = temp.path().join("pb-root");
    fs::write(ra.join("shared.txt"), b"keep version").unwrap();
    a.sync_once().await.unwrap();
    b.sync_once().await.unwrap();

    // Under protect policy, deleting locally is restored from server.
    fs::remove_file(ra.join("shared.txt")).unwrap();
    a.sync_once().await.unwrap();
    assert!(ra.join("shared.txt").is_file(), "protected delete restores local file");
    assert!(server.sync_root.join("shared.txt").is_file());

    // Update policy via a SEPARATE SQLite connection while server is running (same as CLI process).
    let db_file = server.data_dir.join("server.sqlite3");
    {
        let mut external_store = hoping_sync_core::store::ServerStore::open(&db_file, false).unwrap();
        let updated = external_store.set_delete_propagation(1, true).unwrap();
        assert!(updated.delete_propagation);
    }

    // Next sync uses new propagate policy on the running server without restart.
    fs::remove_file(ra.join("shared.txt")).unwrap();
    a.sync_once().await.unwrap();
    assert!(!server.sync_root.join("shared.txt").exists(), "propagate policy now removes live server file to trash");
    b.sync_once().await.unwrap();
    assert!(!rb.join("shared.txt").exists(), "other clean client receives propagated deletion");
    assert!(server.sync_root.join(".hoping-sync-trash").exists(), "deleted file kept in trash, not permanently erased");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_clients_uploading_identical_content_do_not_clobber_shared_sessions() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("pc-a");
    let token_b = server.issue_token("pc-b");
    let mut a = make_client(&temp, "pc-a", &server, &token_a);
    let mut b = make_client(&temp, "pc-b", &server, &token_b);
    let ra_root = temp.path().join("pc-a-root");
    let rb_root = temp.path().join("pc-b-root");

    // Large non-dedup-able identical file uploaded by two distinct clients concurrently.
    let size = 5 * LEAF_SIZE as usize + 54321;
    let data: Vec<u8> = (0..size).map(|i| ((i * 17 + 3) % 251) as u8).collect();
    fs::create_dir_all(ra_root.join("shared")).unwrap();
    fs::create_dir_all(rb_root.join("shared")).unwrap();
    fs::write(ra_root.join("shared/same.bin"), &data).unwrap();
    fs::write(rb_root.join("shared/same.bin"), &data).unwrap();

    let (ra, rb) = tokio::join!(a.sync_once(), b.sync_once());
    ra.unwrap();
    rb.unwrap();
    assert_eq!(fs::read(server.sync_root.join("shared/same.bin")).unwrap(), data);
    assert_eq!(fs::read(ra_root.join("shared/same.bin")).unwrap(), data);
    assert_eq!(fs::read(rb_root.join("shared/same.bin")).unwrap(), data);

    let server_files = tree_files(&server.sync_root);
    assert!(!server_files.keys().any(|k| k.contains("冲突")), "identical content must never create conflict copies: {server_files:?}");

    // Also verify cross-path instant upload from B and subsequent delta edit with cache reuse.
    let b_instant = b.sync_once().await.unwrap();
    assert_eq!(b_instant.bytes_uploaded, 0, "already-converged second sync uploads nothing");
    fs::create_dir_all(rb_root.join("copies")).unwrap();
    fs::write(rb_root.join("copies/clone-of-same.bin"), &data).unwrap();
    let b_copy = b.sync_once().await.unwrap();
    assert_eq!(b_copy.bytes_uploaded, 0);
    assert_eq!(b_copy.reused_bytes, size as u64);
    assert_eq!(fs::read(server.sync_root.join("copies/clone-of-same.bin")).unwrap(), data);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_files_travel_as_one_compressed_pack_and_match_byte_for_byte() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let mut client = make_client(&temp, "pc-pack", &server, &token);
    let root = temp.path().join("pc-pack-root");

    // Highly compressible text files: several packs' worth, all under the per-file limit.
    let mut expected = BTreeMap::new();
    let mut raw_total = 0usize;
    for i in 0..40 {
        let body = format!("small file {i:03}\n").repeat(2000);
        let bytes = body.into_bytes();
        raw_total += bytes.len();
        let rel = format!("pack/dir-{:02}/f-{i:03}.txt", i % 5);
        fs::create_dir_all(root.join(&rel).parent().unwrap()).unwrap();
        fs::write(root.join(&rel), &bytes).unwrap();
        expected.insert(rel, bytes);
    }

    let report = client.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 40, "{report:?}");
    for (rel, bytes) in &expected {
        assert_eq!(&fs::read(server.sync_root.join(rel)).unwrap(), bytes, "content mismatch for {rel}");
    }
    // The whole batch fit in one or two packs; compression must have cut the wire size
    // well below the raw size, proving the pack path (not per-file chunks) was used.
    assert!(
        report.bytes_uploaded < raw_total as u64 / 4,
        "expected compressed upload far below raw size, raw={raw_total} uploaded={} : {report:?}",
        report.bytes_uploaded
    );

    // Re-syncing an unchanged tree uploads nothing.
    let idle = client.sync_once().await.unwrap();
    assert_eq!(idle.bytes_uploaded, 0, "{idle:?}");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_without_small_pack_capability_receives_plain_chunks() {
    let temp = tempdir().unwrap();
    // A server that announces no capability bits, like the previous protocol release.
    let server = TestServer::start_with_caps(temp.path(), true, 0).await;
    let token = server.issue_token("pc-legacy");

    let mut client = make_client(&temp, "pc-legacy", &server, &token);
    let root = temp.path().join("pc-legacy-root");
    let bytes = "legacy path content\n".repeat(500).into_bytes();
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("legacy.txt"), &bytes).unwrap();

    let report = client.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 1, "{report:?}");
    assert_eq!(report.bytes_uploaded, bytes.len() as u64, "no compression without the capability bit: {report:?}");
    assert_eq!(fs::read(server.sync_root.join("legacy.txt")).unwrap(), bytes);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incremental_events_paginate_over_50000_span_without_snapshot() {
    use hoping_sync_core::store::{EntryValue, PlannedKind, PlannedOp, EVENT_UPSERT_FILE, KIND_FILE};
    let temp = tempdir().unwrap();
    let server = TestServer::start_in(temp.path(), true).await;
    let mut client = make_client(&temp, "receiver", &server, &server.issue_token("receiver"));
    assert_eq!(client.sync_once().await.unwrap().last_server_rev, 0);
    let path = "many-revisions.txt";
    let body = b"latest";
    let previous = content_hash_of(b"before");
    let latest = content_hash_of(body);
    let planned: Vec<_> = (1..=50_001).map(|rev| PlannedOp {
        op_id: format!("edit-{rev}"), request_path: path.into(), path: path.into(),
        expected_entry_rev: (rev > 1).then_some(rev - 1),
        kind: PlannedKind::PutEntry {
            value: EntryValue {
                kind: KIND_FILE, size: body.len() as u64, mtime_ns: 1_700_000_000_000_000_000,
                hash: Some(if rev == 50_001 { latest } else { previous }),
            },
            event_kind: EVENT_UPSERT_FILE,
        },
    }).collect();
    {
        let mut store = server.runtime.store();
        fs::write(server.sync_root.join(path), body).unwrap();
        let outcome = store.commit_planned(1, "writer", 1, &planned).unwrap();
        assert_eq!(outcome.head_rev, 50_001);
    }
    drop(planned);
    let report = client.sync_once().await.unwrap();
    assert_eq!(report.last_server_rev, 50_001);
    assert_eq!(report.downloaded_files, 1);
    assert_eq!(fs::read(temp.path().join("receiver-root").join(path)).unwrap(), body);
    assert_eq!(client.sync_once().await.unwrap().downloaded_files, 0);
    server.stop().await;
}

/// A client that was offline while the server pruned its change log must not
/// silently miss those changes: its cursor falls below the oldest retained
/// event, so the server answers with a snapshot and the client converges.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn offline_client_resyncs_via_snapshot_after_change_log_was_pruned() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("prune-a");
    let token_b = server.issue_token("prune-b");
    let mut a = make_client(&temp, "prune-a", &server, &token_a);
    let mut b = make_client(&temp, "prune-b", &server, &token_b);
    let a_root = temp.path().join("prune-a-root");
    let b_root = temp.path().join("prune-b-root");
    fs::create_dir_all(a_root.join("keep")).unwrap();

    // Both clients start in step.
    for i in 0..12 {
        let body = format!("initial {i}\n").repeat(40).into_bytes();
        fs::write(a_root.join(format!("keep/f-{i:02}.txt")), &body).unwrap();
    }
    converge(&mut a, &mut b).await;
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    // Client B goes offline. A rewrites, adds and deletes files; only A syncs.
    for i in 0..12 {
        let body = format!("rewritten by A {i}\n").repeat(60).into_bytes();
        fs::write(a_root.join(format!("keep/f-{i:02}.txt")), &body).unwrap();
        fs::write(a_root.join(format!("added-{i:02}.txt")), &body).unwrap();
    }
    for i in 0..6 {
        fs::remove_file(a_root.join(format!("keep/f-{i:02}.txt"))).unwrap();
    }
    for _ in 0..4 {
        a.sync_once().await.unwrap();
    }
    let expected = tree_files(&a_root);
    assert_eq!(expected.len(), 18);
    // B has not seen any of it yet.
    assert_eq!(tree_files(&b_root).len(), 12);

    // Age every recorded change beyond the retention window, then prune.
    let stats = server.runtime.retention_stats().unwrap();
    assert!(stats.change_events > 0);
    server.runtime.age_all_changes_for_test().unwrap();
    server.runtime.run_retention_pass().unwrap();
    let after_prune = server.runtime.retention_stats().unwrap();
    assert_eq!(after_prune.change_events, 0, "all aged events should have been pruned: {after_prune:?}");
    assert!(after_prune.min_change_rev > 0, "boundary must have moved past the pruned events");
    assert!(after_prune.min_change_rev <= after_prune.head_rev, "boundary must not pass the head");

    // B reconnects behind the boundary and must end up identical to A.
    for _ in 0..6 {
        b.sync_once().await.unwrap();
    }
    let after = tree_files(&b_root);
    let after_paths: Vec<&String> = after.keys().collect();
    assert_eq!(after.len(), expected.len(), "B must have {} files, has {}: {:?}", expected.len(), after.len(), after_paths);
    assert_eq!(after, expected, "B must converge to A's tree after the pruned changes");

    // A stays on the incremental path: nothing new for it, no files touched.
    let ra = a.sync_once().await.unwrap();
    assert_eq!(ra.downloaded_files, 0, "{ra:?}");
    assert_eq!(tree_files(&a_root), expected);

    let space = server.runtime.store().list_spaces().unwrap()[0].id;
    let recreated = "keep/f-00.txt";
    // 删除在服务端只留下墓碑行，墓碑会不会被保留期回收取决于它落库与老化清理的先后，
    // 因此这里断言该路径已不再存活，而不是要求墓碑行一定被清掉。
    let live_paths: Vec<String> = server.runtime.store().entries_for_space(space, false).unwrap()
        .into_iter().map(|entry| entry.path).collect();
    assert!(!live_paths.iter().any(|path| path == recreated), "deleted path must not stay live on the server: {live_paths:?}");
    fs::write(a_root.join(recreated), b"recreated after pruning").unwrap();
    let added = a.sync_once().await.unwrap();
    assert_eq!(added.uploaded_files, 1);
    assert_eq!(added.last_server_rev, ra.last_server_rev + 1);
    let received = b.sync_once().await.unwrap();
    assert_eq!(received.downloaded_files, 1);
    assert_eq!(fs::read(b_root.join(recreated)).unwrap(), b"recreated after pruning");

    server.stop().await;
}

fn content_hash_of(bytes: &[u8]) -> hoping_sync_core::hash::Digest {
    let mut h = ContentHasher::new(bytes.len() as u64);
    h.update(bytes).unwrap();
    h.finalize().unwrap()
}

fn staged_ranged_file_for(root: &Path, rel_path: &str, hash: &hoping_sync_core::hash::Digest) -> PathBuf {
    let path_tag = hex_digest(blake3::hash(rel_path.as_bytes()).as_bytes());
    root.join(".hoping-sync-stage")
        .join(format!("dl-ranged-{}-{}.part", &path_tag[..12], hex_digest(&hash[..16])))
}

fn leaves_hex(bytes: &[u8]) -> Vec<String> {
    bytes.chunks(LEAF_SIZE as usize).map(|c| hex_digest(&leaf_hash(c))).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_file_downloads_reuse_verified_manifest_ranges_and_redownload_corrupt_ones() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("dl-src");
    let token_b = server.issue_token("dl-dst");
    let mut a = make_client(&temp, "dl-src", &server, &token_a);
    let mut b = make_client(&temp, "dl-dst", &server, &token_b);

    // 2 full 32 MiB ranges plus a tail: exercises multi-range splitting and tails.
    let mb = 1024 * 1024;
    let r0 = 32 * mb as u64;
    let len = 2 * 32 * mb + 123_457;
    let mut data = vec![0u8; len];
    for (i, chunk) in data.chunks_mut(65_536).enumerate() {
        for (j, byte) in chunk.iter_mut().enumerate() {
            *byte = ((i.wrapping_mul(31) ^ j.wrapping_mul(7)) & 0xff) as u8;
        }
    }
    let a_root = temp.path().join("dl-src-root");
    fs::create_dir_all(&a_root).unwrap();
    fs::write(a_root.join("big-range.bin"), &data).unwrap();
    a.sync_once().await.unwrap();

    let b_root = temp.path().join("dl-dst-root");
    fs::create_dir_all(&b_root).unwrap();
    let hash = content_hash_of(&data);
    let part = staged_ranged_file_for(&b_root, "big-range.bin", &hash);
    fs::create_dir_all(part.parent().unwrap()).unwrap();

    // Simulate a previous interrupted run: ranges 0 and 1 are recorded in the
    // manifest, but range 1's bytes on disk were corrupted afterwards.
    fs::write(&part, &data).unwrap();
    {
        use std::io::{Seek, SeekFrom, Write as _};
        let mut f = fs::OpenOptions::new().write(true).open(&part).unwrap();
        f.seek(SeekFrom::Start(r0 + 4096)).unwrap();
        f.write_all(&[0xde, 0xad, 0xbe, 0xef]).unwrap();
    }
    let manifest_path = PathBuf::from(format!("{}.ranges.json", part.display()));
    let manifest = serde_json::json!({
        format!("0-{r0}"): leaves_hex(&data[..r0 as usize]),
        format!("{r0}-{}", 2 * r0): leaves_hex(&data[r0 as usize..(2 * r0) as usize]),
    });
    fs::write(&manifest_path, serde_json::to_string(&manifest).unwrap()).unwrap();

    let report = b.sync_once().await.unwrap();
    assert_eq!(report.downloaded_files, 1, "{report:?}");
    // Only range 0's disk hashes still match its manifest entry; the corrupt
    // range 1 and the missing tail range travel over the network.
    assert_eq!(report.bytes_downloaded, (len as u64) - r0, "verified range 0 must not be re-downloaded: {report:?}");
    assert_eq!(fs::read(b_root.join("big-range.bin")).unwrap(), data);
    assert!(!part.exists(), "staged file should be renamed into place");
    assert!(!manifest_path.exists(), "manifest should be removed after success");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_download_resumes_only_missing_ranges_across_rounds_after_connection_drop() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token_a = server.issue_token("cut-src");
    let token_b = server.issue_token("cut-dst");
    let mut a = make_client(&temp, "cut-src", &server, &token_a);

    let mb = 1024 * 1024;
    let r0 = 32 * mb as u64;
    let len = 3 * 32 * mb; // three exact 32 MiB ranges
    let mut data = vec![0u8; len];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = (((i / 997) ^ i) & 0xff) as u8;
    }
    let a_root = temp.path().join("cut-src-root");
    fs::create_dir_all(&a_root).unwrap();
    fs::write(a_root.join("big-range.bin"), &data).unwrap();
    a.sync_once().await.unwrap();

    let active = Arc::new(AtomicBool::new(true));
    let proxy = spawn_cut_proxy(server.addr, 40 * mb as u64, 8 * mb as u64, None, active.clone()).await;
    let proxy_addr = proxy.addr;
    let b_root = temp.path().join("cut-dst-root");
    let b_data = temp.path().join("cut-dst-data");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: b_data,
        local_root: b_root.clone(),
        server_addr: proxy_addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token_b,
        space_name: "docs".into(),
        device_name: "cut-dst".into(),
        poll_interval_ms: 100,
        transfer_streams: 1,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    })
    .unwrap();

    let first = b.sync_once().await;
    assert!(first.is_err(), "round 1 should fail when the proxy cuts mid-download: {first:?}");
    assert!(proxy.cuts_done.load(Ordering::SeqCst) >= 4);
    active.store(false, Ordering::SeqCst);
    assert!(!b_root.join("big-range.bin").exists(), "failed round must not place a partial file into the sync root");

    let hash = content_hash_of(&data);
    let part = staged_ranged_file_for(&b_root, "big-range.bin", &hash);
    let manifest_path = PathBuf::from(format!("{}.ranges.json", part.display()));
    assert!(part.exists(), "staged partial file must survive for resume");
    let saved: serde_json::Value = serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
    assert!(saved.get(format!("0-{r0}")).is_some(), "completed range 0 must be in manifest: {saved}");
    assert_eq!(saved.as_object().unwrap().len(), 1, "range 1 was cut mid-flight and must not be recorded: {saved}");

    // Round 2: same client reconnects through the proxy (now forwarding normally).
    let second = b.sync_once().await.expect("round 2 resume should succeed");
    assert_eq!(second.downloaded_files, 1, "{second:?}");
    assert_eq!(second.bytes_downloaded, len as u64 - r0, "resumed download must only fetch the missing ranges: {second:?}");
    assert_eq!(fs::read(b_root.join("big-range.bin")).unwrap(), data);
    assert!(!part.exists(), "staged file renamed into place after resume");
    assert!(!manifest_path.exists(), "manifest removed after resume");

    proxy.handle.abort();
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_range_download_survives_mid_round_connection_drops() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "h-src", &server, &server.issue_token("h-src"));

    let mb = 1024 * 1024;
    let len = 4 * 32 * mb; // four 32 MiB ranges -> exactly one range per stream at 4 streams
    let mut data = vec![0u8; len];
    for (i, byte) in data.iter_mut().enumerate() {
        *byte = ((i % 251) ^ (i >> 11)) as u8;
    }
    let a_root = temp.path().join("h-src-root");
    fs::create_dir_all(&a_root).unwrap();
    fs::write(a_root.join("multi-range.bin"), &data).unwrap();
    a.sync_once().await.unwrap();

    let proxy = spawn_small_cut_proxy(server.addr, 16 * mb as u64, Some(3), Arc::new(AtomicBool::new(true))).await;
    let proxy_addr = proxy.addr;
    let b_root = temp.path().join("h-dst-root");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("h-dst-data"),
        local_root: b_root.clone(),
        server_addr: proxy_addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("h-dst"),
        space_name: "docs".into(),
        device_name: "h-dst".into(),
        poll_interval_ms: 100,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    })
    .unwrap();

    let first = tokio::time::timeout(Duration::from_secs(45), b.sync_once()).await.unwrap().unwrap();
    assert_eq!(proxy.cuts_done.load(Ordering::SeqCst), 3);
    assert_eq!(first.downloaded_files, 1);
    assert_eq!(first.bytes_downloaded, len as u64);
    assert_eq!(fs::read(b_root.join("multi-range.bin")).unwrap(), data);
    assert_eq!(b.sync_once().await.unwrap().downloaded_files, 0);
    proxy.handle.abort();
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_multi_range_requests_match_indices_and_offsets() {
    let temp = tempdir().unwrap();
    let server = TestServer::start_in(temp.path(), true).await;
    let mut sender = make_client(&temp, "sender", &server, &server.issue_token("sender"));
    let mut receiver = make_client_with_streams(&temp, "receiver", &server, &server.issue_token("receiver"), 1);
    let mut file = fs::File::create(temp.path().join("sender-root/pipeline.bin")).unwrap();
    let mut block = vec![0; LEAF_SIZE as usize];
    let mut expected = blake3::Hasher::new();
    for index in 0..=255u8 {
        block.fill(index);
        file.write_all(&block).unwrap();
        expected.update(&block);
    }
    file.write_all(&[42; 777]).unwrap();
    expected.update(&[42; 777]);
    drop(file);
    sender.sync_once().await.unwrap();
    let report = receiver.sync_once().await.unwrap();
    assert_eq!(report.bytes_downloaded, 256 * LEAF_SIZE + 777);
    let mut actual = blake3::Hasher::new();
    actual.update_reader(fs::File::open(temp.path().join("receiver-root/pipeline.bin")).unwrap()).unwrap();
    assert_eq!(actual.finalize(), expected.finalize());
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_range_files_download_and_converge_across_clients() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "m-a", &server, &server.issue_token("m-a"));
    let mut b = make_client(&temp, "m-b", &server, &server.issue_token("m-b"));
    let mut c = make_client(&temp, "m-c", &server, &server.issue_token("m-c"));
    let a_root = temp.path().join("m-a-root");
    fs::create_dir_all(&a_root).unwrap();
    let sizes = [40 * 1024 * 1024 + 999usize, 70 * 1024 * 1024 + 17, 1024 * 1024, 0];
    for (i, size) in sizes.iter().enumerate() {
        let body: Vec<u8> = (0..*size).map(|b| ((b * (i + 3) + i * 17) % 251) as u8).collect();
        fs::write(a_root.join(format!("f{i}.bin")), body).unwrap();
    }
    a.sync_once().await.unwrap();
    for client in [&mut b, &mut c] {
        let r = client.sync_once().await.unwrap();
        assert_eq!(r.downloaded_files, 4, "{r:?}");
    }
    let expected = tree_files(&a_root);
    assert_eq!(tree_files(&temp.path().join("m-b-root")), expected);
    assert_eq!(tree_files(&temp.path().join("m-c-root")), expected);

    // Change one range of a large file: the unchanged ranges are reused locally.
    let mut f1 = fs::read(a_root.join("f1.bin")).unwrap();
    f1[40 * 1024 * 1024 + 200] ^= 0x7f;
    fs::write(a_root.join("f1.bin"), &f1).unwrap();
    a.sync_once().await.unwrap();
    let rb = b.sync_once().await.unwrap();
    assert_eq!(rb.downloaded_files, 1, "{rb:?}");
    assert_eq!(tree_files(&temp.path().join("m-b-root")), tree_files(&a_root));

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_download_falls_back_to_whole_file_when_server_lacks_capability() {
    let temp = tempdir().unwrap();
    // Only CAP_ZSTD_SMALL advertised, CAP_RANGE_DOWNLOAD withheld (older server).
    let server = TestServer::start_with_caps(temp.path(), true, CAP_ZSTD_SMALL).await;
    let mut a = make_client(&temp, "lg-a", &server, &server.issue_token("lg-a"));
    let mut b = make_client(&temp, "lg-b", &server, &server.issue_token("lg-b"));
    let a_root = temp.path().join("lg-a-root");
    let body: Vec<u8> = (0..(3 * 1024 * 1024 + 5)).map(|i| (i % 253) as u8).collect();
    fs::write(a_root.join("legacy-dl.bin"), &body).unwrap();
    a.sync_once().await.unwrap();

    let r = b.sync_once().await.unwrap();
    assert_eq!(r.downloaded_files, 1, "{r:?}");
    assert_eq!(r.bytes_downloaded, body.len() as u64);
    assert_eq!(fs::read(temp.path().join("lg-b-root/legacy-dl.bin")).unwrap(), body);

    server.stop().await;
}

/// A file whose name the protocol cannot represent must not block the other
/// files of the same directory: the server rejects such a path, and used to
/// fail the WHOLE batch, so nothing in the folder ever reached the server.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unrepresentable_file_name_does_not_block_the_rest_of_the_folder() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut client = make_client(&temp, "unp", &server, &server.issue_token("unp"));
    let root = temp.path().join("unp-root");
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("good.txt"), b"good").unwrap();
    fs::write(root.join("bad:name.txt"), b"bad").unwrap();
    fs::write(root.join("also-good.txt"), b"also good").unwrap();

    let r = client.sync_once().await.expect("round must not fail because of one bad name");
    assert_eq!(r.uploaded_files, 2, "the two valid files must upload: {r:?}");
    assert!(server.sync_root.join("good.txt").is_file());
    assert!(server.sync_root.join("also-good.txt").is_file());
    assert!(r.messages.iter().any(|m| m.contains("bad:name.txt")), "the skipped file must be reported: {r:?}");

    // A file added later must still get through.
    fs::write(root.join("later.txt"), b"later").unwrap();
    let r2 = client.sync_once().await.unwrap();
    assert_eq!(r2.uploaded_files, 1, "{r2:?}");
    assert!(server.sync_root.join("later.txt").is_file());
    server.stop().await;
}

/// A symlink in the sync root must not stop the other files from syncing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symlink_in_sync_root_does_not_block_other_files() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut client = make_client(&temp, "slk", &server, &server.issue_token("slk"));
    let root = temp.path().join("slk-root");
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("good.txt"), b"good").unwrap();
    std::os::unix::fs::symlink("good.txt", root.join("link.txt")).unwrap();

    let r = client.sync_once().await.expect("round must not fail because of a symlink");
    assert_eq!(r.uploaded_files, 1, "{r:?}");
    assert!(server.sync_root.join("good.txt").is_file());
    assert!(r.messages.iter().any(|m| m.contains("link.txt")), "the skipped symlink must be reported: {r:?}");
    server.stop().await;
}


/// A queued upload whose file vanished from disk must not fail the whole
/// batch: the queued entry can never succeed, so it has to be skipped and
/// dropped from the outbox instead of failing every single round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vanished_queued_file_does_not_block_the_round() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut client = make_client(&temp, "van", &server, &server.issue_token("van"));
    let root = temp.path().join("van-root");
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("stable.txt"), b"stable").unwrap();
    fs::write(root.join("vanishing.txt"), b"here for now").unwrap();

    // The file disappears while the round that queues it is still running.
    let target = root.join("vanishing.txt");
    let remover = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(20));
        let _ = fs::remove_file(&target);
    });

    // No round may fail because of the vanished file.
    for _ in 0..5 {
        match client.sync_once().await {
            Ok(_) => {}
            Err(err) => panic!("a vanished file must not fail the round: {err}"),
        }
    }
    remover.join().unwrap();

    assert!(server.sync_root.join("stable.txt").is_file(), "the stable file must upload");

    // Once the removal is observed, the file is gone for good: the server keeps
    // no copy, and no round keeps reporting it as pending.
    for _ in 0..3 {
        match client.sync_once().await {
            Ok(_) => {}
            Err(err) => panic!("a vanished file must not fail the round: {err}"),
        }
    }
    assert!(
        !server.sync_root.join("vanishing.txt").exists(),
        "a file removed from disk must not stay on the server"
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progress_callback_reports_pack_verify_and_download_phases() {
    use hoping_sync_client_engine::SyncProgress;
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("progress-device");
    let mut a = make_client(&temp, "pa", &server, &token);
    let mut b = make_client(&temp, "pb", &server, &token);

    let up_events: Arc<std::sync::Mutex<Vec<SyncProgress>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let down_events: Arc<std::sync::Mutex<Vec<SyncProgress>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let events = up_events.clone();
        a.set_progress_callback(Some(Arc::new(move |p| events.lock().unwrap().push(p))));
    }
    {
        let events = down_events.clone();
        b.set_progress_callback(Some(Arc::new(move |p| events.lock().unwrap().push(p))));
    }

    for i in 0..60 {
        let data: Vec<u8> = (0..8192u32).map(|j| (i as u32 * 37 + j * 13) as u8).collect();
        fs::write(temp.path().join("pa-root").join(format!("small-{i:03}.bin")), data).unwrap();
    }
    let report = a.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 60);
    {
        let up = up_events.lock().unwrap();
        let stages: Vec<&str> = up.iter().map(|p| p.stage.as_str()).collect();
        assert!(stages.contains(&"正在打包上传小文件"), "missing pack progress: {stages:?}");
        assert!(stages.contains(&"服务端正在核验上传批次"), "missing verify progress: {stages:?}");
        assert!(stages.contains(&"正在提交变更批次到服务端"), "missing commit progress: {stages:?}");
        assert!(up.iter().any(|p| p.stage == "服务端正在核验上传批次" && p.message().contains("本组")), "message should render detail");
    }

    let report_b = b.sync_once().await.unwrap();
    assert_eq!(report_b.downloaded_files, 60);
    {
        let down = down_events.lock().unwrap();
        let down_stages: Vec<&str> = down.iter().map(|p| p.stage.as_str()).collect();
        assert!(down_stages.contains(&"正在下载文件"), "missing download progress: {down_stages:?}");
    }
    server.stop().await;
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negotiated_transfers_reuse_downloads_and_finish_shared_uploads_once() {
    let temp = tempdir().unwrap();
    let server = TestServer::start_with_caps(temp.path(), true, hoping_sync_proto::SYNC_CAPABILITIES).await;
    let mut sender = make_client(&temp, "sender", &server, &server.issue_token("sender"));
    let mut receiver = make_client(&temp, "receiver", &server, &server.issue_token("receiver"));
    let source = temp.path().join("sender-root");
    let target = temp.path().join("receiver-root");
    for index in 0..96 {
        let content = format!("example.test document {index} ").repeat(1024);
        fs::write(source.join(format!("file-{index}.txt")), content).unwrap();
    }
    fs::write(source.join("empty"), []).unwrap();
    assert_eq!(sender.sync_once().await.unwrap().uploaded_files, 97);
    let packed = receiver.sync_once().await.unwrap();
    assert_eq!(packed.downloaded_files, 97);
    assert!(packed.bytes_downloaded < 128 * 1024);
    assert_eq!(tree_files(&source), tree_files(&target));

    let leaf = LEAF_SIZE as usize;
    let mut content = vec![17; 65 * leaf + 19];
    fs::write(source.join("large.bin"), &content).unwrap();
    let upload = sender.sync_once().await.unwrap();
    assert_eq!(upload.uploaded_files, 1);
    assert_eq!(upload.bytes_uploaded, content.len() as u64);
    assert_eq!(receiver.sync_once().await.unwrap().bytes_downloaded, content.len() as u64);
    content[7 * leaf..8 * leaf].fill(3);
    fs::write(source.join("large.bin"), &content).unwrap();
    assert_eq!(sender.sync_once().await.unwrap().bytes_uploaded, LEAF_SIZE);
    let delta = receiver.sync_once().await.unwrap();
    assert_eq!(delta.bytes_downloaded, LEAF_SIZE);
    assert_eq!(fs::read(target.join("large.bin")).unwrap(), content);
    fs::copy(source.join("large.bin"), source.join("copy.bin")).unwrap();
    assert_eq!(sender.sync_once().await.unwrap().bytes_uploaded, 0);
    let local = receiver.sync_once().await.unwrap();
    assert_eq!((local.downloaded_files, local.bytes_downloaded), (1, 0));
    fs::write(target.join("large.bin"), b"different").unwrap();
    assert_eq!(fs::read(target.join("copy.bin")).unwrap(), content);
    assert_eq!(sender.store().outbox_count().unwrap(), 0);
    server.stop().await;
}

struct SmallCutProxy {
    addr: std::net::SocketAddr,
    cuts_done: Arc<std::sync::atomic::AtomicUsize>,
    cut_connections: Arc<std::sync::Mutex<Vec<usize>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl SmallCutProxy {
    /// Indices of the accepted connections that were cut, in the order they were cut.
    /// Index 0 is the first connection the client opened, i.e. its main session.
    fn cut_connections(&self) -> Vec<usize> {
        self.cut_connections.lock().unwrap_or_else(|err| err.into_inner()).clone()
    }
}

/// Spawns a TCP forwarder that cuts server->client bytes after `cut_after_bytes`
/// on each connection. `max_total_cuts` bounds how many connections ever get cut
/// (testing in-round reconnect); `None` cuts every connection while `active` is
/// true (testing cross-round staged resume). Already-established connections
/// re-check `active` so flipping it off stops further cuts cleanly.
async fn spawn_small_cut_proxy(
    server_addr: std::net::SocketAddr,
    cut_after_bytes: u64,
    max_total_cuts: Option<usize>,
    active: Arc<std::sync::atomic::AtomicBool>,
) -> SmallCutProxy {
    spawn_cut_proxy(server_addr, cut_after_bytes, cut_after_bytes, max_total_cuts, active).await
}

async fn spawn_cut_proxy(
    server_addr: std::net::SocketAddr,
    first_cut: u64,
    later_cut: u64,
    max_total_cuts: Option<usize>,
    active: Arc<std::sync::atomic::AtomicBool>,
) -> SmallCutProxy {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cuts_done = Arc::new(AtomicUsize::new(0));
    let cuts_claimed = Arc::new(AtomicUsize::new(0));
    let cut_connections = Arc::new(std::sync::Mutex::new(Vec::new()));
    let next_connection = Arc::new(AtomicUsize::new(0));
    let proxy_cuts_done = Arc::clone(&cuts_done);
    let proxy_claimed = Arc::clone(&cuts_claimed);
    let proxy_active = Arc::clone(&active);
    let proxy_cut_connections = Arc::clone(&cut_connections);
    let proxy_next_connection = Arc::clone(&next_connection);
    let upstream_addr = server_addr.to_string();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((downstream, _)) = listener.accept().await else { break };
            let connection = proxy_next_connection.fetch_add(1, Ordering::SeqCst);
            let upstream_addr = upstream_addr.clone();
            let cuts_done = Arc::clone(&proxy_cuts_done);
            let cuts_claimed = Arc::clone(&proxy_claimed);
            let active = Arc::clone(&proxy_active);
            let cut_connections = Arc::clone(&proxy_cut_connections);
            tokio::spawn(async move {
                let cut_after_bytes = if cuts_done.load(Ordering::SeqCst) == 0 { first_cut } else { later_cut };
                let cut_this = if !active.load(Ordering::SeqCst) {
                    false
                } else if let Some(max) = max_total_cuts {
                    cuts_claimed.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                        (n < max).then(|| n + 1)
                    }).is_ok()
                } else {
                    true
                };
                let Ok(upstream) = tokio::net::TcpStream::connect(&upstream_addr).await else { return };
                let (mut cr, mut cw) = downstream.into_split();
                let (mut sr, mut sw) = upstream.into_split();
                let c2 = tokio::spawn(async move {
                    let mut sent = 0u64;
                    let mut buf = vec![0u8; 64 * 1024];
                    loop {
                        match sr.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if cw.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                                sent += n as u64;
                                if cut_this && active.load(Ordering::SeqCst) && sent >= cut_after_bytes {
                                    cuts_done.fetch_add(1, Ordering::SeqCst);
                                    cut_connections.lock().unwrap_or_else(|err| err.into_inner()).push(connection);
                                    let _ = cw.shutdown().await;
                                    break;
                                }
                            }
                        }
                    }
                });
                let c1 = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut cr, &mut sw).await;
                });
                let _ = c2.await;
                c1.abort();
            });
        }
    });
    SmallCutProxy { addr, cuts_done, cut_connections, handle }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_small_files_converge_with_streams_and_rate_limit() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "pl-a", &server, &server.issue_token("pl-a"));
    let a_root = temp.path().join("pl-a-root");
    for i in 0..290usize {
        let sub = a_root.join(format!("dir-{:02}", i % 11));
        fs::create_dir_all(&sub).unwrap();
        let size = (i % 9 + 1) * 3_333 + 17;
        let body: Vec<u8> = (0..size).map(|j| ((j * (i + 7) + i * 31) % 251) as u8).collect();
        fs::write(sub.join(format!("f-{i:04}.bin")), body).unwrap();
    }
    fs::write(a_root.join("zero.bin"), b"").unwrap();
    fs::write(a_root.join("mid-400k.bin"), vec![42u8; 400 * 1024]).unwrap();
    let r_up = a.sync_once().await.unwrap();
    assert_eq!(r_up.uploaded_files, 292, "{r_up:?}");

    let b_root = temp.path().join("pl-b-root");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("pl-b-data"),
        local_root: b_root.clone(),
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("pl-b"),
        space_name: "docs".into(),
        device_name: "pl-b".into(),
        poll_interval_ms: 100,
        transfer_streams: 3,
        download_limit_kbps: 200_000, // 200 Mbps: exercises limiter without slowing loopback
        long_poll_ms: 0,
    }).unwrap();
    let r_dl = b.sync_once().await.unwrap();
    assert_eq!(r_dl.downloaded_files, 292, "{r_dl:?}");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    // Single-stream branch over the same shared-queue/pipeline worker path.
    let c_root = temp.path().join("pl-c-root");
    fs::create_dir_all(&c_root).unwrap();
    let mut c = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("pl-c-data"),
        local_root: c_root.clone(),
        server_addr: server.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("pl-c"),
        space_name: "docs".into(),
        device_name: "pl-c".into(),
        poll_interval_ms: 100,
        transfer_streams: 1,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();
    let r_c = c.sync_once().await.unwrap();
    assert_eq!(r_c.downloaded_files, 292, "{r_c:?}");
    assert_eq!(tree_files(&c_root), tree_files(&a_root));

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_file_cuts_recover_in_round_and_leave_main_session_clean() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "sc-a", &server, &server.issue_token("sc-a"));
    let a_root = temp.path().join("sc-a-root");
    for i in 0..160usize {
        let size = 256 * 1024;
        let body: Vec<u8> = (0..size).map(|j| ((j * 131 + i * 17) % 251) as u8).collect();
        fs::create_dir_all(a_root.join(format!("d{:02}", i % 8))).unwrap();
        fs::write(a_root.join(format!("d{:02}/f-{i:04}.bin", i % 8)), body).unwrap();
    }
    a.sync_once().await.unwrap();

    // First four accepted TCP connections are the main session + three helper streams.
    // Snapshot metadata (~tens of KB) stays below the 1.5 MB cut threshold, so all four
    // get cut mid-download and must reconnect independently within round 1.
    let proxy = spawn_small_cut_proxy(server.addr, 1_500_000, Some(4), Arc::new(std::sync::atomic::AtomicBool::new(true))).await;
    let b_root = temp.path().join("sc-b-root");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("sc-b-data"),
        local_root: b_root.clone(),
        server_addr: proxy.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("sc-b"),
        space_name: "docs".into(),
        device_name: "sc-b".into(),
        poll_interval_ms: 100,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();

    let first = tokio::time::timeout(Duration::from_secs(45), b.sync_once())
        .await.expect("round 1 must not hang after cuts")
        .expect("round 1 recovers from connection cuts in-round");
    assert_eq!(first.downloaded_files, 160, "{first:?}");
    // 小文件下载走共享队列动态领取任务，各流实际搬运的载荷量随机器与调度时序变化，
    // 并非每条流都能累积到断流阈值；因此只断言确实发生过中途断流，轮内恢复由上面的
    // 断言与后续同会话 RPC 保证。
    let cuts = proxy.cuts_done.load(std::sync::atomic::Ordering::SeqCst);
    assert!(cuts >= 1, "at least one stream must have been cut mid-download: {cuts}");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    // Main session was cut during download and replaced: subsequent rounds on the
    // same engine session must keep issuing ClientBatch RPCs without frame desync.
    let second = b.sync_once().await.expect("replaced main session stays clean for later RPCs");
    assert_eq!(second.downloaded_files, 0, "{second:?}");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    proxy.handle.abort();
    server.stop().await;
}

/// The main session must be cut while it streams download data and be replaced by a
/// clean one: with a single transfer stream every downloaded byte travels over the
/// main connection, so the cut is deterministic. The baseline round runs against an
/// empty server, so it stays far below the cut threshold and keeps that connection
/// alive for the download round that follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_session_cut_recovers_in_round_and_keeps_session_clean() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "mc-a", &server, &server.issue_token("mc-a"));
    let a_root = temp.path().join("mc-a-root");

    // Only the first accepted connection may be cut, so the reconnect that follows
    // the cut (connection #1) is forwarded normally and the round can finish.
    let proxy = spawn_small_cut_proxy(server.addr, 1_500_000, Some(1), Arc::new(std::sync::atomic::AtomicBool::new(true))).await;
    let b_root = temp.path().join("mc-b-root");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("mc-b-data"),
        local_root: b_root.clone(),
        server_addr: proxy.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("mc-b"),
        space_name: "docs".into(),
        device_name: "mc-b".into(),
        poll_interval_ms: 100,
        transfer_streams: 1,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();

    // Baseline round against an empty server: the snapshot carries no file, so the
    // main connection stays below the cut threshold and survives into the next round.
    let baseline = tokio::time::timeout(Duration::from_secs(30), b.sync_once())
        .await.expect("baseline round must not hang")
        .expect("baseline round must succeed");
    assert_eq!(baseline.downloaded_files, 0, "{baseline:?}");
    assert_eq!(proxy.cuts_done.load(std::sync::atomic::Ordering::SeqCst), 0, "baseline round must not be cut");

    // A publishes 40 MiB; B now pulls everything through its single main session.
    for i in 0..160usize {
        let size = 256 * 1024;
        let body: Vec<u8> = (0..size).map(|j| ((j * 131 + i * 17) % 251) as u8).collect();
        fs::create_dir_all(a_root.join(format!("d{:02}", i % 8))).unwrap();
        fs::write(a_root.join(format!("d{:02}/f-{i:04}.bin", i % 8)), body).unwrap();
    }
    a.sync_once().await.unwrap();

    let first = tokio::time::timeout(Duration::from_secs(60), b.sync_once())
        .await.expect("download round must not hang after the cut")
        .expect("download round recovers from the main-session cut in-round");
    assert_eq!(first.downloaded_files, 160, "{first:?}");
    assert_eq!(proxy.cuts_done.load(std::sync::atomic::Ordering::SeqCst), 1, "the main session must be cut exactly once");
    assert_eq!(proxy.cut_connections(), vec![0], "connection #0 is the main session");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    // The replaced main session must stay clean for later RPCs.
    let second = b.sync_once().await.expect("replaced main session stays clean for later RPCs");
    assert_eq!(second.downloaded_files, 0, "{second:?}");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    proxy.handle.abort();
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persistent_small_file_cuts_keep_staged_parts_for_next_round() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let mut a = make_client(&temp, "pc-a", &server, &server.issue_token("pc-a"));
    let a_root = temp.path().join("pc-a-root");
    let size = 64 * 1024usize;
    let mut total_payload = 0u64;
    let oversized = vec![88u8; 512 * 1024];
    fs::write(a_root.join("persistent.bin"), &oversized).unwrap();
    total_payload += oversized.len() as u64;
    for i in 0..80usize {
        let body: Vec<u8> = (0..size).map(|j| ((j * 73 + i * 41) % 251) as u8).collect();
        fs::write(a_root.join(format!("f-{i:03}.bin")), body).unwrap();
        total_payload += size as u64;
    }
    a.sync_once().await.unwrap();

    let active = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let proxy = spawn_small_cut_proxy(server.addr, 200_000, None, Arc::clone(&active)).await;
    let b_root = temp.path().join("pc-b-root");
    fs::create_dir_all(&b_root).unwrap();
    let mut b = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("pc-b-data"),
        local_root: b_root.clone(),
        server_addr: proxy.addr.to_string(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("pc-b"),
        space_name: "docs".into(),
        device_name: "pc-b".into(),
        poll_interval_ms: 100,
        transfer_streams: 2,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();

    let first = tokio::time::timeout(Duration::from_secs(30), b.sync_once())
        .await.expect("persistent cuts must terminate in bounded retries, not loop forever");
    assert!(first.is_err(), "round 1 must fail while every connection is cut: {first:?}");
    let stage_dir = b_root.join(".hoping-sync-stage");
    let part_count = fs::read_dir(&stage_dir).unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("dl-one-") && e.file_name().to_string_lossy().ends_with(".part"))
        .count();
    assert!(part_count > 0, "verified .part files from failed round must survive on disk");
    assert_eq!(tree_files(&b_root), BTreeMap::new(), "failed round must not place partial files into root");

    active.store(false, std::sync::atomic::Ordering::SeqCst);
    let second = tokio::time::timeout(Duration::from_secs(30), b.sync_once())
        .await.expect("round 2 must not hang after cuts stop")
        .expect("round 2 resumes once network recovers");
    assert_eq!(second.downloaded_files, 81, "{second:?}");
    assert!(second.bytes_downloaded < total_payload, "already staged .part files must be reused instead of re-downloaded: {second:?}");
    assert_eq!(tree_files(&b_root), tree_files(&a_root));

    proxy.handle.abort();
    server.stop().await;
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn macos_legacy_dev_ino_root_identity_migrates_after_device_number_change() {
    use std::os::unix::fs::MetadataExt;

    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("mac-a");
    let client = make_client(&temp, "mac-a", &server, &token);
    let local_root = temp.path().join("mac-a-root");
    let ino = fs::metadata(&local_root).unwrap().ino();

    client.preview_migration().await.unwrap();
    let space_key = space_key_for_server(&server.ca_pem, 1).unwrap();
    let migrated = client.store().space_state(&space_key).unwrap().unwrap().root_identity;
    assert!(migrated.starts_with("macvol:"), "expected macvol identity, got {migrated}");

    client.store().update_space_root_identity(&space_key, &format!("16777226:{ino}")).unwrap();
    client.preview_migration().await.unwrap();
    assert_eq!(client.store().space_state(&space_key).unwrap().unwrap().root_identity, migrated);

    client.store().update_space_root_identity(&space_key, "16777226:999999999").unwrap();
    let err = client.preview_migration().await.unwrap_err();
    assert!(err.contains("本机同步目录标识已变化"), "{err}");

    client.store().update_space_root_identity(&space_key, &format!("macvol:00000000000000000000000000000000:{ino}")).unwrap();
    let err = client.preview_migration().await.unwrap_err();
    assert!(err.contains("本机同步目录标识已变化"), "{err}");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreign_space_outbox_with_same_path_never_enters_current_batch() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let mut client = make_client(&temp, "pc-a", &server, &token);
    let local_root = temp.path().join("pc-a-root");
    let rel = "笔记/obsidian/笔记/工作/其它/Chromium优化方案.md";
    fs::create_dir_all(local_root.join("笔记/obsidian/笔记/工作/其它")).unwrap();
    let body = b"# Chromium optimization notes\nsame local content\n";
    fs::write(local_root.join(rel), body).unwrap();

    let mut hasher = ContentHasher::new(body.len() as u64);
    hasher.update(body).unwrap();
    let hash_hex = hex_digest(&hasher.finalize().unwrap());

    let foreign_space = "10.121.21.227:8443#1";
    {
        let mut raw_store = ClientStore::open(&temp.path().join("pc-a-data").join("client_index.sqlite3")).unwrap();
        raw_store.ensure_space(foreign_space, 1, "foreign-root").unwrap();
        raw_store.enqueue_outbox(&LocalOutboxOp {
            op_id: "op-from-old-server-ip".into(),
            space_id: foreign_space.into(),
            path: rel.into(),
            kind: "put".into(),
            size: body.len() as u64,
            mtime_ns: 123,
            hash_hex,
            base_kind: 0,
            base_size: 0,
            base_hash_hex: String::new(),
            transfer_id: "tr-foreign-same-path".into(),
        }).unwrap();
    }

    let report = client.sync_once().await.expect("foreign space outbox must not poison current batch");
    assert_eq!(report.uploaded_files, 1, "{report:?}");
    assert_eq!(fs::read(server.sync_root.join(rel)).unwrap(), body);
    assert_eq!(client.store().outbox_batch_for_space(foreign_space, 10).unwrap().len(), 1);
    assert_eq!(client.store().outbox_all().unwrap().len(), 1, "only the foreign row remains queued");

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_server_address_change_reuses_canonical_space_and_migrates_legacy_rows() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let alias_addr = format!("localhost:{}", server.addr.port());
    let local_root = temp.path().join("pc-a-root");
    fs::create_dir_all(&local_root).unwrap();
    let mut first = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("pc-a-data"),
        local_root: local_root.clone(),
        server_addr: alias_addr.clone(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token.clone(),
        space_name: "docs".into(),
        device_name: "pc-a".into(),
        poll_interval_ms: 100,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();
    fs::write(local_root.join("note.md"), b"first version").unwrap();

    let first_report = first.sync_once().await.unwrap();
    assert_eq!(first_report.uploaded_files, 1, "{first_report:?}");
    let canonical_key = space_key_for_server(&server.ca_pem, 1).unwrap();
    let canonical_before = first.store().space_state(&canonical_key).unwrap().unwrap();
    assert!(canonical_before.base_initialized);
    let root_identity = canonical_before.root_identity.clone();

    let legacy_key = format!("{alias_addr}#1");
    let extra_body = b"queued under legacy address key";
    fs::write(local_root.join("legacy.md"), extra_body).unwrap();
    let mut hasher = ContentHasher::new(extra_body.len() as u64);
    hasher.update(extra_body).unwrap();
    {
        let mut raw_store = ClientStore::open(&temp.path().join("pc-a-data").join("client_index.sqlite3")).unwrap();
        raw_store.ensure_space(&legacy_key, 1, &root_identity).unwrap();
        raw_store.enqueue_outbox(&LocalOutboxOp {
            op_id: "op-legacy-address".into(),
            space_id: legacy_key.clone(),
            path: "legacy.md".into(),
            kind: "put".into(),
            size: extra_body.len() as u64,
            mtime_ns: 1_700_000_000_000_000_000,
            hash_hex: hex_digest(&hasher.finalize().unwrap()),
            base_kind: 0,
            base_size: 0,
            base_hash_hex: String::new(),
            transfer_id: "tr-legacy-address".into(),
        }).unwrap();
    }

    let data_dir = temp.path().join("pc-a-data");
    let mut second = ClientEngine::new(ClientEngineConfig {
        data_dir: data_dir.clone(),
        local_root: local_root.clone(),
        server_addr: alias_addr.clone(),
        server_addrs: Vec::new(),
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: server.issue_token("pc-a-second-token"),
        space_name: "docs".into(),
        device_name: "pc-a".into(),
        poll_interval_ms: 100,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();
    let second_report = second.sync_once().await.unwrap();
    assert_eq!(second_report.uploaded_files, 1, "{second_report:?}");
    assert_eq!(second_report.downloaded_files, 0, "rekey must not force snapshot downloads: {second_report:?}");
    assert!(second.store().space_state(&legacy_key).unwrap().is_none());
    assert_eq!(second.store().space_count().unwrap(), 1);
    assert_eq!(second.store().outbox_count().unwrap(), 0);
    assert_eq!(fs::read(server.sync_root.join("legacy.md")).unwrap(), extra_body);

    let mut third = ClientEngine::new(ClientEngineConfig {
        data_dir,
        local_root,
        server_addr: server.addr.to_string(),
        server_addrs: vec![alias_addr.clone()],
        bundle_path: None,
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token,
        space_name: "docs".into(),
        device_name: "pc-a".into(),
        poll_interval_ms: 100,
        transfer_streams: 4,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();
    let third_report = third.sync_once().await.unwrap();
    assert_eq!(third_report.uploaded_files + third_report.downloaded_files, 0, "{third_report:?}");
    assert_eq!(third.store().space_count().unwrap(), 1);
    let canonical_after = third.store().space_state(&canonical_key).unwrap().unwrap();
    assert_eq!(canonical_after.last_server_rev, canonical_before.last_server_rev + 1);
    assert_eq!(server.runtime.store().entries_for_space(1, false).unwrap().len(), 2);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn candidate_addresses_and_bundle_reload_follow_ip_changes() {
    let temp = tempdir().unwrap();
    let server = TestServer::start(true).await;
    let token = server.issue_token("pc-a");
    let dead_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = format!("127.0.0.1:{}", dead_listener.local_addr().unwrap().port());
    drop(dead_listener);

    let good_alias = format!("localhost:{}", server.addr.port());
    let bundle_path = temp.path().join("bundle.json");
    let write_bundle = |primary: &str, extras: &[String]| {
        let text = serde_json::json!({
            "server_addr": primary,
            "server_addrs": extras,
            "space_name": "docs",
            "device_name": "pc-a",
            "auth_token": &token,
            "ca_pem": String::from_utf8(server.ca_pem.clone()).unwrap(),
        }).to_string();
        fs::write(&bundle_path, text).unwrap();
    };
    write_bundle(&dead_addr, std::slice::from_ref(&good_alias));

    let local_root = temp.path().join("root");
    fs::create_dir_all(&local_root).unwrap();
    fs::write(local_root.join("failover.txt"), b"via candidate address").unwrap();
    let mut engine = ClientEngine::new(ClientEngineConfig {
        data_dir: temp.path().join("data"),
        local_root,
        server_addr: dead_addr,
        server_addrs: vec![good_alias.clone()],
        bundle_path: Some(bundle_path.clone()),
        server_ca_pem: server.ca_pem.clone(),
        auth_token: token.clone(),
        space_name: "docs".into(),
        device_name: "pc-a".into(),
        poll_interval_ms: 50,
        transfer_streams: 2,
        download_limit_kbps: 0,
        long_poll_ms: 0,
    }).unwrap();
    let report = engine.sync_once().await.unwrap();
    assert_eq!(report.uploaded_files, 1, "{report:?}");
    assert_eq!(fs::read(server.sync_root.join("failover.txt")).unwrap(), b"via candidate address");

    let direct_addr = server.addr.to_string();
    write_bundle(&direct_addr, &[]);
    let preview = engine.preview_migration().await.unwrap();
    assert_eq!(preview.server_addr, direct_addr, "new session must prefer updated bundle address");

    server.stop().await;
}
