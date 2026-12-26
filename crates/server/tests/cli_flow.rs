use serde_json::Value;
use std::process::Command;
use tempfile::tempdir;

fn run(args: &[&str]) -> (bool, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_hoping-sync-server")).args(args).output().unwrap();
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    (output.status.success(), text)
}

#[test]
fn server_cli_initializes_and_manages_spaces_end_to_end() {
    let temp = tempdir().unwrap();
    let data = temp.path().join("data");
    let root = temp.path().join("sync-root");
    std::fs::create_dir(&root).unwrap();
    let data_str = data.to_str().unwrap();
    let root_str = root.to_str().unwrap();

    let (ok, version) = run(&["--version"]);
    assert!(ok && version.contains("hoping-sync-server"));

    let (ok, protocol) = run(&["protocol-version"]);
    assert!(ok && protocol.contains("protocol 1.1"), "{protocol}");

    let (ok, out) = run(&["--data-dir", data_str, "init", "--listen", "127.0.0.1:0"]);
    assert!(ok, "{out}");
    let (ok, _) = run(&["--data-dir", data_str, "init"]);
    assert!(ok);

    let (ok, add) = run(&["--data-dir", data_str, "space", "add", "--name", "docs", "--root", root_str]);
    assert!(ok, "{add}");
    assert!(add.contains("保护删除"));

    let (ok, _) = run(&["--data-dir", data_str, "space", "add", "--name", "docs", "--root", root_str]);
    assert!(!ok, "duplicate space name must fail");

    let (ok, missing) = run(&["--data-dir", data_str, "space", "add", "--name", "bad", "--root", &format!("{root_str}/missing")]);
    assert!(!ok, "{missing}");

    let (ok, list) = run(&["--data-dir", data_str, "space", "list"]);
    assert!(ok && list.contains("docs") && list.contains("filter_v=1"), "{list}");

    let (ok, status) = run(&["--data-dir", data_str, "status", "--json"]);
    assert!(ok, "{status}");
    let value: Value = serde_json::from_str(&status).unwrap();
    assert_eq!(value["spaces"].as_array().unwrap().len(), 1);
    assert_eq!(value["spaces"][0]["name"], "docs");
    assert_eq!(value["spaces"][0]["head_rev"], 0);
}

#[test]
fn invite_bundle_records_extra_candidate_server_addrs() {
    let temp = tempdir().unwrap();
    let data = temp.path().join("data");
    let root = temp.path().join("sync-root");
    std::fs::create_dir(&root).unwrap();
    let ds = data.to_str().unwrap();
    let rs = root.to_str().unwrap();

    run(&["--data-dir", ds, "init"]);
    run(&["--data-dir", ds, "space", "add", "--name", "docs", "--root", rs]);
    let bundle = temp.path().join("bundle.json");
    let (ok, out) = run(&[
        "--data-dir", ds, "client", "invite", "--space", "docs", "--device", "pc-a",
        "--server-addr", "192.168.1.10:8443",
        "--server-addrs", "203.0.113.10:8443, 100.64.1.20:8443,192.168.1.10:8443",
        "--out", bundle.to_str().unwrap(),
    ]);
    assert!(ok, "{out}");
    let value: Value = serde_json::from_str(&std::fs::read_to_string(bundle).unwrap()).unwrap();
    assert_eq!(value["server_addr"], "192.168.1.10:8443");
    assert_eq!(value["server_addrs"], serde_json::json!(["203.0.113.10:8443", "100.64.1.20:8443"]));
}

#[test]
fn space_set_policy_updates_existing_space_via_cli() {
    let temp = tempdir().unwrap();
    let data = temp.path().join("data");
    let root = temp.path().join("sync-root");
    std::fs::create_dir(&root).unwrap();
    let ds = data.to_str().unwrap();
    let rs = root.to_str().unwrap();

    run(&["--data-dir", ds, "init"]);
    run(&["--data-dir", ds, "space", "add", "--name", "docs", "--root", rs]);
    let (ok, out) = run(&["--data-dir", ds, "space", "set-policy", "--name", "docs", "--policy", "propagate"]);
    assert!(ok, "{out}");
    assert!(out.contains("保护删除 → 传播删除") && out.contains("无需重启"), "{out}");
    let (_, list) = run(&["--data-dir", ds, "space", "list"]);
    assert!(list.contains("delete=propagate"), "{list}");

    let (ok, out) = run(&["--data-dir", ds, "space", "set-policy", "--name", "docs", "--policy", "protect"]);
    assert!(ok, "{out}");
    let (_, list) = run(&["--data-dir", ds, "space", "list"]);
    assert!(list.contains("delete=protect"), "{list}");

    let (ok, err) = run(&["--data-dir", ds, "space", "set-policy", "--name", "missing", "--policy", "propagate"]);
    assert!(!ok && err.contains("不存在"), "{err}");
}
