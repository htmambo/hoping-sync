use crate::hash::{digest_from_slice, Digest};
use crate::store::EntryValue;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub const CLIENT_SCHEMA_VERSION: i32 = 1;

const CLIENT_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS client_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS spaces_state (
    space_id TEXT PRIMARY KEY,
    last_server_rev INTEGER NOT NULL DEFAULT 0,
    filter_version INTEGER NOT NULL DEFAULT 1,
    root_identity TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS local_entries (
    path TEXT PRIMARY KEY,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    stamp TEXT NOT NULL,
    content_hash BLOB,
    dirty INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS base_entries (
    path TEXT PRIMARY KEY,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    content_hash BLOB
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL UNIQUE,
    path TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS pending_applies (
    op_id TEXT PRIMARY KEY,
    space_id TEXT NOT NULL,
    path TEXT NOT NULL,
    temp_path TEXT NOT NULL,
    state INTEGER NOT NULL
);
"#;

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalOutboxOp {
    pub op_id: String,
    pub path: String,
    pub kind: String,
    pub size: u64,
    pub mtime_ns: i64,
    pub hash_hex: String,
    pub base_hash_hex: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientSpaceState {
    pub space_id: String,
    pub last_server_rev: i64,
    pub filter_version: i64,
    pub root_identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BaseEntryUpdate {
    pub path: String,
    pub delete: bool,
    pub value: Option<EntryValue>,
}

pub struct ClientStore {
    conn: Connection,
}

impl ClientStore {
    pub fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| err.to_string())?;
        }
        let conn = Connection::open(path).map_err(|err| err.to_string())?;
        Self::init(conn)
    }

    pub fn open_memory() -> Result<Self, String> {
        Self::init(Connection::open_in_memory().map_err(|err| err.to_string())?)
    }

    fn init(conn: Connection) -> Result<Self, String> {
        conn.execute_batch("PRAGMA journal_mode=WAL;\nPRAGMA synchronous=FULL;\nPRAGMA foreign_keys=ON;\nPRAGMA busy_timeout=5000;")
            .map_err(|err| err.to_string())?;
        let version: i32 = conn.query_row("PRAGMA user_version", [], |row| row.get(0)).map_err(|err| err.to_string())?;
        if version > CLIENT_SCHEMA_VERSION {
            return Err(format!("客户端数据库版本 {version} 高于程序支持版本 {CLIENT_SCHEMA_VERSION}"));
        }
        conn.execute_batch(CLIENT_SCHEMA_SQL).map_err(|err| err.to_string())?;
        let existing: Option<String> = conn
            .query_row("SELECT value FROM client_meta WHERE key='client_id'", [], |row| row.get(0))
            .optional()
            .map_err(|err| err.to_string())?;
        if existing.is_none() {
            conn.execute(
                "INSERT INTO client_meta(key,value) VALUES('client_id',?1)",
                params![uuid::Uuid::new_v4().to_string()],
            )
            .map_err(|err| err.to_string())?;
        }
        conn.execute_batch(&format!("PRAGMA user_version={CLIENT_SCHEMA_VERSION};")).map_err(|err| err.to_string())?;
        Ok(Self { conn })
    }

    pub fn client_id(&self) -> Result<String, String> {
        self.conn
            .query_row("SELECT value FROM client_meta WHERE key='client_id'", [], |row| row.get(0))
            .map_err(|err| err.to_string())
    }

    pub fn ensure_space(&self, space_id: &str, filter_version: i64, root_identity: &str) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO spaces_state(space_id,filter_version,root_identity) VALUES(?1,?2,?3)
                 ON CONFLICT(space_id) DO NOTHING",
                params![space_id, filter_version, root_identity],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn space_state(&self, space_id: &str) -> Result<Option<ClientSpaceState>, String> {
        self.conn
            .query_row(
                "SELECT space_id,last_server_rev,filter_version,root_identity FROM spaces_state WHERE space_id=?1",
                params![space_id],
                |row| Ok(ClientSpaceState {
                    space_id: row.get(0)?,
                    last_server_rev: row.get(1)?,
                    filter_version: row.get(2)?,
                    root_identity: row.get(3)?,
                }),
            )
            .optional()
            .map_err(|err| err.to_string())
    }

    pub fn apply_base_events(
        &mut self,
        space_id: &str,
        expected_start_rev: i64,
        updates: &[BaseEntryUpdate],
    ) -> Result<i64, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let current: i64 = tx
            .query_row("SELECT last_server_rev FROM spaces_state WHERE space_id=?1", params![space_id], |row| row.get(0))
            .map_err(|err| err.to_string())?;
        if current != expected_start_rev {
            return Err(format!("本地基线游标已前进（当前 {current}，期望 {expected_start_rev}）"));
        }
        for update in updates {
            if update.delete {
                tx.execute("DELETE FROM base_entries WHERE path=?1", params![update.path]).map_err(|err| err.to_string())?;
            } else if let Some(value) = &update.value {
                tx.execute(
                    "INSERT INTO base_entries(path,kind,size,mtime_ns,content_hash) VALUES(?1,?2,?3,?4,?5)
                     ON CONFLICT(path) DO UPDATE SET kind=excluded.kind,size=excluded.size,mtime_ns=excluded.mtime_ns,content_hash=excluded.content_hash",
                    params![update.path, value.kind, value.size as i64, value.mtime_ns, value.hash.map(|h| h.to_vec())],
                )
                .map_err(|err| err.to_string())?;
            }
        }
        let next_rev = expected_start_rev + updates.len() as i64;
        tx.execute("UPDATE spaces_state SET last_server_rev=?2 WHERE space_id=?1", params![space_id, next_rev]).map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())?;
        Ok(next_rev)
    }

    pub fn base_count(&self) -> Result<i64, String> {
        self.conn.query_row("SELECT count(*) FROM base_entries", [], |row| row.get(0)).map_err(|err| err.to_string())
    }

    pub fn upsert_local_entry(&self, path: &str, value: &EntryValue, stamp: &str, dirty: bool) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO local_entries(path,kind,size,mtime_ns,stamp,content_hash,dirty) VALUES(?1,?2,?3,?4,?5,?6,?7)
                 ON CONFLICT(path) DO UPDATE SET kind=excluded.kind,size=excluded.size,mtime_ns=excluded.mtime_ns,stamp=excluded.stamp,content_hash=excluded.content_hash,dirty=excluded.dirty",
                params![path, value.kind, value.size as i64, value.mtime_ns, stamp, value.hash.map(|h| h.to_vec()), dirty],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn local_hash(&self, path: &str) -> Result<Option<Digest>, String> {
        let hash: Option<Vec<u8>> = self
            .conn
            .query_row("SELECT content_hash FROM local_entries WHERE path=?1", params![path], |row| row.get(0))
            .optional()
            .map_err(|err| err.to_string())?
            .flatten();
        hash.map(|v| digest_from_slice(&v)).transpose()
    }

    pub fn enqueue_outbox(&self, op: &LocalOutboxOp) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO outbox(op_id,path,payload_json,created_at) VALUES(?1,?2,?3,?4)
                 ON CONFLICT(op_id) DO NOTHING",
                params![op.op_id, op.path, serde_json::to_string(op).map_err(|err| err.to_string())?, now_secs()],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn outbox_batch(&self, limit: usize) -> Result<Vec<LocalOutboxOp>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT payload_json FROM outbox ORDER BY seq LIMIT ?1")
            .map_err(|err| err.to_string())?;
        let rows = stmt.query_map(params![limit as i64], |row| row.get::<_, String>(0)).map_err(|err| err.to_string())?;
        rows.map(|row| {
            let text = row.map_err(|err| err.to_string())?;
            serde_json::from_str(&text).map_err(|err| err.to_string())
        })
        .collect()
    }

    pub fn ack_outbox(&mut self, op_ids: &[String]) -> Result<(), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        for id in op_ids {
            tx.execute("DELETE FROM outbox WHERE op_id=?1", params![id]).map_err(|err| err.to_string())?;
        }
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn outbox_count(&self) -> Result<i64, String> {
        self.conn.query_row("SELECT count(*) FROM outbox", [], |row| row.get(0)).map_err(|err| err.to_string())
    }

    pub fn space_count(&self) -> Result<i64, String> {
        self.conn.query_row("SELECT count(*) FROM spaces_state", [], |row| row.get(0)).map_err(|err| err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::KIND_FILE;
    use tempfile::tempdir;

    #[test]
    fn identity_and_outbox_survive_reopen() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("index.sqlite3");
        let store = ClientStore::open(&db).unwrap();
        let id1 = store.client_id().unwrap();
        let op = LocalOutboxOp { op_id: "o1".into(), path: "a.txt".into(), kind: "put".into(), size: 3, mtime_ns: 5, hash_hex: "ab".into(), base_hash_hex: String::new() };
        store.enqueue_outbox(&op).unwrap();
        store.enqueue_outbox(&op).unwrap();
        assert_eq!(store.outbox_count().unwrap(), 1);
        drop(store);

        let mut reopened = ClientStore::open(&db).unwrap();
        assert_eq!(reopened.client_id().unwrap(), id1);
        assert_eq!(reopened.outbox_batch(10).unwrap(), vec![op.clone()]);
        reopened.ack_outbox(&[op.op_id]).unwrap();
        assert_eq!(reopened.outbox_count().unwrap(), 0);
    }

    #[test]
    fn base_cursor_cas_is_atomic_and_rejects_gaps() {
        let mut store = ClientStore::open_memory().unwrap();
        store.ensure_space("s1", 1, "1:2").unwrap();
        let value = EntryValue { kind: KIND_FILE, size: 10, mtime_ns: 99, hash: Some([4; 32]) };
        let updates = vec![
            BaseEntryUpdate { path: "a".into(), delete: false, value: Some(value.clone()) },
            BaseEntryUpdate { path: "b".into(), delete: false, value: Some(value) },
        ];
        assert_eq!(store.apply_base_events("s1", 0, &updates).unwrap(), 2);
        assert!(store.apply_base_events("s1", 1, &updates).is_err());
        assert_eq!(store.space_state("s1").unwrap().unwrap().last_server_rev, 2);
        assert_eq!(store.base_count().unwrap(), 2);
        store.apply_base_events("s1", 2, &[BaseEntryUpdate { path: "a".into(), delete: true, value: None }]).unwrap();
        assert_eq!(store.base_count().unwrap(), 1);
    }
}
