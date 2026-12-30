use crate::hash::{digest_from_hex, digest_from_slice, hex_digest, Digest};
use crate::store::{EntryRecord, EntryValue};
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
    root_identity TEXT NOT NULL DEFAULT '',
    base_initialized INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS local_entries (
    space_id TEXT NOT NULL,
    path TEXT NOT NULL,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    stamp TEXT NOT NULL,
    content_hash BLOB,
    dirty INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (space_id, path)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS base_entries (
    space_id TEXT NOT NULL,
    path TEXT NOT NULL,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL,
    mtime_ns INTEGER NOT NULL,
    content_hash BLOB,
    PRIMARY KEY (space_id, path)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL UNIQUE,
    space_id TEXT NOT NULL,
    path TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (space_id, path)
);
CREATE INDEX IF NOT EXISTS outbox_space_seq ON outbox(space_id, seq);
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

fn blob_opt(hash: Option<Digest>) -> Option<Vec<u8>> {
    hash.map(|h| h.to_vec())
}

fn digest_opt(value: Option<Vec<u8>>) -> Result<Option<Digest>, String> {
    value.map(|v| digest_from_slice(&v)).transpose()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalOutboxOp {
    pub op_id: String,
    pub space_id: String,
    pub path: String,
    pub kind: String,
    pub size: u64,
    pub mtime_ns: i64,
    pub hash_hex: String,
    pub base_kind: u32,
    pub base_size: u64,
    pub base_hash_hex: String,
    pub transfer_id: String,
}

impl LocalOutboxOp {
    /// Two outbox entries represent the same user intent when target and base content match.
    /// mtime-only touches refresh payload metadata without creating a new operation id.
    pub fn same_intent(&self, other: &Self) -> bool {
        self.space_id == other.space_id
            && self.path == other.path
            && self.kind == other.kind
            && self.size == other.size
            && self.hash_hex == other.hash_hex
            && self.base_kind == other.base_kind
            && self.base_size == other.base_size
            && self.base_hash_hex == other.base_hash_hex
            && self.transfer_id == other.transfer_id
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientSpaceState {
    pub space_id: String,
    pub last_server_rev: i64,
    pub filter_version: i64,
    pub root_identity: String,
    pub base_initialized: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BaseEntryUpdate {
    pub path: String,
    pub delete: bool,
    pub value: Option<EntryValue>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct LocalEntryRecord {
    pub path: String,
    pub kind: i32,
    pub size: i64,
    pub mtime_ns: i64,
    pub stamp: String,
    pub content_hash: Option<Digest>,
    pub dirty: bool,
}

pub struct ClientStore {
    conn: Connection,
}

impl ClientStore {
    pub fn open(path: &Path) -> Result<Self, String> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| err.to_string())?;
        }
        Self::init(Connection::open(path).map_err(|err| err.to_string())?)
    }

    pub fn open_memory() -> Result<Self, String> {
        Self::init(Connection::open_in_memory().map_err(|err| err.to_string())?)
    }

    fn init(conn: Connection) -> Result<Self, String> {
        conn.execute_batch("PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            PRAGMA foreign_keys=ON;
            PRAGMA busy_timeout=5000;
            PRAGMA cache_size=-32768;
            PRAGMA mmap_size=268435456;
            PRAGMA temp_store=MEMORY;")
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
            conn.execute("INSERT INTO client_meta(key,value) VALUES('client_id',?1)", params![uuid::Uuid::new_v4().to_string()])
                .map_err(|err| err.to_string())?;
        }
        conn.execute_batch(&format!("PRAGMA user_version={CLIENT_SCHEMA_VERSION};")).map_err(|err| err.to_string())?;
        Ok(Self { conn })
    }

    pub fn client_id(&self) -> Result<String, String> {
        self.conn.query_row("SELECT value FROM client_meta WHERE key='client_id'", [], |row| row.get(0)).map_err(|err| err.to_string())
    }

    pub fn ensure_space(&self, space_id: &str, filter_version: i64, root_identity: &str) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO spaces_state(space_id,filter_version,root_identity) VALUES(?1,?2,?3) ON CONFLICT(space_id) DO NOTHING",
                params![space_id, filter_version, root_identity],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn update_space_root_identity(&self, space_id: &str, root_identity: &str) -> Result<(), String> {
        self.conn
            .execute(
                "UPDATE spaces_state SET root_identity=?2 WHERE space_id=?1",
                params![space_id, root_identity],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    /// Atomically moves a legacy per-address Space key onto its canonical key.
    /// Cursor and base entries are always kept from the same side; outbox rows are
    /// merged per path with their JSON `space_id` rewritten to match the row key.
    pub fn rekey_space(&self, from_space: &str, to_space: &str, filter_version: i64, root_identity: &str) -> Result<bool, String> {
        if from_space == to_space {
            return Ok(false);
        }
        let tx = self.conn.unchecked_transaction().map_err(|err| err.to_string())?;
        let read_state = |key: &str| -> Result<Option<(i64, i64, i64)>, String> {
            tx.query_row(
                "SELECT last_server_rev, base_initialized, filter_version FROM spaces_state WHERE space_id=?1",
                params![key],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|err| err.to_string())
        };
        let Some((source_rev, source_initialized, source_fv)) = read_state(from_space)? else {
            return Ok(false);
        };
        let target_state = read_state(to_space)?;
        tx.execute(
            "INSERT INTO spaces_state(space_id,filter_version,root_identity) VALUES(?1,?2,?3) ON CONFLICT(space_id) DO NOTHING",
            params![to_space, filter_version, root_identity],
        )
        .map_err(|err| err.to_string())?;

        let source_wins = match target_state {
            None => true,
            Some((target_rev, target_initialized, _)) => {
                source_initialized != 0 && (target_initialized == 0 || source_rev > target_rev)
            }
        };
        if source_wins {
            tx.execute("DELETE FROM base_entries WHERE space_id=?1", params![to_space]).map_err(|err| err.to_string())?;
            tx.execute(
                "UPDATE base_entries SET space_id=?1 WHERE space_id=?2",
                params![to_space, from_space],
            )
            .map_err(|err| err.to_string())?;
            tx.execute("DELETE FROM local_entries WHERE space_id=?1", params![to_space]).map_err(|err| err.to_string())?;
            tx.execute(
                "UPDATE local_entries SET space_id=?1 WHERE space_id=?2",
                params![to_space, from_space],
            )
            .map_err(|err| err.to_string())?;
            tx.execute(
                "UPDATE spaces_state SET last_server_rev=?2, filter_version=?3, root_identity=?4, base_initialized=?5 WHERE space_id=?1",
                params![to_space, source_rev, source_fv, root_identity, source_initialized],
            )
            .map_err(|err| err.to_string())?;
        } else {
            tx.execute("DELETE FROM base_entries WHERE space_id=?1", params![from_space]).map_err(|err| err.to_string())?;
            tx.execute("DELETE FROM local_entries WHERE space_id=?1", params![from_space]).map_err(|err| err.to_string())?;
        }

        let source_outbox = {
            let mut stmt = tx
                .prepare("SELECT seq, payload_json FROM outbox WHERE space_id=?1 ORDER BY seq")
                .map_err(|err| err.to_string())?;
            let rows = stmt
                .query_map(params![from_space], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))
                .map_err(|err| err.to_string())?;
            rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?
        };
        let client_id = self.client_id()?;
        for (seq, payload) in source_outbox {
            let mut op: LocalOutboxOp = serde_json::from_str(&payload).map_err(|err| err.to_string())?;
            let target_has_path: bool = tx
                .query_row(
                    "SELECT 1 FROM outbox WHERE space_id=?1 AND path=?2",
                    params![to_space, op.path],
                    |_| Ok(true),
                )
                .optional()
                .map_err(|err| err.to_string())?
                .unwrap_or(false);
            if target_has_path {
                tx.execute("DELETE FROM outbox WHERE seq=?1", params![seq]).map_err(|err| err.to_string())?;
            } else {
                op.space_id = to_space.to_owned();
                if op.kind == "put" {
                    if let Ok(hash) = digest_from_hex(&op.hash_hex) {
                        let mut tr_material = Vec::new();
                        tr_material.extend_from_slice(to_space.as_bytes());
                        tr_material.push(0);
                        tr_material.extend_from_slice(client_id.as_bytes());
                        tr_material.push(0);
                        tr_material.extend_from_slice(op.path.as_bytes());
                        tr_material.extend_from_slice(&hash);
                        op.transfer_id = format!("tr-{}", hex_digest(blake3::hash(&tr_material).as_bytes()));
                    }
                }
                let updated = serde_json::to_string(&op).map_err(|err| err.to_string())?;
                tx.execute(
                    "UPDATE outbox SET space_id=?1, payload_json=?2 WHERE seq=?3",
                    params![to_space, updated, seq],
                )
                .map_err(|err| err.to_string())?;
            }
        }

        tx.execute("DELETE FROM outbox WHERE space_id=?1", params![from_space]).map_err(|err| err.to_string())?;
        tx.execute("DELETE FROM spaces_state WHERE space_id=?1", params![from_space]).map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())?;
        Ok(true)
    }

    pub fn space_state(&self, space_id: &str) -> Result<Option<ClientSpaceState>, String> {
        self.conn
            .query_row(
                "SELECT space_id,last_server_rev,filter_version,root_identity,base_initialized FROM spaces_state WHERE space_id=?1",
                params![space_id],
                |row| {
                    Ok(ClientSpaceState {
                        space_id: row.get(0)?,
                        last_server_rev: row.get(1)?,
                        filter_version: row.get(2)?,
                        root_identity: row.get(3)?,
                        base_initialized: row.get::<_, i64>(4)? != 0,
                    })
                },
            )
            .optional()
            .map_err(|err| err.to_string())
    }

    pub fn replace_base_snapshot(
        &mut self,
        space_id: &str,
        snapshot_rev: i64,
        filter_version: i64,
        root_identity: &str,
        entries: &[EntryRecord],
    ) -> Result<(), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        tx.execute("DELETE FROM base_entries WHERE space_id=?1", params![space_id]).map_err(|err| err.to_string())?;
        for entry in entries {
            tx.execute(
                "INSERT INTO base_entries(space_id,path,kind,size,mtime_ns,content_hash) VALUES(?1,?2,?3,?4,?5,?6)",
                params![space_id, entry.path, entry.kind, entry.size, entry.mtime_ns, blob_opt(entry.content_hash)],
            )
            .map_err(|err| err.to_string())?;
        }
        tx.execute(
            "INSERT INTO spaces_state(space_id,last_server_rev,filter_version,root_identity,base_initialized) VALUES(?1,?2,?3,?4,1)
             ON CONFLICT(space_id) DO UPDATE SET last_server_rev=excluded.last_server_rev, filter_version=excluded.filter_version, root_identity=excluded.root_identity, base_initialized=1",
            params![space_id, snapshot_rev, filter_version, root_identity],
        )
        .map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn commit_applied_events(
        &mut self,
        space_id: &str,
        expected_prev_rev: i64,
        new_rev: i64,
        filter_version: Option<i64>,
        base_changes: &[BaseEntryUpdate],
        local_changes: &[(String, Option<LocalEntryRecord>)],
    ) -> Result<(), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let current: i64 = tx.query_row("SELECT last_server_rev FROM spaces_state WHERE space_id=?1", params![space_id], |row| row.get(0)).map_err(|err| err.to_string())?;
        if current != expected_prev_rev || new_rev < expected_prev_rev {
            return Err(format!("本地基线游标已变化（当前 {current}，期望 {expected_prev_rev}）"));
        }
        if !base_changes.is_empty() {
            let mut delete = tx.prepare_cached("DELETE FROM base_entries WHERE space_id=?1 AND path=?2").map_err(|err| err.to_string())?;
            let mut upsert = tx.prepare_cached(
                "INSERT INTO base_entries(space_id,path,kind,size,mtime_ns,content_hash) VALUES(?1,?2,?3,?4,?5,?6)
                 ON CONFLICT(space_id,path) DO UPDATE SET kind=excluded.kind,size=excluded.size,mtime_ns=excluded.mtime_ns,content_hash=excluded.content_hash",
            ).map_err(|err| err.to_string())?;
            for update in base_changes {
                if update.delete {
                    delete.execute(params![space_id, update.path]).map_err(|err| err.to_string())?;
                } else if let Some(value) = &update.value {
                    upsert.execute(params![space_id, update.path, value.kind, value.size as i64, value.mtime_ns, blob_opt(value.hash)])
                        .map_err(|err| err.to_string())?;
                }
            }
        }
        if !local_changes.is_empty() {
            let mut delete = tx.prepare_cached("DELETE FROM local_entries WHERE space_id=?1 AND path=?2").map_err(|err| err.to_string())?;
            let mut upsert = tx.prepare_cached(
                "INSERT INTO local_entries(space_id,path,kind,size,mtime_ns,stamp,content_hash,dirty) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT(space_id,path) DO UPDATE SET kind=excluded.kind,size=excluded.size,mtime_ns=excluded.mtime_ns,stamp=excluded.stamp,content_hash=excluded.content_hash,dirty=excluded.dirty",
            ).map_err(|err| err.to_string())?;
            for (path, record) in local_changes {
                if let Some(rec) = record {
                    upsert.execute(params![space_id, path, rec.kind, rec.size, rec.mtime_ns, rec.stamp, blob_opt(rec.content_hash), rec.dirty])
                        .map_err(|err| err.to_string())?;
                } else {
                    delete.execute(params![space_id, path]).map_err(|err| err.to_string())?;
                }
            }
        }
        tx.execute(
            "UPDATE spaces_state SET last_server_rev=?2, filter_version=COALESCE(?3, filter_version), base_initialized=1 WHERE space_id=?1",
            params![space_id, new_rev, filter_version],
        ).map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn replace_local_cache(&mut self, space_id: &str, records: &[LocalEntryRecord]) -> Result<(), String> {
        let cached = self.all_local_entries(space_id)?;
        self.update_local_cache(space_id, &cached, records)
    }

    pub fn update_local_cache(&mut self, space_id: &str, cached: &[LocalEntryRecord], records: &[LocalEntryRecord]) -> Result<(), String> {
        let mut existing: std::collections::HashMap<_, _> = cached.iter().map(|rec| (rec.path.as_str(), rec)).collect();
        let changed: Vec<_> = records.iter().filter(|record| existing.remove(record.path.as_str()) != Some(*record)).collect();
        if changed.is_empty() && existing.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        {
            let mut upsert = tx
                .prepare_cached(
                    "INSERT INTO local_entries(space_id,path,kind,size,mtime_ns,stamp,content_hash,dirty) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
                     ON CONFLICT(space_id,path) DO UPDATE SET kind=excluded.kind,size=excluded.size,mtime_ns=excluded.mtime_ns,
                     stamp=excluded.stamp,content_hash=excluded.content_hash,dirty=excluded.dirty",
                )
                .map_err(|err| err.to_string())?;
            for rec in changed {
                upsert
                    .execute(params![space_id, rec.path, rec.kind, rec.size, rec.mtime_ns, rec.stamp, blob_opt(rec.content_hash), rec.dirty])
                    .map_err(|err| err.to_string())?;
            }
        }
        {
            let mut del = tx.prepare_cached("DELETE FROM local_entries WHERE space_id=?1 AND path=?2").map_err(|err| err.to_string())?;
            for old_path in existing.keys() {
                del.execute(params![space_id, old_path]).map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn all_local_entries(&self, space_id: &str) -> Result<Vec<LocalEntryRecord>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT path,kind,size,mtime_ns,stamp,content_hash,dirty FROM local_entries WHERE space_id=?1")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![space_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, Option<Vec<u8>>>(5)?,
                    row.get::<_, bool>(6)?,
                ))
            })
            .map_err(|err| err.to_string())?;
        rows.map(|row| {
            let (path, kind, size, mtime_ns, stamp, hash, dirty) = row.map_err(|err| err.to_string())?;
            Ok(LocalEntryRecord { path, kind, size, mtime_ns, stamp, content_hash: digest_opt(hash)?, dirty })
        })
        .collect()
    }

    pub fn all_base_entries(&self, space_id: &str) -> Result<Vec<EntryRecord>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT path,kind,size,mtime_ns,content_hash FROM base_entries WHERE space_id=?1")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![space_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                ))
            })
            .map_err(|err| err.to_string())?;
        rows.map(|row| {
            let (path, kind, size, mtime_ns, hash) = row.map_err(|err| err.to_string())?;
            Ok(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(hash)?, entry_rev: 0 })
        })
        .collect()
    }

    pub fn base_count(&self) -> Result<i64, String> {
        self.conn.query_row("SELECT count(*) FROM base_entries", [], |row| row.get(0)).map_err(|err| err.to_string())
    }

    pub fn enqueue_outbox(&mut self, op: &LocalOutboxOp) -> Result<(), String> {
        self.enqueue_outbox_batch(std::slice::from_ref(op))
    }

    pub fn enqueue_outbox_batch(&mut self, ops: &[LocalOutboxOp]) -> Result<(), String> {
        if ops.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let now = now_secs();
        {
            let mut select = tx
                .prepare("SELECT payload_json FROM outbox WHERE space_id=?1 AND path=?2")
                .map_err(|err| err.to_string())?;
            let mut upsert = tx
                .prepare(
                    "INSERT INTO outbox(op_id,space_id,path,payload_json,created_at) VALUES(?1,?2,?3,?4,?5)
                     ON CONFLICT(space_id,path) DO UPDATE SET op_id=excluded.op_id, payload_json=excluded.payload_json, created_at=excluded.created_at",
                )
                .map_err(|err| err.to_string())?;
            for op in ops {
                let existing: Option<String> = select
                    .query_row(params![op.space_id, op.path], |row| row.get(0))
                    .optional()
                    .map_err(|err| err.to_string())?;
                let mut chosen = op.clone();
                let mut keep = false;
                if let Some(json) = existing {
                    if let Ok(prev) = serde_json::from_str::<LocalOutboxOp>(&json) {
                        if prev.same_intent(op) {
                            if prev.mtime_ns == op.mtime_ns {
                                continue;
                            }
                            chosen.op_id = prev.op_id;
                            keep = true;
                        }
                    }
                }
                if !keep {
                    chosen.op_id = format!("op-{}", uuid::Uuid::new_v4().simple());
                }
                let payload = serde_json::to_string(&chosen).map_err(|err| err.to_string())?;
                upsert
                    .execute(params![chosen.op_id, chosen.space_id, chosen.path, payload, now])
                    .map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn outbox_batch(&self, limit: usize) -> Result<Vec<LocalOutboxOp>, String> {
        self.read_outbox_batch(None, limit)
    }

    pub fn outbox_batch_for_space(&self, space_id: &str, limit: usize) -> Result<Vec<LocalOutboxOp>, String> {
        self.read_outbox_batch(Some(space_id), limit)
    }

    fn read_outbox_batch(&self, space_id: Option<&str>, limit: usize) -> Result<Vec<LocalOutboxOp>, String> {
        let sql = match space_id {
            Some(_) => "SELECT payload_json FROM outbox WHERE space_id=?1 ORDER BY seq LIMIT ?2",
            None => "SELECT payload_json FROM outbox ORDER BY seq LIMIT ?1",
        };
        let payloads = {
            let mut stmt = self.conn.prepare(sql).map_err(|err| err.to_string())?;
            match space_id {
                Some(space_id) => {
                    let rows = stmt.query_map(params![space_id, limit as i64], |row| row.get::<_, String>(0))
                        .map_err(|err| err.to_string())?;
                    rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?
                }
                None => {
                    let rows = stmt.query_map(params![limit as i64], |row| row.get::<_, String>(0))
                        .map_err(|err| err.to_string())?;
                    rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?
                }
            }
        };
        payloads.into_iter().map(|text| serde_json::from_str(&text).map_err(|err| err.to_string())).collect()
    }

    pub fn outbox_all(&self) -> Result<Vec<LocalOutboxOp>, String> {
        self.outbox_batch(1_000_000)
    }

    pub fn outbox_path_pairs(&self, space_id: &str) -> Result<Vec<(String, String)>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT op_id, path FROM outbox WHERE space_id=?1")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![space_id], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
            .map_err(|err| err.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())
    }

    pub fn ack_outbox(&mut self, op_ids: &[String]) -> Result<(), String> {
        if op_ids.is_empty() {
            return Ok(());
        }
        let ids = serde_json::to_string(op_ids).map_err(|err| err.to_string())?;
        self.conn.prepare_cached("DELETE FROM outbox WHERE op_id IN (SELECT value FROM json_each(?1))")
            .and_then(|mut stmt| stmt.execute([ids])).map_err(|err| err.to_string())?;
        Ok(())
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
    fn local_cache_skips_unchanged_scans_and_only_writes_differences() {
        let mut store = ClientStore::open_memory().unwrap();
        let records = ["first", "second"].map(|path| LocalEntryRecord {
            path: path.into(), kind: KIND_FILE, size: 1, mtime_ns: 2, stamp: "stamp".into(),
            content_hash: Some([1; 32]), dirty: false,
        });
        store.replace_local_cache("space", &records).unwrap();
        let before = store.conn.total_changes();
        let mut next = records.clone();
        next.reverse();
        store.conn.execute_batch("BEGIN").unwrap();
        store.update_local_cache("space", &records, &next).unwrap();
        store.conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(store.conn.total_changes(), before);
        next[0].dirty = true;
        store.update_local_cache("space", &records, &next[..1]).unwrap();
        assert_eq!(store.conn.total_changes(), before + 2);
        assert_eq!(store.all_local_entries("space").unwrap(), next[..1]);
    }

    #[test]
    fn outbox_batch_ack_is_idempotent_and_uses_space_order() {
        let mut store = ClientStore::open_memory().unwrap();
        let ops: Vec<_> = (0..1501).map(|index| LocalOutboxOp {
            op_id: String::new(), space_id: "s".into(), path: format!("{index}.txt"), kind: "put".into(), size: 1,
            mtime_ns: 5, hash_hex: "aa".into(), base_kind: 0, base_size: 0, base_hash_hex: String::new(), transfer_id: String::new(),
        }).collect();
        store.enqueue_outbox_batch(&ops).unwrap();
        let changes = store.conn.total_changes();
        store.enqueue_outbox_batch(&ops).unwrap();
        assert_eq!(store.conn.total_changes(), changes);
        let mut updated = ops[0].clone();
        updated.size += 1;
        store.enqueue_outbox(&updated).unwrap();
        assert_eq!(store.conn.total_changes(), changes + 1);
        let ids: Vec<_> = store.outbox_batch_for_space("s", 1500).unwrap().into_iter().map(|op| op.op_id).collect();
        for _ in 0..2 {
            store.ack_outbox(&ids).unwrap();
            assert_eq!(store.outbox_count().unwrap(), 1);
        }
        let mut stmt = store.conn.prepare("EXPLAIN QUERY PLAN SELECT payload_json FROM outbox WHERE space_id=?1 ORDER BY seq LIMIT ?2").unwrap();
        let plan = stmt.query_map(params!["s", 1500], |row| row.get::<_, String>(3)).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert!(plan.iter().any(|line| line.contains("outbox_space_seq")), "{plan:?}");
        assert!(!plan.iter().any(|line| line.contains("TEMP B-TREE")), "{plan:?}");
    }

    #[test]
    fn identity_outbox_supersede_and_restart_persistence() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("index.sqlite3");
        let mut store = ClientStore::open(&db).unwrap();
        let id1 = store.client_id().unwrap();
        let op1 = LocalOutboxOp { op_id: "template1".into(), space_id: "s".into(), path: "a.txt".into(), kind: "put".into(), size: 3, mtime_ns: 5, hash_hex: "aa".into(), base_kind: 0, base_size: 0, base_hash_hex: String::new(), transfer_id: "t1".into() };
        store.enqueue_outbox(&op1).unwrap();
        let assigned1 = store.outbox_batch_for_space("s", 10).unwrap()[0].op_id.clone();
        let changes = store.conn.total_changes();
        store.enqueue_outbox(&op1).unwrap();
        assert_eq!(store.conn.total_changes(), changes);

        // Same intent re-enqueued by periodic scan keeps the SAME op_id for idempotent server retries.
        let mut retry = op1.clone();
        retry.mtime_ns = 99;
        store.enqueue_outbox(&retry).unwrap();
        let kept = store.outbox_batch_for_space("s", 10).unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].op_id, assigned1);
        assert_eq!(kept[0].mtime_ns, 99);

        // Changed content is a NEW intent and supersedes old op_id; stale ack of old op_id does not delete it.
        let mut op2 = op1.clone();
        op2.hash_hex = "bb".into();
        store.enqueue_outbox(&op2).unwrap();
        let assigned2 = store.outbox_batch_for_space("s", 10).unwrap()[0].op_id.clone();
        assert_ne!(assigned2, assigned1);
        store.ack_outbox(&[assigned1]).unwrap();
        assert_eq!(store.outbox_count().unwrap(), 1, "stale ack must not delete superseding outbox op");
        drop(store);

        let mut reopened = ClientStore::open(&db).unwrap();
        assert_eq!(reopened.client_id().unwrap(), id1);
        assert_eq!(reopened.outbox_batch_for_space("s", 10).unwrap()[0].op_id, assigned2);
        reopened.ack_outbox(std::slice::from_ref(&assigned2)).unwrap();
        assert_eq!(reopened.outbox_count().unwrap(), 0);

        // A genuinely new user action after ack (identical content deleted again) gets a FRESH op_id.
        reopened.enqueue_outbox(&op2).unwrap();
        let assigned3 = reopened.outbox_batch_for_space("s", 10).unwrap()[0].op_id.clone();
        assert_ne!(assigned3, assigned2);
    }

    #[test]
    fn outbox_batches_are_isolated_by_space_and_limit() {
        let mut store = ClientStore::open_memory().unwrap();
        for (space, path) in [("old-server#1", "old.txt"), ("new-server#1", "new.txt")] {
            store.enqueue_outbox(&LocalOutboxOp {
                op_id: format!("{space}-op"),
                space_id: space.into(),
                path: path.into(),
                kind: "put".into(),
                size: 1,
                mtime_ns: 1,
                hash_hex: "aa".into(),
                base_kind: 0,
                base_size: 0,
                base_hash_hex: String::new(),
                transfer_id: format!("{space}-transfer"),
            }).unwrap();
        }

        let current = store.outbox_batch_for_space("new-server#1", 1).unwrap();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].path, "new.txt");
        assert!(store.outbox_batch_for_space("missing#1", 10).unwrap().is_empty());
        assert_eq!(store.outbox_count().unwrap(), 2);
    }

    #[test]
    fn rekey_space_moves_cursor_base_and_outbox_json_and_merges_paths() {
        let mut store = ClientStore::open_memory().unwrap();
        let legacy_a = "10.0.0.1:8443#7";
        let canonical = "ca-abc#7";
        let legacy_b = "10.0.0.2:8443#7";

        store.replace_base_snapshot(legacy_a, 42, 1, "1:2", &[EntryRecord {
            path: "a.txt".into(), kind: KIND_FILE, size: 3, mtime_ns: 10, content_hash: Some([1; 32]), entry_rev: 42,
        }]).unwrap();
        let op_a = LocalOutboxOp {
            op_id: "op-a".into(), space_id: legacy_a.into(), path: "a.txt".into(), kind: "put".into(),
            size: 4, mtime_ns: 20, hash_hex: hex_digest(&[0xbb; 32]), base_kind: 0, base_size: 0, base_hash_hex: String::new(), transfer_id: "tr-a".into(),
        };
        store.enqueue_outbox(&op_a).unwrap();
        let stored_a_op_id = store.outbox_batch_for_space(legacy_a, 10).unwrap()[0].op_id.clone();

        assert!(store.rekey_space(legacy_a, canonical, 1, "1:2").unwrap());
        assert!(store.space_state(legacy_a).unwrap().is_none());
        assert!(store.outbox_batch_for_space(legacy_a, 10).unwrap().is_empty());
        let moved = store.space_state(canonical).unwrap().unwrap();
        assert_eq!(moved.last_server_rev, 42);
        assert!(moved.base_initialized);
        assert_eq!(store.all_base_entries(canonical).unwrap().len(), 1);
        let canonical_ops = store.outbox_batch_for_space(canonical, 10).unwrap();
        assert_eq!(canonical_ops.len(), 1);
        assert_eq!(canonical_ops[0].op_id, stored_a_op_id);
        assert_eq!(canonical_ops[0].space_id, canonical);
        assert_ne!(canonical_ops[0].transfer_id, "tr-a");
        let refreshed = LocalOutboxOp { transfer_id: canonical_ops[0].transfer_id.clone(), ..canonical_ops[0].clone() };
        assert!(canonical_ops[0].same_intent(&refreshed));
        assert!(!store.rekey_space(legacy_a, canonical, 1, "1:2").unwrap());

        store.replace_base_snapshot(legacy_b, 50, 2, "1:2", &[EntryRecord {
            path: "b.txt".into(), kind: KIND_FILE, size: 5, mtime_ns: 30, content_hash: Some([2; 32]), entry_rev: 50,
        }]).unwrap();
        let mut op_b_dup = op_a.clone();
        op_b_dup.space_id = legacy_b.into();
        let mut op_b_new = op_b_dup.clone();
        op_b_new.path = "b.txt".into();
        store.enqueue_outbox_batch(&[op_b_dup, op_b_new]).unwrap();

        assert!(store.rekey_space(legacy_b, canonical, 2, "1:2").unwrap());
        let after_merge = store.space_state(canonical).unwrap().unwrap();
        assert_eq!(after_merge.last_server_rev, 50);
        assert_eq!(after_merge.filter_version, 2);
        assert!(after_merge.base_initialized);
        assert_eq!(store.all_base_entries(canonical).unwrap().len(), 1);
        assert!(store.all_base_entries(canonical).unwrap().iter().any(|e| e.path == "b.txt"));
        let mut merged_paths: Vec<String> = store.outbox_batch_for_space(canonical, 10).unwrap().into_iter().map(|o| {
            assert_eq!(o.space_id, canonical);
            o.path
        }).collect();
        merged_paths.sort();
        assert_eq!(merged_paths, vec!["a.txt", "b.txt"]);
        assert_eq!(store.outbox_count().unwrap(), 2);
    }

    #[test]
    fn snapshot_and_applied_cursor_cas_are_atomic() {
        let mut store = ClientStore::open_memory().unwrap();
        store.ensure_space("s1", 1, "1:2").unwrap();
        let snapshot = vec![EntryRecord { path: "a".into(), kind: KIND_FILE, size: 10, mtime_ns: 99, content_hash: Some([1; 32]), entry_rev: 3 }];
        store.replace_base_snapshot("s1", 3, 1, "1:2", &snapshot).unwrap();
        assert_eq!(store.space_state("s1").unwrap().unwrap().last_server_rev, 3);
        assert!(store.space_state("s1").unwrap().unwrap().base_initialized);

        let changes = vec![BaseEntryUpdate { path: "a".into(), delete: true, value: None }];
        assert!(store.commit_applied_events("s1", 2, 4, None, &changes, &[]).is_err());
        store.commit_applied_events("s1", 3, 4, Some(2), &changes, &[]).unwrap();
        assert_eq!(store.base_count().unwrap(), 0);
        let state = store.space_state("s1").unwrap().unwrap();
        assert_eq!(state.last_server_rev, 4);
        assert_eq!(state.filter_version, 2);
        assert!(state.base_initialized);
    }
}
