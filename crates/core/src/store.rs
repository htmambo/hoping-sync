use crate::hash::{digest_from_slice, Digest};
use crate::merge::{decide_server_op, ClientIntent, EntryState, FileMeta, ServerDecision};
use crate::range::RangeSet;
use crate::rules::{path_norm, validate_relative_path};
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub const SERVER_SCHEMA_VERSION: i32 = 1;

pub const KIND_FILE: i32 = 1;
pub const KIND_DIR: i32 = 2;
pub const KIND_DELETED: i32 = 3;

pub const EVENT_UPSERT_FILE: u32 = 1;
pub const EVENT_UPSERT_DIR: u32 = 2;
pub const EVENT_DELETE: u32 = 3;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS spaces (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    root_path TEXT NOT NULL,
    root_dev INTEGER NOT NULL,
    root_ino INTEGER NOT NULL,
    filter_json TEXT NOT NULL,
    filter_version INTEGER NOT NULL DEFAULT 1,
    delete_propagation INTEGER NOT NULL DEFAULT 0,
    head_rev INTEGER NOT NULL DEFAULT 0,
    tombstone_ttl_secs INTEGER NOT NULL DEFAULT 2592000,
    min_change_rev INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS clients (
    id TEXT PRIMARY KEY,
    cert_fingerprint TEXT NOT NULL UNIQUE,
    device_name TEXT NOT NULL,
    disabled INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS client_acl (
    space_id INTEGER NOT NULL REFERENCES spaces(id),
    client_id TEXT NOT NULL REFERENCES clients(id),
    can_read INTEGER NOT NULL DEFAULT 1,
    can_write INTEGER NOT NULL DEFAULT 1,
    can_delete INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (space_id, client_id)
);
CREATE TABLE IF NOT EXISTS entries (
    space_id INTEGER NOT NULL,
    path TEXT NOT NULL,
    path_norm TEXT NOT NULL,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL DEFAULT 0,
    mtime_ns INTEGER NOT NULL DEFAULT 0,
    content_hash BLOB,
    entry_rev INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (space_id, path)
) WITHOUT ROWID;
CREATE UNIQUE INDEX IF NOT EXISTS entries_live_norm
    ON entries(space_id, path_norm) WHERE kind != 3;
CREATE TABLE IF NOT EXISTS changes (
    space_id INTEGER NOT NULL,
    rev INTEGER NOT NULL,
    path TEXT NOT NULL,
    kind INTEGER NOT NULL,
    size INTEGER NOT NULL DEFAULT 0,
    mtime_ns INTEGER NOT NULL DEFAULT 0,
    content_hash BLOB,
    origin_client TEXT,
    filter_version INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (space_id, rev)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS client_cursors (
    space_id INTEGER NOT NULL,
    client_id TEXT NOT NULL,
    ack_rev INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    PRIMARY KEY (space_id, client_id)
);
CREATE TABLE IF NOT EXISTS ingest_sessions (
    transfer_id TEXT PRIMARY KEY,
    space_id INTEGER NOT NULL,
    target_path TEXT NOT NULL,
    expected_size INTEGER NOT NULL,
    expected_hash BLOB NOT NULL,
    mtime_ns INTEGER NOT NULL,
    temp_path TEXT NOT NULL,
    received_bytes INTEGER NOT NULL DEFAULT 0,
    state INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ingest_ranges (
    transfer_id TEXT NOT NULL REFERENCES ingest_sessions(transfer_id),
    start INTEGER NOT NULL,
    end INTEGER NOT NULL,
    PRIMARY KEY (transfer_id, start)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS ingest_chunks (
    transfer_id TEXT NOT NULL REFERENCES ingest_sessions(transfer_id),
    idx INTEGER NOT NULL,
    offset INTEGER NOT NULL,
    size INTEGER NOT NULL,
    leaf_hash BLOB NOT NULL,
    PRIMARY KEY (transfer_id, idx)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS pending_ops (
    op_id TEXT PRIMARY KEY,
    space_id INTEGER NOT NULL,
    kind TEXT NOT NULL,
    path TEXT NOT NULL,
    temp_path TEXT,
    expected_hash BLOB,
    new_hash BLOB,
    new_size INTEGER,
    new_mtime_ns INTEGER,
    state INTEGER NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS client_tokens (
    token_hash BLOB PRIMARY KEY,
    client_id TEXT NOT NULL,
    space_id INTEGER NOT NULL,
    device_name TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS file_blocks (
    content_hash BLOB NOT NULL,
    block_index INTEGER NOT NULL,
    size INTEGER NOT NULL,
    leaf_hash BLOB NOT NULL,
    PRIMARY KEY (content_hash, block_index)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS processed_ops (
    client_id TEXT NOT NULL,
    op_id TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (client_id, op_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS entries_live_hash_size
    ON entries(space_id, size, content_hash, entry_rev DESC) WHERE kind = 1;
CREATE INDEX IF NOT EXISTS pending_ops_kind_created
    ON pending_ops(kind, created_at);
CREATE INDEX IF NOT EXISTS pending_ops_kind_space_created
    ON pending_ops(kind, space_id, created_at);
CREATE INDEX IF NOT EXISTS processed_ops_created
    ON processed_ops(created_at);
"#;

fn now_secs() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64
}

fn to_i64(value: u64) -> Result<i64, String> {
    i64::try_from(value).map_err(|_| "整数超出 SQLite INTEGER 范围".into())
}

fn from_i64(value: i64) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| "数据库包含负数尺寸或偏移".into())
}

fn blob_opt(hash: Option<Digest>) -> Option<Vec<u8>> {
    hash.map(|h| h.to_vec())
}

fn digest_opt(value: Option<Vec<u8>>) -> Result<Option<Digest>, String> {
    value.map(|v| digest_from_slice(&v)).transpose()
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpaceRecord {
    pub id: i64,
    pub name: String,
    pub root_path: String,
    pub root_dev: i64,
    pub root_ino: i64,
    pub filter_json: String,
    pub filter_version: u32,
    pub delete_propagation: bool,
    pub head_rev: i64,
    /// Days-old-deleted files are kept in the trash for this many seconds.
    pub tombstone_ttl_secs: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EntryRecord {
    pub path: String,
    pub kind: i32,
    pub size: i64,
    pub mtime_ns: i64,
    pub content_hash: Option<Digest>,
    pub entry_rev: i64,
}

impl EntryRecord {
    pub fn state(&self) -> Result<EntryState, String> {
        match self.kind {
            KIND_FILE => Ok(EntryState::File(FileMeta {
                size: from_i64(self.size)?,
                mtime_ns: self.mtime_ns,
                hash: self.content_hash.ok_or_else(|| format!("文件缺少摘要：{}", self.path))?,
            })),
            KIND_DIR => Ok(EntryState::Dir),
            KIND_DELETED => Ok(EntryState::Tombstone),
            other => Err(format!("未知条目类型 {other}")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ClientChangeInput {
    pub op_id: String,
    pub path: String,
    pub base_kind: u32,
    pub base_size: u64,
    pub base_hash: Option<Digest>,
    pub intent: ClientIntent,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EntryValue {
    pub kind: i32,
    pub size: u64,
    pub mtime_ns: i64,
    pub hash: Option<Digest>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PlannedKind {
    PutEntry { value: EntryValue, event_kind: u32 },
    Noop { outcome: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlannedOp {
    pub op_id: String,
    /// Original client request path (before conflict renaming).
    pub request_path: String,
    /// Target path written in this space.
    pub path: String,
    pub expected_entry_rev: Option<i64>,
    pub kind: PlannedKind,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OpResult {
    pub op_id: String,
    pub outcome: String,
    pub entry_rev: i64,
    pub detail_path: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CommitOutcome {
    pub head_rev: i64,
    pub results: Vec<OpResult>,
}

pub type IngestLeafItem = (u64, u64, Digest);
pub type IngestLeafBatch = (String, Vec<IngestLeafItem>);

pub struct ClientBatchCommit<'a> {
    pub space_id: i64,
    pub client_id: &'a str,
    pub filter_version: u32,
    pub planned: &'a [PlannedOp],
    pub consumed_tids: &'a [String],
    pub retain_tids: &'a std::collections::HashSet<String>,
    pub journal_id: &'a str,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChangeRecord {
    pub rev: i64,
    pub path: String,
    pub event_kind: u32,
    pub entry: EntryRecord,
    pub origin_client: String,
    pub origin_device: String,
    pub filter_version: u32,
}

#[derive(Clone, Debug)]
pub struct IngestSpec {
    pub transfer_id: String,
    pub space_id: i64,
    pub target_path: String,
    pub expected_size: u64,
    pub expected_hash: Digest,
    pub mtime_ns: i64,
    pub temp_path: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingOpRecord {
    pub op_id: String,
    pub space_id: i64,
    pub kind: String,
    pub path: String,
    pub temp_path: Option<String>,
    pub state: i32,
}

pub struct ServerStore {
    conn: Connection,
    /// Backing database file path. `None` for in-memory stores, which cannot
    /// share data across separate connections and thus have no reader path.
    db_path: Option<PathBuf>,
}

impl ServerStore {
    pub fn open(path: &Path, strict_sync: bool) -> Result<Self, String> {
        let conn = Connection::open(path).map_err(|err| err.to_string())?;
        Self::init(conn, strict_sync, Some(path.to_path_buf()))
    }

    pub fn open_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|err| err.to_string())?;
        Self::init(conn, true, None)
    }

    fn init(conn: Connection, strict_sync: bool, db_path: Option<PathBuf>) -> Result<Self, String> {
        conn.execute_batch(&format!(
            "PRAGMA journal_mode=WAL;\nPRAGMA synchronous={};\nPRAGMA foreign_keys=ON;\nPRAGMA busy_timeout=5000;\nPRAGMA cache_size=-32768;\nPRAGMA temp_store=MEMORY;\nPRAGMA mmap_size=268435456;\n",
            if strict_sync { "FULL" } else { "NORMAL" }
        ))
        .map_err(|err| err.to_string())?;
        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|err| err.to_string())?;
        if version > SERVER_SCHEMA_VERSION {
            return Err(format!("服务端数据库版本 {version} 高于程序支持版本 {SERVER_SCHEMA_VERSION}"));
        }
        conn.execute_batch(SCHEMA_SQL).map_err(|err| err.to_string())?;
        let has_payload: bool = {
            let mut stmt = conn.prepare("PRAGMA table_info(pending_ops)").map_err(|err| err.to_string())?;
            let names = stmt.query_map([], |row| row.get::<_, String>(1)).map_err(|err| err.to_string())?
                .collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?;
            names.iter().any(|n| n == "payload_json")
        };
        if !has_payload {
            conn.execute("ALTER TABLE pending_ops ADD COLUMN payload_json TEXT NOT NULL DEFAULT ''", []).map_err(|err| err.to_string())?;
        }
        let has_min_change_rev: bool = {
            let mut stmt = conn.prepare("PRAGMA table_info(spaces)").map_err(|err| err.to_string())?;
            let names = stmt.query_map([], |row| row.get::<_, String>(1)).map_err(|err| err.to_string())?
                .collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?;
            names.iter().any(|n| n == "min_change_rev")
        };
        if !has_min_change_rev {
            // 0 means the change log is complete from rev 0, i.e. nothing was pruned yet.
            conn.execute("ALTER TABLE spaces ADD COLUMN min_change_rev INTEGER NOT NULL DEFAULT 0", []).map_err(|err| err.to_string())?;
        }
        conn.execute_batch(&format!("PRAGMA user_version={SERVER_SCHEMA_VERSION};"))
            .map_err(|err| err.to_string())?;
        Ok(Self { conn, db_path })
    }

    /// Returns a read-only view over this store's database. Only available
    /// when the store was opened from a file (not in-memory).
    pub fn reader(&self) -> Option<ServerStoreReader> {
        self.db_path.as_ref().map(|p| ServerStoreReader {
            db_path: p.clone(),
            pool: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        })
    }

    pub fn create_space(
        &mut self,
        name: &str,
        root_path: &str,
        root_dev: i64,
        root_ino: i64,
        filter_json: &str,
        delete_propagation: bool,
    ) -> Result<i64, String> {
        if name.trim().is_empty() || name.contains(['/', '\0']) {
            return Err("Space 名称不能为空且不能包含 '/'".into());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        tx.execute(
            "INSERT INTO spaces(name, root_path, root_dev, root_ino, filter_json, delete_propagation) VALUES(?1,?2,?3,?4,?5,?6)",
            params![name, root_path, root_dev, root_ino, filter_json, delete_propagation],
        )
        .map_err(|err| format!("创建 Space 失败：{err}"))?;
        let id = tx.last_insert_rowid();
        tx.commit().map_err(|err| err.to_string())?;
        Ok(id)
    }

    fn map_space(row: &rusqlite::Row<'_>) -> rusqlite::Result<SpaceRecord> {
        let filter_version: i64 = row.get(6)?;
        Ok(SpaceRecord {
            id: row.get(0)?,
            name: row.get(1)?,
            root_path: row.get(2)?,
            root_dev: row.get(3)?,
            root_ino: row.get(4)?,
            filter_json: row.get(5)?,
            filter_version: filter_version as u32,
            delete_propagation: row.get::<_, i64>(7)? != 0,
            head_rev: row.get(8)?,
            tombstone_ttl_secs: row.get(9)?,
        })
    }

    /// Lowest revision still present in the space's change log. A client whose
    /// cursor is below it has missed pruned events and must resync from a snapshot.
    pub fn min_change_rev(&self, space_id: i64) -> Result<i64, String> {
        query_min_change_rev(&self.conn, space_id)
    }

    pub fn space_by_id(&self, id: i64) -> Result<Option<SpaceRecord>, String> {
        query_space_by_id(&self.conn, id)
    }

    pub fn space_by_name(&self, name: &str) -> Result<Option<SpaceRecord>, String> {
        self.conn
            .query_row(
                "SELECT id,name,root_path,root_dev,root_ino,filter_json,filter_version,delete_propagation,head_rev,tombstone_ttl_secs FROM spaces WHERE name=?1",
                params![name],
                Self::map_space,
            )
            .optional()
            .map_err(|err| err.to_string())
    }

    pub fn list_spaces(&self) -> Result<Vec<SpaceRecord>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT id,name,root_path,root_dev,root_ino,filter_json,filter_version,delete_propagation,head_rev,tombstone_ttl_secs FROM spaces ORDER BY id")
            .map_err(|err| err.to_string())?;
        let rows = stmt.query_map([], Self::map_space).map_err(|err| err.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())
    }

    pub fn register_client(&mut self, id: &str, fingerprint: &str, device_name: &str) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO clients(id, cert_fingerprint, device_name, created_at) VALUES(?1,?2,?3,?4)",
                params![id, fingerprint, device_name, now_secs()],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn client_count(&self) -> Result<i64, String> {
        self.conn
            .query_row("SELECT count(*) FROM clients WHERE disabled=0", [], |row| row.get(0))
            .map_err(|err| err.to_string())
    }

    fn current_entry(db: &Connection, space_id: i64, path: &str) -> Result<Option<EntryRecord>, String> {
        db.query_row(
            "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND path=?2",
            params![space_id, path],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()
        .map_err(|err| err.to_string())?
        .map(|(path, kind, size, mtime_ns, hash, entry_rev)| {
            Ok(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(hash)?, entry_rev })
        })
        .transpose()
    }

    pub fn entry_at(&self, space_id: i64, path: &str) -> Result<Option<EntryRecord>, String> {
        Self::current_entry(&self.conn, space_id, path)
    }

    pub fn entries_for_space(&self, space_id: i64, include_deleted: bool) -> Result<Vec<EntryRecord>, String> {
        let sql = if include_deleted {
            "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 ORDER BY path"
        } else {
            "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind != 3 ORDER BY path"
        };
        let mut stmt = self.conn.prepare(sql).map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![space_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<Vec<u8>>>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            })
            .map_err(|err| err.to_string())?;
        rows.map(|row| {
            let (path, kind, size, mtime_ns, hash, entry_rev) = row.map_err(|err| err.to_string())?;
            Ok(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(hash)?, entry_rev })
        })
        .collect()
    }

    fn base_state(input: &ClientChangeInput) -> Result<EntryState, String> {
        match input.base_kind {
            0 => Ok(EntryState::Absent),
            1 => Ok(EntryState::File(FileMeta {
                size: input.base_size,
                mtime_ns: 0,
                hash: input.base_hash.ok_or_else(|| "base_kind 为文件时缺少 base_hash".to_string())?,
            })),
            2 => Ok(EntryState::Dir),
            3 => Ok(EntryState::Tombstone),
            other => Err(format!("未知 base_kind {other}")),
        }
    }

    pub fn plan_client_batch(
        &self,
        space_id: i64,
        filter_version: u32,
        device: &str,
        ops: &[ClientChangeInput],
    ) -> Result<Vec<PlannedOp>, String> {
        let space = self.space_by_id(space_id)?.ok_or("Space 不存在")?;
        if space.filter_version != filter_version {
            return Err(format!("过滤规则版本不一致（客户端 {filter_version}，服务端 {}）", space.filter_version));
        }
        // Pre-reserve every request path so conflict copies can never collide
        // with another operation's target path in the same batch.
        let mut reserved: BTreeSet<String> = ops.iter().map(|input| input.path.clone()).collect();
        let mut seen_op_ids = HashSet::with_capacity(ops.len());
        let mut seen_input_paths = HashSet::with_capacity(ops.len());

        let paths: Vec<_> = reserved.iter().cloned().collect();
        let entries = self.entries_at_many(space_id, &paths)?;
        let mut planned = Vec::with_capacity(ops.len());
        for input in ops {
            validate_relative_path(&input.path)?;
            if input.op_id.trim().is_empty() {
                return Err("op_id 不能为空".into());
            }
            if !seen_op_ids.insert(input.op_id.as_str()) || !seen_input_paths.insert(input.path.as_str()) {
                continue;
            }
            let current = entries.get(&input.path);
            let expected_entry_rev = current.as_ref().map(|entry| entry.entry_rev);
            let base = Self::base_state(input)?;
            let server_state = match &current {
                Some(entry) => entry.state()?,
                None => EntryState::Absent,
            };
            let decision = decide_server_op(
                &input.path,
                &base,
                &server_state,
                &input.intent,
                device,
                space.delete_propagation,
                &mut reserved,
            )?;
            let kind = match (decision, &input.intent) {
                (ServerDecision::Apply, ClientIntent::Put(meta)) => PlannedKind::PutEntry {
                    value: EntryValue { kind: KIND_FILE, size: meta.size, mtime_ns: meta.mtime_ns, hash: Some(meta.hash) },
                    event_kind: EVENT_UPSERT_FILE,
                },
                (ServerDecision::Apply, ClientIntent::Mkdir) => PlannedKind::PutEntry {
                    value: EntryValue { kind: KIND_DIR, size: 0, mtime_ns: 0, hash: None },
                    event_kind: EVENT_UPSERT_DIR,
                },
                (ServerDecision::Apply, ClientIntent::Remove) => {
                    let old = current.as_ref();
                    PlannedKind::PutEntry {
                        value: EntryValue {
                            kind: KIND_DELETED,
                            size: old.map_or(0, |e| e.size).max(0) as u64,
                            mtime_ns: old.map_or(0, |e| e.mtime_ns),
                            hash: old.and_then(|e| e.content_hash),
                        },
                        event_kind: EVENT_DELETE,
                    }
                }
                (ServerDecision::SaveAsConflict { conflict_path }, ClientIntent::Put(meta)) => {
                    let mut candidate = conflict_path;
                    let mut lookup = self.conn.prepare_cached("SELECT kind,entry_rev FROM entries WHERE space_id=?1 AND path=?2")
                        .map_err(|err| err.to_string())?;
                    let conflict_rev = loop {
                        let entry = lookup.query_row(params![space_id, candidate], |row| {
                            Ok((row.get::<_, i32>(0)?, row.get::<_, i64>(1)?))
                        }).optional().map_err(|err| err.to_string())?;
                        match entry {
                            None => break None,
                            Some((KIND_DELETED, rev)) => break Some(rev),
                            Some(_) => {}
                        }
                        candidate = crate::rules::conflict_name(
                            &input.path,
                            device,
                            &crate::hash::hex_digest(&meta.hash),
                            &mut reserved,
                        )?;
                    };
                    planned.push(PlannedOp {
                        op_id: input.op_id.clone(),
                        request_path: input.path.clone(),
                        path: candidate,
                        expected_entry_rev: conflict_rev,
                        kind: PlannedKind::PutEntry {
                            value: EntryValue { kind: KIND_FILE, size: meta.size, mtime_ns: meta.mtime_ns, hash: Some(meta.hash) },
                            event_kind: EVENT_UPSERT_FILE,
                        },
                    });
                    continue;
                }
                (ServerDecision::AlreadyConverged, _) => PlannedKind::Noop { outcome: "already_converged".into() },
                (ServerDecision::RejectAndPullServer, _) => PlannedKind::Noop { outcome: "pull_server".into() },
                (ServerDecision::RejectPathTypeConflict, _) => PlannedKind::Noop { outcome: "path_type_conflict".into() },
                (ServerDecision::SaveAsConflict { .. }, _) => return Err("非文件内容产生了冲突路径决策".into()),
            };
            planned.push(PlannedOp { op_id: input.op_id.clone(), request_path: input.path.clone(), path: input.path.clone(), expected_entry_rev, kind });
        }
        Ok(planned)
    }

    pub fn commit_planned(
        &mut self,
        space_id: i64,
        client_id: &str,
        filter_version: u32,
        planned: &[PlannedOp],
    ) -> Result<CommitOutcome, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let outcome = Self::commit_planned_in_tx(&tx, space_id, client_id, filter_version, planned, None)?;
        tx.commit().map_err(|err| err.to_string())?;
        Ok(outcome)
    }

    /// Commits a client batch and atomically cleans consumed ingest rows and the
    /// recovery journal in the SAME SQLite transaction. `retain_tids` are ingest
    /// sessions still owned by another active connection and must not be deleted.
    pub fn commit_client_batch(&mut self, req: &ClientBatchCommit<'_>) -> Result<CommitOutcome, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let all_ids: Vec<String> = req.planned.iter().map(|p| p.op_id.clone()).collect();
        let prefetched = query_processed_results(&tx, req.client_id, &all_ids)?;
        let outcome = Self::commit_planned_in_tx(&tx, req.space_id, req.client_id, req.filter_version, req.planned, Some(&prefetched))?;
        {
            let mut del_ranges = tx.prepare("DELETE FROM ingest_ranges WHERE transfer_id=?1").map_err(|err| err.to_string())?;
            let mut del_chunks = tx.prepare("DELETE FROM ingest_chunks WHERE transfer_id=?1").map_err(|err| err.to_string())?;
            let mut del_sessions = tx.prepare("DELETE FROM ingest_sessions WHERE transfer_id=?1").map_err(|err| err.to_string())?;
            for tid in req.consumed_tids {
                if req.retain_tids.contains(tid) {
                    continue;
                }
                del_ranges.execute(params![tid]).map_err(|err| err.to_string())?;
                del_chunks.execute(params![tid]).map_err(|err| err.to_string())?;
                del_sessions.execute(params![tid]).map_err(|err| err.to_string())?;
            }
        }
        tx.execute("DELETE FROM pending_ops WHERE op_id=?1", params![req.journal_id]).map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())?;
        Ok(outcome)
    }

    fn commit_planned_in_tx(
        tx: &Transaction<'_>,
        space_id: i64,
        client_id: &str,
        filter_version: u32,
        planned: &[PlannedOp],
        prefetched_cache: Option<&std::collections::HashMap<String, OpResult>>,
    ) -> Result<CommitOutcome, String> {
        let (mut head_rev, db_filter_version): (i64, i64) = tx
            .query_row(
                "SELECT head_rev, filter_version FROM spaces WHERE id=?1",
                params![space_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(|err| err.to_string())?;
        if db_filter_version as u32 != filter_version {
            return Err("提交时过滤版本已变化，请重新规划".into());
        }
        let mut results = Vec::with_capacity(planned.len());
        let mut mutated = false;
        let batch_now = now_secs();
        let mut cached_result = tx.prepare_cached("SELECT result_json FROM processed_ops WHERE client_id=?1 AND op_id=?2")
            .map_err(|err| err.to_string())?;
        let mut entry_rev = tx.prepare_cached("SELECT entry_rev FROM entries WHERE space_id=?1 AND path=?2")
            .map_err(|err| err.to_string())?;
        let mut upsert_entry = tx.prepare_cached(
            "INSERT INTO entries(space_id,path,path_norm,kind,size,mtime_ns,content_hash,entry_rev,updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(space_id,path) DO UPDATE SET
               path_norm=excluded.path_norm, kind=excluded.kind, size=excluded.size,
               mtime_ns=excluded.mtime_ns, content_hash=excluded.content_hash,
               entry_rev=excluded.entry_rev, updated_at=excluded.updated_at",
        ).map_err(|err| err.to_string())?;
        let mut insert_change = tx.prepare_cached(
            "INSERT INTO changes(space_id,rev,path,kind,size,mtime_ns,content_hash,origin_client,filter_version,created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        ).map_err(|err| err.to_string())?;
        let mut insert_result = tx.prepare_cached(
            "INSERT INTO processed_ops(client_id,op_id,result_json,created_at) VALUES(?1,?2,?3,?4)",
        ).map_err(|err| err.to_string())?;
        for item in planned {
            if let Some(map) = prefetched_cache {
                if let Some(result) = map.get(&item.op_id) {
                    results.push(result.clone());
                    continue;
                }
            } else {
                let cached: Option<String> = cached_result
                    .query_row(
                        params![client_id, item.op_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|err| err.to_string())?;
                if let Some(json) = cached {
                    let result: OpResult = serde_json::from_str(&json).map_err(|err| err.to_string())?;
                    results.push(result);
                    continue;
                }
            }

            let (result, insert_entry): (OpResult, Option<(&EntryValue, u32)>) = match &item.kind {
                PlannedKind::Noop { outcome } => (
                    OpResult { op_id: item.op_id.clone(), outcome: outcome.clone(), entry_rev: 0, detail_path: item.path.clone() },
                    None,
                ),
                PlannedKind::PutEntry { value, event_kind } => {
                    let current_rev = entry_rev.query_row(params![space_id, item.path], |row| row.get::<_, i64>(0))
                        .optional().map_err(|err| err.to_string())?;
                    if current_rev != item.expected_entry_rev {
                        return Err(format!("路径在规划后已变化，批次回滚重试：{}", item.path));
                    }
                    head_rev += 1;
                    (entry_result(&item.op_id, value.kind, head_rev, &item.path), Some((value, *event_kind)))
                }
            };

            if let Some((value, event_kind)) = insert_entry {
                let size_i64 = to_i64(value.size)?;
                upsert_entry.execute(
                    params![
                        space_id,
                        item.path,
                        path_norm(&item.path),
                        value.kind,
                        size_i64,
                        value.mtime_ns,
                        blob_opt(value.hash),
                        result.entry_rev,
                        batch_now,
                    ],
                )
                .map_err(|err| format!("写入 entries 失败：{err}"))?;
                insert_change.execute(
                    params![
                        space_id,
                        result.entry_rev,
                        item.path,
                        event_kind,
                        size_i64,
                        value.mtime_ns,
                        blob_opt(value.hash),
                        client_id,
                        filter_version,
                        batch_now,
                    ],
                )
                .map_err(|err| format!("写入 changes 失败：{err}"))?;
                mutated = true;
            }

            insert_result.execute(
                params![client_id, item.op_id, serde_json::to_string(&result).map_err(|err| err.to_string())?, batch_now],
            )
            .map_err(|err| err.to_string())?;
            results.push(result);
        }
        if mutated {
            tx.execute("UPDATE spaces SET head_rev=?2 WHERE id=?1", params![space_id, head_rev]).map_err(|err| err.to_string())?;
        }
        Ok(CommitOutcome { head_rev, results })
    }

    pub fn changes_since(&self, space_id: i64, after_rev: i64, limit: usize) -> Result<Vec<ChangeRecord>, String> {
        let mut changes = Vec::new();
        visit_changes(&self.conn, space_id, after_rev, i64::MAX, limit, |change| {
            changes.push(change);
            true
        })?;
        Ok(changes)
    }

    pub fn open_ingest(&mut self, spec: &IngestSpec) -> Result<(), String> {
        self.open_ingest_batch(std::slice::from_ref(spec))
    }

    pub fn open_ingest_batch(&mut self, specs: &[IngestSpec]) -> Result<(), String> {
        self.prepare_ingest_batch(specs).map(|_| ())
    }

    pub fn prepare_ingest_batch(&mut self, specs: &[IngestSpec]) -> Result<Vec<bool>, String> {
        if specs.is_empty() {
            return Ok(Vec::new());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let mut insert = tx.prepare_cached(
            "INSERT INTO ingest_sessions(transfer_id,space_id,target_path,expected_size,expected_hash,mtime_ns,temp_path,updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(transfer_id) DO NOTHING"
        ).map_err(|err| err.to_string())?;
        let now = now_secs();
        let mut fresh = vec![true; specs.len()];
        let mut existing = Vec::new();
        for (index, spec) in specs.iter().enumerate() {
            let inserted = insert.execute(params![
                spec.transfer_id, spec.space_id, spec.target_path, to_i64(spec.expected_size)?,
                spec.expected_hash.as_slice(), spec.mtime_ns, spec.temp_path, now,
            ]).map_err(|err| err.to_string())?;
            if inserted == 0 {
                existing.push(index);
            }
        }
        drop(insert);
        if !existing.is_empty() {
            let resumed: Vec<_> = existing.iter().map(|&index| &specs[index]).collect();
            for (index, empty) in existing.into_iter().zip(check_ingest_sessions(&tx, &resumed)?) {
                fresh[index] = empty;
            }
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(fresh)
    }

    pub fn record_ingest_range(&mut self, transfer_id: &str, start: u64, end: u64) -> Result<(), String> {
        if start >= end {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let exists: bool = tx
            .query_row("SELECT 1 FROM ingest_sessions WHERE transfer_id=?1", params![transfer_id], |_| Ok(()))
            .optional()
            .map_err(|err| err.to_string())?
            .is_some();
        if !exists {
            return Err("上传会话不存在".into());
        }
        let mut min_s = start;
        let mut max_e = end;
        {
            let mut stmt = tx
                .prepare("SELECT start,end FROM ingest_ranges WHERE transfer_id=?1 AND end>=?2 AND start<=?3")
                .map_err(|err| err.to_string())?;
            let rows = stmt
                .query_map(params![transfer_id, to_i64(start)?, to_i64(end)?], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .map_err(|err| err.to_string())?;
            for row in rows {
                let (s, e) = row.map_err(|err| err.to_string())?;
                min_s = min_s.min(from_i64(s)?);
                max_e = max_e.max(from_i64(e)?);
            }
        }
        tx.execute(
            "DELETE FROM ingest_ranges WHERE transfer_id=?1 AND end>=?2 AND start<=?3",
            params![transfer_id, to_i64(min_s)?, to_i64(max_e)?],
        )
        .map_err(|err| err.to_string())?;
        tx.execute(
            "INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,?2,?3)",
            params![transfer_id, to_i64(min_s)?, to_i64(max_e)?],
        )
        .map_err(|err| err.to_string())?;
        tx.execute(
            "UPDATE ingest_sessions SET received_bytes=(SELECT coalesce(sum(end-start),0) FROM ingest_ranges WHERE transfer_id=?1), updated_at=?2 WHERE transfer_id=?1",
            params![transfer_id, now_secs()],
        )
        .map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn missing_ingest_ranges(&self, transfer_id: &str) -> Result<Vec<(u64, u64)>, String> {
        query_missing_ingest_ranges(&self.conn, transfer_id)
    }

    pub fn cleanup_ingest(&mut self, transfer_id: &str) -> Result<(), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        tx.execute("DELETE FROM ingest_ranges WHERE transfer_id=?1", params![transfer_id]).map_err(|err| err.to_string())?;
        tx.execute("DELETE FROM ingest_chunks WHERE transfer_id=?1", params![transfer_id]).map_err(|err| err.to_string())?;
        tx.execute("DELETE FROM ingest_sessions WHERE transfer_id=?1", params![transfer_id]).map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn insert_pending_op(&self, op: &PendingOpRecord) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO pending_ops(op_id,space_id,kind,path,temp_path,state,created_at) VALUES(?1,?2,?3,?4,?5,?6,?7)",
                params![op.op_id, op.space_id, op.kind, op.path, op.temp_path, op.state, now_secs()],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn set_pending_op_state(&self, op_id: &str, state: i32) -> Result<(), String> {
        self.conn
            .execute("UPDATE pending_ops SET state=?2 WHERE op_id=?1", params![op_id, state])
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn pending_ops(&self) -> Result<Vec<PendingOpRecord>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT op_id,space_id,kind,path,temp_path,state FROM pending_ops ORDER BY created_at,op_id")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map([], |row| {
                Ok(PendingOpRecord {
                    op_id: row.get(0)?,
                    space_id: row.get(1)?,
                    kind: row.get(2)?,
                    path: row.get(3)?,
                    temp_path: row.get(4)?,
                    state: row.get(5)?,
                })
            })
            .map_err(|err| err.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())
    }

    pub fn delete_pending_op(&self, op_id: &str) -> Result<(), String> {
        self.conn.execute("DELETE FROM pending_ops WHERE op_id=?1", params![op_id]).map_err(|err| err.to_string())?;
        Ok(())
    }
}

fn entry_result(op_id: &str, kind: i32, rev: i64, path: &str) -> OpResult {
    let outcome = if kind == KIND_DELETED { "deleted" } else { "committed" };
    OpResult { op_id: op_id.to_string(), outcome: outcome.into(), entry_rev: rev, detail_path: path.to_string() }
}



#[derive(Clone, Debug, PartialEq)]
pub struct TokenIdentity {
    pub client_id: String,
    pub device_name: String,
}

/// One ingest session verified by the upload finish stage, ready to be marked.
pub struct IngestReady<'a> {
    pub transfer_id: &'a str,
    pub size: u64,
    pub leaves: &'a [Digest],
}

pub struct IngestInfo {
    pub transfer_id: String,
    pub space_id: i64,
    pub target_path: String,
    pub expected_size: u64,
    pub expected_hash: Digest,
    pub mtime_ns: i64,
    pub temp_path: String,
    pub state: i32,
    pub received_bytes: u64,
}

/// Snapshot of the retention state of a space.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionStats {
    pub space_id: i64,
    pub change_events: i64,
    pub processed_ops: i64,
    pub min_change_rev: i64,
    pub head_rev: i64,
}

fn token_hash(token: &str) -> Digest {
    *blake3::hash(token.as_bytes()).as_bytes()
}

impl ServerStore {
    pub fn issue_space_token(&mut self, space_id: i64, device_name: &str) -> Result<String, String> {
        if self.space_by_id(space_id)?.is_none() {
            return Err("Space 不存在".into());
        }
        let clean_device: String = device_name.chars().filter(|c| c.is_alphanumeric() || *c == '-' || *c == '_').take(32).collect();
        let clean_device = if clean_device.is_empty() { "Client".into() } else { clean_device };
        for _ in 0..16 {
            let raw = uuid::Uuid::new_v4().simple().to_string();
            let client_id = format!("c-{}", &raw[..16]);
            let token = format!("hs1_{}", uuid::Uuid::new_v4().simple().to_string() + &uuid::Uuid::new_v4().simple().to_string());
            let hash = token_hash(&token);
            let tx = self.conn.transaction().map_err(|err| err.to_string())?;
            let client_row = tx.execute(
                "INSERT INTO clients(id, cert_fingerprint, device_name, created_at) VALUES(?1,?2,?3,?4)",
                params![client_id, format!("token:{}", hex_ref(&hash)), clean_device, now_secs()],
            );
            if client_row.is_err() {
                continue;
            }
            tx.execute(
                "INSERT INTO client_tokens(token_hash,client_id,space_id,device_name,created_at) VALUES(?1,?2,?3,?4,?5)",
                params![hash.as_slice(), client_id, space_id, clean_device, now_secs()],
            )
            .map_err(|err| err.to_string())?;
            tx.commit().map_err(|err| err.to_string())?;
            return Ok(token);
        }
        Err("生成客户端令牌冲突，请重试".into())
    }

    pub fn authenticate_token(&self, token: &str, space_id: i64) -> Result<Option<TokenIdentity>, String> {
        query_authenticate_token(&self.conn, token, space_id)
    }

    pub fn revoke_client(&self, client_id: &str) -> Result<(), String> {
        self.conn.execute("UPDATE clients SET disabled=1 WHERE id=?1", params![client_id]).map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn save_batch_journal(&self, op_id: &str, space_id: i64, payload_json: &str) -> Result<(), String> {
        self.conn
            .execute(
                "INSERT INTO pending_ops(op_id,space_id,kind,path,state,payload_json,created_at) VALUES(?1,?2,'client_batch','',0,?3,?4)
                 ON CONFLICT(op_id) DO UPDATE SET payload_json=excluded.payload_json, state=0",
                params![op_id, space_id, payload_json, now_secs()],
            )
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    pub fn batch_journals(&self) -> Result<Vec<(String, String)>, String> {
        query_batch_journals(&self.conn)
    }

    pub fn batch_journals_for_space(&self, space_id: i64) -> Result<Vec<(String, String)>, String> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT op_id,payload_json FROM pending_ops WHERE kind='client_batch' AND space_id=?1 ORDER BY created_at,op_id",
        ).map_err(|err| err.to_string())?;
        let rows = stmt.query_map([space_id], |row| Ok((row.get(0)?, row.get(1)?))).map_err(|err| err.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())
    }

    pub fn ingest_info(&self, transfer_id: &str) -> Result<Option<IngestInfo>, String> {
        query_ingest_info(&self.conn, transfer_id)
    }

    pub fn record_ingest_leaf(&mut self, transfer_id: &str, offset: u64, data: &[u8]) -> Result<(), String> {
        use crate::hash::{leaf_hash, expected_leaves, LEAF_SIZE};
        if !offset.is_multiple_of(LEAF_SIZE) || data.is_empty() || data.len() as u64 > LEAF_SIZE {
            return Err(format!("上传块未按 {LEAF_SIZE} 字节叶块对齐或尺寸非法"));
        }
        let info = self.ingest_info(transfer_id)?.ok_or("上传会话不存在")?;
        let end = offset.checked_add(data.len() as u64).ok_or("偏移溢出")?;
        if end > info.expected_size {
            return Err("上传块超出文件声明大小".into());
        }
        let idx = offset / LEAF_SIZE;
        if idx >= expected_leaves(info.expected_size) {
            return Err("上传块叶序号超出范围".into());
        }
        let is_last = idx + 1 == expected_leaves(info.expected_size);
        if !is_last && data.len() as u64 != LEAF_SIZE {
            return Err("非末尾叶块必须为完整 1 MiB".into());
        }
        let hash = leaf_hash(data);
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        tx.execute(
            "INSERT INTO ingest_chunks(transfer_id,idx,offset,size,leaf_hash) VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(transfer_id,idx) DO UPDATE SET offset=excluded.offset,size=excluded.size,leaf_hash=excluded.leaf_hash",
            params![transfer_id, to_i64(idx)?, to_i64(offset)?, to_i64(data.len() as u64)?, hash.as_slice()],
        )
        .map_err(|err| err.to_string())?;
        record_range_tx(&tx, transfer_id, offset, end)?;
        tx.commit().map_err(|err| err.to_string())
    }

    /// Batched variant of [`ServerStore::record_ingest_leaf`] that commits all
    /// leaf records in one SQLite transaction. Each entry is a pre-hashed leaf:
    /// (offset, size, leaf_hash). The engine computes hashes while the chunk
    /// payload is still in memory, so the store only persists compact records.
    pub fn record_ingest_leaf_batch(
        &mut self,
        transfer_id: &str,
        chunks: &[(u64, u64, Digest)],
    ) -> Result<(), String> {
        use crate::hash::{expected_leaves, LEAF_SIZE};
        if chunks.is_empty() {
            return Ok(());
        }
        let info = self.ingest_info(transfer_id)?.ok_or("上传会话不存在")?;
        let leaf_count = expected_leaves(info.expected_size);
        for &(offset, size, _) in chunks {
            if !offset.is_multiple_of(LEAF_SIZE) || size == 0 || size > LEAF_SIZE {
                return Err(format!("上传块未按 {LEAF_SIZE} 字节叶块对齐或尺寸非法"));
            }
            let end = offset.checked_add(size).ok_or("偏移溢出")?;
            if end > info.expected_size {
                return Err("上传块超出文件声明大小".into());
            }
            let idx = offset / LEAF_SIZE;
            if idx >= leaf_count {
                return Err("上传块叶序号超出范围".into());
            }
            let is_last = idx + 1 == leaf_count;
            if !is_last && size != LEAF_SIZE {
                return Err("非末尾叶块必须为完整 1 MiB".into());
            }
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        for &(offset, size, hash) in chunks {
            let idx = offset / LEAF_SIZE;
            let end = offset
                .checked_add(size)
                .ok_or("偏移溢出")?;
            tx.execute(
                "INSERT INTO ingest_chunks(transfer_id,idx,offset,size,leaf_hash) VALUES(?1,?2,?3,?4,?5)
                 ON CONFLICT(transfer_id,idx) DO UPDATE SET offset=excluded.offset,size=excluded.size,leaf_hash=excluded.leaf_hash",
                params![transfer_id, to_i64(idx)?, to_i64(offset)?, to_i64(size)?, hash.as_slice()],
            )
            .map_err(|err| err.to_string())?;
            record_range_tx(&tx, transfer_id, offset, end)?;
        }
        tx.commit().map_err(|err| err.to_string())
    }

    /// Flushes pending leaf records across many `transfer_id`s in a single
    /// SQLite transaction, coalescing intervals in memory instead of running
    /// per-leaf range SELECT/DELETE/INSERT + `SUM()` updates.
    pub fn record_ingest_leaf_batches_multi(&mut self, batches: &[IngestLeafBatch]) -> Result<(), String> {
        use crate::hash::{expected_leaves, LEAF_SIZE};
        let non_empty: Vec<&IngestLeafBatch> = batches.iter().filter(|(_, v)| !v.is_empty()).collect();
        if non_empty.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let now = now_secs();
        for (tid, chunks) in non_empty {
            let expected_size: i64 = tx
                .query_row("SELECT expected_size FROM ingest_sessions WHERE transfer_id=?1", params![tid], |row| row.get(0))
                .optional()
                .map_err(|err| err.to_string())?
                .ok_or_else(|| format!("上传会话不存在：{tid}"))?;
            let expected_size = from_i64(expected_size)?;
            let leaf_count = expected_leaves(expected_size);
            for &(offset, size, _) in chunks {
                if !offset.is_multiple_of(LEAF_SIZE) || size == 0 || size > LEAF_SIZE {
                    return Err(format!("上传块未按 {LEAF_SIZE} 字节叶块对齐或尺寸非法"));
                }
                let end = offset.checked_add(size).ok_or("偏移溢出")?;
                if end > expected_size {
                    return Err("上传块超出文件声明大小".into());
                }
                let idx = offset / LEAF_SIZE;
                if idx >= leaf_count {
                    return Err("上传块叶序号超出范围".into());
                }
                let is_last = idx + 1 == leaf_count;
                if !is_last && size != LEAF_SIZE {
                    return Err("非末尾叶块必须为完整 1 MiB".into());
                }
            }
            {
                let mut stmt = tx
                    .prepare("INSERT INTO ingest_chunks(transfer_id,idx,offset,size,leaf_hash) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(transfer_id,idx) DO UPDATE SET offset=excluded.offset,size=excluded.size,leaf_hash=excluded.leaf_hash")
                    .map_err(|err| err.to_string())?;
                for &(offset, size, hash) in chunks {
                    stmt.execute(params![tid, to_i64(offset / LEAF_SIZE)?, to_i64(offset)?, to_i64(size)?, hash.as_slice()])
                        .map_err(|err| err.to_string())?;
                }
            }
            let mut range_set = RangeSet::new();
            {
                let mut stmt = tx
                    .prepare("SELECT start,end FROM ingest_ranges WHERE transfer_id=?1")
                    .map_err(|err| err.to_string())?;
                let rows = stmt
                    .query_map(params![tid], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))
                    .map_err(|err| err.to_string())?;
                for r in rows {
                    let (s_i, e_i) = r.map_err(|err| err.to_string())?;
                    range_set.insert(from_i64(s_i)?, from_i64(e_i)?);
                }
            }
            range_set.insert_sorted_batch(chunks.iter().map(|(offset, size, _)| (*offset, *offset + *size)));
            tx.execute("DELETE FROM ingest_ranges WHERE transfer_id=?1", params![tid]).map_err(|err| err.to_string())?;
            {
                let mut stmt = tx
                    .prepare("INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,?2,?3)")
                    .map_err(|err| err.to_string())?;
                for &(s, e) in range_set.ranges() {
                    stmt.execute(params![tid, to_i64(s)?, to_i64(e)?]).map_err(|err| err.to_string())?;
                }
            }
            tx.execute(
                "UPDATE ingest_sessions SET received_bytes=?2, updated_at=?3 WHERE transfer_id=?1",
                params![tid, to_i64(range_set.covered_bytes())?, now],
            )
            .map_err(|err| err.to_string())?;
        }
        tx.commit().map_err(|err| err.to_string())
    }

    /// Marks a server-materialized whole-file clone as fully received by writing
    /// one `(0, expected_size)` range without per-leaf `ingest_chunks` rows.
    pub fn mark_ingest_full_range(&mut self, transfer_id: &str) -> Result<(), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let (expected_size, received_bytes): (i64, i64) = tx
            .query_row(
                "SELECT expected_size, received_bytes FROM ingest_sessions WHERE transfer_id=?1",
                params![transfer_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("上传会话不存在：{transfer_id}"))?;
        if received_bytes != 0 {
            return Err("上传会话已有进度，拒绝整文件预填覆盖".into());
        }
        tx.execute("DELETE FROM ingest_ranges WHERE transfer_id=?1", params![transfer_id]).map_err(|err| err.to_string())?;
        tx.execute("INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,0,?2)", params![transfer_id, expected_size])
            .map_err(|err| err.to_string())?;
        tx.execute(
            "UPDATE ingest_sessions SET received_bytes=?2, updated_at=?3 WHERE transfer_id=?1",
            params![transfer_id, expected_size, now_secs()],
        )
        .map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    /// Returns the ordered leaf hashes when every expected leaf chunk row is
    /// present, or `None` when leaves must be hashed directly from the staged file.
    pub fn ingest_leaf_hashes_if_complete(&self, transfer_id: &str) -> Result<Option<Vec<Digest>>, String> {
        query_ingest_leaf_hashes_if_complete(&self.conn, transfer_id)
    }

    pub fn stale_ingest_sessions(&self, before_ts: i64) -> Result<Vec<IngestInfo>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT transfer_id,space_id,target_path,expected_size,expected_hash,mtime_ns,temp_path,state,received_bytes FROM ingest_sessions WHERE state=0 AND updated_at<?1")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![before_ts], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Vec<u8>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i32>(7)?,
                    row.get::<_, i64>(8)?,
                ))
            })
            .map_err(|err| err.to_string())?;
        let mut out = Vec::new();
        for row in rows {
            let (transfer_id, space_id, target_path, size, hash, mtime_ns, temp_path, state, received) = row.map_err(|err| err.to_string())?;
            out.push(IngestInfo {
                transfer_id,
                space_id,
                target_path,
                expected_size: from_i64(size)?,
                expected_hash: digest_from_slice(&hash)?,
                mtime_ns,
                temp_path,
                state,
                received_bytes: from_i64(received)?,
            });
        }
        Ok(out)
    }

    pub fn complete_ingest_hash(&self, transfer_id: &str) -> Result<Digest, String> {
        use crate::hash::{content_hash_from_leaves, expected_leaves, leaf_hash};
        let info = self.ingest_info(transfer_id)?.ok_or("上传会话不存在")?;
        if info.expected_size == 0 {
            return content_hash_from_leaves(0, &[leaf_hash(&[])]);
        }
        let mut stmt = self
            .conn
            .prepare("SELECT idx, leaf_hash FROM ingest_chunks WHERE transfer_id=?1 ORDER BY idx")
            .map_err(|err| err.to_string())?;
        let rows = stmt.query_map(params![transfer_id], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))).map_err(|err| err.to_string())?;
        let mut hashes = Vec::new();
        for (pos, row) in rows.enumerate() {
            let (idx, blob) = row.map_err(|err| err.to_string())?;
            if idx as u64 != pos as u64 {
                return Err("已写入叶块序号不连续".into());
            }
            hashes.push(digest_from_slice(&blob)?);
        }
        if hashes.len() as u64 != expected_leaves(info.expected_size) {
            return Err(format!("已记录叶块数 {} 不足预期 {}", hashes.len(), expected_leaves(info.expected_size)));
        }
        content_hash_from_leaves(info.expected_size, &hashes)
    }

    pub fn mark_ingest_ready(&self, transfer_id: &str) -> Result<(), String> {
        self.conn.execute("UPDATE ingest_sessions SET state=1, updated_at=?2 WHERE transfer_id=?1", params![transfer_id, now_secs()]).map_err(|err| err.to_string())?;
        Ok(())
    }

    /// Marks every verified ingest session ready and caches its block hashes in
    /// ONE transaction. Callers must have fsynced each staged file before this:
    /// `state=1` is what lets a later commit rename the staged file into place.
    pub fn complete_ingest_batch<'a>(&mut self, ready: &[IngestReady<'a>]) -> Result<(), String> {
        if ready.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let now = now_secs();
        let mut insert = tx.prepare("INSERT OR IGNORE INTO file_blocks(content_hash,block_index,size,leaf_hash) VALUES(?1,?2,?3,?4)")
            .map_err(|err| err.to_string())?;
        let mut mark = tx.prepare("UPDATE ingest_sessions SET state=1, updated_at=?2 WHERE transfer_id=?1").map_err(|err| err.to_string())?;
        let mut expected = tx.prepare("SELECT expected_hash FROM ingest_sessions WHERE transfer_id=?1").map_err(|err| err.to_string())?;
        for item in ready {
            let expected_hash: Option<Vec<u8>> = expected.query_row(params![item.transfer_id], |row| row.get(0))
                .optional().map_err(|err| err.to_string())?;
            if let Some(hash) = expected_hash {
                for (idx, h) in item.leaves.iter().enumerate() {
                    insert.execute(params![hash.as_slice(), to_i64(idx as u64)?, to_i64(item.size)?, h.as_slice()])
                        .map_err(|err| err.to_string())?;
                }
            }
            mark.execute(params![item.transfer_id, now]).map_err(|err| err.to_string())?;
        }
        drop((insert, mark, expected));
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn live_entries_page(&self, space_id: i64, after_path: &str, limit: usize) -> Result<Vec<EntryRecord>, String> {
        query_live_page(&self.conn, space_id, after_path, limit)
    }
}

fn hex_ref(bytes: &[u8]) -> String {
    crate::hash::hex_digest(bytes)
}

fn record_range_tx(tx: &Transaction<'_>, transfer_id: &str, start: u64, end: u64) -> Result<(), String> {
    let mut min_s = start;
    let mut max_e = end;
    {
        let mut stmt = tx
            .prepare("SELECT start,end FROM ingest_ranges WHERE transfer_id=?1 AND end>=?2 AND start<=?3")
            .map_err(|err| err.to_string())?;
        let rows = stmt
            .query_map(params![transfer_id, to_i64(start)?, to_i64(end)?], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
            })
            .map_err(|err| err.to_string())?;
        for row in rows {
            let (s, e) = row.map_err(|err| err.to_string())?;
            min_s = min_s.min(from_i64(s)?);
            max_e = max_e.max(from_i64(e)?);
        }
    }
    tx.execute(
        "DELETE FROM ingest_ranges WHERE transfer_id=?1 AND end>=?2 AND start<=?3",
        params![transfer_id, to_i64(min_s)?, to_i64(max_e)?],
    )
    .map_err(|err| err.to_string())?;
    tx.execute(
        "INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,?2,?3)",
        params![transfer_id, to_i64(min_s)?, to_i64(max_e)?],
    )
    .map_err(|err| err.to_string())?;
    tx.execute(
        "UPDATE ingest_sessions SET received_bytes=(SELECT coalesce(sum(end-start),0) FROM ingest_ranges WHERE transfer_id=?1), updated_at=?2 WHERE transfer_id=?1",
        params![transfer_id, now_secs()],
    )
    .map_err(|err| err.to_string())?;
    Ok(())
}

impl ServerStore {
    /// Returns a consistent live snapshot under one SQLite read transaction.
    pub fn snapshot_entries(&self, space_id: i64) -> Result<(i64, Vec<EntryRecord>), String> {
        query_snapshot_entries(&self.conn, space_id)
    }
}



#[derive(Clone, Debug)]
pub struct ExternalUpsert {
    pub path: String,
    pub size: u64,
    pub mtime_ns: i64,
    pub hash: Digest,
}

impl ServerStore {
    /// Atomically applies externally observed server-root changes. Unchanged
    /// content and missing rows are skipped, and no duplicate events are written.
    /// Returns (new_head_rev, changed_event_count).
    pub fn apply_external_changes(&mut self, space_id: i64, upserts: &[ExternalUpsert], deletes: &[String]) -> Result<(i64, usize), String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let (start_head, filter_version): (i64, i64) = tx
            .query_row("SELECT head_rev, filter_version FROM spaces WHERE id=?1", params![space_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .map_err(|err| err.to_string())?;
        let mut head_rev = start_head;
        let mut count = 0usize;

        for item in upserts {
            validate_relative_path(&item.path)?;
            let current = Self::current_entry(&tx, space_id, &item.path)?;
            if let Some(entry) = &current {
                if entry.kind == KIND_FILE && entry.size >= 0 && entry.size as u64 == item.size && entry.content_hash == Some(item.hash) {
                    continue;
                }
            }
            head_rev += 1;
            tx.execute(
                "INSERT INTO entries(space_id,path,path_norm,kind,size,mtime_ns,content_hash,entry_rev,updated_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                 ON CONFLICT(space_id,path) DO UPDATE SET
                   path_norm=excluded.path_norm, kind=excluded.kind, size=excluded.size,
                   mtime_ns=excluded.mtime_ns, content_hash=excluded.content_hash,
                   entry_rev=excluded.entry_rev, updated_at=excluded.updated_at",
                params![
                    space_id,
                    item.path,
                    path_norm(&item.path),
                    KIND_FILE,
                    to_i64(item.size)?,
                    item.mtime_ns,
                    item.hash.as_slice(),
                    head_rev,
                    now_secs(),
                ],
            )
            .map_err(|err| err.to_string())?;
            tx.execute(
                "INSERT INTO changes(space_id,rev,path,kind,size,mtime_ns,content_hash,origin_client,filter_version,created_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,'server-external',?8,?9)",
                params![space_id, head_rev, item.path, EVENT_UPSERT_FILE, to_i64(item.size)?, item.mtime_ns, item.hash.as_slice(), filter_version, now_secs()],
            )
            .map_err(|err| err.to_string())?;
            count += 1;
        }

        for path in deletes {
            validate_relative_path(path)?;
            let current = Self::current_entry(&tx, space_id, path)?;
            let Some(entry) = current else { continue };
            if entry.kind == KIND_DELETED {
                continue;
            }
            head_rev += 1;
            tx.execute(
                "UPDATE entries SET kind=?3, entry_rev=?4, updated_at=?5 WHERE space_id=?1 AND path=?2",
                params![space_id, path, KIND_DELETED, head_rev, now_secs()],
            )
            .map_err(|err| err.to_string())?;
            tx.execute(
                "INSERT INTO changes(space_id,rev,path,kind,size,mtime_ns,content_hash,origin_client,filter_version,created_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,'server-external',?8,?9)",
                params![space_id, head_rev, path, EVENT_DELETE, entry.size, entry.mtime_ns, blob_opt(entry.content_hash), filter_version, now_secs()],
            )
            .map_err(|err| err.to_string())?;
            count += 1;
        }

        if head_rev != start_head {
            tx.execute("UPDATE spaces SET head_rev=?2 WHERE id=?1", params![space_id, head_rev]).map_err(|err| err.to_string())?;
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok((head_rev, count))
    }

    pub fn live_entries_under(&self, space_id: i64, root: &str) -> Result<Vec<EntryRecord>, String> {
        query_live_entries_under(&self.conn, space_id, root)
    }
}


#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefillLeaf {
    pub offset: u64,
    pub len: u64,
    pub hash: Digest,
}

pub struct IngestPrefill {
    pub basis_path: String,
    pub basis_rev: i64,
    pub leaves: Option<Vec<PrefillLeaf>>,
}

impl ServerStore {
    pub fn apply_ingest_prefills(
        &mut self, space_id: i64, specs: &[IngestSpec], copies: &[Option<IngestPrefill>],
    ) -> Result<Vec<Vec<(u64, u64)>>, String> {
        use crate::hash::LEAF_SIZE;
        if specs.len() != copies.len() || specs.iter().any(|spec| spec.space_id != space_id) {
            return Err("预填批次与上传会话不匹配".into());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let fresh = check_ingest_sessions(&tx, &specs.iter().collect::<Vec<_>>())?;
        let paths: Vec<_> = copies.iter().flatten().map(|copy| copy.basis_path.clone()).collect();
        let entries = query_entries_at_many(&tx, space_id, &paths)?;
        let ids: Vec<_> = specs.iter().map(|spec| &spec.transfer_id).collect();
        let mut ranges = vec![Vec::new(); specs.len()];
        {
            let mut stmt = tx.prepare_cached(
                "SELECT ids.key, ranges.start, ranges.end FROM json_each(?1) AS ids
                 CROSS JOIN ingest_ranges AS ranges ON ranges.transfer_id=ids.value"
            ).map_err(|err| err.to_string())?;
            let rows = stmt.query_map([serde_json::to_string(&ids).map_err(|err| err.to_string())?], |row| {
                Ok((row.get::<_, u32>(0)? as usize, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
            }).map_err(|err| err.to_string())?;
            for row in rows {
                let (index, start, end) = row.map_err(|err| err.to_string())?;
                ranges[index].push((from_i64(start)?, from_i64(end)?));
            }
        }
        let mut missing = Vec::with_capacity(specs.len());
        {
            let mut insert_range = tx.prepare_cached("INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,?2,?3)").map_err(|err| err.to_string())?;
            let mut insert_chunk = tx.prepare_cached("INSERT INTO ingest_chunks(transfer_id,idx,offset,size,leaf_hash) VALUES(?1,?2,?3,?4,?5)").map_err(|err| err.to_string())?;
            let mut update = tx.prepare_cached("UPDATE ingest_sessions SET received_bytes=?2, updated_at=?3 WHERE transfer_id=?1").map_err(|err| err.to_string())?;
            let now = now_secs();
            for (index, existing) in ranges.into_iter().enumerate() {
                let spec = &specs[index];
                let tid = &spec.transfer_id;
                let mut covered = RangeSet::new();
                covered.insert_sorted_batch(existing);
                if let Some(copy) = copies[index].as_ref().filter(|copy| {
                    fresh[index] && covered.ranges().is_empty() && entries.get(&copy.basis_path)
                        .is_some_and(|entry| entry.kind == KIND_FILE && entry.entry_rev == copy.basis_rev)
                }) {
                    if let Some(leaves) = &copy.leaves {
                        for leaf in leaves {
                            if !leaf.offset.is_multiple_of(LEAF_SIZE) || leaf.len == 0
                                || leaf.len != LEAF_SIZE.min(spec.expected_size.saturating_sub(leaf.offset)) {
                                return Err("预填叶块偏移或长度非法".into());
                            }
                            insert_chunk.execute(params![tid, to_i64(leaf.offset / LEAF_SIZE)?, to_i64(leaf.offset)?, to_i64(leaf.len)?, leaf.hash.as_slice()]).map_err(|err| err.to_string())?;
                        }
                        covered.insert_sorted_batch(leaves.iter().map(|leaf| (leaf.offset, leaf.offset + leaf.len)));
                    } else {
                        covered.insert(0, spec.expected_size);
                    }
                    for &(start, end) in covered.ranges() {
                        insert_range.execute(params![tid, to_i64(start)?, to_i64(end)?]).map_err(|err| err.to_string())?;
                    }
                    update.execute(params![tid, to_i64(covered.covered_bytes())?, now]).map_err(|err| err.to_string())?;
                }
                missing.push(covered.missing_ranges(spec.expected_size));
            }
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(missing)
    }

    /// Prefills server-materialized unchanged leaves into a fresh ingest session.
    /// Fails if the session already has recorded byte ranges, so partial network
    /// progress can never be clobbered by basis copying.
    pub fn prefill_ingest_leaves(&mut self, transfer_id: &str, leaves: &[PrefillLeaf]) -> Result<(), String> {
        let info = self.ingest_info(transfer_id)?.ok_or("上传会话不存在")?;
        use crate::hash::LEAF_SIZE;
        let merged = crate::range::RangeSet::from_ranges(leaves.iter().map(|l| (l.offset, l.offset + l.len))).ranges().to_vec();
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let existing: i64 = tx.query_row("SELECT count(*) FROM ingest_ranges WHERE transfer_id=?1", params![transfer_id], |row| row.get(0)).map_err(|err| err.to_string())?;
        if existing != 0 || info.received_bytes != 0 {
            return Err("上传会话已有进度，拒绝预填覆盖".into());
        }
        {
            let mut insert_range = tx.prepare("INSERT INTO ingest_ranges(transfer_id,start,end) VALUES(?1,?2,?3)").map_err(|err| err.to_string())?;
            for (s, e) in &merged {
                insert_range.execute(params![transfer_id, to_i64(*s)?, to_i64(*e)?]).map_err(|err| err.to_string())?;
            }
            let mut insert_chunk = tx
                .prepare("INSERT INTO ingest_chunks(transfer_id,idx,offset,size,leaf_hash) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(transfer_id,idx) DO UPDATE SET offset=excluded.offset,size=excluded.size,leaf_hash=excluded.leaf_hash")
                .map_err(|err| err.to_string())?;
            for leaf in leaves {
                if !leaf.offset.is_multiple_of(LEAF_SIZE) || leaf.len == 0 || leaf.offset + leaf.len > info.expected_size {
                    return Err("预填叶块偏移或长度非法".into());
                }
                let idx = leaf.offset / LEAF_SIZE;
                insert_chunk.execute(params![transfer_id, to_i64(idx)?, to_i64(leaf.offset)?, to_i64(leaf.len)?, leaf.hash.as_slice()]).map_err(|err| err.to_string())?;
            }
        }
        tx.execute(
            "UPDATE ingest_sessions SET received_bytes=(SELECT coalesce(sum(end-start),0) FROM ingest_ranges WHERE transfer_id=?1), updated_at=?2 WHERE transfer_id=?1",
            params![transfer_id, now_secs()],
        )
        .map_err(|err| err.to_string())?;
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn cached_block_hashes(&self, content_hash: Digest, expected_size: u64) -> Result<Option<Vec<Digest>>, String> {
        query_cached_block_hashes(&self.conn, content_hash, expected_size)
    }

    pub fn save_block_hashes(&mut self, content_hash: Digest, size: u64, hashes: &[Digest]) -> Result<(), String> {
        if hashes.is_empty() {
            return Ok(());
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        {
            let mut stmt = tx
                .prepare("INSERT OR IGNORE INTO file_blocks(content_hash,block_index,size,leaf_hash) VALUES(?1,?2,?3,?4)")
                .map_err(|err| err.to_string())?;
            for (idx, h) in hashes.iter().enumerate() {
                stmt.execute(params![content_hash.as_slice(), to_i64(idx as u64)?, to_i64(size)?, h.as_slice()]).map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())
    }

    pub fn live_file_hashes(&self) -> Result<HashSet<Digest>, String> {
        query_live_file_hashes(&self.conn)
    }

    pub fn prune_file_blocks_batch(
        &mut self, after: Option<(Digest, i64)>, live: &HashSet<Digest>, limit: usize,
    ) -> Result<Option<(Digest, i64)>, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let (hash, index) = after.unwrap_or(([0; 32], -1));
        let mut last = None;
        let mut stale = Vec::new();
        {
            let mut stmt = tx.prepare_cached(
                "SELECT content_hash,block_index FROM file_blocks WHERE (content_hash,block_index)>(?1,?2)
                 ORDER BY content_hash,block_index LIMIT ?3"
            ).map_err(|err| err.to_string())?;
            let mut rows = stmt.query(params![hash.as_slice(), index, limit as i64]).map_err(|err| err.to_string())?;
            while let Some(row) = rows.next().map_err(|err| err.to_string())? {
                let key = digest_from_slice(row.get_ref(0).map_err(|err| err.to_string())?.as_blob().map_err(|err| err.to_string())?)?;
                let block: i64 = row.get(1).map_err(|err| err.to_string())?;
                if !live.contains(&key) {
                    stale.push((key, block));
                }
                last = Some((key, block));
            }
        }
        {
            let mut delete = tx.prepare_cached("DELETE FROM file_blocks WHERE content_hash=?1 AND block_index=?2").map_err(|err| err.to_string())?;
            for (key, block) in stale {
                delete.execute(params![key.as_slice(), block]).map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(last)
    }

    pub fn find_live_file_by_hash(&self, space_id: i64, size: u64, hash: Digest) -> Result<Option<EntryRecord>, String> {
        query_find_live_file_by_hash(&self.conn, space_id, size, hash)
    }
}



impl ServerStore {
    pub fn set_delete_propagation(&mut self, space_id: i64, enabled: bool) -> Result<SpaceRecord, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let changed = tx
            .execute("UPDATE spaces SET delete_propagation=?2 WHERE id=?1", params![space_id, enabled])
            .map_err(|err| err.to_string())?;
        if changed == 0 {
            return Err(format!("Space #{space_id} 不存在"));
        }
        tx.commit().map_err(|err| err.to_string())?;
        self.space_by_id(space_id)?.ok_or_else(|| "Space 更新后读取失败".to_string())
    }
}


impl ServerStore {
    pub fn processed_results(&self, client_id: &str, op_ids: &[String]) -> Result<std::collections::HashMap<String, OpResult>, String> {
        query_processed_results(&self.conn, client_id, op_ids)
    }

    pub fn entries_at_many(&self, space_id: i64, paths: &[String]) -> Result<std::collections::HashMap<String, EntryRecord>, String> {
        query_entries_at_many(&self.conn, space_id, paths)
    }

    pub fn retention_stats(&self) -> Result<RetentionStats, String> {
        let (space_id, min_change_rev, head_rev): (i64, i64, i64) = self
            .conn
            .query_row("SELECT id, min_change_rev, head_rev FROM spaces ORDER BY id LIMIT 1", [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .optional()
            .map_err(|err| err.to_string())?
            .ok_or("没有 Space")?;
        let change_events = self.conn.query_row("SELECT COUNT(*) FROM changes WHERE space_id=?1", params![space_id], |r| r.get(0)).map_err(|err| err.to_string())?;
        let processed_ops = self.conn.query_row("SELECT COUNT(*) FROM processed_ops", [], |r| r.get(0)).map_err(|err| err.to_string())?;
        Ok(RetentionStats { space_id, change_events, processed_ops, min_change_rev, head_rev })
    }

    /// Test-only: backdates every change-log event by 90 days.
    #[doc(hidden)]
    pub fn age_all_changes_for_test(&mut self) -> Result<(), String> {
        self.conn
            .execute("UPDATE changes SET created_at=created_at-90*86400", [])
            .map_err(|err| err.to_string())?;
        Ok(())
    }

    /// Prunes up to `batch` change-log events of a space and advances its
    /// `min_change_rev` in the SAME transaction, so no request can ever see a gap
    /// between "events deleted" and "boundary moved". Call repeatedly until it
    /// returns 0. Returns the number of events deleted.
    ///
    /// What gets removed is always a contiguous prefix of the log, ending just
    /// before `keep_rev`, the lowest revision created inside the retention
    /// window (`created_at >= keep_from`). That is the invariant the cursor
    /// guard relies on: every surviving event has a revision at or above
    /// `min_change_rev`, so a client whose cursor reached the boundary has
    /// necessarily seen everything still stored. Selecting rows by `created_at`
    /// alone would break this whenever timestamps and revisions disagree in
    /// order (clock steps, concurrent commits), leaving "holes" below the
    /// boundary that a client would skip without ever being told.
    ///
    /// A timestamp from the future therefore holds back everything above it;
    /// that only keeps more history, which is harmless.
    pub fn prune_changes(&mut self, space_id: i64, keep_from: i64, batch: usize) -> Result<usize, String> {
        if batch == 0 {
            return Ok(0);
        }
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let (current_min, head_rev): (i64, i64) = tx
            .query_row("SELECT min_change_rev, head_rev FROM spaces WHERE id=?1", params![space_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
            .map_err(|err| err.to_string())?
            .ok_or("Space 不存在")?;
        let mut last_expired = None;
        {
            let mut stmt = tx.prepare_cached(
                "SELECT rev,created_at FROM changes WHERE space_id=?1 AND rev>=?2 ORDER BY rev LIMIT ?3"
            ).map_err(|err| err.to_string())?;
            let mut rows = stmt.query(params![space_id, current_min, batch as i64]).map_err(|err| err.to_string())?;
            while let Some(row) = rows.next().map_err(|err| err.to_string())? {
                if row.get::<_, i64>(1).map_err(|err| err.to_string())? >= keep_from {
                    break;
                }
                last_expired = Some(row.get::<_, i64>(0).map_err(|err| err.to_string())?);
            }
        }
        let Some(last_expired) = last_expired else { return Ok(0) };
        let deleted = tx.execute(
            "DELETE FROM changes WHERE space_id=?1 AND rev BETWEEN ?2 AND ?3",
            params![space_id, current_min, last_expired],
        ).map_err(|err| err.to_string())?;
        if deleted > 0 {
            let new_min = tx.query_row(
                "SELECT rev FROM changes WHERE space_id=?1 ORDER BY rev LIMIT 1", [space_id], |row| row.get::<_, i64>(0),
            ).optional().map_err(|err| err.to_string())?.unwrap_or(head_rev)
                .max(current_min)
                .min(head_rev);
            tx.execute("UPDATE spaces SET min_change_rev=?2 WHERE id=?1", params![space_id, new_min])
                .map_err(|err| err.to_string())?;
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(deleted)
    }

    /// Deletes records of client operations processed before `before_ts`. These
    /// rows are what stops a client that reconnects after a long offline period
    /// from applying the same operation twice, so callers must pass a window
    /// comfortably longer than any realistic offline replay.
    pub fn prune_processed_ops(&mut self, before_ts: i64, batch: usize) -> Result<usize, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let expired = {
            let mut stmt = tx.prepare_cached(
                "SELECT client_id,op_id FROM processed_ops WHERE created_at<?1 ORDER BY created_at LIMIT ?2"
            ).map_err(|err| err.to_string())?;
            let rows = stmt.query_map(params![before_ts, batch as i64], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            }).map_err(|err| err.to_string())?;
            rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())?
        };
        {
            let mut delete = tx.prepare_cached("DELETE FROM processed_ops WHERE client_id=?1 AND op_id=?2").map_err(|err| err.to_string())?;
            for (client, op) in &expired {
                delete.execute(params![client, op]).map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(expired.len())
    }

    pub fn prune_tombstones_batch(&mut self, space_id: i64, after: &str, batch: usize) -> Result<Option<String>, String> {
        let tx = self.conn.transaction().map_err(|err| err.to_string())?;
        let boundary = query_min_change_rev(&tx, space_id)?;
        if boundary == 0 || query_has_journals(&tx, space_id)? {
            return Ok(None);
        }
        let mut last = None;
        let mut stale = Vec::new();
        {
            let mut stmt = tx.prepare_cached(
                "SELECT path,kind,entry_rev FROM entries WHERE space_id=?1 AND path>?2 ORDER BY path LIMIT ?3"
            ).map_err(|err| err.to_string())?;
            let mut rows = stmt.query(params![space_id, after, batch as i64]).map_err(|err| err.to_string())?;
            while let Some(row) = rows.next().map_err(|err| err.to_string())? {
                let path: String = row.get(0).map_err(|err| err.to_string())?;
                if row.get::<_, i32>(1).map_err(|err| err.to_string())? == KIND_DELETED
                    && row.get::<_, i64>(2).map_err(|err| err.to_string())? < boundary {
                    stale.push(path.clone());
                }
                last = Some(path);
            }
        }
        {
            let mut delete = tx.prepare_cached("DELETE FROM entries WHERE space_id=?1 AND path=?2 AND kind=3 AND entry_rev<?3").map_err(|err| err.to_string())?;
            for path in stale {
                delete.execute(params![space_id, path, boundary]).map_err(|err| err.to_string())?;
            }
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(last)
    }

    pub fn has_space_journals(&self, space_id: i64) -> Result<bool, String> {
        query_has_journals(&self.conn, space_id)
    }

    pub fn pull_changes(&self, space_id: i64, cursor: i64, filter: u32, apply_per_page: bool, visit: impl FnMut(ChangeRecord) -> bool) -> Result<Option<PullState>, String> {
        pull_changes_tx(&self.conn, space_id, cursor, filter, apply_per_page, visit)
    }

    pub fn stream_snapshot(&self, space_id: i64, limit: usize, emit: impl FnMut(&SpaceRecord, Vec<EntryRecord>, bool) -> Result<(), String>) -> Result<(), String> {
        stream_snapshot_tx(&self.conn, space_id, limit, emit)
    }
}

// ─── Module-level read helpers (shared by ServerStore and ServerStoreReader) ───

pub struct PullState {
    pub space: SpaceRecord,
    pub need_snapshot: bool,
}

fn query_has_journals(conn: &Connection, space_id: i64) -> Result<bool, String> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM pending_ops WHERE kind='client_batch' AND space_id=?1)")
        .and_then(|mut stmt| stmt.query_row([space_id], |row| row.get(0)))
        .map_err(|err| err.to_string())
}

fn visit_changes(
    conn: &Connection, space_id: i64, after: i64, head: i64, limit: usize, mut visit: impl FnMut(ChangeRecord) -> bool,
) -> Result<(), String> {
    let mut stmt = conn.prepare_cached(
        "SELECT ch.rev,ch.path,ch.kind,ch.size,ch.mtime_ns,ch.content_hash,ch.origin_client,ch.filter_version,COALESCE(c.device_name,'')
         FROM changes ch LEFT JOIN clients c ON c.id=ch.origin_client
         WHERE ch.space_id=?1 AND ch.rev>?2 AND ch.rev<=?3 ORDER BY ch.rev LIMIT ?4",
    ).map_err(|err| err.to_string())?;
    let mut rows = stmt.query(params![space_id, after, head, i64::try_from(limit).unwrap_or(i64::MAX)]).map_err(|err| err.to_string())?;
    while let Some(row) = rows.next().map_err(|err| err.to_string())? {
        let rev = row.get(0).map_err(|err| err.to_string())?;
        let path: String = row.get(1).map_err(|err| err.to_string())?;
        let event_kind = row.get(2).map_err(|err| err.to_string())?;
        let kind = match event_kind {
            EVENT_DELETE => KIND_DELETED,
            EVENT_UPSERT_DIR => KIND_DIR,
            _ => KIND_FILE,
        };
        let entry = EntryRecord {
            path: path.clone(), kind, entry_rev: rev,
            size: row.get(3).map_err(|err| err.to_string())?,
            mtime_ns: row.get(4).map_err(|err| err.to_string())?,
            content_hash: digest_opt(row.get(5).map_err(|err| err.to_string())?)?,
        };
        if !visit(ChangeRecord {
            rev, path, event_kind, entry,
            origin_client: row.get(6).map_err(|err| err.to_string())?,
            filter_version: row.get(7).map_err(|err| err.to_string())?,
            origin_device: row.get(8).map_err(|err| err.to_string())?,
        }) {
            break;
        }
    }
    Ok(())
}

fn pull_changes_tx(
    conn: &Connection, space_id: i64, mut cursor: i64, filter: u32, apply_per_page: bool, mut visit: impl FnMut(ChangeRecord) -> bool,
) -> Result<Option<PullState>, String> {
    let tx = conn.unchecked_transaction().map_err(|err| err.to_string())?;
    if query_has_journals(&tx, space_id)? {
        return Ok(None);
    }
    let space = query_space_by_id(&tx, space_id)?.ok_or("Space 不存在")?;
    let mut need_snapshot = filter != space.filter_version || cursor < 0 || cursor > space.head_rev || cursor < query_min_change_rev(&tx, space_id)?;
    if !need_snapshot && cursor < space.head_rev {
        let page_start = cursor;
        let mut page_full = false;
        visit_changes(&tx, space_id, cursor, space.head_rev, usize::MAX, |change| {
            if change.rev != cursor + 1 {
                return false;
            }
            let rev = change.rev;
            if !visit(change) {
                page_full = true;
                return false;
            }
            cursor = rev;
            true
        })?;
        need_snapshot = !page_full && cursor != space.head_rev;
        if page_full && apply_per_page {
            need_snapshot = tx.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM changes ch JOIN entries entry
                 ON entry.space_id=ch.space_id AND entry.path=ch.path
                 WHERE ch.space_id=?1 AND ch.rev>?2 AND ch.rev<=?3 AND entry.entry_rev>?3)"
            ).and_then(|mut stmt| stmt.query_row(params![space_id, page_start, cursor], |row| row.get(0)))
                .map_err(|err| err.to_string())?;
        }
    }
    tx.commit().map_err(|err| err.to_string())?;
    Ok(Some(PullState { space, need_snapshot }))
}

fn query_live_page(conn: &Connection, space_id: i64, after: &str, limit: usize) -> Result<Vec<EntryRecord>, String> {
    let mut stmt = conn.prepare_cached(
        "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind != 3 AND path>?2 ORDER BY path LIMIT ?3",
    ).map_err(|err| err.to_string())?;
    let mut rows = stmt.query(params![space_id, after, limit as i64]).map_err(|err| err.to_string())?;
    let mut entries = Vec::new();
    while let Some(row) = rows.next().map_err(|err| err.to_string())? {
        entries.push(read_entry(row)?);
    }
    Ok(entries)
}

fn stream_snapshot_tx(
    conn: &Connection, space_id: i64, limit: usize, mut emit: impl FnMut(&SpaceRecord, Vec<EntryRecord>, bool) -> Result<(), String>,
) -> Result<(), String> {
    if limit == 0 || limit >= i64::MAX as usize {
        return Err("快照分页大小无效".into());
    }
    let tx = conn.unchecked_transaction().map_err(|err| err.to_string())?;
    let space = query_space_by_id(&tx, space_id)?.ok_or("Space 不存在")?;
    let mut after = String::new();
    loop {
        let mut entries = query_live_page(&tx, space_id, &after, limit + 1)?;
        let done = entries.len() <= limit;
        if !done {
            entries.truncate(limit);
            after.clone_from(&entries[limit - 1].path);
        }
        emit(&space, entries, done)?;
        if done {
            break;
        }
    }
    tx.commit().map_err(|err| err.to_string())
}

fn query_space_by_id(conn: &Connection, id: i64) -> Result<Option<SpaceRecord>, String> {
    conn.query_row(
        "SELECT id,name,root_path,root_dev,root_ino,filter_json,filter_version,delete_propagation,head_rev,tombstone_ttl_secs FROM spaces WHERE id=?1",
        params![id],
        ServerStore::map_space,
    )
    .optional()
    .map_err(|err| err.to_string())
}

fn query_authenticate_token(conn: &Connection, token: &str, space_id: i64) -> Result<Option<TokenIdentity>, String> {
    if token.is_empty() || token.len() > 256 {
        return Ok(None);
    }
    let hash = token_hash(token);
    conn.query_row(
        "SELECT t.client_id, t.device_name FROM client_tokens t
         JOIN clients c ON c.id = t.client_id
         WHERE t.token_hash=?1 AND t.space_id=?2 AND c.disabled=0",
        params![hash.as_slice(), space_id],
        |row| Ok(TokenIdentity { client_id: row.get(0)?, device_name: row.get(1)? }),
    )
    .optional()
    .map_err(|err| err.to_string())
}

fn query_live_file_hashes(conn: &Connection) -> Result<HashSet<Digest>, String> {
    let mut stmt = conn.prepare_cached("SELECT content_hash FROM entries WHERE kind=1 AND content_hash IS NOT NULL").map_err(|err| err.to_string())?;
    let mut rows = stmt.query([]).map_err(|err| err.to_string())?;
    let mut live = HashSet::new();
    while let Some(row) = rows.next().map_err(|err| err.to_string())? {
        live.insert(digest_from_slice(row.get_ref(0).map_err(|err| err.to_string())?.as_blob().map_err(|err| err.to_string())?)?);
    }
    Ok(live)
}

fn query_cached_block_hashes(conn: &Connection, content_hash: Digest, expected_size: u64) -> Result<Option<Vec<Digest>>, String> {
    use crate::hash::expected_leaves;
    let mut stmt = conn.prepare_cached("SELECT block_index, size, leaf_hash FROM file_blocks WHERE content_hash=?1 ORDER BY block_index")
        .map_err(|err| err.to_string())?;
    let rows = stmt.query_map(params![content_hash.as_slice()], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, Vec<u8>>(2)?))
    }).map_err(|err| err.to_string())?;
    let mut out = Vec::new();
    for (pos, row) in rows.enumerate() {
        let (idx, size, blob) = row.map_err(|err| err.to_string())?;
        if idx as u64 != pos as u64 || from_i64(size)? != expected_size {
            return Ok(None);
        }
        out.push(digest_from_slice(&blob)?);
    }
    if out.len() as u64 != expected_leaves(expected_size) {
        return Ok(None);
    }
    Ok(Some(out))
}

fn check_ingest_sessions(conn: &Connection, specs: &[&IngestSpec]) -> Result<Vec<bool>, String> {
    let ids: Vec<_> = specs.iter().map(|spec| &spec.transfer_id).collect();
    let mut stmt = conn.prepare_cached(
        "SELECT sessions.space_id, sessions.target_path, sessions.temp_path, sessions.expected_size,
                sessions.expected_hash, sessions.state, sessions.received_bytes
         FROM json_each(?1) AS ids LEFT JOIN ingest_sessions AS sessions ON sessions.transfer_id=ids.value
         ORDER BY ids.key"
    ).map_err(|err| err.to_string())?;
    let mut rows = stmt.query([serde_json::to_string(&ids).map_err(|err| err.to_string())?]).map_err(|err| err.to_string())?;
    let mut fresh = Vec::with_capacity(specs.len());
    for spec in specs {
        let row = rows.next().map_err(|err| err.to_string())?.ok_or("上传会话不存在")?;
        if row.get::<_, Option<i64>>(0).map_err(|err| err.to_string())? != Some(spec.space_id)
            || row.get::<_, String>(1).map_err(|err| err.to_string())? != spec.target_path
            || row.get::<_, String>(2).map_err(|err| err.to_string())? != spec.temp_path
            || row.get::<_, i64>(3).map_err(|err| err.to_string())? != to_i64(spec.expected_size)?
            || row.get::<_, Vec<u8>>(4).map_err(|err| err.to_string())? != spec.expected_hash {
            return Err("同一 transfer_id 对应了不同的上传目标或内容".into());
        }
        fresh.push(row.get::<_, i32>(5).map_err(|err| err.to_string())? == 0
            && row.get::<_, i64>(6).map_err(|err| err.to_string())? == 0);
    }
    Ok(fresh)
}

fn query_ingest_info(conn: &Connection, transfer_id: &str) -> Result<Option<IngestInfo>, String> {
    conn.query_row(
        "SELECT transfer_id,space_id,target_path,expected_size,expected_hash,mtime_ns,temp_path,state,received_bytes FROM ingest_sessions WHERE transfer_id=?1",
        params![transfer_id],
        |row| Ok((row.get::<_,String>(0)?, row.get::<_,i64>(1)?, row.get::<_,String>(2)?,
                  row.get::<_,i64>(3)?, row.get::<_,Vec<u8>>(4)?, row.get::<_,i64>(5)?,
                  row.get::<_,String>(6)?, row.get::<_,i32>(7)?, row.get::<_,i64>(8)?)),
    )
    .optional()
    .map_err(|err| err.to_string())?
    .map(|(transfer_id, space_id, target_path, size, hash, mtime_ns, temp_path, state, received)| Ok(IngestInfo {
        transfer_id, space_id, target_path,
        expected_size: from_i64(size)?,
        expected_hash: digest_from_slice(&hash)?,
        mtime_ns, temp_path, state,
        received_bytes: from_i64(received)?,
    }))
    .transpose()
}

fn query_missing_ingest_ranges(conn: &Connection, transfer_id: &str) -> Result<Vec<(u64, u64)>, String> {
    let size: i64 = conn.query_row(
        "SELECT expected_size FROM ingest_sessions WHERE transfer_id=?1",
        params![transfer_id], |row| row.get(0),
    ).map_err(|err| err.to_string())?;
    let mut stmt = conn.prepare("SELECT start,end FROM ingest_ranges WHERE transfer_id=?1 ORDER BY start")
        .map_err(|err| err.to_string())?;
    let rows = stmt.query_map(params![transfer_id], |row| Ok((row.get::<_,i64>(0)?, row.get::<_,i64>(1)?)))
        .map_err(|err| err.to_string())?;
    let mut ranges = Vec::new();
    for row in rows {
        let (s, e) = row.map_err(|err| err.to_string())?;
        ranges.push((from_i64(s)?, from_i64(e)?));
    }
    Ok(RangeSet::from_ranges(ranges).missing_ranges(from_i64(size)?))
}

fn query_snapshot_entries(conn: &Connection, space_id: i64) -> Result<(i64, Vec<EntryRecord>), String> {
    let tx = conn.unchecked_transaction().map_err(|err| err.to_string())?;
    let head_rev: i64 = tx.query_row("SELECT head_rev FROM spaces WHERE id=?1", params![space_id], |row| row.get(0))
        .map_err(|err| err.to_string())?;
    let mut stmt = tx.prepare(
        "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind != 3 ORDER BY path"
    ).map_err(|err| err.to_string())?;
    let rows = stmt.query_map(params![space_id], |row| Ok((
        row.get::<_,String>(0)?, row.get::<_,i32>(1)?, row.get::<_,i64>(2)?,
        row.get::<_,i64>(3)?, row.get::<_,Option<Vec<u8>>>(4)?, row.get::<_,i64>(5)?
    ))).map_err(|err| err.to_string())?;
    let mut out = Vec::new();
    for row in rows {
        let (path, kind, size, mtime_ns, hash, entry_rev) = row.map_err(|err| err.to_string())?;
        out.push(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(hash)?, entry_rev });
    }
    drop(stmt);
    tx.commit().map_err(|err| err.to_string())?;
    Ok((head_rev, out))
}

fn query_batch_journals(conn: &Connection) -> Result<Vec<(String, String)>, String> {
    let mut stmt = conn
        .prepare("SELECT op_id, payload_json FROM pending_ops WHERE kind='client_batch' ORDER BY created_at, op_id")
        .map_err(|err| err.to_string())?;
    let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?))).map_err(|err| err.to_string())?;
    rows.collect::<Result<Vec<_>, _>>().map_err(|err| err.to_string())
}

fn query_live_entries_under(conn: &Connection, space_id: i64, root: &str) -> Result<Vec<EntryRecord>, String> {
    let mapper = |row: &rusqlite::Row<'_>| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i32>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
            row.get::<_, Option<Vec<u8>>>(4)?,
            row.get::<_, i64>(5)?,
        ))
    };
    let to_record = |(path, kind, size, mtime_ns, hash, entry_rev): (String, i32, i64, i64, Option<Vec<u8>>, i64)| -> Result<EntryRecord, String> {
        Ok(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(hash)?, entry_rev })
    };
    if root.is_empty() {
        let mut stmt = conn
            .prepare("SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind != 3 ORDER BY path")
            .map_err(|err| err.to_string())?;
        let rows = stmt.query_map(params![space_id], mapper).map_err(|err| err.to_string())?;
        return rows.map(|r| r.map_err(|err| err.to_string()).and_then(to_record)).collect();
    }
    // Two primary-key queries (point lookup + B-Tree range scan) avoid the OR
    // optimizer fallback and never scan unrelated prefixes like "dir2".
    let mut entries = Vec::new();
    if let Some(row) = ServerStore::current_entry(conn, space_id, root)? {
        if row.kind != KIND_DELETED {
            entries.push(row);
        }
    }
    // '/' (0x2F) + 1 == '0' (0x30): [root + "/", root + "0") is the exact subtree prefix range.
    let lo = format!("{root}/");
    let hi = format!("{root}0");
    let mut stmt = conn
        .prepare("SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind != 3 AND path>=?2 AND path<?3 ORDER BY path")
        .map_err(|err| err.to_string())?;
    let rows = stmt.query_map(params![space_id, lo, hi], mapper).map_err(|err| err.to_string())?;
    for row in rows {
        entries.push(to_record(row.map_err(|err| err.to_string())?)?);
    }
    Ok(entries)
}

const ENTRIES_AT_MANY: &str = "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries
    WHERE space_id=?1 AND path IN (SELECT value FROM json_each(?2))";

fn query_entries_at_many(conn: &Connection, space_id: i64, paths: &[String]) -> Result<std::collections::HashMap<String, EntryRecord>, String> {
    let mut out = std::collections::HashMap::with_capacity(paths.len());
    if paths.is_empty() {
        return Ok(out);
    }
    let paths_json = serde_json::to_string(paths).map_err(|err| err.to_string())?;
    let mut stmt = conn.prepare_cached(ENTRIES_AT_MANY).map_err(|err| err.to_string())?;
    let mut rows = stmt.query(params![space_id, paths_json]).map_err(|err| err.to_string())?;
    while let Some(row) = rows.next().map_err(|err| err.to_string())? {
        let entry = read_entry(row)?;
        out.insert(entry.path.clone(), entry);
    }
    Ok(out)
}

fn read_entry(row: &rusqlite::Row<'_>) -> Result<EntryRecord, String> {
    Ok(EntryRecord {
        path: row.get(0).map_err(|err| err.to_string())?,
        kind: row.get(1).map_err(|err| err.to_string())?,
        size: row.get(2).map_err(|err| err.to_string())?,
        mtime_ns: row.get(3).map_err(|err| err.to_string())?,
        content_hash: digest_opt(row.get(4).map_err(|err| err.to_string())?)?,
        entry_rev: row.get(5).map_err(|err| err.to_string())?,
    })
}

fn query_find_live_file_by_hash(conn: &Connection, space_id: i64, size: u64, hash: Digest) -> Result<Option<EntryRecord>, String> {
    conn.query_row(
        "SELECT path,kind,size,mtime_ns,content_hash,entry_rev FROM entries WHERE space_id=?1 AND kind=1 AND size=?2 AND content_hash=?3 ORDER BY entry_rev DESC LIMIT 1",
        params![space_id, to_i64(size)?, hash.as_slice()],
        |row| Ok((row.get::<_,String>(0)?, row.get::<_,i32>(1)?, row.get::<_,i64>(2)?,
                  row.get::<_,i64>(3)?, row.get::<_,Option<Vec<u8>>>(4)?, row.get::<_,i64>(5)?)),
    )
    .optional()
    .map_err(|err| err.to_string())?
    .map(|(path, kind, size, mtime_ns, h, entry_rev)| {
        Ok(EntryRecord { path, kind, size, mtime_ns, content_hash: digest_opt(h)?, entry_rev })
    })
    .transpose()
}

const PROCESSED_RESULTS: &str = "SELECT op_id, result_json FROM processed_ops
    WHERE client_id=?1 AND op_id IN (SELECT value FROM json_each(?2))";

fn query_processed_results(conn: &Connection, client_id: &str, op_ids: &[String]) -> Result<std::collections::HashMap<String, OpResult>, String> {
    let mut out = std::collections::HashMap::new();
    if op_ids.is_empty() {
        return Ok(out);
    }
    let ids_json = serde_json::to_string(op_ids).map_err(|err| err.to_string())?;
    let mut stmt = conn.prepare_cached(PROCESSED_RESULTS).map_err(|err| err.to_string())?;
    let rows = stmt.query_map(params![client_id, ids_json], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)))
        .map_err(|err| err.to_string())?;
    for row in rows {
        let (op_id, json) = row.map_err(|err| err.to_string())?;
        out.insert(op_id, serde_json::from_str(&json).map_err(|err| format!("已处理操作记录损坏：{err}"))?);
    }
    Ok(out)
}

/// Read-only view over a file-backed [`ServerStore`]. Borrows query-only SQLite
/// connections from a small bounded pool in WAL read mode, so point lookups do
/// not pay `sqlite3_open` + `PRAGMA` cost on every call and do not contend with
/// the writer's exclusive connection mutex.
pub struct ServerStoreReader {
    db_path: PathBuf,
    pool: std::sync::Arc<std::sync::Mutex<Vec<Connection>>>,
}

impl Clone for ServerStoreReader {
    fn clone(&self) -> Self {
        Self { db_path: self.db_path.clone(), pool: self.pool.clone() }
    }
}

fn query_min_change_rev(conn: &Connection, space_id: i64) -> Result<i64, String> {
    conn.query_row("SELECT min_change_rev FROM spaces WHERE id=?1", params![space_id], |row| row.get(0))
        .optional()
        .map_err(|err| err.to_string())?
        .ok_or_else(|| "Space 不存在".to_string())
}

fn query_ingest_leaf_hashes_if_complete(conn: &Connection, transfer_id: &str) -> Result<Option<Vec<Digest>>, String> {
    use crate::hash::{expected_leaves, leaf_hash};
    let info = query_ingest_info(conn, transfer_id)?.ok_or("上传会话不存在")?;
    if info.expected_size == 0 {
        return Ok(Some(vec![leaf_hash(&[])]));
    }
    let expected_count = expected_leaves(info.expected_size);
    let mut stmt = conn
        .prepare("SELECT idx, leaf_hash FROM ingest_chunks WHERE transfer_id=?1 ORDER BY idx")
        .map_err(|err| err.to_string())?;
    let rows = stmt
        .query_map(params![transfer_id], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?)))
        .map_err(|err| err.to_string())?;
    let mut hashes = Vec::new();
    for (pos, row) in rows.enumerate() {
        if pos as u64 >= expected_count {
            return Ok(None);
        }
        let (idx, blob) = row.map_err(|err| err.to_string())?;
        if idx as u64 != pos as u64 {
            return Ok(None);
        }
        hashes.push(digest_from_slice(&blob)?);
    }
    if hashes.len() as u64 != expected_count {
        return Ok(None);
    }
    Ok(Some(hashes))
}

impl ServerStoreReader {
    fn open_conn(&self) -> Result<Connection, String> {
        let conn = Connection::open(&self.db_path).map_err(|err| err.to_string())?;
        conn.execute_batch("PRAGMA query_only=ON; PRAGMA busy_timeout=5000; PRAGMA cache_size=-16384; PRAGMA temp_store=MEMORY; PRAGMA mmap_size=268435456;")
            .map_err(|err| err.to_string())?;
        Ok(conn)
    }

    fn with_conn<T>(&self, f: impl FnOnce(&Connection) -> Result<T, String>) -> Result<T, String> {
        const MAX_IDLE: usize = 8;
        let mut conn = {
            let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
            pool.pop()
        };
        if conn.is_none() {
            conn = Some(self.open_conn()?);
        }
        let conn = conn.unwrap();
        match f(&conn) {
            Ok(value) => {
                let mut pool = self.pool.lock().unwrap_or_else(|e| e.into_inner());
                if pool.len() < MAX_IDLE {
                    pool.push(conn);
                }
                Ok(value)
            }
            Err(err) => {
                // Drop the connection on error so a poisoned/busy handle is never reused.
                drop(conn);
                Err(err)
            }
        }
    }

    pub fn live_entries_under(&self, space_id: i64, root: &str) -> Result<Vec<EntryRecord>, String> {
        self.with_conn(|conn| query_live_entries_under(conn, space_id, root))
    }

    pub fn live_file_hashes(&self) -> Result<HashSet<Digest>, String> {
        self.with_conn(query_live_file_hashes)
    }

    pub fn cached_block_hashes(&self, content_hash: Digest, expected_size: u64) -> Result<Option<Vec<Digest>>, String> {
        self.with_conn(|conn| query_cached_block_hashes(conn, content_hash, expected_size))
    }

    pub fn space_by_id(&self, id: i64) -> Result<Option<SpaceRecord>, String> {
        self.with_conn(|c| query_space_by_id(c, id))
    }

    pub fn entry_at(&self, space_id: i64, path: &str) -> Result<Option<EntryRecord>, String> {
        self.with_conn(|c| ServerStore::current_entry(c, space_id, path))
    }

    pub fn authenticate_token(&self, token: &str, space_id: i64) -> Result<Option<TokenIdentity>, String> {
        self.with_conn(|c| query_authenticate_token(c, token, space_id))
    }

    pub fn ingest_info(&self, transfer_id: &str) -> Result<Option<IngestInfo>, String> {
        self.with_conn(|c| query_ingest_info(c, transfer_id))
    }

    pub fn missing_ingest_ranges(&self, transfer_id: &str) -> Result<Vec<(u64, u64)>, String> {
        self.with_conn(|c| query_missing_ingest_ranges(c, transfer_id))
    }

    pub fn ingest_leaf_hashes_if_complete(&self, transfer_id: &str) -> Result<Option<Vec<Digest>>, String> {
        self.with_conn(|c| query_ingest_leaf_hashes_if_complete(c, transfer_id))
    }

    pub fn min_change_rev(&self, space_id: i64) -> Result<i64, String> {
        self.with_conn(|c| query_min_change_rev(c, space_id))
    }

    pub fn snapshot_entries(&self, space_id: i64) -> Result<(i64, Vec<EntryRecord>), String> {
        self.with_conn(|c| query_snapshot_entries(c, space_id))
    }

    pub fn find_live_file_by_hash(&self, space_id: i64, size: u64, hash: Digest) -> Result<Option<EntryRecord>, String> {
        self.with_conn(|c| query_find_live_file_by_hash(c, space_id, size, hash))
    }

    pub fn processed_results(&self, client_id: &str, op_ids: &[String]) -> Result<std::collections::HashMap<String, OpResult>, String> {
        self.with_conn(|c| query_processed_results(c, client_id, op_ids))
    }

    pub fn batch_journals(&self) -> Result<Vec<(String, String)>, String> {
        self.with_conn(query_batch_journals)
    }

    pub fn entries_at_many(&self, space_id: i64, paths: &[String]) -> Result<std::collections::HashMap<String, EntryRecord>, String> {
        self.with_conn(|c| query_entries_at_many(c, space_id, paths))
    }

    pub fn has_space_journals(&self, space_id: i64) -> Result<bool, String> {
        self.with_conn(|conn| query_has_journals(conn, space_id))
    }

    pub fn pull_changes(&self, space_id: i64, cursor: i64, filter: u32, apply_per_page: bool, visit: impl FnMut(ChangeRecord) -> bool) -> Result<Option<PullState>, String> {
        self.with_conn(|conn| pull_changes_tx(conn, space_id, cursor, filter, apply_per_page, visit))
    }

    pub fn stream_snapshot(&self, space_id: i64, limit: usize, emit: impl FnMut(&SpaceRecord, Vec<EntryRecord>, bool) -> Result<(), String>) -> Result<(), String> {
        self.with_conn(|conn| stream_snapshot_tx(conn, space_id, limit, emit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::{leaf_hash, LEAF_SIZE};

    fn put_op(id: &str, path: &str, hash_id: u8, base: Option<(u64, u8)>) -> ClientChangeInput {
        let (base_size, base_hash) = match base {
            Some((size, h)) => (size, Some([h; 32])),
            None => (0, None),
        };
        ClientChangeInput {
            op_id: id.into(),
            path: path.into(),
            base_kind: if base.is_some() { 1 } else { 0 },
            base_size,
            base_hash,
            intent: ClientIntent::Put(FileMeta { size: 100, mtime_ns: 1234, hash: [hash_id; 32] }),
        }
    }

    #[test]
    fn snapshot_streaming_pages_match_snapshot_entries_during_concurrent_commit() {
        let temp = tempfile::tempdir().unwrap();
        let mut store = ServerStore::open(&temp.path().join("db.sqlite"), true).unwrap();
        let space = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let reader = store.reader().unwrap();
        reader.stream_snapshot(space, 1000, |state, rows, done| {
            assert!(done && rows.is_empty() && state.head_rev == 0);
            Ok(())
        }).unwrap();
        let ops: Vec<_> = (0..10_006).map(|index| put_op(&format!("seed-{index}"), &format!("file-{index}"), 1, None)).collect();
        let planned = store.plan_client_batch(space, 1, "pc", &ops).unwrap();
        store.commit_planned(space, "pc", 1, &planned).unwrap();
        store.apply_external_changes(space, &[], &["file-3".into()]).unwrap();
        let (head, expected) = store.snapshot_entries(space).unwrap();
        assert_eq!(expected.len(), 10_005);
        let mut seen = Vec::new();
        let mut pages = 0;
        reader.stream_snapshot(space, 1000, |state, rows, done| {
            pages += 1;
            assert_eq!((state.head_rev, state.filter_version, state.filter_json.as_str()), (head, 1, "{}"));
            assert_eq!(done, pages == 11);
            if pages == 1 {
                store.apply_external_changes(space, &[], &["file-9999".into()])?;
            }
            seen.extend(rows);
            Ok(())
        }).unwrap();
        assert_eq!(seen, expected);
        assert_eq!(store.snapshot_entries(space).unwrap().0, head + 1);
    }

    #[test]
    fn batch_queries_match_individual_lookups_and_use_indexes() {
        let mut store = ServerStore::open_memory().unwrap();
        let space = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let ops: Vec<_> = (0..2000).map(|index| put_op(&format!("op-{index}"), &format!("文件-{index}.txt"), 1, None)).collect();
        let planned = store.plan_client_batch(space, 1, "pc", &ops).unwrap();
        let committed = store.commit_planned(space, "pc", 1, &planned).unwrap();
        let paths: Vec<_> = ops.iter().map(|op| op.path.clone()).collect();
        let ids: Vec<_> = ops.iter().map(|op| op.op_id.clone()).collect();
        for count in [0, 1, 500, 501, 2000] {
            let entries = store.entries_at_many(space, &paths[..count]).unwrap();
            let results = store.processed_results("pc", &ids[..count]).unwrap();
            assert_eq!((entries.len(), results.len()), (count, count));
            for index in 0..count {
                assert_eq!(entries[&paths[index]], store.entry_at(space, &paths[index]).unwrap().unwrap());
                assert_eq!(results[&ids[index]], committed.results[index]);
            }
        }
        assert!(store.processed_results("other", &ids).unwrap().is_empty());
        let other = store.create_space("other", "/tmp/other", 1, 3, "{}", true).unwrap();
        store.save_batch_journal("one", space, "{}").unwrap();
        store.save_batch_journal("two", other, "{}").unwrap();
        assert_eq!(store.batch_journals_for_space(space).unwrap(), vec![("one".into(), "{}".into())]);
        assert_eq!(store.batch_journals().unwrap().len(), 2);
        for (query, expected) in [
            (ENTRIES_AT_MANY, "SEARCH entries"),
            (PROCESSED_RESULTS, "SEARCH processed_ops"),
            ("SELECT 1 FROM pending_ops WHERE kind='client_batch' AND space_id=?1 LIMIT 1", "pending_ops_kind_space_created"),
        ] {
            let mut stmt = store.conn.prepare(&format!("EXPLAIN QUERY PLAN {query}")).unwrap();
            let mut rows = stmt.raw_query();
            let mut plan = Vec::new();
            while let Some(row) = rows.next().unwrap() {
                plan.push(row.get::<_, String>(3).unwrap());
            }
            assert!(plan.iter().any(|line| line.contains(expected)), "{plan:?}");
        }
    }

    #[test]
    fn conflict_candidate_outside_input_paths_is_not_overwritten() {
        let mut store = ServerStore::open_memory().unwrap();
        let space = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let mut previous = String::new();
        for index in 0..3 {
            let input = put_op(&format!("op-{index}"), "a.txt", if index == 0 { 1 } else { 2 }, None);
            let planned = store.plan_client_batch(space, 1, "pc", &[input]).unwrap();
            assert_ne!(planned[0].path, previous);
            previous = planned[0].path.clone();
            store.commit_planned(space, "pc", 1, &planned).unwrap();
        }
        assert_eq!(store.entries_for_space(space, false).unwrap().len(), 3);
    }

    #[test]
    fn commits_deltas_assigns_contiguous_revs_and_replays_idempotently() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let ops = vec![put_op("op1", "a.txt", 1, None), put_op("op2", "b.txt", 2, None)];
        let planned = store.plan_client_batch(space_id, 1, "pc-a", &ops).unwrap();
        let first = store.commit_planned(space_id, "client-a", 1, &planned).unwrap();
        assert_eq!(first.head_rev, 2);
        assert_eq!(first.results[0].entry_rev, 1);
        assert_eq!(first.results[1].entry_rev, 2);

        // Exact retry returns cached results without allocating new revisions.
        let replay = store.commit_planned(space_id, "client-a", 1, &planned).unwrap();
        assert_eq!(replay, first);
        assert_eq!(store.space_by_id(space_id).unwrap().unwrap().head_rev, 2);
        assert_eq!(store.changes_since(space_id, 0, 100).unwrap().len(), 2);
    }

    #[test]
    fn stale_cas_batch_rolls_back_entirely() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let seed = store.plan_client_batch(space_id, 1, "pc-a", &[put_op("seed", "a.txt", 1, None)]).unwrap();
        store.commit_planned(space_id, "client-a", 1, &seed).unwrap();

        let base = Some((100u64, 1u8));
        let client_a = store.plan_client_batch(space_id, 1, "pc-a", &[put_op("a1", "a.txt", 2, base)]).unwrap();
        let client_b = store.plan_client_batch(space_id, 1, "pc-b", &[put_op("b1", "a.txt", 3, base), put_op("b2", "new.txt", 4, None)]).unwrap();
        store.commit_planned(space_id, "client-a", 1, &client_a).unwrap();
        assert!(store.commit_planned(space_id, "client-b", 1, &client_b).is_err());

        // client-b's independent new.txt in the rolled-back batch must not be partially committed.
        assert!(store.entry_at(space_id, "new.txt").unwrap().is_none());
        assert_eq!(store.space_by_id(space_id).unwrap().unwrap().head_rev, 2);
        // Re-planning sees fresh state and produces a conflict copy for b's divergent write.
        let replanned = store.plan_client_batch(space_id, 1, "pc-b", &[put_op("b1", "a.txt", 3, base)]).unwrap();
        assert!(matches!(replanned[0].kind, PlannedKind::PutEntry { ref value, .. } if value.hash == Some([3; 32]) && replanned[0].path != "a.txt"));
    }

    #[test]
    fn norm_collision_rolls_back_instead_of_merging_case_variants() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let ops = vec![put_op("1", "Readme.md", 1, None), put_op("2", "README.md", 2, None)];
        let planned = store.plan_client_batch(space_id, 1, "pc-a", &ops).unwrap();
        assert!(store.commit_planned(space_id, "client-a", 1, &planned).is_err());
        assert_eq!(store.entries_for_space(space_id, false).unwrap().len(), 0);
    }

    #[test]
    fn plan_client_batch_dedupes_repeated_paths_and_op_ids() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let ops = vec![
            put_op("op-1", "笔记/a.md", 1, None),
            put_op("op-2", "笔记/a.md", 2, None),
            put_op("op-1", "笔记/b.md", 3, None),
            put_op("op-3", "笔记/c.md", 4, None),
        ];
        let planned = store.plan_client_batch(space_id, 1, "pc-a", &ops).unwrap();
        assert_eq!(planned.len(), 2);
        assert_eq!(planned[0].op_id, "op-1");
        assert_eq!(planned[0].path, "笔记/a.md");
        assert_eq!(planned[1].op_id, "op-3");
        let outcome = store.commit_planned(space_id, "client-a", 1, &planned).unwrap();
        assert_eq!(outcome.results.len(), 2);
        assert!(store.entry_at(space_id, "笔记/b.md").unwrap().is_none());
    }

    #[test]
    fn ingest_ranges_merge_incrementally_and_report_missing_bytes() {
        let mut store = ServerStore::open_memory().unwrap();
        let spec = IngestSpec {
            transfer_id: "t1".into(),
            space_id: 1,
            target_path: "big.bin".into(),
            expected_size: 1000,
            expected_hash: [9; 32],
            mtime_ns: 1,
            temp_path: "/tmp/big.part".into(),
        };
        store.open_ingest(&spec).unwrap();
        store.record_ingest_range("t1", 0, 100).unwrap();
        store.record_ingest_range("t1", 200, 300).unwrap();
        store.record_ingest_range("t1", 100, 200).unwrap();
        store.record_ingest_range("t1", 500, 600).unwrap();
        store.record_ingest_range("t1", 600, 700).unwrap();
        assert_eq!(store.missing_ingest_ranges("t1").unwrap(), vec![(300, 500), (700, 1000)]);
        store.cleanup_ingest("t1").unwrap();
        assert!(store.missing_ingest_ranges("t1").is_err());
    }

    /// Commits `count` file puts as separate batches so the space ends up with
    /// change-log events at revisions 1..=count.
    fn commit_events(store: &mut ServerStore, space_id: i64, count: usize) {
        for i in 0..count {
            let ops = vec![put_op(&format!("ev-{i}"), &format!("f{i}.txt"), (i % 200) as u8 + 1, None)];
            let planned = store.plan_client_batch(space_id, 1, "pc-a", &ops).unwrap();
            store.commit_planned(space_id, "client-a", 1, &planned).unwrap();
        }
    }

    fn set_change_ages(store: &ServerStore, space_id: i64, old_through_rev: i64, old_ts: i64, new_ts: i64) {
        store
            .conn
            .execute("UPDATE changes SET created_at=?3 WHERE space_id=?1 AND rev<=?2", params![space_id, old_through_rev, old_ts])
            .unwrap();
        store
            .conn
            .execute("UPDATE changes SET created_at=?3 WHERE space_id=?1 AND rev>?2", params![space_id, old_through_rev, new_ts])
            .unwrap();
    }

    #[test]
    fn prune_changes_removes_only_expired_events_and_sets_boundary_to_oldest_kept() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 10);
        let now = now_secs();
        let day = 86_400;
        // Revs 1..=6 are 40 days old, revs 7..=10 are 1 day old.
        set_change_ages(&store, space_id, 6, now - 40 * day, now - day);

        assert_eq!(store.min_change_rev(space_id).unwrap(), 0, "nothing pruned yet");
        // Retain 30 days: exactly the six expired events go, in one batch of 100.
        assert_eq!(store.prune_changes(space_id, now - 30 * day, 100).unwrap(), 6);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 7);
        let kept: Vec<i64> = store.changes_since(space_id, 0, 100).unwrap().into_iter().map(|c| c.rev).collect();
        assert_eq!(kept, vec![7, 8, 9, 10]);
        // Converged: another pass deletes nothing and leaves the boundary alone.
        assert_eq!(store.prune_changes(space_id, now - 30 * day, 100).unwrap(), 0);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 7);
    }

    #[test]
    fn prune_changes_in_small_batches_keeps_a_contiguous_suffix() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 12);
        let now = now_secs();
        let day = 86_400;
        // Revs 1..=9 are expired, 10..=12 are recent.
        set_change_ages(&store, space_id, 9, now - 40 * day, now - day);
        let keep_from = now - 30 * day;

        // Batches of 2: always the oldest go first, so the boundary tracks the
        // first event still stored and never skips over a surviving one.
        assert_eq!(store.prune_changes(space_id, keep_from, 2).unwrap(), 2);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 3);
        assert_eq!(store.prune_changes(space_id, keep_from, 2).unwrap(), 2);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 5);
        // A client at the boundary still receives an unbroken sequence.
        let from_boundary: Vec<i64> = store.changes_since(space_id, 4, 100).unwrap().into_iter().map(|c| c.rev).collect();
        assert_eq!(from_boundary, vec![5, 6, 7, 8, 9, 10, 11, 12]);
        // Drain the rest.
        let mut total = 4;
        loop {
            let n = store.prune_changes(space_id, keep_from, 2).unwrap();
            total += n;
            if n == 0 {
                break;
            }
        }
        assert_eq!(total, 9);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 10);
        assert_eq!(store.changes_since(space_id, 0, 100).unwrap().len(), 3);
    }

    #[test]
    fn prune_changes_stops_boundary_at_head_when_log_becomes_empty() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 5);
        let now = now_secs();
        store.conn.execute("UPDATE changes SET created_at=?2 WHERE space_id=?1", params![space_id, now - 90 * 86_400]).unwrap();

        assert_eq!(store.prune_changes(space_id, now - 30 * 86_400, 100).unwrap(), 5);
        // A client that already saw rev 5 (the head) is up to date, not behind.
        assert_eq!(store.min_change_rev(space_id).unwrap(), 5);
        assert!(store.changes_since(space_id, 0, 100).unwrap().is_empty());
    }

    #[test]
    fn prune_changes_never_touches_events_inside_the_window_or_rewinds_the_boundary() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 4);
        let now = now_secs();
        let day = 86_400;
        set_change_ages(&store, space_id, 2, now - 40 * day, now - day);

        assert_eq!(store.prune_changes(space_id, now - 30 * day, 100).unwrap(), 2);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 3);
        // A later, more generous window must not lower the boundary: events
        // already deleted cannot come back, so claiming they exist would be wrong.
        assert_eq!(store.prune_changes(space_id, now - 365 * day, 100).unwrap(), 0);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 3);
    }

    #[test]
    fn prune_changes_never_leaves_a_hole_when_timestamps_are_out_of_order() {
        // revs 1..=99 expired, rev 100 fresh, rev 101 expired (e.g. a clock step
        // back after rev 100 was committed). Rev 101 is old by timestamp, yet it
        // sits ABOVE an event that must be kept.
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 101);
        let now = now_secs();
        let day = 86_400;
        store.conn.execute("UPDATE changes SET created_at=?2 WHERE space_id=?1 AND rev<=99", params![space_id, now - 40 * day]).unwrap();
        store.conn.execute("UPDATE changes SET created_at=?2 WHERE space_id=?1 AND rev=100", params![space_id, now - day]).unwrap();
        store.conn.execute("UPDATE changes SET created_at=?2 WHERE space_id=?1 AND rev=101", params![space_id, now - 45 * day]).unwrap();
        let keep_from = now - 30 * day;

        let mut total = 0;
        loop {
            let n = store.prune_changes(space_id, keep_from, 10).unwrap();
            total += n;
            if n == 0 {
                break;
            }
        }
        // Only the contiguous prefix below the first kept event goes.
        assert_eq!(total, 99, "only the prefix below the fresh event is pruned");
        assert_eq!(store.min_change_rev(space_id).unwrap(), 100);
        // Every surviving revision is at or above the boundary: no holes.
        let left: Vec<i64> = store.changes_since(space_id, 0, 1000).unwrap().into_iter().map(|c| c.rev).collect();
        assert_eq!(left, vec![100, 101]);
        // A client parked at the boundary still receives what follows it.
        let after_boundary: Vec<i64> = store.changes_since(space_id, 99, 1000).unwrap().into_iter().map(|c| c.rev).collect();
        assert_eq!(after_boundary, vec![100, 101]);
    }

    #[test]
    fn prune_changes_holds_back_when_a_low_revision_is_dated_in_the_future() {
        // A future timestamp on an early event keeps everything above it; that
        // only retains more history and must never delete a later fresh event.
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 8);
        let now = now_secs();
        store.conn.execute("UPDATE changes SET created_at=?2", params![space_id, now - 90 * 86_400]).unwrap();
        store.conn.execute("UPDATE changes SET created_at=?2 WHERE space_id=?1 AND rev=3", params![space_id, now + 86_400]).unwrap();

        assert_eq!(store.prune_changes(space_id, now - 30 * 86_400, 100).unwrap(), 2);
        assert_eq!(store.min_change_rev(space_id).unwrap(), 3);
        assert_eq!(store.changes_since(space_id, 0, 100).unwrap().len(), 6);
    }

    #[test]
    fn retention_large_batches_keep_boundary_and_use_primary_key() {
        let mut store = ServerStore::open_memory().unwrap();
        let space = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        store.conn.execute_batch("
            WITH RECURSIVE seq(rev) AS (VALUES(1) UNION ALL SELECT rev+1 FROM seq WHERE rev<200000)
            INSERT INTO changes(space_id,rev,path,kind,filter_version,created_at)
                SELECT 1,rev,'file',1,1,rev FROM seq;
            UPDATE spaces SET head_rev=200000;
            INSERT INTO processed_ops(client_id,op_id,result_json,created_at)
                SELECT 'client',cast(rev AS TEXT),'{}',rev FROM changes WHERE rev<=100000;
        ").unwrap();
        let plan: String = store.conn.query_row(
            "EXPLAIN QUERY PLAN SELECT rev,created_at FROM changes WHERE space_id=1 AND rev>=0 ORDER BY rev LIMIT 5000",
            [], |row| row.get(3),
        ).unwrap();
        assert!(plan.contains("PRIMARY KEY") && !plan.contains("SCAN"), "{plan}");
        for page in 1..=30 {
            assert_eq!(store.prune_changes(space, 150001, 5000).unwrap(), 5000);
            assert_eq!(store.min_change_rev(space).unwrap(), page * 5000 + 1);
        }
        assert_eq!(store.prune_changes(space, 150001, 5000).unwrap(), 0);
        for _ in 0..10 {
            assert_eq!(store.prune_processed_ops(50001, 5000).unwrap(), 5000);
        }
        assert_eq!(store.prune_processed_ops(50001, 5000).unwrap(), 0);
        let stats = store.retention_stats().unwrap();
        assert_eq!((stats.change_events, stats.processed_ops), (50000, 50000));
    }

    #[test]
    fn retention_tombstones_and_blocks_only_remove_obsolete_rows() {
        let mut store = ServerStore::open_memory().unwrap();
        let space = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        let items = ["a", "b", "c"].map(|path| ExternalUpsert { path: path.into(), hash: [2; 32], size: 1, mtime_ns: 0 });
        store.apply_external_changes(space, &items, &[]).unwrap();
        store.apply_external_changes(space, &[], &["b".into(), "c".into()]).unwrap();
        store.age_all_changes_for_test().unwrap();
        assert_eq!(store.prune_changes(space, now_secs(), 100).unwrap(), 5);
        let mut after = String::new();
        while let Some(path) = store.prune_tombstones_batch(space, &after, 1).unwrap() {
            assert!(path > after);
            after = path;
        }
        assert_eq!(store.entry_at(space, "a").unwrap().unwrap().kind, KIND_FILE);
        assert!(store.entry_at(space, "b").unwrap().is_none());
        assert_eq!(store.entry_at(space, "c").unwrap().unwrap().kind, KIND_DELETED);
        store.save_block_hashes([0; 32], 1, &vec![[1; 32]; 5001]).unwrap();
        store.save_block_hashes([2; 32], 1, &[[3; 32]]).unwrap();
        store.save_block_hashes([4; 32], 1, &[[5; 32]]).unwrap();
        let live = store.live_file_hashes().unwrap();
        let mut cursor = None;
        while let Some(next) = store.prune_file_blocks_batch(cursor, &live, 5000).unwrap() {
            assert!(Some(next) > cursor);
            cursor = Some(next);
        }
        assert_eq!(store.cached_block_hashes([2; 32], 1).unwrap(), Some(vec![[3; 32]]));
        assert_eq!(store.conn.query_row("SELECT count(*) FROM file_blocks", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
        store.apply_external_changes(space, &items, &[]).unwrap();
        assert_eq!(store.entry_at(space, "b").unwrap().unwrap().kind, KIND_FILE);
    }

    #[test]
    fn prune_processed_ops_deletes_only_records_older_than_the_cutoff() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("docs", "/tmp/docs", 1, 2, "{}", true).unwrap();
        commit_events(&mut store, space_id, 3);
        let now = now_secs();
        // Age the first record; "pc-a" is the committing client id.
        store
            .conn
            .execute("UPDATE processed_ops SET created_at=?1 WHERE op_id='ev-0'", params![now - 40 * 86_400])
            .unwrap();
        let count = |store: &ServerStore| -> i64 { store.conn.query_row("SELECT COUNT(*) FROM processed_ops", [], |r| r.get(0)).unwrap() };
        assert_eq!(count(&store), 3);

        assert_eq!(store.prune_processed_ops(now - 30 * 86_400, 100).unwrap(), 1);
        assert_eq!(count(&store), 2);
        let still_there: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM processed_ops WHERE op_id='ev-0'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(still_there, 0, "the expired record must be gone");
        assert_eq!(store.prune_processed_ops(now - 30 * 86_400, 100).unwrap(), 0);
    }

    #[test]
    fn batched_prefills_match_individual_missing_ranges_and_recheck_sessions() {
        let mut store = ServerStore::open_memory().unwrap();
        let mut specs: Vec<_> = (0..64).map(|index| IngestSpec {
            transfer_id: format!("batch-{index}"), space_id: 1, target_path: format!("file-{index}"),
            expected_size: 1000, expected_hash: [5; 32], mtime_ns: 1, temp_path: format!("{index}.part"),
        }).collect();
        store.open_ingest_batch(&specs).unwrap();
        let copies: Vec<_> = specs.iter().map(|_| None).collect();
        let mut seed = 11u32;
        for (index, spec) in specs.iter().enumerate() {
            for _ in 0..index % 13 {
                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                let start = u64::from(seed % 960);
                store.record_ingest_range(&spec.transfer_id, start, start + 40).unwrap();
            }
        }
        let missing = store.apply_ingest_prefills(1, &specs, &copies).unwrap();
        for (spec, ranges) in specs.iter().zip(missing) {
            assert_eq!(ranges, store.missing_ingest_ranges(&spec.transfer_id).unwrap());
        }
        specs[17].expected_hash = [1; 32];
        assert!(store.apply_ingest_prefills(1, &specs, &copies).is_err());
    }

    #[test]
    fn complete_ingest_batch_marks_every_session_and_caches_leaves() {
        let mut store = ServerStore::open_memory().unwrap();
        for tid in ["t-a", "t-b"] {
            store
                .open_ingest(&IngestSpec {
                    transfer_id: tid.into(),
                    space_id: 1,
                    target_path: format!("{tid}.bin"),
                    expected_size: 1000,
                    expected_hash: [7; 32],
                    mtime_ns: 1,
                    temp_path: format!("/tmp/{tid}.part"),
                })
                .unwrap();
        }
        // One 1000-byte file is a single leaf.
        let leaves = vec![[3u8; 32]];
        let ready = [
            IngestReady { transfer_id: "t-a", size: 1000, leaves: &leaves },
            IngestReady { transfer_id: "t-b", size: 1000, leaves: &leaves },
        ];
        store.complete_ingest_batch(&ready).unwrap();
        for tid in ["t-a", "t-b"] {
            let info = store.ingest_info(tid).unwrap().unwrap();
            assert_eq!(info.state, 1, "{tid} must be ready");
        }
        // Both sessions share the content hash, so the block cache holds it once.
        assert_eq!(store.cached_block_hashes([7; 32], 1000).unwrap(), Some(leaves));
    }

    #[test]
    fn complete_ingest_batch_leaves_unlisted_sessions_untouched() {
        let mut store = ServerStore::open_memory().unwrap();
        for tid in ["t-done", "t-wait"] {
            store
                .open_ingest(&IngestSpec {
                    transfer_id: tid.into(),
                    space_id: 1,
                    target_path: format!("{tid}.bin"),
                    expected_size: 1000,
                    expected_hash: [7; 32],
                    mtime_ns: 1,
                    temp_path: format!("/tmp/{tid}.part"),
                })
                .unwrap();
        }
        let leaves = vec![[3u8; 32]];
        store.complete_ingest_batch(&[IngestReady { transfer_id: "t-done", size: 1000, leaves: &leaves }]).unwrap();
        assert_eq!(store.ingest_info("t-done").unwrap().unwrap().state, 1);
        // A file that failed verification is not listed and must stay not-ready.
        assert_eq!(store.ingest_info("t-wait").unwrap().unwrap().state, 0);
    }

    #[test]
    fn complete_ingest_batch_on_empty_list_is_a_noop() {
        let mut store = ServerStore::open_memory().unwrap();
        assert!(store.complete_ingest_batch(&[]).is_ok());
    }

    #[test]
    fn reader_and_writer_agree_on_complete_leaf_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.sqlite3");
        let mut store = ServerStore::open(&path, false).unwrap();
        store.open_ingest(&IngestSpec {
            transfer_id: "t-r".into(),
            space_id: 1,
            target_path: "r.bin".into(),
            expected_size: 1000,
            expected_hash: [5; 32],
            mtime_ns: 1,
            temp_path: "/tmp/r.part".into(),
        })
        .unwrap();
        store.record_ingest_leaf_batches_multi(&[("t-r".into(), vec![(0, 1000, [3u8; 32])])]).unwrap();
        let reader = store.reader().expect("file-backed store exposes a reader");
        // Both paths read the same rows and must agree.
        let via_writer = store.ingest_leaf_hashes_if_complete("t-r").unwrap();
        let via_reader = reader.ingest_leaf_hashes_if_complete("t-r").unwrap();
        assert_eq!(via_writer, via_reader);
        assert_eq!(via_writer, Some(vec![[3u8; 32]]));
        // Unknown transfer ids behave the same on both paths.
        assert!(store.ingest_leaf_hashes_if_complete("nope").is_err());
        assert!(reader.ingest_leaf_hashes_if_complete("nope").is_err());
    }

    #[test]
    fn prefilled_blocks_compose_with_resume_ranges_and_forbid_clobber() {
        use crate::hash::{content_hash_from_leaves, leaf_hash, LEAF_SIZE};
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("s", "/tmp/s", 1, 2, "{}", true).unwrap();
        let total = 10 * LEAF_SIZE;
        let data: Vec<u8> = (0..total).map(|i| ((i / LEAF_SIZE) * 13 % 251) as u8).collect();
        let leaves: Vec<_> = data.chunks(LEAF_SIZE as usize).map(leaf_hash).collect();
        let content_hash = content_hash_from_leaves(total, &leaves).unwrap();
        let tid = "prefill-1";
        store.open_ingest(&IngestSpec {
            transfer_id: tid.into(), space_id, target_path: "big.bin".into(), expected_size: total,
            expected_hash: content_hash, mtime_ns: 10, temp_path: "/tmp/big-prefill.part".into(),
        }).unwrap();
        // Server pre-fills all leaves except indices 2 and 7.
        let pre: Vec<PrefillLeaf> = (0..10).filter(|i| *i != 2 && *i != 7).map(|i| {
            let s = i * LEAF_SIZE;
            PrefillLeaf { offset: s, len: LEAF_SIZE, hash: leaves[i as usize] }
        }).collect();
        store.prefill_ingest_leaves(tid, &pre).unwrap();
        assert_eq!(store.missing_ingest_ranges(tid).unwrap(), vec![(2 * LEAF_SIZE, 3 * LEAF_SIZE), (7 * LEAF_SIZE, 8 * LEAF_SIZE)]);
        // Partial network upload of leaf 2 merges into ranges.
        store.record_ingest_leaf(tid, 2 * LEAF_SIZE, &data[2 * LEAF_SIZE as usize..3 * LEAF_SIZE as usize]).unwrap();
        assert_eq!(store.missing_ingest_ranges(tid).unwrap(), vec![(7 * LEAF_SIZE, 8 * LEAF_SIZE)]);
        assert_eq!(store.ingest_info(tid).unwrap().unwrap().received_bytes, 9 * LEAF_SIZE);
        // Second prefill must refuse clobbering non-empty progress.
        assert!(store.prefill_ingest_leaves(tid, &pre).is_err());
        store.record_ingest_leaf(tid, 7 * LEAF_SIZE, &data[7 * LEAF_SIZE as usize..8 * LEAF_SIZE as usize]).unwrap();
        assert!(store.missing_ingest_ranges(tid).unwrap().is_empty());
        assert_eq!(store.complete_ingest_hash(tid).unwrap(), content_hash);
        assert_eq!(store.ingest_info(tid).unwrap().unwrap().received_bytes, total);
    }

    #[test]
    fn pending_ops_lifecycle_roundtrip() {
        let store = ServerStore::open_memory().unwrap();
        store.insert_pending_op(&PendingOpRecord {
            op_id: "p1".into(), space_id: 1, kind: "commit_ingest".into(), path: "a".into(), temp_path: Some("/tmp/a".into()), state: 0,
        }).unwrap();
        assert_eq!(store.pending_ops().unwrap().len(), 1);
        store.set_pending_op_state("p1", 1).unwrap();
        assert_eq!(store.pending_ops().unwrap()[0].state, 1);
        store.delete_pending_op("p1").unwrap();
        assert!(store.pending_ops().unwrap().is_empty());
    }

    #[test]
    fn multi_ingest_batch_and_commit_client_batch_are_atomic() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("s", "/tmp/s", 1, 2, "{}", true).unwrap();
        let data1 = vec![7u8; (2 * LEAF_SIZE) as usize];
        let data2 = vec![9u8; 100];
        for (tid, path, data) in [("t1", "a.bin", &data1), ("t2", "b.bin", &data2)] {
            store.open_ingest(&IngestSpec {
                transfer_id: tid.into(), space_id, target_path: path.into(), expected_size: data.len() as u64,
                expected_hash: crate::hash::content_hash_bytes(data), mtime_ns: 11, temp_path: format!("/tmp/{tid}.part"),
            }).unwrap();
        }
        // Feed t1 out of order and split across two flushes, plus t2 tail.
        let mut leaf_hashes_1 = Vec::new();
        for chunk in data1.chunks(LEAF_SIZE as usize) {
            leaf_hashes_1.push(leaf_hash(chunk));
        }
        store.record_ingest_leaf_batches_multi(&[
            ("t1".into(), vec![(LEAF_SIZE, LEAF_SIZE, leaf_hashes_1[1])]),
            ("t2".into(), vec![(0, 100, leaf_hash(&data2))]),
        ]).unwrap();
        assert_eq!(store.missing_ingest_ranges("t1").unwrap(), vec![(0, LEAF_SIZE)]);
        store.record_ingest_leaf_batches_multi(&[
            ("t1".into(), vec![(0, LEAF_SIZE, leaf_hashes_1[0]), (0, LEAF_SIZE, leaf_hashes_1[0])]),
        ]).unwrap();
        assert!(store.missing_ingest_ranges("t1").unwrap().is_empty());
        assert_eq!(store.ingest_info("t1").unwrap().unwrap().received_bytes, 2 * LEAF_SIZE);
        assert_eq!(store.complete_ingest_hash("t1").unwrap(), crate::hash::content_hash_bytes(&data1));
        assert!(store.ingest_leaf_hashes_if_complete("t1").unwrap().is_some());
        assert!(store.ingest_leaf_hashes_if_complete("t2").unwrap().is_some());

        let ops = vec![put_op("op-a", "a.bin", 7, None), put_op("op-b", "b.bin", 9, None)];
        let planned = store.plan_client_batch(space_id, 1, "pc", &ops).unwrap();
        store.save_batch_journal("j-1", space_id, "{}").unwrap();
        let outcome = store.commit_client_batch(&ClientBatchCommit {
            space_id, client_id: "client-a", filter_version: 1, planned: &planned,
            consumed_tids: &["t1".into(), "t2".into()], retain_tids: &std::collections::HashSet::new(), journal_id: "j-1",
        }).unwrap();
        assert_eq!(outcome.results.len(), 2);
        assert_eq!(outcome.head_rev, 2);
        assert!(store.ingest_info("t1").unwrap().is_none() && store.ingest_info("t2").unwrap().is_none());
        assert!(store.batch_journals().unwrap().is_empty());

        // Replaying identical ops in commit_client_batch keeps head_rev unchanged and returns aligned results.
        let planned2 = store.plan_client_batch(space_id, 1, "pc", &ops).unwrap();
        let replay = store.commit_client_batch(&ClientBatchCommit {
            space_id, client_id: "client-a", filter_version: 1, planned: &planned2,
            consumed_tids: &[], retain_tids: &std::collections::HashSet::new(), journal_id: "j-nonexistent",
        }).unwrap();
        assert_eq!(replay, outcome);

        // mark_ingest_full_range + finish via hash-from-file path (no ingest_chunks rows).
        store.open_ingest(&IngestSpec {
            transfer_id: "t-clone".into(), space_id, target_path: "c.bin".into(), expected_size: data2.len() as u64,
            expected_hash: crate::hash::content_hash_bytes(&data2), mtime_ns: 1, temp_path: "/tmp/t-clone.part".into(),
        }).unwrap();
        store.mark_ingest_full_range("t-clone").unwrap();
        assert!(store.missing_ingest_ranges("t-clone").unwrap().is_empty());
        assert!(store.ingest_leaf_hashes_if_complete("t-clone").unwrap().is_none());
    }

    #[test]
    fn entries_at_many_and_live_entries_under_ranges_are_exact() {
        let mut store = ServerStore::open_memory().unwrap();
        let space_id = store.create_space("s", "/tmp/s", 1, 2, "{}", true).unwrap();
        let mut ops = Vec::new();
        for i in 0..620 {
            ops.push(put_op(&format!("op{i}"), &format!("dir/sub/f{i:04}.txt"), 1, None));
        }
        ops.push(put_op("other", "dir2/keep.txt", 1, None));
        ops.push(put_op("root-f", "dir.txt", 1, None));
        let planned = store.plan_client_batch(space_id, 1, "pc", &ops).unwrap();
        store.commit_planned(space_id, "c1", 1, &planned).unwrap();

        let under = store.live_entries_under(space_id, "dir").unwrap();
        assert_eq!(under.len(), 620, "dir must not match dir2 or dir.txt");
        let under2 = store.live_entries_under(space_id, "dir/sub").unwrap();
        assert_eq!(under2.len(), 620);

        let paths: Vec<String> = (0..615).map(|i| format!("dir/sub/f{i:04}.txt")).collect();
        let map = store.entries_at_many(space_id, &paths).unwrap();
        assert_eq!(map.len(), 615);
        assert!(map.contains_key("dir/sub/f0000.txt") && !map.contains_key("dir/sub/f0615.txt"));
    }
}
