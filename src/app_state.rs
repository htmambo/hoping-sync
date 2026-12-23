use rusqlite::Connection;
use serde::Serialize;
use std::path::PathBuf;

const TRAY_LIMIT: usize = 5;

#[derive(Clone, Serialize)]
pub struct LogEntry {
    pub time: i64,
    pub label: String,
    pub failed: bool,
    pub message: String,
}

pub struct AppState {
    db: Connection,
    pub quitting: bool,
}

impl AppState {
    pub fn open(data: PathBuf) -> Result<Self, String> {
        std::fs::create_dir_all(&data).map_err(|err| err.to_string())?;
        let data = std::fs::canonicalize(data).map_err(|err| err.to_string())?;
        let db = Connection::open(data.join("tasks.sqlite3")).map_err(|err| err.to_string())?;
        db.execute_batch(
            "PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL;
             CREATE TABLE IF NOT EXISTS sync_log(
                id INTEGER PRIMARY KEY, time INTEGER NOT NULL, label TEXT NOT NULL,
                failed INTEGER NOT NULL, message TEXT NOT NULL);
             CREATE TRIGGER IF NOT EXISTS trim_sync_log AFTER INSERT ON sync_log BEGIN
                DELETE FROM sync_log WHERE id <= NEW.id - 200;
             END;",
        ).map_err(|err| err.to_string())?;
        Ok(Self { db, quitting: false })
    }

    pub fn logs(&self) -> Result<Vec<LogEntry>, String> {
        let mut statement = self.db
            .prepare("SELECT time,label,failed,message FROM sync_log ORDER BY id DESC LIMIT 200")
            .map_err(|err| err.to_string())?;
        let rows = statement.query_map([], |row| {
            Ok(LogEntry {
                time: row.get(0)?,
                label: row.get(1)?,
                failed: row.get(2)?,
                message: row.get(3)?,
            })
        }).map_err(|err| err.to_string())?;
        rows.collect::<rusqlite::Result<_>>().map_err(|err| err.to_string())
    }
}

pub fn tray_rows(task_rows: Vec<String>) -> Vec<String> {
    task_rows.into_iter().take(TRAY_LIMIT).map(|label| {
        let mut chars = label.chars();
        let mut row: String = chars.by_ref().take(44).collect();
        if chars.next().is_some() {
            row.push('…');
        }
        row.replace(char::is_control, " ").replace('&', "&&")
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sync_log_keeps_200_entries_and_shared_db_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::open(dir.path().to_path_buf()).unwrap();
        for i in 0..205 {
            state.db.execute(
                "INSERT INTO sync_log(time,label,failed,message) VALUES(1,'t',0,?1)",
                rusqlite::params![format!("结果 {i}")],
            ).unwrap();
        }
        assert_eq!(state.logs().unwrap().len(), 200);
        assert_eq!(state.logs().unwrap()[0].message, "结果 204");
        drop(state);

        let mut mgr = crate::remote_tasks::RemoteTasks::open(dir.path().to_path_buf()).unwrap();
        let state = AppState::open(dir.path().to_path_buf()).unwrap();
        assert_eq!(state.logs().unwrap().len(), 200);
        mgr.shutdown();
    }

    #[test]
    fn tray_rows_cap_and_escape_labels() {
        let rows = tray_rows((0..10).map(|i| format!("任务 {i}\n详情 &")).collect());
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0], "任务 0 详情 &&");
        let long = "长".repeat(60);
        assert_eq!(tray_rows(vec![long])[0].chars().count(), 45);
    }
}
