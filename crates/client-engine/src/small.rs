use super::*;
use hoping_sync_core::hash::content_hash_bytes;
use std::sync::mpsc::{sync_channel, SyncSender};

#[derive(PartialEq)]
struct PartStamp {
    hash: Digest,
    size: u64,
    modified: SystemTime,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl PartStamp {
    fn new(meta: &fs::Metadata, hash: Digest) -> Option<Self> {
        if !meta.is_file() {
            return None;
        }
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Some(Self {
            hash, size: meta.len(), modified: meta.modified().ok()?,
            #[cfg(unix)]
            identity: (meta.dev(), meta.ino(), meta.ctime(), meta.ctime_nsec()),
        })
    }
}

#[derive(Default)]
pub(super) struct VerifiedParts(Mutex<HashMap<PathBuf, PartStamp>>);

impl VerifiedParts {
    pub fn take(&self, path: &Path, task: &DownloadTask) -> bool {
        let saved = self.0.lock().unwrap_or_else(|err| err.into_inner()).remove(path);
        let Some(saved) = saved else { return false };
        saved.size == task.size && saved.hash == task.hash
            && fs::symlink_metadata(path).ok().and_then(|meta| PartStamp::new(&meta, task.hash)) == Some(saved)
    }

    pub fn remember(&self, path: &Path, file: &File, hash: Digest) {
        if !cfg!(unix) {
            return;
        }
        let Some(stamp) = file.metadata().ok().and_then(|meta| PartStamp::new(&meta, hash)) else { return };
        let mut parts = self.0.lock().unwrap_or_else(|err| err.into_inner());
        if parts.len() < 20_000 {
            parts.insert(path.to_path_buf(), stamp);
        }
    }

    pub fn remove(&self, path: &Path) {
        self.0.lock().unwrap_or_else(|err| err.into_inner()).remove(path);
    }
}

pub(super) struct FlushQueue {
    jobs: SyncSender<(File, i64, PathBuf, Digest)>,
    workers: Vec<std::thread::JoinHandle<Result<(), String>>>,
}

impl FlushQueue {
    pub fn new(workers: usize, verified: Arc<VerifiedParts>) -> Self {
        let (jobs, receiver) = sync_channel::<(File, i64, PathBuf, Digest)>(32);
        let receiver = Arc::new(Mutex::new(receiver));
        let workers = (0..workers).map(|_| {
            let receiver = receiver.clone();
            let verified = verified.clone();
            std::thread::spawn(move || {
                loop {
                    let task = receiver.lock().unwrap_or_else(|err| err.into_inner()).recv();
                    let Ok((file, mtime, path, hash)) = task else { return Ok(()) };
                    sync_file(&file, mtime)?;
                    verified.remember(&path, &file, hash);
                }
            })
        }).collect();
        Self { jobs, workers }
    }

    pub fn submit(&self, file: File, path: &Path, task: &DownloadTask) -> Result<(), String> {
        self.jobs.send((file, task.mtime_ns, path.to_path_buf(), task.hash)).map_err(|_| "下载刷盘线程已关闭".to_string())
    }

    pub fn finish(self) -> Result<(), String> {
        drop(self.jobs);
        let mut result = Ok(());
        for worker in self.workers {
            result = result.and(worker.join().unwrap_or_else(|_| Err("下载刷盘线程异常".into())));
        }
        result
    }
}

pub(super) fn sync_file(file: &File, mtime: i64) -> Result<(), String> {
    file.set_times(FileTimes::new().set_modified(system_time_from_nanos(mtime)))
        .and_then(|_| file.sync_all()).map_err(|err| format!("下载暂存落盘失败：{err}"))
}

pub(super) fn can_pack(caps: u64, batch: &[usize], tasks: &[DownloadTask]) -> bool {
    caps & CAP_ZSTD_SMALL_DOWNLOAD != 0 && batch.len() > 1
        && batch.iter().all(|&index| tasks[index].size <= SMALL_PACK_MAX_FILE)
        && batch_bytes(batch, tasks) <= SMALL_PACK_TARGET_BYTES
}

#[derive(Default)]
pub(super) struct PackReader {
    data: Bytes,
    offset: usize,
}

impl PackReader {
    pub fn read(&mut self, framed: &mut TlsFramed, ctx: &SmallDlShared<'_>, batch: &[usize], position: usize, started: &mut bool) -> Result<(u64, PathBuf, File), String> {
        let mut wire = 0;
        if position == 0 {
            let ServerPayload::DownloadPack(pack) = recv_download_res(framed, ctx.rt)? else {
                return Err("缺少聚合下载响应".into());
            };
            *started = true;
            let size = batch_bytes(batch, ctx.tasks) as usize;
            if size > SMALL_PACK_TARGET_BYTES as usize || pack.payload.len() > size {
                return Err("下载包尺寸超出请求".into());
            }
            wire = pack.payload.len() as u64;
            if let Some(limiter) = ctx.limiter {
                limiter.throttle(wire);
            }
            self.data = if pack.compressed {
                Bytes::from(zstd::bulk::decompress(&pack.payload, size).map_err(|err| err.to_string())?)
            } else {
                pack.payload
            };
            if self.data.len() != size {
                return Err("下载包长度与清单不一致".into());
            }
            self.offset = 0;
        }
        let task = &ctx.tasks[batch[position]];
        let end = self.offset + task.size as usize;
        let data = self.data.get(self.offset..end).ok_or("下载包条目越界")?;
        if content_hash_bytes(data) != task.hash {
            return Err(format!("下载文件摘要不符：{}", task.path));
        }
        let path = small_stage_file(ctx.stage_dir, &task.path, &task.hash);
        let mut file = File::create(&path).map_err(|err| err.to_string())?;
        file.write_all(data).map_err(|err| err.to_string())?;
        self.offset = end;
        Ok((wire, path, file))
    }
}
