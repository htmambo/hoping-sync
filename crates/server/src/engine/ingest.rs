use super::*;
use hoping_sync_core::store::IngestLeafItem;

pub(super) struct SharedUpload {
    pub owner: u64,
    pub client: String,
    pub space: i64,
    pub specs: HashMap<String, IngestSpec>,
}

#[derive(Default)]
pub(super) struct IngestWriter {
    files: HashMap<String, File>,
    pending: HashMap<String, Vec<IngestLeafItem>>,
    bytes: u64,
}

impl IngestWriter {
    fn flush(&mut self, runtime: &ServerRuntime) -> Result<(), String> {
        if !self.pending.is_empty() {
            let drained: Vec<_> = self.pending.drain().collect();
            runtime.store().record_ingest_leaf_batches_multi(&drained)?;
            self.bytes = 0;
        }
        Ok(())
    }

    fn write(&mut self, runtime: &ServerRuntime, spec: &IngestSpec, offset: u64, data: &[u8]) -> Result<(), String> {
        let length = data.len() as u64;
        let end = offset.checked_add(length).ok_or("上传块偏移溢出")?;
        if end > spec.expected_size || length == 0 {
            return Err("上传块尺寸超出声明".into());
        }
        let tid = &spec.transfer_id;
        if !self.files.contains_key(tid) {
            let file = OpenOptions::new().write(true).open(&spec.temp_path).map_err(|err| err.to_string())?;
            self.files.insert(tid.clone(), file);
        }
        write_at_pos(&self.files[tid], offset, data)?;
        if end == spec.expected_size {
            self.files.remove(tid);
        }
        let leaves = self.pending.entry(tid.clone()).or_default();
        leaves.push((offset, length, leaf_hash(data)));
        self.bytes += length;
        if leaves.len() >= 32 || self.bytes >= 128 * 1024 * 1024 {
            self.flush(runtime)?;
        }
        Ok(())
    }

    pub fn receive(&mut self, runtime: &ServerRuntime, batch: &SharedUpload, frame: ClientPayload) -> Result<(), String> {
        match frame {
            ClientPayload::UploadChunk(chunk) => {
                let spec = batch.specs.get(&chunk.transfer_id).ok_or("上传块未在当前批次注册")?;
                if !chunk.data.is_empty() {
                    self.write(runtime, spec, chunk.offset, &chunk.data)?;
                }
            }
            ClientPayload::SmallPackUpload(pack) => {
                let data = inflate_small_pack(&pack)?;
                if data.len() as u64 != pack.uncompressed_size {
                    return Err("打包数据长度不符".into());
                }
                let mut writes = Vec::with_capacity(pack.entries.len());
                for entry in pack.entries {
                    let spec = batch.specs.get(&entry.transfer_id).ok_or("打包项未在当前批次注册")?;
                    if spec.target_path != entry.path || spec.expected_size != entry.size
                        || spec.expected_hash.as_slice() != entry.content_hash || spec.mtime_ns != entry.mtime_ns {
                        return Err(format!("打包项 {} 与上传会话不符", entry.path));
                    }
                    let end = entry.offset.checked_add(entry.size).ok_or("打包项偏移溢出")?;
                    let bytes = data.get(entry.offset as usize..end as usize).ok_or("打包项超出解压范围")?;
                    writes.push((spec, bytes));
                }
                for (spec, bytes) in writes {
                    self.write(runtime, spec, 0, bytes)?;
                }
            }
            _ => return Err("上传阶段收到非上传数据帧".into()),
        }
        Ok(())
    }

    pub fn finish(mut self, runtime: &ServerRuntime) -> Result<(), String> {
        self.files.clear();
        self.flush(runtime)
    }
}
