use super::*;
use hoping_sync_core::file_io::clone_or_copy_file;
use hoping_sync_core::hash::expected_leaves;
use hoping_sync_core::rules::checked_join;

pub(super) fn local_copy(root: &Path, basis: &LocalFile, task: &DownloadTask, stage: &Path) -> bool {
    let Ok(source) = checked_join(root, &basis.record.path) else { return false };
    if !source.is_file() || clone_or_copy_file(&source, stage).is_err() {
        return false;
    }
    if small_file_matches_hash(stage, task.size, &task.hash) {
        return true;
    }
    let _ = fs::remove_file(stage);
    false
}

pub(super) fn eligible(task: &DownloadTask, local: &HashMap<String, LocalFile>, caps: u64) -> bool {
    caps & CAP_DOWNLOAD_BLOCKS != 0 && task.size >= CLIENT_DELTA_MIN_SIZE
        && expected_leaves(task.size) <= MAX_BLOCK_LIST_LEAVES && local.contains_key(&task.path)
}

pub(super) fn prefill(
    stream: &mut TlsFramed, rt: &Handle, root: &Path, task: &DownloadTask,
    stage: &File, manifest: &RangeManifest,
) -> Result<Option<Vec<(u64, u64)>>, String> {
    let Ok(path) = checked_join(root, &task.path) else { return Ok(None) };
    let Ok(mut source) = File::open(path) else { return Ok(None) };
    let request = DownloadItem {
        path: task.path.clone(), expected_hash: task.hash.to_vec(), mtime_ns: task.mtime_ns,
        offset: 0, length: task.size,
    };
    send_req(stream, ClientPayload::GetBlocks(request), rt)?;
    let ServerPayload::Blocks(blocks) = recv_res(stream, rt)? else {
        return Err("服务端缺少下载块清单".into());
    };
    if blocks.leaves.len() as u64 != expected_leaves(task.size) * 32 {
        return Ok(None);
    }
    let (leaves, _) = blocks.leaves.as_chunks::<32>();
    if content_hash_from_leaves(task.size, leaves)? != task.hash {
        return Ok(None);
    }
    let mut ranges = Vec::new();
    let mut cached = Vec::new();
    let mut buffer = vec![0; LEAF_SIZE as usize];
    let mut start = 0;
    let mut reusable = false;
    let mut readable = true;
    for (index, hash) in leaves.iter().enumerate() {
        let offset = index as u64 * LEAF_SIZE;
        let length = (task.size - offset).min(LEAF_SIZE) as usize;
        let bytes = &mut buffer[..length];
        readable = readable && source.read_exact(bytes).is_ok();
        let matches = readable && leaf_hash(bytes) == *hash;
        if offset > start && (matches != reusable || offset - start == DL_RANGE_SIZE) {
            ranges.push((start, offset));
            if reusable {
                cached.push(((start, offset), leaves[(start / LEAF_SIZE) as usize..index].to_vec()));
            }
            start = offset;
        }
        if matches {
            hoping_sync_core::file_io::write_at_pos(stage, offset, bytes)?;
        }
        reusable = matches;
    }
    ranges.push((start, task.size));
    if reusable {
        cached.push(((start, task.size), leaves[(start / LEAF_SIZE) as usize..].to_vec()));
    }
    if cached.is_empty() {
        return Ok(None);
    }
    manifest.entries.lock().unwrap_or_else(|err| err.into_inner()).extend(cached);
    Ok(Some(ranges))
}
