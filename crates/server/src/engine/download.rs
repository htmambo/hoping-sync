use super::*;

pub(super) fn pack(root: &Path, request: DownloadFilesRequest) -> Result<SmallPackDownload, String> {
    if request.items.is_empty() || request.items.len() > 32 {
        return Err("下载聚合项数量无效".into());
    }
    let mut bytes = Vec::new();
    for item in request.items {
        if item.offset != 0 || item.length > SMALL_PACK_MAX_FILE || bytes.len() as u64 + item.length > SMALL_PACK_TARGET_BYTES {
            return Err("下载聚合项尺寸超限".into());
        }
        let mut file = File::open(checked_join(root, &item.path)?).map_err(|err| err.to_string())?;
        let meta = file.metadata().map_err(|err| err.to_string())?;
        if !meta.is_file() || meta.len() != item.length {
            return Err("聚合下载源已变化".into());
        }
        let offset = bytes.len();
        bytes.resize(offset + item.length as usize, 0);
        file.read_exact(&mut bytes[offset..]).map_err(|err| err.to_string())?;
    }
    let compressed = zstd::bulk::compress(&bytes, 1).map_err(|err| err.to_string())?;
    if compressed.len() < bytes.len() {
        Ok(SmallPackDownload { payload: Bytes::from(compressed), compressed: true })
    } else {
        Ok(SmallPackDownload { payload: Bytes::from(bytes), compressed: false })
    }
}

pub(super) fn blocks(runtime: &ServerRuntime, root: &Path, space: i64, item: DownloadItem) -> Result<DownloadBlocks, String> {
    let hash = digest_from_slice(&item.expected_hash)?;
    let file = checked_join(root, &item.path)?;
    let entry = match runtime.reader() {
        Some(reader) => reader.entry_at(space, &item.path)?,
        None => runtime.store().entry_at(space, &item.path)?,
    }.ok_or("下载目标已变化")?;
    if entry.kind != KIND_FILE || entry.content_hash != Some(hash) || entry.size as u64 != item.length {
        return Err("下载目标版本已变化".into());
    }
    let mut leaves = Vec::new();
    if expected_leaves(item.length) <= MAX_BLOCK_LIST_LEAVES {
        if let Some(hashes) = load_basis_blocks(runtime, &file, None, item.length, hash)? {
            leaves = hashes.into_flattened();
        }
    }
    Ok(DownloadBlocks { leaves })
}
