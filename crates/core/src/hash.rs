pub type Digest = [u8; 32];
pub const LEAF_SIZE: u64 = 1024 * 1024;
const DOMAIN: &[u8] = b"hoping-sync-file-v1\0";

pub fn hex_digest(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(b"0123456789abcdef"[usize::from(byte >> 4)]));
        out.push(char::from(b"0123456789abcdef"[usize::from(byte & 0x0f)]));
    }
    out
}

pub fn digest_from_hex(text: &str) -> Result<Digest, String> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("无效的 32 字节摘要编码".into());
    }
    let mut out = [0u8; 32];
    for (index, chunk) in text.as_bytes().as_chunks::<2>().0.iter().enumerate() {
        let hi = (chunk[0] as char).to_digit(16).unwrap() as u8;
        let lo = (chunk[1] as char).to_digit(16).unwrap() as u8;
        out[index] = (hi << 4) | lo;
    }
    Ok(out)
}

pub fn digest_from_slice(bytes: &[u8]) -> Result<Digest, String> {
    bytes.try_into().map_err(|_| "摘要长度必须为 32 字节".into())
}

pub fn leaf_hash(bytes: &[u8]) -> Digest {
    *blake3::hash(bytes).as_bytes()
}

pub fn expected_leaves(size: u64) -> u64 {
    if size == 0 {
        1
    } else {
        size.div_ceil(LEAF_SIZE)
    }
}

fn outer_hasher(size: u64) -> blake3::Hasher {
    let mut outer = blake3::Hasher::new();
    outer.update(DOMAIN);
    outer.update(&expected_leaves(size).to_le_bytes());
    outer
}

pub fn content_hash_from_leaves(size: u64, leaves: &[Digest]) -> Result<Digest, String> {
    if leaves.len() as u64 != expected_leaves(size) {
        return Err(format!(
            "叶哈希数量 {} 与文件大小 {size} 不匹配",
            leaves.len()
        ));
    }
    let mut outer = outer_hasher(size);
    for leaf in leaves {
        outer.update(leaf);
    }
    Ok(*outer.finalize().as_bytes())
}

pub fn content_hash_bytes(data: &[u8]) -> Digest {
    let mut hasher = ContentHasher::new(data.len() as u64);
    hasher.update(data).expect("长度已按 data 初始化");
    hasher.finalize().expect("完整输入")
}

/// Streaming content hasher: feeds 1 MiB leaves into the outer BLAKE3 hash as soon
/// as they fill up, so memory stays bounded by one leaf regardless of file size.
pub struct ContentHasher {
    size: u64,
    seen: u64,
    completed_leaves: u64,
    leaf_buf: Vec<u8>,
    outer: blake3::Hasher,
}

impl ContentHasher {
    pub fn new(size: u64) -> Self {
        Self {
            size,
            seen: 0,
            completed_leaves: 0,
            leaf_buf: Vec::with_capacity(size.min(LEAF_SIZE) as usize),
            outer: outer_hasher(size),
        }
    }

    pub fn update(&mut self, mut data: &[u8]) -> Result<(), String> {
        let seen = self
            .seen
            .checked_add(data.len() as u64)
            .ok_or_else(|| "文件大小溢出".to_string())?;
        if seen > self.size {
            return Err("输入字节超过声明的文件大小".into());
        }
        self.seen = seen;
        if self.leaf_buf.is_empty() {
            let leaf = LEAF_SIZE as usize;
            while data.len() >= leaf {
                self.outer.update(&leaf_hash(&data[..leaf]));
                data = &data[leaf..];
                self.completed_leaves += 1;
            }
        }
        while !data.is_empty() {
            let room = (LEAF_SIZE - self.leaf_buf.len() as u64) as usize;
            let take = room.min(data.len());
            self.leaf_buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.leaf_buf.len() as u64 == LEAF_SIZE {
                self.outer.update(&leaf_hash(&self.leaf_buf));
                self.leaf_buf.clear();
                self.completed_leaves += 1;
            }
        }
        Ok(())
    }

    pub fn finalize(mut self) -> Result<Digest, String> {
        if self.seen != self.size {
            return Err(format!("实际读取 {} 字节，预期 {}", self.seen, self.size));
        }
        if !self.leaf_buf.is_empty() || (self.size == 0 && self.completed_leaves == 0) {
            self.outer.update(&leaf_hash(&self.leaf_buf));
            self.completed_leaves += 1;
        }
        if self.completed_leaves != expected_leaves(self.size) {
            return Err("叶块数量与文件大小不符".into());
        }
        Ok(*self.outer.finalize().as_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streaming_matches_leaf_list_and_handles_boundaries() {
        for size in [
            0u64,
            1,
            LEAF_SIZE - 1,
            LEAF_SIZE,
            LEAF_SIZE + 1,
            2 * LEAF_SIZE + 17,
        ] {
            let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
            let mut leaves = Vec::new();
            for chunk in data.chunks(LEAF_SIZE as usize) {
                leaves.push(leaf_hash(chunk));
            }
            if leaves.is_empty() {
                leaves.push(leaf_hash(&[]));
            }
            let expected = content_hash_from_leaves(size, &leaves).unwrap();
            assert_eq!(content_hash_bytes(&data), expected, "one-shot size {size}");

            let mut streaming = ContentHasher::new(size);
            for chunk in data.chunks(97_531) {
                streaming.update(chunk).unwrap();
            }
            assert_eq!(streaming.finalize().unwrap(), expected, "streamed size {size}");
        }
    }

    #[test]
    fn rejects_wrong_length_or_extra_input() {
        let mut hasher = ContentHasher::new(10);
        assert!(hasher.update(&[0u8; 11]).is_err());
        assert!(hasher.finalize().is_err());
        assert!(digest_from_hex("abcd").is_err());
        assert_eq!(digest_from_hex(&hex_digest(&[0xabu8; 32])).unwrap(), [0xab; 32]);
    }

    #[test]
    fn aligned_fast_path_matches_reference() {
        let leaf = LEAF_SIZE as usize;
        for size in [0usize, leaf - 1, leaf, 2 * leaf, 3 * leaf + 12345, 4 * leaf] {
            let data: Vec<u8> = (0..size).map(|i| ((i * 31) % 251) as u8).collect();
            let ref_hash = content_hash_bytes(&data);
            let patterns = [
                vec![size],
                vec![leaf, size.saturating_sub(leaf)],
                vec![777, 65536, size.saturating_sub(777 + 65536)],
            ];
            for pattern in patterns {
                let mut h = ContentHasher::new(size as u64);
                let mut pos = 0usize;
                for step in pattern {
                    if pos >= size {
                        break;
                    }
                    let end = (pos + step).min(size);
                    h.update(&data[pos..end]).unwrap();
                    pos = end;
                }
                if pos < size {
                    h.update(&data[pos..]).unwrap();
                }
                assert_eq!(h.finalize().unwrap(), ref_hash, "size={size}");
            }
        }
    }
}
