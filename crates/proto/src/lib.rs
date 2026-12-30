pub mod error;
pub mod frame;
pub mod messages;

pub use error::{ErrorCode, ProtocolError};
pub use frame::{read_frame, read_proto, write_frame, write_frame_no_flush, write_proto};
pub use messages::*;

pub const PROTOCOL_MAJOR: u32 = 1;
pub const ATOMIC_PAGES_MINOR: u32 = 2;
pub const PROTOCOL_MINOR: u32 = ATOMIC_PAGES_MINOR;
pub const MAX_CONTROL_FRAME: usize = 2 * 1024 * 1024;
pub const MAX_DATA_HEADER: usize = 64 * 1024;
pub const WIRE_CHUNK_SIZE: u64 = 1024 * 1024;
pub const MAX_STREAM_FRAME: usize = 4 * 1024 * 1024;
pub const MAX_BLOCK_LIST_LEAVES: u64 = (MAX_STREAM_FRAME as u64 - 1024) / 32;

pub const CAP_QUIC: u64 = 1 << 0;
pub const CAP_ZSTD_SMALL: u64 = 1 << 1;
pub const CAP_FASTCDC: u64 = 1 << 2;
pub const CAP_CAS: u64 = 1 << 3;
/// Range downloads (`DownloadItem.offset`/`length`), which allow one large file
/// to be pulled over several streams and partially downloaded ranges to be resumed.
pub const CAP_RANGE_DOWNLOAD: u64 = 1 << 4;
pub const CAP_ZSTD_SMALL_DOWNLOAD: u64 = 1 << 5;
pub const CAP_DOWNLOAD_BLOCKS: u64 = 1 << 6;
pub const CAP_PARALLEL_UPLOAD: u64 = 1 << 7;
pub const SYNC_CAPABILITIES: u64 = CAP_ZSTD_SMALL | CAP_RANGE_DOWNLOAD | CAP_ZSTD_SMALL_DOWNLOAD
    | CAP_DOWNLOAD_BLOCKS | CAP_PARALLEL_UPLOAD;

/// Largest single file eligible for small-file packing.
pub const SMALL_PACK_MAX_FILE: u64 = 256 * 1024;
/// Uncompressed bytes accumulated before a pack is flushed.
pub const SMALL_PACK_TARGET_BYTES: u64 = 2 * 1024 * 1024;
/// Hard ceiling on decompressed size of one pack (defends against zip bombs).
pub const SMALL_PACK_MAX_UNCOMPRESSED: u64 = 32 * 1024 * 1024;
/// Upper bound on the operations in one `ClientBatch`. The server rejects larger
/// batches and the client sizes its per-round outbox take to match, so a sync
/// round moves as many files as the server accepts in a single commit.
pub const MAX_BATCH_OPS: usize = 2_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VersionRange {
    pub min_major: u32,
    pub max_major: u32,
    pub max_minor: u32,
}

impl VersionRange {
    pub const fn current() -> Self {
        Self {
            min_major: PROTOCOL_MAJOR,
            max_major: PROTOCOL_MAJOR,
            max_minor: PROTOCOL_MINOR,
        }
    }
}

pub fn negotiate(client: VersionRange, server: VersionRange) -> Result<(u32, u32), ProtocolError> {
    let valid = |range: VersionRange| range.min_major <= range.max_major;
    if !valid(client) || !valid(server) {
        return Err(ProtocolError::new(
            ErrorCode::VersionIncompatible,
            "无效的协议版本区间",
        ));
    }
    let major = client.max_major.min(server.max_major);
    if major < client.min_major || major < server.min_major {
        return Err(ProtocolError::new(
            ErrorCode::VersionIncompatible,
            format!(
                "客户端与服务端协议主版本不兼容（客户端 {}/{}，服务端 {}/{}）",
                client.min_major, client.max_major, server.min_major, server.max_major
            ),
        ));
    }
    Ok((major, client.max_minor.min(server.max_minor)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negotiates_highest_common_major_and_minor() {
        let server = VersionRange { min_major: 1, max_major: 2, max_minor: 5 };
        let client = VersionRange { min_major: 1, max_major: 3, max_minor: 8 };
        assert_eq!(negotiate(client, server).unwrap(), (2, 5));
        let legacy = VersionRange { max_minor: 1, ..VersionRange::current() };
        assert_eq!(negotiate(legacy, VersionRange::current()).unwrap(), (1, 1));
        assert_eq!(negotiate(VersionRange::current(), legacy).unwrap(), (1, 1));
        assert!(negotiate(
            VersionRange { min_major: 3, max_major: 3, max_minor: 0 },
            VersionRange { min_major: 1, max_major: 2, max_minor: 5 },
        )
        .is_err());
    }
}
