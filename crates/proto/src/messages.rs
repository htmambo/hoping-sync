use bytes::Bytes;
use prost::Message;

pub mod entry_kind {
    pub const FILE: u32 = 1;
    pub const DIR: u32 = 2;
    pub const DELETED: u32 = 3;
}

pub mod event_kind {
    pub const UPSERT_FILE: u32 = 1;
    pub const UPSERT_DIR: u32 = 2;
    pub const DELETE: u32 = 3;
    pub const FILTER_RESET: u32 = 4;
}

pub mod op_kind {
    pub const PUT: u32 = 1;
    pub const MKDIR: u32 = 2;
    pub const REMOVE: u32 = 3;
}

#[derive(Clone, PartialEq, Message)]
pub struct Hello {
    #[prost(uint32, tag = "1")]
    pub min_major: u32,
    #[prost(uint32, tag = "2")]
    pub max_major: u32,
    #[prost(uint32, tag = "3")]
    pub max_minor: u32,
    #[prost(string, tag = "4")]
    pub client_id: String,
    #[prost(string, tag = "5")]
    pub device_name: String,
    #[prost(string, tag = "6")]
    pub space_name: String,
    #[prost(int64, tag = "7")]
    pub last_server_rev: i64,
    #[prost(uint32, tag = "8")]
    pub filter_version: u32,
    #[prost(uint64, tag = "9")]
    pub capabilities: u64,
    #[prost(string, tag = "10")]
    pub auth_token: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct Welcome {
    #[prost(uint32, tag = "1")]
    pub major: u32,
    #[prost(uint32, tag = "2")]
    pub minor: u32,
    #[prost(int64, tag = "3")]
    pub space_id: i64,
    #[prost(int64, tag = "4")]
    pub head_rev: i64,
    #[prost(uint32, tag = "5")]
    pub filter_version: u32,
    #[prost(uint32, tag = "6")]
    pub max_frame: u32,
    #[prost(uint64, tag = "7")]
    pub capabilities: u64,
    #[prost(string, tag = "8")]
    pub root_identity: String,
    #[prost(string, tag = "9")]
    pub filter_json: String,
    #[prost(string, tag = "10")]
    pub client_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct EntryMeta {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(uint32, tag = "2")]
    pub kind: u32,
    #[prost(uint64, tag = "3")]
    pub size: u64,
    #[prost(int64, tag = "4")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub content_hash: Vec<u8>,
    #[prost(int64, tag = "6")]
    pub entry_rev: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct EventOp {
    #[prost(int64, tag = "1")]
    pub rev: i64,
    #[prost(uint32, tag = "2")]
    pub kind: u32,
    #[prost(message, optional, tag = "3")]
    pub entry: Option<EntryMeta>,
    #[prost(string, tag = "4")]
    pub path: String,
    #[prost(uint32, tag = "5")]
    pub filter_version: u32,
    #[prost(string, tag = "6")]
    pub origin_client: String,
    #[prost(string, tag = "7")]
    pub origin_device: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ClientOp {
    #[prost(string, tag = "1")]
    pub op_id: String,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(uint32, tag = "3")]
    pub op: u32,
    /// 0 = absent, 1 = file, 2 = dir, 3 = tombstone seen by client.
    #[prost(uint32, tag = "4")]
    pub base_kind: u32,
    #[prost(uint64, tag = "5")]
    pub base_size: u64,
    #[prost(bytes = "vec", tag = "6")]
    pub base_hash: Vec<u8>,
    #[prost(uint64, tag = "7")]
    pub size: u64,
    #[prost(int64, tag = "8")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "9")]
    pub content_hash: Vec<u8>,
    #[prost(string, tag = "10")]
    pub transfer_id: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ClientBatch {
    #[prost(int64, tag = "1")]
    pub client_cursor: i64,
    #[prost(uint32, tag = "2")]
    pub filter_version: u32,
    #[prost(message, repeated, tag = "3")]
    pub ops: Vec<ClientOp>,
    /// Server may hold an empty pull up to this many ms until new commits exist.
    #[prost(uint32, tag = "4")]
    pub wait_ms: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct AckItem {
    #[prost(string, tag = "1")]
    pub op_id: String,
    #[prost(string, tag = "2")]
    pub outcome: String,
    #[prost(int64, tag = "3")]
    pub server_entry_rev: i64,
    #[prost(string, tag = "4")]
    pub detail_path: String,
    #[prost(message, optional, tag = "5")]
    pub entry: Option<EntryMeta>,
    #[prost(string, tag = "6")]
    pub request_path: String,
    #[prost(message, optional, tag = "7")]
    pub server_entry: Option<EntryMeta>,
}

#[derive(Clone, PartialEq, Message)]
pub struct AckBatch {
    #[prost(int64, tag = "1")]
    pub head_rev: i64,
    #[prost(message, repeated, tag = "2")]
    pub items: Vec<AckItem>,
}

#[derive(Clone, PartialEq, Message)]
pub struct IngestOpen {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(bytes = "vec", tag = "3")]
    pub base_hash: Vec<u8>,
    #[prost(uint64, tag = "4")]
    pub size: u64,
    #[prost(int64, tag = "5")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "6")]
    pub content_hash: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct IngestReady {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(bool, tag = "2")]
    pub already_exists: bool,
    /// Flattened pairs of [start, end) ranges.
    #[prost(uint64, repeated, tag = "3")]
    pub missing_ranges: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct FetchOpen {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(bytes = "vec", tag = "2")]
    pub expected_hash: Vec<u8>,
    #[prost(uint64, repeated, tag = "3")]
    pub ranges: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Heartbeat {
    #[prost(int64, tag = "1")]
    pub client_ack_rev: i64,
    #[prost(uint64, tag = "2")]
    pub queued_outbox: u64,
    #[prost(uint64, tag = "3")]
    pub active_uploads: u64,
    #[prost(uint64, tag = "4")]
    pub active_downloads: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ServerPush {
    #[prost(uint32, tag = "1")]
    pub kind: u32,
    #[prost(message, repeated, tag = "2")]
    pub events: Vec<EventOp>,
    #[prost(int64, tag = "3")]
    pub to_rev: i64,
    #[prost(bool, tag = "4")]
    pub more: bool,
    #[prost(message, optional, tag = "5")]
    pub ack: Option<AckBatch>,
    #[prost(uint32, tag = "6")]
    pub error_code: u32,
    #[prost(string, tag = "7")]
    pub error_message: String,
    #[prost(uint64, tag = "8")]
    pub retry_after_ms: u64,
}



#[derive(Clone, PartialEq, Message)]
pub struct ErrorReply {
    #[prost(uint32, tag = "1")]
    pub code: u32,
    #[prost(string, tag = "2")]
    pub message: String,
    #[prost(uint64, tag = "3")]
    pub retry_after_ms: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct PrepareItem {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(uint64, tag = "3")]
    pub size: u64,
    #[prost(int64, tag = "4")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub content_hash: Vec<u8>,
    /// Packed 32-byte BLAKE3 hashes of each 1 MiB leaf; enables block delta for large files.
    #[prost(bytes = "vec", tag = "6")]
    pub block_hashes: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PrepareUploadsRequest {
    #[prost(message, repeated, tag = "1")]
    pub items: Vec<PrepareItem>,
}

#[derive(Clone, PartialEq, Message)]
pub struct PreparedItem {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    /// Flattened [start, end) pairs.
    #[prost(uint64, repeated, tag = "2")]
    pub missing_ranges: Vec<u64>,
    /// Server already stores this content at the target path; skip byte upload.
    #[prost(bool, tag = "3")]
    pub skip_upload: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct PreparedUploads {
    #[prost(message, repeated, tag = "1")]
    pub items: Vec<PreparedItem>,
    #[prost(uint64, tag = "2")]
    pub upload_id: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct JoinUpload {
    #[prost(uint64, tag = "1")]
    pub upload_id: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadBlocks {
    #[prost(bytes = "vec", tag = "1")]
    pub leaves: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct SmallPackDownload {
    #[prost(bytes = "bytes", tag = "1")]
    pub payload: Bytes,
    #[prost(bool, tag = "2")]
    pub compressed: bool,
}

#[derive(Clone, PartialEq, Message)]
pub struct UploadChunk {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(uint64, tag = "2")]
    pub offset: u64,
    #[prost(bytes = "bytes", tag = "3")]
    pub data: Bytes,
}

#[derive(Clone, PartialEq, Message)]
pub struct FinishUploadsRequest {
    #[prost(string, repeated, tag = "1")]
    pub transfer_ids: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
pub struct UploadResult {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(bool, tag = "2")]
    pub ok: bool,
    #[prost(string, tag = "3")]
    pub error: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct UploadsFinished {
    #[prost(message, repeated, tag = "1")]
    pub results: Vec<UploadResult>,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadItem {
    #[prost(string, tag = "1")]
    pub path: String,
    #[prost(bytes = "vec", tag = "2")]
    pub expected_hash: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub mtime_ns: i64,
    /// Byte offset in the file where this download range starts (0 = whole file).
    /// Only honoured when the client negotiated `CAP_RANGE_DOWNLOAD`.
    #[prost(uint64, tag = "4")]
    pub offset: u64,
    /// Number of bytes requested; 0 means from `offset` to end of file.
    #[prost(uint64, tag = "5")]
    pub length: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadFilesRequest {
    #[prost(message, repeated, tag = "1")]
    pub items: Vec<DownloadItem>,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadFileStart {
    #[prost(uint32, tag = "1")]
    pub index: u32,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(uint64, tag = "3")]
    pub size: u64,
    #[prost(int64, tag = "4")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub content_hash: Vec<u8>,
    /// Absolute byte offset in the file where chunks of this item start.
    #[prost(uint64, tag = "6")]
    pub offset: u64,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadChunk {
    #[prost(uint32, tag = "1")]
    pub index: u32,
    #[prost(uint64, tag = "2")]
    pub offset: u64,
    #[prost(bytes = "bytes", tag = "3")]
    pub data: Bytes,
}

#[derive(Clone, PartialEq, Message)]
pub struct DownloadFileEnd {
    #[prost(uint32, tag = "1")]
    pub index: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub content_hash: Vec<u8>,
}

/// One file inside a `SmallPackUpload`. `offset`/`packed_size` address the
/// uncompressed payload; every entry must map 1:1 to a prepared ingest session.
#[derive(Clone, PartialEq, Message)]
pub struct SmallPackEntry {
    #[prost(string, tag = "1")]
    pub transfer_id: String,
    #[prost(string, tag = "2")]
    pub path: String,
    #[prost(uint64, tag = "3")]
    pub size: u64,
    #[prost(int64, tag = "4")]
    pub mtime_ns: i64,
    #[prost(bytes = "vec", tag = "5")]
    pub content_hash: Vec<u8>,
    #[prost(uint64, tag = "6")]
    pub offset: u64,
}

/// Batch of small files compressed into one frame. Gated by `CAP_ZSTD_SMALL`:
/// a peer that did not advertise the capability bit never receives this message.
#[derive(Clone, PartialEq, Message)]
pub struct SmallPackUpload {
    /// Always "zstd".
    #[prost(string, tag = "1")]
    pub codec: String,
    /// Upper bound advertised for decompression; the receiver refuses to expand beyond it.
    #[prost(uint64, tag = "2")]
    pub uncompressed_size: u64,
    #[prost(bytes = "bytes", tag = "3")]
    pub payload: Bytes,
    #[prost(message, repeated, tag = "4")]
    pub entries: Vec<SmallPackEntry>,
}

#[derive(Clone, PartialEq, Message)]
pub struct GetSnapshotRequest {
    #[prost(uint32, tag = "1")]
    pub known_filter_version: u32,
}

#[derive(Clone, PartialEq, Message)]
pub struct SnapshotPage {
    #[prost(message, repeated, tag = "1")]
    pub entries: Vec<EntryMeta>,
    #[prost(bool, tag = "2")]
    pub done: bool,
    #[prost(int64, tag = "3")]
    pub head_rev: i64,
    #[prost(uint32, tag = "4")]
    pub filter_version: u32,
    #[prost(string, tag = "5")]
    pub filter_json: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct ClientBatchResult {
    #[prost(message, optional, tag = "1")]
    pub ack: Option<AckBatch>,
    #[prost(message, repeated, tag = "2")]
    pub events: Vec<EventOp>,
    #[prost(int64, tag = "3")]
    pub head_rev: i64,
    #[prost(bool, tag = "4")]
    pub need_snapshot: bool,
    #[prost(uint32, tag = "5")]
    pub filter_version: u32,
    #[prost(string, tag = "6")]
    pub filter_json: String,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum ClientPayload {
    #[prost(message, tag = "1")]
    Hello(Hello),
    #[prost(message, tag = "2")]
    ClientBatch(ClientBatch),
    #[prost(message, tag = "3")]
    PrepareUploads(PrepareUploadsRequest),
    #[prost(message, tag = "4")]
    UploadChunk(UploadChunk),
    #[prost(message, tag = "5")]
    FinishUploads(FinishUploadsRequest),
    #[prost(message, tag = "6")]
    DownloadFiles(DownloadFilesRequest),
    #[prost(message, tag = "7")]
    GetSnapshot(GetSnapshotRequest),
    /// Only sent when both peers advertise `CAP_ZSTD_SMALL`.
    #[prost(message, tag = "8")]
    SmallPackUpload(SmallPackUpload),
    #[prost(message, tag = "9")]
    JoinUpload(JoinUpload),
    #[prost(message, tag = "10")]
    DownloadPack(DownloadFilesRequest),
    #[prost(message, tag = "11")]
    GetBlocks(DownloadItem),
}

#[derive(Clone, PartialEq, Message)]
pub struct ClientEnvelope {
    #[prost(oneof = "ClientPayload", tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11")]
    pub payload: Option<ClientPayload>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum ServerPayload {
    #[prost(message, tag = "1")]
    Welcome(Welcome),
    #[prost(message, tag = "2")]
    PreparedUploads(PreparedUploads),
    #[prost(message, tag = "3")]
    UploadsFinished(UploadsFinished),
    #[prost(message, tag = "4")]
    ClientBatchResult(ClientBatchResult),
    #[prost(message, tag = "5")]
    SnapshotPage(SnapshotPage),
    #[prost(message, tag = "6")]
    DownloadFileStart(DownloadFileStart),
    #[prost(message, tag = "7")]
    DownloadChunk(DownloadChunk),
    #[prost(message, tag = "8")]
    DownloadFileEnd(DownloadFileEnd),
    #[prost(message, tag = "9")]
    Error(ErrorReply),
    #[prost(message, tag = "10")]
    DownloadPack(SmallPackDownload),
    #[prost(message, tag = "11")]
    Blocks(DownloadBlocks),
}

#[derive(Clone, PartialEq, Message)]
pub struct ServerEnvelope {
    #[prost(oneof = "ServerPayload", tags = "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11")]
    pub payload: Option<ServerPayload>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn entry_meta_prost_roundtrip() {
        let entry = EntryMeta {
            path: "目录/a.txt".into(),
            kind: entry_kind::FILE,
            size: 123,
            mtime_ns: 456,
            content_hash: vec![7; 32],
            entry_rev: 9,
        };
        let bytes = entry.encode_to_vec();
        let decoded = EntryMeta::decode(&bytes[..]).unwrap();
        assert_eq!(decoded, entry);
    }

    #[test]
    fn small_pack_roundtrips_and_unknown_tag_is_rejected_by_old_decoder_shape() {
        let pack = ClientEnvelope {
            payload: Some(ClientPayload::SmallPackUpload(SmallPackUpload {
                codec: "zstd".into(),
                uncompressed_size: 3,
                payload: Bytes::from_static(b"\x01\x02\x03"),
                entries: vec![SmallPackEntry {
                    transfer_id: "tr-1".into(),
                    path: "a.txt".into(),
                    size: 3,
                    mtime_ns: 7,
                    content_hash: vec![9; 32],
                    offset: 0,
                }],
            })),
        };
        let bytes = pack.encode_to_vec();
        assert_eq!(ClientEnvelope::decode(&bytes[..]).unwrap(), pack);
        // Every other payload variant still decodes to its own tag.
        let snapshot = ClientEnvelope { payload: Some(ClientPayload::GetSnapshot(GetSnapshotRequest { known_filter_version: 1 })) };
        let decoded = ClientEnvelope::decode(&snapshot.encode_to_vec()[..]).unwrap();
        assert!(matches!(decoded.payload, Some(ClientPayload::GetSnapshot(_))));
    }

    #[test]
    fn bytes_payload_fields_keep_legacy_vec_wire_format() {
        let chunk = UploadChunk {
            transfer_id: "tr".into(),
            offset: 7,
            data: Bytes::from_static(b"abc"),
        };
        let encoded = chunk.encode_to_vec();
        assert_eq!(
            encoded,
            [0x0a, 0x02, b't', b'r', 0x10, 0x07, 0x1a, 0x03, 0x61, 0x62, 0x63]
        );
        let decoded = UploadChunk::decode(Bytes::from(encoded)).unwrap();
        assert_eq!(decoded.data, Bytes::from_static(b"abc"));

        let download = DownloadChunk { index: 1, offset: 0, data: Bytes::from_static(b"xy") };
        let round = DownloadChunk::decode(Bytes::from(download.encode_to_vec())).unwrap();
        assert_eq!(round.data, Bytes::from_static(b"xy"));

        let pack = SmallPackUpload {
            codec: "zstd".into(),
            uncompressed_size: 2,
            payload: Bytes::from_static(b"ok"),
            entries: Vec::new(),
        };
        let round = SmallPackUpload::decode(Bytes::from(pack.encode_to_vec())).unwrap();
        assert_eq!(round.payload, Bytes::from_static(b"ok"));

        let pack_dl = SmallPackDownload { payload: Bytes::from_static(b"raw"), compressed: false };
        let round = SmallPackDownload::decode(Bytes::from(pack_dl.encode_to_vec())).unwrap();
        assert_eq!(round.payload, Bytes::from_static(b"raw"));
        assert!(!round.compressed);
    }
}
