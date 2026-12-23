use bytes::Bytes;
use prost::Message;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

async fn read_header<R: AsyncRead + Unpin>(reader: &mut R, header: &mut [u8; 4]) -> io::Result<bool> {
    let mut filled = 0;
    while filled < header.len() {
        match reader.read(&mut header[filled..]).await {
            Ok(0) if filled == 0 => return Ok(false),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "帧长度头不完整",
                ))
            }
            Ok(count) => filled += count,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_len: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut header = [0u8; 4];
    if !read_header(reader, &mut header).await? {
        return Ok(None);
    }
    let len = u32::from_be_bytes(header) as usize;
    if len > max_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("帧长度 {len} 超过上限 {max_len}"),
        ));
    }
    let mut body = vec![0u8; len];
    reader.read_exact(&mut body).await?;
    Ok(Some(body))
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
    max_len: usize,
) -> io::Result<()> {
    if payload.len() > max_len || payload.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("帧长度 {} 超过上限 {}", payload.len(), max_len),
        ));
    }
    writer.write_all(&(payload.len() as u32).to_be_bytes()).await?;
    writer.write_all(payload).await?;
    writer.flush().await
}

/// Like [`write_frame`] but skips the final flush. Use when writing a burst of
/// frames and issuing a single explicit flush at the end for efficiency.
pub async fn write_frame_no_flush<W: AsyncWrite + Unpin>(
    writer: &mut W,
    payload: &[u8],
    max_len: usize,
) -> io::Result<()> {
    if payload.len() > max_len || payload.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("帧长度 {} 超过上限 {}", payload.len(), max_len),
        ));
    }
    writer.write_all(&(payload.len() as u32).to_be_bytes()).await?;
    writer.write_all(payload).await
}

pub async fn write_proto<W: AsyncWrite + Unpin, M: Message>(
    writer: &mut W,
    message: &M,
    max_len: usize,
) -> io::Result<()> {
    let encoded = message.encode_to_vec();
    write_frame(writer, &encoded, max_len).await
}

pub async fn read_proto<R: AsyncRead + Unpin, M: Message + Default>(
    reader: &mut R,
    max_len: usize,
) -> io::Result<Option<M>> {
    read_frame(reader, max_len)
        .await?
        .map(|body| M::decode(Bytes::from(body)).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err)))
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::Hello;

    #[tokio::test]
    async fn handles_fragmented_empty_and_multiple_frames() {
        let hello = Hello {
            min_major: 1,
            max_major: 1,
            max_minor: 0,
            client_id: "client-a".into(),
            device_name: "mac".into(),
            space_name: "docs".into(),
            last_server_rev: 42,
            filter_version: 3,
            capabilities: 1,
            auth_token: String::new(),
        };
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let encoded = hello.encode_to_vec();
        let task = tokio::spawn(async move {
            write_frame(&mut writer, &[], 1024).await.unwrap();
            for byte in (encoded.len() as u32).to_be_bytes() {
                writer.write_all(&[byte]).await.unwrap();
            }
            for byte in &encoded {
                writer.write_all(&[*byte]).await.unwrap();
            }
            write_frame(&mut writer, b"tail", 1024).await.unwrap();
            drop(writer);
        });
        let empty: Option<Vec<u8>> = read_frame(&mut reader, 1024).await.unwrap();
        assert_eq!(empty.as_deref(), Some(&[][..]));
        let decoded: Hello = read_proto(&mut reader, 1024).await.unwrap().unwrap();
        assert_eq!(decoded, hello);
        let tail = read_frame(&mut reader, 1024).await.unwrap().unwrap();
        assert_eq!(tail, b"tail");
        assert!(read_frame(&mut reader, 1024).await.unwrap().is_none());
        task.await.unwrap();
    }

    #[tokio::test]
    async fn rejects_oversized_and_truncated_frames() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        writer.write_all(&5u32.to_be_bytes()).await.unwrap();
        let err = read_frame(&mut reader, 4).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let (mut writer, mut reader) = tokio::io::duplex(64);
        writer.write_all(&4u32.to_be_bytes()).await.unwrap();
        writer.write_all(b"ab").await.unwrap();
        drop(writer);
        let err = read_frame(&mut reader, 64).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }
}
