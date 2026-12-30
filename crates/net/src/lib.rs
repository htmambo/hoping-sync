pub mod tls;

/// Resolves on SIGINT (Ctrl+C) or SIGTERM on Unix, and Ctrl+C elsewhere.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

use bytes::Bytes;
use hoping_sync_proto::{read_frame, MAX_CONTROL_FRAME};
use prost::Message;
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Framed message transport over any full-duplex byte stream (TCP, TLS, yamux or
/// an in-memory duplex pipe). Callers serialize concurrent writes with a Mutex
/// on their writer half and read sequentially on their reader half.
pub struct FramedStream<S> {
    io: S,
    max_frame: usize,
    write_buf: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> FramedStream<S> {
    pub fn new(io: S) -> Self {
        Self::with_max_frame(io, MAX_CONTROL_FRAME)
    }

    pub fn with_max_frame(io: S, max_frame: usize) -> Self {
        Self { io, max_frame, write_buf: Vec::with_capacity(64 * 1024) }
    }

    pub fn into_inner(self) -> S {
        self.io
    }

    /// 将消息编码进复用写缓冲并就地写入 4 字节大端长度头，
    /// 随后一次 `write_all` 发出完整帧，避免 TLS 下 4 字节头成为独立 record。
    fn frame<M: Message>(&mut self, message: &M) -> io::Result<()> {
        let body_len = message.encoded_len();
        if body_len > self.max_frame || body_len > u32::MAX as usize {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "协议帧超过上限"));
        }
        self.write_buf.clear();
        self.write_buf.extend_from_slice(&[0u8; 4]);
        message.encode(&mut self.write_buf).map_err(io::Error::other)?;
        self.write_buf[..4].copy_from_slice(&(body_len as u32).to_be_bytes());
        Ok(())
    }

    pub async fn send<M: Message>(&mut self, message: &M) -> io::Result<()> {
        self.frame(message)?;
        self.io.write_all(&self.write_buf).await?;
        self.io.flush().await
    }

    /// Like [`send`] but skips the flush. Call [`flush`] once after the last
    /// frame in a burst for efficiency (e.g. UploadChunk streams).
    pub async fn send_no_flush<M: Message>(&mut self, message: &M) -> io::Result<()> {
        self.frame(message)?;
        self.io.write_all(&self.write_buf).await
    }

    /// Flush the underlying write buffer.
    pub async fn flush(&mut self) -> io::Result<()> {
        self.io.flush().await
    }

    pub async fn read_one_or_eof(&mut self) -> io::Result<usize> {
        self.io.read(&mut [0; 1]).await
    }

    pub async fn recv<M: Message + Default>(&mut self) -> io::Result<Option<M>> {
        read_frame(&mut self.io, self.max_frame)
            .await?
            .map(|body| {
                M::decode(Bytes::from(body)).map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))
            })
            .transpose()
    }

    pub async fn send_raw(&mut self, payload: &[u8]) -> io::Result<()> {
        if payload.len() > self.max_frame || payload.len() > u32::MAX as usize {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "协议帧超过上限"));
        }
        self.write_buf.clear();
        self.write_buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        self.write_buf.extend_from_slice(payload);
        self.io.write_all(&self.write_buf).await?;
        self.io.flush().await
    }

    pub async fn recv_raw(&mut self) -> io::Result<Option<Vec<u8>>> {
        read_frame(&mut self.io, self.max_frame).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hoping_sync_proto::{Heartbeat, Welcome};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn idle_read_can_be_cancelled_and_detects_partial_header_or_eof() {
        let (mut client, server) = tokio::io::duplex(64);
        let mut framed = FramedStream::new(server);
        tokio::select! {
            biased;
            _ = framed.read_one_or_eof() => panic!("idle stream was readable"),
            _ = std::future::ready(()) => {}
        }
        client.write_all(&[0, 0, 0, 2, 7, 8]).await.unwrap();
        assert_eq!(framed.recv_raw().await.unwrap().unwrap(), [7, 8]);
        client.write_all(&[0]).await.unwrap();
        let read = tokio::time::timeout(std::time::Duration::from_secs(1), framed.read_one_or_eof()).await.unwrap();
        assert_eq!(read.unwrap(), 1);
        drop(client);
        assert_eq!(framed.read_one_or_eof().await.unwrap(), 0);
    }

    #[tokio::test]
    async fn exchanges_typed_messages_over_loopback_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            socket.set_nodelay(true).unwrap();
            let mut framed = FramedStream::new(socket);
            let hello: Heartbeat = framed.recv().await.unwrap().unwrap();
            let reply = Welcome {
                major: 1,
                minor: 0,
                space_id: 7,
                head_rev: hello.client_ack_rev + 1,
                filter_version: 1,
                max_frame: MAX_CONTROL_FRAME as u32,
                capabilities: 0,
                root_identity: "dev:ino".into(),
                filter_json: "{}".into(),
                client_id: "c1".into(),
            };
            framed.send(&reply).await.unwrap();
            assert!(framed.recv_raw().await.unwrap().is_none());
        });

        let socket = TcpStream::connect(addr).await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut framed = FramedStream::new(socket);
        framed.send(&Heartbeat { client_ack_rev: 41, queued_outbox: 0, active_uploads: 0, active_downloads: 0 }).await.unwrap();
        let reply: Welcome = framed.recv().await.unwrap().unwrap();
        assert_eq!(reply.head_rev, 42);
        assert_eq!(reply.space_id, 7);
        drop(framed);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn burst_no_flush_frames_arrive_in_order() {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let mut writer = FramedStream::new(client);
        let mut reader = FramedStream::new(server);
        let heartbeat = |rev: i64| Heartbeat {
            client_ack_rev: rev,
            queued_outbox: 0,
            active_uploads: 0,
            active_downloads: 0,
        };
        for rev in 1..=3i64 {
            writer.send_no_flush(&heartbeat(rev)).await.unwrap();
        }
        writer.flush().await.unwrap();
        writer.send(&heartbeat(4)).await.unwrap();
        for rev in 1..=4i64 {
            let received: Heartbeat = reader.recv().await.unwrap().unwrap();
            assert_eq!(received.client_ack_rev, rev);
        }
    }
}
