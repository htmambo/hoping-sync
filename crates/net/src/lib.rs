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
use hoping_sync_proto::{read_frame, write_frame, write_frame_no_flush, MAX_CONTROL_FRAME};
use prost::Message;
use std::io;
use tokio::io::{AsyncRead, AsyncWrite};

/// Framed message transport over any full-duplex byte stream (TCP, TLS, yamux or
/// an in-memory duplex pipe). Callers serialize concurrent writes with a Mutex
/// on their writer half and read sequentially on their reader half.
pub struct FramedStream<S> {
    io: S,
    max_frame: usize,
    encoded: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> FramedStream<S> {
    pub fn new(io: S) -> Self {
        Self::with_max_frame(io, MAX_CONTROL_FRAME)
    }

    pub fn with_max_frame(io: S, max_frame: usize) -> Self {
        Self { io, max_frame, encoded: Vec::new() }
    }

    pub fn into_inner(self) -> S {
        self.io
    }

    fn encode<M: Message>(&mut self, message: &M) -> io::Result<()> {
        self.encoded.clear();
        if message.encoded_len() > self.max_frame {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "协议帧超过上限"));
        }
        message.encode(&mut self.encoded).map_err(io::Error::other)
    }

    pub async fn send<M: Message>(&mut self, message: &M) -> io::Result<()> {
        self.encode(message)?;
        write_frame(&mut self.io, &self.encoded, self.max_frame).await
    }

    /// Like [`send`] but skips the flush. Call [`flush`] once after the last
    /// frame in a burst for efficiency (e.g. UploadChunk streams).
    pub async fn send_no_flush<M: Message>(&mut self, message: &M) -> io::Result<()> {
        self.encode(message)?;
        write_frame_no_flush(&mut self.io, &self.encoded, self.max_frame).await
    }

    /// Flush the underlying write buffer.
    pub async fn flush(&mut self) -> io::Result<()> {
        use tokio::io::AsyncWriteExt;
        self.io.flush().await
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
        write_frame(&mut self.io, payload, self.max_frame).await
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
}
