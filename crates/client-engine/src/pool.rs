use super::*;

pub(super) struct HelperPool {
    pub caps: u64,
    client: String,
    space: i64,
    idle: Mutex<Vec<(Instant, TlsFramed)>>,
}

impl HelperPool {
    pub fn new(welcome: &Welcome) -> Self {
        Self {
            caps: welcome.capabilities & SYNC_CAPABILITIES,
            client: welcome.client_id.clone(),
            space: welcome.space_id,
            idle: Mutex::default(),
        }
    }

    pub fn take(&self, config: &ClientEngineConfig, rt: &Handle) -> Result<TlsFramed, String> {
        {
            let mut idle = self.idle.lock().unwrap_or_else(|err| err.into_inner());
            while let Some((since, stream)) = idle.pop() {
                if since.elapsed() < Duration::from_secs(30) {
                    return Ok(stream);
                }
            }
        }
        let (stream, welcome) = open_stream_hello(config, next_helper_client_id(), rt)?;
        if welcome.space_id != self.space || welcome.client_id != self.client || welcome.capabilities & self.caps != self.caps {
            return Err("辅助连接的空间、身份或能力与主连接不匹配".into());
        }
        Ok(stream)
    }

    pub fn put(&self, stream: TlsFramed) {
        let mut idle = self.idle.lock().unwrap_or_else(|err| err.into_inner());
        if idle.len() < 7 {
            idle.push((Instant::now(), stream));
        }
    }
}
