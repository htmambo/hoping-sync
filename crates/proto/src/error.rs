use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u32)]
pub enum ErrorCode {
    RetryableNetwork = 1,
    RateLimited = 2,
    AuthFailed = 3,
    SpaceBusyTransient = 4,
    PermissionDenied = 5,
    PathInvalid = 6,
    CursorTooOld = 7,
    FilterMismatch = 8,
    ConflictReload = 9,
    InsufficientSpace = 10,
    SourceChanged = 11,
    VersionIncompatible = 12,
    BatchStale = 13,
    InvalidFrame = 14,
}

impl ErrorCode {
    pub fn from_code(code: u32) -> Self {
        match code {
            1 => Self::RetryableNetwork,
            2 => Self::RateLimited,
            3 => Self::AuthFailed,
            4 => Self::SpaceBusyTransient,
            5 => Self::PermissionDenied,
            6 => Self::PathInvalid,
            7 => Self::CursorTooOld,
            8 => Self::FilterMismatch,
            9 => Self::ConflictReload,
            10 => Self::InsufficientSpace,
            11 => Self::SourceChanged,
            12 => Self::VersionIncompatible,
            13 => Self::BatchStale,
            _ => Self::InvalidFrame,
        }
    }

    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::RetryableNetwork | Self::RateLimited | Self::SpaceBusyTransient | Self::BatchStale
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolError {
    pub code: ErrorCode,
    pub message: String,
    pub retry_after_ms: u64,
}

impl ProtocolError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retry_after_ms: 0,
        }
    }

    pub fn with_retry_after(mut self, retry_after_ms: u64) -> Self {
        self.retry_after_ms = retry_after_ms;
        self
    }

    pub fn retryable(&self) -> bool {
        self.code.retryable()
    }
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for ProtocolError {}

impl From<std::io::Error> for ProtocolError {
    fn from(err: std::io::Error) -> Self {
        Self::new(ErrorCode::RetryableNetwork, err.to_string())
    }
}
