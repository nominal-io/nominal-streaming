use std::fmt;

use crate::types::ChannelDescriptor;

/// Point count affected on a single channel by a v2 stream error.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ChannelPointCount {
    pub channel: ChannelDescriptor,
    pub points: usize,
}

/// Classification of an error reported on the v2 gRPC `WriteStream` path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum V2StreamErrorKind {
    /// Client-side `buf.validate` pre-validation rejected the input at `push()`/`enqueue()` time.
    ClientValidation,
    /// Admitting a new schema key would exceed the stream's 1,000-schema or 8 MiB schema budget.
    SchemaBudgetExceeded,
    /// The server returned a per-message `Rejected` response for a chunk or schema declaration.
    ServerRejected,
    /// The stream terminated with `INVALID_ARGUMENT` (`ValidationInterceptor`), so the head
    /// unacknowledged message was dropped and the remaining messages were replayed.
    StreamValidationHeadDropped,
    /// The stream terminated with an oversized-message `RESOURCE_EXHAUSTED`, so the head
    /// unacknowledged message was dropped and the remaining messages were replayed.
    OversizedMessageHeadDropped,
    /// Authentication or authorization error (`UNAUTHENTICATED` or `PERMISSION_DENIED`).
    Auth,
}

/// Structured error reported to [`NominalStreamListener::on_v2_error`](crate::listener::NominalStreamListener::on_v2_error).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct V2StreamError {
    pub kind: V2StreamErrorKind,
    pub message: String,
    pub status_code: Option<i32>,
    pub affected_channels: Vec<ChannelPointCount>,
}

impl V2StreamError {
    pub fn new(
        kind: V2StreamErrorKind,
        message: impl Into<String>,
        status_code: Option<i32>,
        affected_channels: Vec<ChannelPointCount>,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            status_code,
            affected_channels,
        }
    }

    /// Total number of points across all affected channels.
    pub fn total_affected_points(&self) -> usize {
        self.affected_channels.iter().map(|c| c.points).sum()
    }
}

impl fmt::Display for V2StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "v2 stream error ({:?}, {} points across {} channel(s)): {}",
            self.kind,
            self.total_affected_points(),
            self.affected_channels.len(),
            self.message
        )
    }
}

impl std::error::Error for V2StreamError {}
