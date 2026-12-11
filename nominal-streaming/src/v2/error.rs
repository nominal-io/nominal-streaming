use std::fmt;
use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;

use tracing::error;

use crate::listener::NominalStreamListener;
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
    /// Admitting a new schema key would exceed the configured schema count or the 8 MiB schema
    /// budget of every stream in the pool.
    SchemaBudgetExceeded,
    /// The server returned a per-message `Rejected` response for a chunk, permanently or after
    /// transient rejections exhausted `max_chunk_retries`.
    ServerRejected,
    /// The stream terminated with `INVALID_ARGUMENT` (`ValidationInterceptor`), so the head
    /// unacknowledged message was dropped and the remaining messages were replayed.
    StreamValidationHeadDropped,
    /// The stream terminated with an oversized-message `RESOURCE_EXHAUSTED`, so the head
    /// unacknowledged message was dropped and the remaining messages were replayed.
    OversizedMessageHeadDropped,
    /// Authentication or authorization error (`UNAUTHENTICATED` or `PERMISSION_DENIED`).
    ///
    /// Reported without affected points on each retried failure, and with the affected points
    /// once `max_chunk_retries` is exhausted.
    Auth,
    /// The server permanently refused a schema declaration. The schema is never declared again
    /// and later points for it are rejected at `push()`/`enqueue()` time.
    DeclarationRejected,
    /// The pool did not drain within `close_timeout` while closing, so the remaining points were
    /// written to the file fallback or dropped.
    CloseTimeout,
    /// The points could not be written to the configured file fallback and were lost. The
    /// message describes both the original failure and the fallback error.
    FallbackFailed,
    /// The server cannot serve the call (`UNIMPLEMENTED`, for example a missing v2 route or
    /// `zstd` codec, or `NOT_FOUND`), or a transport/liveness outage exhausted `max_chunk_retries`
    /// with a file fallback configured.
    StreamEnded,
    /// A stalled stream's per-stream byte budget filled up while a producer was waiting, so the
    /// oldest queued chunk was spilled to the configured file fallback to unblock the producer.
    BackpressureSpill,
}

/// Structured error reported to [`NominalStreamListener::on_v2_error`](crate::listener::NominalStreamListener::on_v2_error).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct V2StreamError {
    pub kind: V2StreamErrorKind,
    pub message: String,
    pub status_code: Option<i32>,
    pub affected_channels: Vec<ChannelPointCount>,
    /// Whether the affected points were saved to the configured file fallback (`true`) or lost
    /// (`false`).
    pub spilled_to_fallback: bool,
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
            spilled_to_fallback: false,
        }
    }

    /// Marks whether the affected points were written to the file fallback.
    pub fn with_spilled_to_fallback(mut self, spilled: bool) -> Self {
        self.spilled_to_fallback = spilled;
        self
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
            "v2 stream error ({:?}, {} points across {} channel(s){}): {}",
            self.kind,
            self.total_affected_points(),
            self.affected_channels.len(),
            if self.spilled_to_fallback {
                ", spilled to file fallback"
            } else {
                ""
            },
            self.message
        )
    }
}

impl std::error::Error for V2StreamError {}

/// Delivers `error` to `listener`, containing any panic so a misbehaving listener can never
/// crash a stream task, leak byte budget, or strand `flush()` / `Drop`.
pub(crate) fn notify_listener(listener: &dyn NominalStreamListener, error: &V2StreamError) {
    if catch_unwind(AssertUnwindSafe(|| listener.on_v2_error(error))).is_err() {
        error!(
            kind = ?error.kind,
            "a NominalStreamListener panicked in on_v2_error; the panic was contained"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct PanickingListener;

    impl NominalStreamListener for PanickingListener {
        fn on_error(
            &self,
            _error: &dyn std::error::Error,
            _request: &nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal,
        ) {
        }

        fn on_v2_error(&self, _error: &V2StreamError) {
            panic!("listener bug");
        }
    }

    #[test]
    fn panicking_listener_is_contained() {
        let error = V2StreamError::new(V2StreamErrorKind::ServerRejected, "x", None, Vec::new());
        notify_listener(&PanickingListener, &error);
    }

    #[test]
    fn display_mentions_fallback() {
        let error = V2StreamError::new(
            V2StreamErrorKind::CloseTimeout,
            "closing",
            None,
            vec![ChannelPointCount {
                channel: ChannelDescriptor::new("c"),
                points: 3,
            }],
        )
        .with_spilled_to_fallback(true);
        assert!(error.spilled_to_fallback);
        assert_eq!(error.total_affected_points(), 3);
        assert!(error.to_string().contains("spilled to file fallback"));
    }
}
