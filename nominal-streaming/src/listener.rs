use std::error::Error;
use std::fmt::Debug;
use std::panic::RefUnwindSafe;
use std::sync::Arc;

use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use tracing::error;
use tracing::warn;

use crate::types::ChannelDescriptor;
use crate::write_stream::WriteStreamError;

/// What the v2 gRPC transport ([`Transport::V2Grpc`](crate::write_stream::Transport::V2Grpc))
/// reports to listeners. The v1 transport reports through `on_error` and `on_success`.
#[derive(Debug)]
#[non_exhaustive]
pub enum WriteStreamEvent<'a> {
    /// Points that will not reach Core, with the count per channel. They were refused by a
    /// client-side limit check, rejected by the server, or dropped as the head of a stream that
    /// ended on a message the server can't accept. They are not retried and not written to a
    /// fallback file.
    PointsDropped {
        error: &'a WriteStreamError,
        channels: &'a [(ChannelDescriptor, usize)],
    },
    /// One of the pool's streams ended abnormally: an authentication failure, a transport
    /// error, or no response within the liveness timeout. No data is lost: the client
    /// reconnects and replays what was not acknowledged.
    StreamError {
        stream_index: usize,
        error: &'a WriteStreamError,
    },
}

pub trait NominalStreamListener: Send + Sync + Debug + RefUnwindSafe {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal);

    fn on_success(&self, _request: &WriteRequestNominal) {}

    /// Called by the v2 gRPC transport when it drops points or loses a stream.
    ///
    /// It runs on the transport's own threads and tasks, so it must not block.
    fn on_write_stream_event(&self, _event: &WriteStreamEvent<'_>) {}
}

impl NominalStreamListener for Vec<Arc<dyn NominalStreamListener>> {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal) {
        for listener in self {
            listener.on_error(error, request);
        }
    }

    fn on_success(&self, request: &WriteRequestNominal) {
        for listener in self {
            listener.on_success(request);
        }
    }

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        for listener in self {
            listener.on_write_stream_event(event);
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct LoggingListener;

impl NominalStreamListener for LoggingListener {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal) {
        let len = request.series.len();
        let message = format!("Failed to consume request with {len} series");
        error!("{message}: {error}");
    }

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        match event {
            WriteStreamEvent::PointsDropped { error, channels } => {
                let points: usize = channels.iter().map(|(_, points)| points).sum();
                error!(
                    "dropped {points} points across {} channels: {error}",
                    channels.len()
                );
            }
            WriteStreamEvent::StreamError {
                stream_index,
                error,
            } => {
                warn!("write stream {stream_index} failed and will reconnect: {error}");
            }
        }
    }
}
