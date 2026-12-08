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
/// reports to listeners. The v1 transport reports through `on_error` and `on_success`, which
/// the v2 transport never calls.
#[derive(Debug)]
#[non_exhaustive]
pub enum WriteStreamEvent<'a> {
    /// Points that will not reach Core, with the count per channel. They are not retried and
    /// not written to a fallback file. `error` says why:
    ///
    /// - [`LimitExceeded`](WriteStreamError::LimitExceeded) or
    ///   [`SchemaBudgetExhausted`](WriteStreamError::SchemaBudgetExhausted): the client refused
    ///   them before sending. Each flush of the write buffer reports one event per reason.
    /// - [`Rejected`](WriteStreamError::Rejected): the server rejected their chunk, for
    ///   anything but the token.
    /// - [`DeclarationRejected`](WriteStreamError::DeclarationRejected): the server refused a
    ///   schema their chunk uses. Once the server has refused a schema for good, the client
    ///   refuses the channel's points before sending, with this error, on every flush.
    /// - [`PoisonMessage`](WriteStreamError::PoisonMessage): a call ended on their chunk, which
    ///   the server can't accept.
    /// - [`StreamEnded`](WriteStreamError::StreamEnded): the task of their stream stopped
    ///   before the chunk was answered.
    ///
    /// Points the client refuses before sending are reported for their own channels only. The
    /// other cases drop a whole chunk, and report every channel that has points in it.
    PointsDropped {
        error: &'a WriteStreamError,
        channels: &'a [(ChannelDescriptor, usize)],
    },
    /// A call of one of the pool's streams ended abnormally: a refused token (also when the
    /// server rejects a single message for it), no response within the liveness timeout, an
    /// end before the server answered anything (which includes a connection that could not be
    /// made), a status that is not routine, or an answer out of order. This event itself loses
    /// no data: the client reconnects and replays what was not answered. When the call ended on
    /// a chunk the server can't accept, that chunk is reported separately as `PointsDropped`.
    ///
    /// Routine ends are not reported: see [`WriteStreamError::StreamEnded`].
    StreamError {
        stream_index: usize,
        error: &'a WriteStreamError,
    },
}

pub trait NominalStreamListener: Send + Sync + Debug + RefUnwindSafe {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal);

    fn on_success(&self, _request: &WriteRequestNominal) {}

    /// Called by the v2 gRPC transport when it drops points, and when a call of one of its
    /// streams ends abnormally. The v1 transport never calls it, and a routine end of a call is
    /// not reported.
    ///
    /// It runs on the stream's batch thread and on the tasks that run the pool's streams. For
    /// points dropped because such a task stopped, it runs on whichever thread found that out,
    /// such as the one shutting the runtime down. It must not block: nothing more is flushed,
    /// or sent on that stream, until it returns.
    ///
    /// A panic in it is caught and logged as an error. The other listeners still get the event,
    /// and the points it reports are still accounted for, so the stream's drop does not wait
    /// for them.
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
