use std::error::Error;
use std::fmt::Debug;
use std::panic::RefUnwindSafe;
use std::sync::Arc;

use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use tracing::error;

use crate::v2::V2StreamError;

pub trait NominalStreamListener: Send + Sync + Debug + RefUnwindSafe {
    fn on_error(&self, error: &dyn Error, request: &WriteRequestNominal);

    fn on_success(&self, _request: &WriteRequestNominal) {}

    /// Called on channel-writer v2 gRPC transport errors (client-side validation rejections,
    /// schema budget overflow, server `Rejected` responses, head drops on stream-ending
    /// `INVALID_ARGUMENT` or oversized `RESOURCE_EXHAUSTED`, and auth failures).
    fn on_v2_error(&self, _error: &V2StreamError) {}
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

    fn on_v2_error(&self, error: &V2StreamError) {
        for listener in self {
            listener.on_v2_error(error);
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

    fn on_v2_error(&self, error: &V2StreamError) {
        error!("{error}");
    }
}
