//! The tonic transport for `WriteStream`.
//!
//! STUB: the signatures are the contract; the bodies are filled in separately.

use conjure_object::BearerToken;

use crate::client::ProductAgent;
use crate::stream::StreamBuildError;
use crate::write_stream::OutboundMessage;
use crate::write_stream::ResponseStream;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamOpts;

/// Opens `WriteStream` calls over one shared tonic `Channel`.
#[derive(Debug)]
pub(crate) struct TonicConnector {}

impl TonicConnector {
    /// Prepares the channel without connecting.
    ///
    /// `base_api_url` is the same URL the v1 path uses (for example
    /// `https://api.gov.nominal.io/api`). The gRPC route is at the host root, so the `/api` path
    /// is dropped. `http://` URLs connect in plaintext, for local servers and tests.
    ///
    /// It may be called from outside a tokio runtime; `handle` is the runtime the channel's
    /// background work runs on.
    pub fn new(
        handle: &tokio::runtime::Handle,
        base_api_url: &str,
        token: &BearerToken,
        user_agent: &ProductAgent,
        opts: &WriteStreamOpts,
    ) -> Result<Self, StreamBuildError> {
        let _ = (handle, base_api_url, token, user_agent, opts);
        todo!("tonic transport")
    }
}

impl StreamConnector for TonicConnector {
    fn open(&self, requests: tokio::sync::mpsc::Receiver<OutboundMessage>) -> ResponseStream {
        let _ = requests;
        todo!("tonic transport")
    }
}
