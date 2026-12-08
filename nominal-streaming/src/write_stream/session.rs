//! The owner task of one `WriteStream` call.
//!
//! STUB: the signature is the contract; the body is filled in separately.

use std::sync::Arc;

use tokio::sync::mpsc;

use crate::write_stream::Accounting;
use crate::write_stream::BuiltChunk;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamOpts;

/// Runs stream `stream_index` of a pool.
///
/// It receives chunks pinned to this stream, declares their schemas, sends them within the
/// in-flight window, and resolves each one through `accounting` exactly once. When a call ends
/// it opens a new one and replays what was not answered.
///
/// It returns once `chunks` is closed and every chunk it received is resolved.
pub(crate) async fn run_session(
    stream_index: usize,
    opts: WriteStreamOpts,
    connector: Arc<dyn StreamConnector>,
    accounting: Arc<Accounting>,
    chunks: mpsc::Receiver<BuiltChunk>,
) {
    let _ = (stream_index, opts, connector, accounting, chunks);
    todo!("stream session")
}
