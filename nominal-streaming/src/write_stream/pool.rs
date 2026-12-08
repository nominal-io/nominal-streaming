//! The stream pool: K sessions and the route from buffered points to them.
//!
//! STUB: the signatures are the contract; the bodies are filled in separately.

use std::collections::HashMap;
use std::sync::Arc;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;

use crate::types::ChannelDescriptor;
use crate::write_stream::Accounting;
use crate::write_stream::StreamConnector;
use crate::write_stream::WriteStreamMetricsSnapshot;
use crate::write_stream::WriteStreamOpts;

/// A fixed set of `opts.streams` sessions for one dataset.
///
/// Dropping the pool closes every session's input. Each session then finishes what it holds and
/// exits.
#[derive(Debug)]
pub(crate) struct WriteStreamPool {}

impl WriteStreamPool {
    /// Spawns the sessions on `handle`. Nothing connects until there is data to send.
    pub fn new(
        handle: &tokio::runtime::Handle,
        connector: Arc<dyn StreamConnector>,
        dataset_rid: &ResourceIdentifier,
        opts: &WriteStreamOpts,
        accounting: Arc<Accounting>,
    ) -> Self {
        let _ = (handle, connector, dataset_rid, opts, accounting);
        todo!("stream pool")
    }

    /// Builds chunks from the points taken from a series buffer and hands each to its stream.
    ///
    /// Called from the batch threads, never from an async task. It blocks while the global byte
    /// budget is full or a stream's queue is full, which is what makes `push()` block.
    pub fn submit(&self, points: HashMap<ChannelDescriptor, PointsType>) {
        let _ = points;
        todo!("stream pool")
    }

    pub fn metrics(&self) -> WriteStreamMetricsSnapshot {
        todo!("stream pool")
    }
}
