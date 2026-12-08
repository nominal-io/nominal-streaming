//! Building encoded `WriteChunk`s from buffered points.
//!
//! STUB: the signatures are the contract; the bodies are filled in separately.

use std::collections::HashMap;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;

use crate::types::ChannelDescriptor;
use crate::write_stream::BuiltChunk;
use crate::write_stream::WriteStreamError;
use crate::write_stream::WriteStreamOpts;

/// Points the builder refused, with the reason. They were never sent.
#[derive(Debug)]
pub(crate) struct RejectedPoints {
    pub descriptor: ChannelDescriptor,
    pub points: usize,
    pub error: WriteStreamError,
}

#[derive(Debug, Default)]
pub(crate) struct BuildOutput {
    /// Chunks ready to send. For any one channel, chunks appear in the order its points must be
    /// sent.
    pub chunks: Vec<BuiltChunk>,
    pub rejected: Vec<RejectedPoints>,
}

/// Turns the points taken from a series buffer into encoded `WriteChunk`s, one dataset per
/// chunk, each chunk for one stream.
///
/// It builds columnar `ChannelData` straight from the buffered points, without going through a
/// v1 `WriteRequestNominal`. Shared by the two batch threads.
#[derive(Debug)]
pub(crate) struct ChunkBuilder {}

impl ChunkBuilder {
    pub fn new(dataset_rid: &ResourceIdentifier, opts: &WriteStreamOpts) -> Self {
        let _ = (dataset_rid, opts);
        todo!("chunk builder")
    }

    /// Builds chunks for every channel in `points`.
    ///
    /// Every input point ends up in exactly one of `chunks` (counted in `BuiltChunk::points`) or
    /// `rejected`.
    pub fn build(&self, points: HashMap<ChannelDescriptor, PointsType>) -> BuildOutput {
        let _ = points;
        todo!("chunk builder")
    }
}
