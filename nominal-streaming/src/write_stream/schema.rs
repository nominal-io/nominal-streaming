//! Schema keys, schema ids and pinning a key to a stream.
//!
//! STUB: the signatures are the contract; the bodies are filled in separately.

use std::sync::Arc;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;

use crate::types::ChannelDescriptor;
use crate::write_stream::SchemaEntry;
use crate::write_stream::WriteStreamError;

/// The client-side map from a schema key (channel + tags + type) to its [`SchemaEntry`].
///
/// One registry per pool. Ids are unique within the pool. Each key is pinned to one stream by a
/// stable hash of the key, and stays there. A key that would push its stream over
/// `MAX_SCHEMAS_PER_STREAM` or `MAX_SCHEMA_BYTES_PER_STREAM` is refused.
///
/// Shared by the two batch threads, so it synchronises internally.
#[derive(Debug)]
pub(crate) struct SchemaRegistry {}

impl SchemaRegistry {
    pub fn new(dataset_rid: &ResourceIdentifier, streams: usize) -> Self {
        let _ = (dataset_rid, streams);
        todo!("schema registry")
    }

    /// Returns the entry for this key, registering it on first use.
    ///
    /// Fails with [`WriteStreamError::SchemaBudgetExhausted`] when the key is new and its stream
    /// has no room, or [`WriteStreamError::LimitExceeded`] when the channel name or tags break a
    /// proto limit. Both answers are stable: asking again gives the same error.
    pub fn get_or_register(
        &self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
    ) -> Result<Arc<SchemaEntry>, WriteStreamError> {
        let _ = (descriptor, channel_type);
        todo!("schema registry")
    }
}
