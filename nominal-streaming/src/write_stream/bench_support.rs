//! Unstable support for this crate's own benchmark examples (`examples/v2_bench.rs`).
//!
//! **Not part of the public API.** The module is hidden from the docs and exempt from semver: it
//! may change or disappear in any release, so nothing outside this repository should use it.
//! Nothing in the library calls it either, so it changes no behaviour of a stream.
//!
//! It exists so a benchmark can measure the bytes the v2 transport really sends without a
//! server and without a stream: [`OfflineChunkBuilder`] runs the chunk builder the stream pool
//! runs, on the points of one flush of the write buffer, and hands back the encoded messages.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::nominal::channel_writer::v2::DeclareSchemas;
use prost::Message;

use crate::types::ChannelDescriptor;
use crate::write_stream::chunk::BuildOutput;
use crate::write_stream::chunk::ChunkBuilder;
use crate::write_stream::OutboundBody;
use crate::write_stream::OutboundMessage;
use crate::write_stream::SchemaEntry;
use crate::write_stream::SchemaId;
use crate::write_stream::WriteStreamOpts;
use crate::write_stream::MAX_SCHEMAS_PER_DECLARE;

/// One `WriteChunk` as a session would send it.
#[derive(Debug, Clone)]
pub struct OfflineChunk {
    /// The stream of the pool the chunk is pinned to.
    pub stream_index: usize,
    /// Points in the chunk.
    pub points: usize,
    /// `ChannelData` entries in the chunk.
    pub channels: usize,
    /// The encoded `WriteChunk`: the bytes a session puts in a `WriteStreamRequest`, and what the
    /// transport's byte counters count.
    pub encoded: Bytes,
}

impl OfflineChunk {
    /// The size of the `WriteStreamRequest` that carries this chunk with `sequence_number`,
    /// before compression and without the 5 bytes gRPC puts in front of every message.
    pub fn request_len(&self, sequence_number: u64) -> usize {
        OutboundMessage {
            sequence_number,
            body: OutboundBody::Chunk(self.encoded.clone()),
        }
        .encoded_len()
    }
}

/// One `DeclareSchemas` message.
#[derive(Debug, Clone)]
pub struct OfflineDeclaration {
    /// The stream of the pool that declares these schemas.
    pub stream_index: usize,
    /// Schemas in the message.
    pub schemas: usize,
    /// The encoded `DeclareSchemas`.
    pub encoded: Bytes,
}

/// Points the builder refused: the channel, how many points, and why.
#[derive(Debug, Clone)]
pub struct OfflineRejection {
    pub descriptor: ChannelDescriptor,
    pub points: usize,
    pub reason: String,
}

/// What one flush of the write buffer turns into.
#[derive(Debug, Clone, Default)]
pub struct OfflineFlush {
    /// The chunks, in the order the pool hands them to their streams.
    pub chunks: Vec<OfflineChunk>,
    /// The declarations of the schemas these chunks use for the first time. See
    /// [`OfflineChunkBuilder::build_flush`] for how they are grouped.
    pub declarations: Vec<OfflineDeclaration>,
    /// Points that were not built into a chunk.
    pub rejected: Vec<OfflineRejection>,
}

/// The chunk builder of one stream pool, without the pool.
#[derive(Debug)]
pub struct OfflineChunkBuilder {
    builder: ChunkBuilder,
    streams: usize,
    /// The schemas an earlier flush has declared.
    declared: HashSet<SchemaId>,
}

impl OfflineChunkBuilder {
    /// A builder for `dataset_rid` with the chunk size and number of streams of `opts`.
    ///
    /// Fails where building a stream with these options fails.
    pub fn new(
        dataset_rid: &ResourceIdentifier,
        opts: &WriteStreamOpts,
    ) -> Result<Self, &'static str> {
        opts.validate()?;
        Ok(Self {
            builder: ChunkBuilder::new(dataset_rid, opts),
            streams: opts.streams,
            declared: HashSet::new(),
        })
    }

    /// Builds the chunks of one flush: `points` is what the batch thread takes from the write
    /// buffer at once, one entry per channel.
    ///
    /// The chunks come from the builder the pool uses, so they are byte for byte what a stream
    /// sends. The order of the channels in a chunk follows the iteration order of `points`, as
    /// it does in a stream, so it differs from run to run.
    ///
    /// The declarations are built the way a session builds them, from the same `Schema`
    /// messages, for a session that holds all of a stream's chunks of this flush on a new call:
    /// every schema that no earlier flush of this builder used, in the order the chunks use
    /// them, at most 100 to a message. A session that holds fewer chunks at a time sends the
    /// same schemas in more and smaller messages.
    pub fn build_flush(&mut self, points: HashMap<ChannelDescriptor, PointsType>) -> OfflineFlush {
        let BuildOutput { chunks, rejected } = self.builder.build(points);

        let mut undeclared: Vec<Vec<Arc<SchemaEntry>>> = vec![Vec::new(); self.streams];
        for chunk in &chunks {
            for channel in &chunk.channels {
                if self.declared.insert(channel.schema.id) {
                    undeclared[chunk.stream_index].push(Arc::clone(&channel.schema));
                }
            }
        }
        let declarations = undeclared
            .iter()
            .enumerate()
            .flat_map(|(stream_index, schemas)| {
                schemas
                    .chunks(MAX_SCHEMAS_PER_DECLARE)
                    .map(move |batch| OfflineDeclaration {
                        stream_index,
                        schemas: batch.len(),
                        encoded: Bytes::from(
                            DeclareSchemas {
                                schemas: batch.iter().map(|schema| schema.proto.clone()).collect(),
                            }
                            .encode_to_vec(),
                        ),
                    })
            })
            .collect();

        OfflineFlush {
            chunks: chunks
                .into_iter()
                .map(|chunk| OfflineChunk {
                    stream_index: chunk.stream_index,
                    points: chunk.points,
                    channels: chunk.channels.len(),
                    encoded: chunk.encoded,
                })
                .collect(),
            declarations,
            rejected: rejected
                .into_iter()
                .map(|rejected| OfflineRejection {
                    descriptor: rejected.descriptor,
                    points: rejected.points,
                    reason: rejected.error.to_string(),
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use nominal_api::tonic::google::protobuf::Timestamp;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
    use nominal_api::tonic::nominal::channel_writer::v2::write_stream_request::Request;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
    use nominal_api::tonic::nominal::channel_writer::v2::WriteStreamRequest;
    use prost::encoding::encoded_len_varint;

    use super::*;

    fn builder(streams: usize) -> OfflineChunkBuilder {
        let dataset_rid = ResourceIdentifier::new("ri.catalog.main.dataset.bench").unwrap();
        let opts = WriteStreamOpts::default().with_streams(streams);
        OfflineChunkBuilder::new(&dataset_rid, &opts).unwrap()
    }

    fn doubles(points: usize, missing_timestamps: usize) -> PointsType {
        PointsType::DoublePoints(DoublePoints {
            points: (0..points)
                .map(|i| DoublePoint {
                    timestamp: (i >= missing_timestamps).then_some(Timestamp {
                        seconds: 1_700_000_000 + i as i64,
                        nanos: 0,
                    }),
                    value: i as f64,
                })
                .collect(),
        })
    }

    fn flush_of(
        channels: std::ops::Range<usize>,
        points: usize,
    ) -> HashMap<ChannelDescriptor, PointsType> {
        channels
            .map(|i| {
                (
                    ChannelDescriptor::new(format!("ch_{i}")),
                    doubles(points, 0),
                )
            })
            .collect()
    }

    #[test]
    fn refuses_options_a_stream_would_refuse() {
        let dataset_rid = ResourceIdentifier::new("ri.catalog.main.dataset.bench").unwrap();
        let opts = WriteStreamOpts::default().with_streams(0);
        assert!(OfflineChunkBuilder::new(&dataset_rid, &opts).is_err());
    }

    #[test]
    fn chunks_decode_to_the_points_that_went_in() {
        let mut builder = builder(4);
        let flush = builder.build_flush(flush_of(0..40, 25));

        assert!(flush.rejected.is_empty());
        assert_eq!(flush.chunks.iter().map(|c| c.points).sum::<usize>(), 1_000);
        assert_eq!(flush.chunks.iter().map(|c| c.channels).sum::<usize>(), 40);
        for chunk in &flush.chunks {
            assert!(chunk.stream_index < 4);
            let decoded = WriteChunk::decode(chunk.encoded.as_ref()).unwrap();
            assert_eq!(decoded.channels.len(), chunk.channels);

            // The request is the chunk with a sequence number and a field header in front: a
            // key and a two-byte varint for 300, then a key and the chunk's length.
            let header = 3 + 1 + encoded_len_varint(chunk.encoded.len() as u64);
            assert_eq!(chunk.request_len(300), header + chunk.encoded.len());

            // The generated type would write the doubles unpacked, so it is the decoded request
            // that is compared, not its size.
            let mut request = Vec::new();
            OutboundMessage {
                sequence_number: 300,
                body: OutboundBody::Chunk(chunk.encoded.clone()),
            }
            .encode(&mut request);
            assert_eq!(request.len(), chunk.request_len(300));
            assert_eq!(
                WriteStreamRequest::decode(request.as_slice()).unwrap(),
                WriteStreamRequest {
                    sequence_number: 300,
                    request: Some(Request::Chunk(decoded)),
                }
            );
        }
    }

    #[test]
    fn each_schema_is_declared_once_and_at_most_100_to_a_message() {
        let mut builder = builder(1);
        let first = builder.build_flush(flush_of(0..250, 1));
        let sizes: Vec<usize> = first.declarations.iter().map(|d| d.schemas).collect();
        assert_eq!(sizes, [100, 100, 50]);

        let mut declared = HashSet::new();
        for declaration in &first.declarations {
            assert_eq!(declaration.stream_index, 0);
            let decoded = DeclareSchemas::decode(declaration.encoded.as_ref()).unwrap();
            assert_eq!(decoded.schemas.len(), declaration.schemas);
            for schema in decoded.schemas {
                assert!(
                    declared.insert(schema.schema_id),
                    "a schema is declared twice"
                );
            }
        }
        assert_eq!(declared.len(), 250);

        // Known channels are not declared again; new ones are.
        let second = builder.build_flush(flush_of(240..260, 1));
        let sizes: Vec<usize> = second.declarations.iter().map(|d| d.schemas).collect();
        assert_eq!(sizes, [10]);
    }

    #[test]
    fn reports_the_points_it_refuses() {
        let mut builder = builder(1);
        let points = HashMap::from([(ChannelDescriptor::new("gappy"), doubles(10, 3))]);
        let flush = builder.build_flush(points);

        assert_eq!(flush.chunks.iter().map(|c| c.points).sum::<usize>(), 7);
        assert_eq!(flush.rejected.len(), 1);
        assert_eq!(flush.rejected[0].descriptor.name, "gappy");
        assert_eq!(flush.rejected[0].points, 3);
        assert!(!flush.rejected[0].reason.is_empty());
    }
}
