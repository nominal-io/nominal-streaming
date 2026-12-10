//! Cold-path file fallback for the channel-writer v2 `WriteStream` transport.
//!
//! When points cannot be delivered (a permanent rejection, exhausted retries, an unrecoverable
//! call status, or the close deadline), the pre-encoded `WriteChunk` is decoded again and
//! converted back into a v1 [`WriteRequestNominal`] so the existing [`AvroFileConsumer`] can write
//! it to the fallback file. Nothing here runs on the hot path.

use std::collections::HashMap;

use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Points;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use nominal_api::tonic::nominal::channel_writer::v2::channel_data;
use nominal_api::tonic::nominal::channel_writer::v2::values;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelData;
use nominal_api::tonic::nominal::channel_writer::v2::WriteChunk;
use nominal_api::tonic::nominal::domains::v1::axis_values;
use prost::bytes::Bytes;
use prost::Message;

use super::schema::PoolSchemaRegistry;
use super::schema::SchemaMeta;
use crate::consumer::AvroFileConsumer;
use crate::consumer::WriteRequestConsumer;

/// Decodes `encoded_chunk`, converts it to a v1 request, and writes it to `consumer`.
///
/// Blocking file I/O: async callers must run it on a blocking thread
/// (`tokio::task::spawn_blocking`).
pub(crate) fn spill_chunk_to_avro(
    consumer: &AvroFileConsumer,
    registry: &PoolSchemaRegistry,
    encoded_chunk: &Bytes,
) -> Result<(), String> {
    let chunk = WriteChunk::decode(encoded_chunk.as_ref())
        .map_err(|e| format!("failed to decode v2 chunk for the file fallback: {e}"))?;
    let request = chunk_to_write_request(registry, chunk)?;
    if request.series.is_empty() {
        return Ok(());
    }
    consumer
        .consume(&request)
        .map_err(|e| format!("failed to write to the file fallback: {e}"))
}

/// Converts every column of a v2 `WriteChunk` into a v1 `Series`.
pub(crate) fn chunk_to_write_request(
    registry: &PoolSchemaRegistry,
    chunk: WriteChunk,
) -> Result<WriteRequestNominal, String> {
    let mut schemas: HashMap<u32, SchemaMeta> = HashMap::new();
    let mut series = Vec::with_capacity(chunk.channels.len());
    for column in chunk.channels {
        let schema_id = column.schema_id;
        let meta = match schemas.get(&schema_id) {
            Some(meta) => meta,
            None => {
                let meta = registry.lookup_schema(schema_id).ok_or_else(|| {
                    format!("v2 schema {schema_id} is missing from the client schema registry")
                })?;
                schemas.entry(schema_id).or_insert(meta)
            }
        };
        let points_type = column_to_points(column)
            .map_err(|e| format!("cannot convert v2 schema {schema_id} to v1 points: {e}"))?;
        series.push(Series {
            channel: Some(Channel {
                name: meta.descriptor.name.clone(),
            }),
            tags: meta.tags.clone(),
            points: Some(Points {
                points_type: Some(points_type),
            }),
        });
    }
    Ok(WriteRequestNominal {
        series,
        session_name: None,
    })
}

fn validate_avro_timestamp(ts: &Timestamp) -> Result<(), String> {
    if !(0..1_000_000_000).contains(&ts.nanos) {
        return Err(format!(
            "timestamp nanos {} outside [0, 1_000_000_000) for Avro fallback",
            ts.nanos
        ));
    }
    ts.seconds
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(ts.nanos as i64))
        .ok_or_else(|| {
            format!(
                "timestamp ({}s, {}ns) overflows Avro i64 nanoseconds",
                ts.seconds, ts.nanos
            )
        })?;
    Ok(())
}

fn zip_points<V, P>(
    timestamps: Vec<Timestamp>,
    values: Vec<V>,
    point: impl Fn(Option<Timestamp>, V) -> P,
) -> Result<Vec<P>, String> {
    if timestamps.len() != values.len() {
        return Err(format!(
            "{} timestamps but {} values",
            timestamps.len(),
            values.len()
        ));
    }
    for ts in &timestamps {
        validate_avro_timestamp(ts)?;
    }
    Ok(timestamps
        .into_iter()
        .zip(values)
        .map(|(ts, value)| point(Some(ts), value))
        .collect())
}

fn column_to_points(column: ChannelData) -> Result<PointsType, String> {
    let Some(channel_data::Data::Points(points)) = column.data else {
        return Err("column has no point data".to_string());
    };
    let timestamps = match points.axes.and_then(|axes| axes.domain) {
        Some(axis_values::Domain::Time(time)) => time.timestamps,
        None => return Err("column has no time axis".to_string()),
    };
    let Some(values) = points.values.and_then(|v| v.values) else {
        return Err("column has no values".to_string());
    };

    Ok(match values {
        values::Values::Doubles(v) => PointsType::DoublePoints(DoublePoints {
            points: zip_points(timestamps, v.values, |timestamp, value| DoublePoint {
                timestamp,
                value,
            })?,
        }),
        values::Values::Ints(v) => PointsType::IntegerPoints(IntegerPoints {
            points: zip_points(timestamps, v.values, |timestamp, value| IntegerPoint {
                timestamp,
                value,
            })?,
        }),
        values::Values::Uint64s(v) => PointsType::Uint64Points(Uint64Points {
            points: zip_points(timestamps, v.values, |timestamp, value| Uint64Point {
                timestamp,
                value,
            })?,
        }),
        values::Values::Strings(v) => PointsType::StringPoints(StringPoints {
            points: zip_points(timestamps, v.values, |timestamp, value| StringPoint {
                timestamp,
                value,
            })?,
        }),
        values::Values::Structs(v) => PointsType::StructPoints(StructPoints {
            points: zip_points(timestamps, v.values, |timestamp, json_string| StructPoint {
                timestamp,
                json_string,
            })?,
        }),
        values::Values::DoubleArrays(v) => PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                points: zip_points(timestamps, v.arrays, |timestamp, array| DoubleArrayPoint {
                    timestamp,
                    value: array.values,
                })?,
            })),
        }),
        values::Values::StringArrays(v) => PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                points: zip_points(timestamps, v.arrays, |timestamp, array| StringArrayPoint {
                    timestamp,
                    value: array.values,
                })?,
            })),
        }),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;

    use crate::v2::config::MAX_SCHEMAS_PER_STREAM;

    use super::super::budget::ByteBudget;
    use super::super::chunk_builder::build_chunks;
    use super::super::chunk_builder::ColumnarPoints;
    use super::*;
    use crate::types::ChannelDescriptor;

    fn ts(i: i64) -> Option<Timestamp> {
        Some(Timestamp {
            seconds: 1_700_000_000 + i,
            nanos: 5,
        })
    }

    fn all_types() -> Vec<(ChannelDescriptor, ChannelType, PointsType)> {
        vec![
            (
                ChannelDescriptor::with_tags("d", [("unit", "c")]),
                ChannelType::Double,
                PointsType::DoublePoints(DoublePoints {
                    points: vec![DoublePoint {
                        timestamp: ts(0),
                        value: 1.5,
                    }],
                }),
            ),
            (
                ChannelDescriptor::new("i"),
                ChannelType::Int64,
                PointsType::IntegerPoints(IntegerPoints {
                    points: vec![IntegerPoint {
                        timestamp: ts(1),
                        value: -3,
                    }],
                }),
            ),
            (
                ChannelDescriptor::new("u"),
                ChannelType::Uint64,
                PointsType::Uint64Points(Uint64Points {
                    points: vec![Uint64Point {
                        timestamp: ts(2),
                        value: u64::MAX,
                    }],
                }),
            ),
            (
                ChannelDescriptor::new("s"),
                ChannelType::String,
                PointsType::StringPoints(StringPoints {
                    points: vec![StringPoint {
                        timestamp: ts(3),
                        value: "hi".to_string(),
                    }],
                }),
            ),
            (
                ChannelDescriptor::new("st"),
                ChannelType::Struct,
                PointsType::StructPoints(StructPoints {
                    points: vec![StructPoint {
                        timestamp: ts(4),
                        json_string: "{\"a\":1}".to_string(),
                    }],
                }),
            ),
            (
                ChannelDescriptor::new("da"),
                ChannelType::DoubleArray,
                PointsType::ArrayPoints(ArrayPoints {
                    array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                        points: vec![DoubleArrayPoint {
                            timestamp: ts(5),
                            value: vec![1.0, 2.0],
                        }],
                    })),
                }),
            ),
            (
                ChannelDescriptor::new("sa"),
                ChannelType::StringArray,
                PointsType::ArrayPoints(ArrayPoints {
                    array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                        points: vec![StringArrayPoint {
                            timestamp: ts(6),
                            value: vec!["x".to_string(), "y".to_string()],
                        }],
                    })),
                }),
            ),
        ]
    }

    #[test]
    fn converts_all_seven_types_back_to_v1_series() {
        let registry = PoolSchemaRegistry::new(
            "ri.catalog.main.dataset.test".to_string(),
            1,
            MAX_SCHEMAS_PER_STREAM,
        );
        let mut columns = BTreeMap::new();
        let mut expected = HashMap::new();
        for (desc, channel_type, points) in all_types() {
            let (id, _) = registry.get_or_register(&desc, channel_type).unwrap();
            expected.insert(desc.name.clone(), (desc.clone(), points.clone()));
            columns.insert(id, ColumnarPoints::from_points_type(points).unwrap());
        }
        let budget = ByteBudget::new(1 << 20);
        let chunks = build_chunks(columns, budget.acquire_blocking(1), &registry, 1 << 20);
        assert_eq!(chunks.len(), 1);

        let chunk = WriteChunk::decode(chunks[0].encoded_chunk.as_ref()).unwrap();
        let request = chunk_to_write_request(&registry, chunk).unwrap();
        assert_eq!(request.series.len(), 7);
        for series in request.series {
            let name = series.channel.unwrap().name;
            let (desc, points) = &expected[&name];
            let expected_tags: HashMap<String, String> = desc
                .tags
                .as_ref()
                .map(|t| t.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default();
            assert_eq!(series.tags, expected_tags, "{name}");
            assert_eq!(
                series.points.unwrap().points_type.as_ref(),
                Some(points),
                "{name}"
            );
        }
    }

    #[test]
    fn spills_chunk_to_avro_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fallback.avro");
        let consumer = AvroFileConsumer::new_lazy(&path, None).unwrap();
        let registry = PoolSchemaRegistry::new(
            "ri.catalog.main.dataset.test".to_string(),
            1,
            MAX_SCHEMAS_PER_STREAM,
        );
        let mut columns = BTreeMap::new();
        for (desc, channel_type, points) in all_types() {
            let (id, _) = registry.get_or_register(&desc, channel_type).unwrap();
            columns.insert(id, ColumnarPoints::from_points_type(points).unwrap());
        }
        let budget = ByteBudget::new(1 << 20);
        let chunks = build_chunks(columns, budget.acquire_blocking(1), &registry, 1 << 20);
        for chunk in &chunks {
            spill_chunk_to_avro(&consumer, &registry, &chunk.encoded_chunk).unwrap();
        }
        drop(consumer);
        let file = std::fs::File::open(&path).unwrap();
        let records = apache_avro::Reader::new(file).unwrap().count();
        assert_eq!(records, 7);
    }

    #[test]
    fn unknown_schema_and_garbage_fail() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = AvroFileConsumer::new_lazy(dir.path().join("f.avro"), None).unwrap();
        let registry = PoolSchemaRegistry::new(
            "ri.catalog.main.dataset.test".to_string(),
            1,
            MAX_SCHEMAS_PER_STREAM,
        );
        let garbage = Bytes::from_static(&[0xff, 0xff, 0xff]);
        assert!(spill_chunk_to_avro(&consumer, &registry, &garbage).is_err());

        let chunk = WriteChunk {
            channels: vec![ChannelData {
                schema_id: 7,
                data: None,
            }],
        };
        let encoded = Bytes::from(chunk.encode_to_vec());
        let err = spill_chunk_to_avro(&consumer, &registry, &encoded).unwrap_err();
        assert!(err.contains("missing"), "{err}");
    }

    #[test]
    fn rejects_timestamp_outside_avro_i64_nanoseconds() {
        let registry = PoolSchemaRegistry::new(
            "ri.catalog.main.dataset.test".to_string(),
            1,
            MAX_SCHEMAS_PER_STREAM,
        );
        let (id, _) = registry
            .get_or_register(&ChannelDescriptor::new("far_future"), ChannelType::Double)
            .unwrap();
        let mut columns = BTreeMap::new();
        columns.insert(
            id,
            ColumnarPoints::from_points_type(PointsType::DoublePoints(DoublePoints {
                points: vec![DoublePoint {
                    timestamp: Some(Timestamp {
                        seconds: 10_000_000_000,
                        nanos: 0,
                    }),
                    value: 42.0,
                }],
            }))
            .unwrap(),
        );
        let budget = ByteBudget::new(1 << 20);
        let chunks = build_chunks(columns, budget.acquire_blocking(1), &registry, 1 << 20);
        let chunk = WriteChunk::decode(chunks[0].encoded_chunk.as_ref()).unwrap();
        let err = chunk_to_write_request(&registry, chunk).unwrap_err();
        assert!(err.contains("overflows Avro i64 nanoseconds"), "{err}");
    }
}
