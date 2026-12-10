//! Schema identity, fill-first stream pinning, per-stream schema budgets, and permanent
//! refusal of schemas the server rejected.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use parking_lot::RwLock;
use prost::Message;

use super::config::MAX_SCHEMA_BYTES_PER_STREAM;
use crate::types::ChannelDescriptor;

/// Identity of a v2 schema in Pass 1: channel name, tags, and channel type. Unit is excluded.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SchemaKey {
    pub channel: String,
    /// `None` when the descriptor has no tags or an empty tag map.
    pub tags: Option<Arc<BTreeMap<String, String>>>,
    pub channel_type: ChannelType,
}

impl SchemaKey {
    pub(crate) fn from_descriptor(desc: &ChannelDescriptor, channel_type: ChannelType) -> Self {
        let tags = desc.tags.as_ref().filter(|t| !t.is_empty()).cloned();
        Self {
            channel: desc.name.clone(),
            tags,
            channel_type,
        }
    }
}

/// Why a schema key could not be admitted at `push()` / `enqueue()` time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AdmissionError {
    /// No stream in the pool has room for the schema under the 1,000-schema / 8 MiB budgets.
    BudgetExceeded(String),
    /// The server permanently refused this schema's declaration.
    Refused(String),
}

/// What the cold path needs to turn a v2 column back into a v1 `Series`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SchemaMeta {
    pub descriptor: ChannelDescriptor,
    pub tags: HashMap<String, String>,
    pub channel_type: ChannelType,
}

#[derive(Debug)]
struct RegisteredSchema {
    proto: Schema,
    descriptor: ChannelDescriptor,
    #[allow(dead_code)]
    stream_index: usize,
    /// Set once the server permanently refuses the declaration; never cleared.
    refused: Option<String>,
}

#[derive(Debug)]
struct RegistryInner {
    by_key: HashMap<SchemaKey, (u32, usize)>,
    by_id: HashMap<u32, RegisteredSchema>,
    stream_counts: Vec<usize>,
    stream_bytes: Vec<usize>,
    max_schemas_per_stream: usize,
    next_schema_id: u32,
}

impl RegistryInner {
    /// The lowest-index stream that can still admit a schema of `encoded` bytes.
    ///
    /// Filling one stream before the next keeps channels first seen together on the same stream,
    /// so a chunk carries related channels side by side and compresses better.
    fn first_stream_with_room(&self, encoded: usize) -> Option<usize> {
        (0..self.stream_counts.len()).find(|&i| {
            self.stream_counts[i] < self.max_schemas_per_stream
                && self.stream_bytes[i] + encoded <= MAX_SCHEMA_BYTES_PER_STREAM
        })
    }

    fn lookup(&self, key: &SchemaKey) -> Option<Result<(u32, usize), AdmissionError>> {
        let &(schema_id, stream_index) = self.by_key.get(key)?;
        Some(
            match self.by_id.get(&schema_id).and_then(|s| s.refused.as_ref()) {
                Some(reason) => Err(AdmissionError::Refused(format!(
                    "channel '{}' was refused by the server: {reason}",
                    key.channel
                ))),
                None => Ok((schema_id, stream_index)),
            },
        )
    }
}

/// Pool-wide schema registry. Schema ids are unique across the pool; each schema is pinned to
/// one stream (the first with room when it is first seen) and counted against that stream's
/// schema count and byte budgets.
#[derive(Debug)]
pub(crate) struct PoolSchemaRegistry {
    dataset_rid: String,
    inner: RwLock<RegistryInner>,
}

impl PoolSchemaRegistry {
    /// Panics if `pool_size == 0` or `max_schemas_per_stream == 0`.
    pub(crate) fn new(
        dataset_rid: String,
        pool_size: usize,
        max_schemas_per_stream: usize,
    ) -> Arc<Self> {
        assert!(pool_size > 0, "pool_size must be greater than zero");
        assert!(
            max_schemas_per_stream > 0,
            "max_schemas_per_stream must be greater than zero"
        );
        Arc::new(Self {
            dataset_rid,
            inner: RwLock::new(RegistryInner {
                by_key: HashMap::new(),
                by_id: HashMap::new(),
                stream_counts: vec![0; pool_size],
                stream_bytes: vec![0; pool_size],
                max_schemas_per_stream,
                // 0 is invalid per the proto's `uint32.gt = 0`.
                next_schema_id: 1,
            }),
        })
    }

    /// Returns `(schema_id, stream_index)`, registering the schema if it is new.
    ///
    /// A new schema goes to the lowest-index stream that can still fit it and stays pinned there.
    pub(crate) fn get_or_register(
        &self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
    ) -> Result<(u32, usize), AdmissionError> {
        let key = SchemaKey::from_descriptor(descriptor, channel_type);
        if let Some(found) = self.inner.read().lookup(&key) {
            return found;
        }

        let mut inner = self.inner.write();
        if let Some(found) = inner.lookup(&key) {
            return found;
        }

        let schema_id = inner.next_schema_id;
        if schema_id == u32::MAX {
            return Err(AdmissionError::BudgetExceeded(
                "v2 schema id space exhausted".to_string(),
            ));
        }
        let proto = Schema {
            schema_id,
            dataset_rid: self.dataset_rid.clone(),
            session_name: None,
            channel: key.channel.clone(),
            tags: key
                .tags
                .as_ref()
                .map(|t| t.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
                .unwrap_or_default(),
            r#type: channel_type as i32,
            unit: None,
        };
        let encoded = proto.encoded_len();

        let Some(stream_index) = inner.first_stream_with_room(encoded) else {
            let pool_size = inner.stream_counts.len();
            let limit = inner.max_schemas_per_stream;
            let message = if inner.stream_counts.iter().all(|&count| count >= limit) {
                format!(
                    "v2 schema limit of {limit} per stream reached on all \
                     {pool_size} stream(s) while registering channel '{}'",
                    key.channel
                )
            } else {
                format!(
                    "v2 schema byte budget of {MAX_SCHEMA_BYTES_PER_STREAM} bytes per stream \
                     exceeded on all {pool_size} stream(s) while registering channel '{}'",
                    key.channel
                )
            };
            return Err(AdmissionError::BudgetExceeded(message));
        };

        inner.next_schema_id += 1;
        inner.stream_counts[stream_index] += 1;
        inner.stream_bytes[stream_index] += encoded;
        inner.by_key.insert(key, (schema_id, stream_index));
        inner.by_id.insert(
            schema_id,
            RegisteredSchema {
                proto,
                descriptor: descriptor.clone(),
                stream_index,
                refused: None,
            },
        );
        Ok((schema_id, stream_index))
    }

    pub(crate) fn get_proto(&self, schema_id: u32) -> Option<Schema> {
        self.inner
            .read()
            .by_id
            .get(&schema_id)
            .map(|s| s.proto.clone())
    }

    pub(crate) fn get_descriptor(&self, schema_id: u32) -> Option<ChannelDescriptor> {
        self.inner
            .read()
            .by_id
            .get(&schema_id)
            .map(|s| s.descriptor.clone())
    }

    /// Channel, tags, and type of a registered schema, for converting a chunk back to v1 points.
    pub(crate) fn lookup_schema(&self, schema_id: u32) -> Option<SchemaMeta> {
        let inner = self.inner.read();
        let schema = inner.by_id.get(&schema_id)?;
        Some(SchemaMeta {
            descriptor: schema.descriptor.clone(),
            tags: schema.proto.tags.clone(),
            channel_type: ChannelType::try_from(schema.proto.r#type)
                .unwrap_or(ChannelType::Unspecified),
        })
    }

    /// Permanently refuses `schema_id`: it is never declared again and later points for it are
    /// rejected at `push()` / `enqueue()` time. The first reason is kept.
    pub(crate) fn refuse_schema(&self, schema_id: u32, reason: impl Into<String>) {
        if let Some(schema) = self.inner.write().by_id.get_mut(&schema_id) {
            schema.refused.get_or_insert_with(|| reason.into());
        }
    }

    /// The reason `schema_id` was refused, if it was.
    pub(crate) fn is_refused(&self, schema_id: u32) -> Option<String> {
        self.inner
            .read()
            .by_id
            .get(&schema_id)
            .and_then(|s| s.refused.clone())
    }

    #[cfg(test)]
    pub(crate) fn schema_count_for_stream(&self, stream_index: usize) -> usize {
        self.inner.read().stream_counts[stream_index]
    }

    #[cfg(test)]
    pub(crate) fn schema_bytes_for_stream(&self, stream_index: usize) -> usize {
        self.inner.read().stream_bytes[stream_index]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::config::MAX_SCHEMAS_PER_STREAM;

    fn registry(pool_size: usize) -> Arc<PoolSchemaRegistry> {
        registry_with_limit(pool_size, MAX_SCHEMAS_PER_STREAM)
    }

    fn registry_with_limit(pool_size: usize, limit: usize) -> Arc<PoolSchemaRegistry> {
        PoolSchemaRegistry::new("ri.catalog.main.dataset.test".to_string(), pool_size, limit)
    }

    #[test]
    fn same_key_returns_same_id_and_stream() {
        let reg = registry(4);
        let desc = ChannelDescriptor::with_tags("temp", [("a", "b")]);
        let first = reg.get_or_register(&desc, ChannelType::Double).unwrap();
        let second = reg.get_or_register(&desc, ChannelType::Double).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.0, 1);
        assert_eq!(reg.schema_count_for_stream(first.1), 1);
        let proto = reg.get_proto(first.0).unwrap();
        assert_eq!(proto.channel, "temp");
        assert_eq!(proto.r#type, ChannelType::Double as i32);
        assert_eq!(reg.get_descriptor(first.0).unwrap(), desc);
        assert!(reg.get_proto(99).is_none());
    }

    #[test]
    fn empty_tags_equal_none() {
        let none = ChannelDescriptor::new("c");
        let empty = ChannelDescriptor {
            name: "c".to_string(),
            tags: Some(Arc::new(BTreeMap::new())),
        };
        assert_eq!(
            SchemaKey::from_descriptor(&none, ChannelType::Int64),
            SchemaKey::from_descriptor(&empty, ChannelType::Int64)
        );
        let reg = registry(4);
        assert_eq!(
            reg.get_or_register(&none, ChannelType::Int64).unwrap(),
            reg.get_or_register(&empty, ChannelType::Int64).unwrap()
        );
    }

    #[test]
    fn type_flapping_gets_distinct_ids() {
        let reg = registry(4);
        let desc = ChannelDescriptor::new("c");
        let a = reg.get_or_register(&desc, ChannelType::Double).unwrap();
        let b = reg.get_or_register(&desc, ChannelType::String).unwrap();
        assert_ne!(a.0, b.0);
    }

    #[test]
    fn fills_each_stream_before_the_next_then_pins() {
        let reg = registry_with_limit(3, 2);
        let streams: Vec<usize> = (0..6)
            .map(|i| {
                reg.get_or_register(
                    &ChannelDescriptor::new(format!("c{i}")),
                    ChannelType::Double,
                )
                .unwrap()
                .1
            })
            .collect();
        assert_eq!(streams, vec![0, 0, 1, 1, 2, 2]);
        for (i, stream) in streams.iter().enumerate() {
            let again = reg
                .get_or_register(
                    &ChannelDescriptor::new(format!("c{i}")),
                    ChannelType::Double,
                )
                .unwrap();
            assert_eq!(again.1, *stream, "schema must stay pinned to its stream");
        }
        for stream in 0..3 {
            assert_eq!(reg.schema_count_for_stream(stream), 2);
        }
    }

    #[test]
    fn fills_other_streams_once_one_is_full() {
        let reg = registry(2);
        for i in 0..2 * MAX_SCHEMAS_PER_STREAM {
            reg.get_or_register(
                &ChannelDescriptor::new(format!("c{i}")),
                ChannelType::Double,
            )
            .unwrap();
        }
        assert_eq!(reg.schema_count_for_stream(0), MAX_SCHEMAS_PER_STREAM);
        assert_eq!(reg.schema_count_for_stream(1), MAX_SCHEMAS_PER_STREAM);
        assert!(matches!(
            reg.get_or_register(&ChannelDescriptor::new("overflow"), ChannelType::Double),
            Err(AdmissionError::BudgetExceeded(_))
        ));
    }

    #[test]
    fn refused_schema_fails_fast_and_keeps_first_reason() {
        let reg = registry(2);
        let desc = ChannelDescriptor::with_tags("bad", [("k", "v")]);
        let (id, _) = reg.get_or_register(&desc, ChannelType::Double).unwrap();
        assert_eq!(reg.is_refused(id), None);
        reg.refuse_schema(id, "INVALID_ARGUMENT: nope");
        reg.refuse_schema(id, "second reason");
        assert_eq!(
            reg.is_refused(id).as_deref(),
            Some("INVALID_ARGUMENT: nope")
        );
        match reg.get_or_register(&desc, ChannelType::Double) {
            Err(AdmissionError::Refused(reason)) => assert!(reason.contains("nope"), "{reason}"),
            other => panic!("expected refusal, got {other:?}"),
        }
        // Other types of the same channel are separate schemas.
        assert!(reg.get_or_register(&desc, ChannelType::String).is_ok());
    }

    #[test]
    fn lookup_schema_returns_descriptor_tags_and_type() {
        let reg = registry(1);
        let desc = ChannelDescriptor::with_tags("temp", [("unit", "c")]);
        let (id, _) = reg.get_or_register(&desc, ChannelType::Int64).unwrap();
        let meta = reg.lookup_schema(id).unwrap();
        assert_eq!(meta.descriptor, desc);
        assert_eq!(meta.tags.get("unit").map(String::as_str), Some("c"));
        assert_eq!(meta.channel_type, ChannelType::Int64);
        assert!(reg.lookup_schema(id + 1).is_none());
    }

    #[test]
    fn rejects_1001st_schema() {
        let reg = registry(1);
        for i in 0..MAX_SCHEMAS_PER_STREAM {
            reg.get_or_register(
                &ChannelDescriptor::new(format!("c{i}")),
                ChannelType::Double,
            )
            .unwrap();
        }
        assert_eq!(reg.schema_count_for_stream(0), MAX_SCHEMAS_PER_STREAM);
        let err =
            match reg.get_or_register(&ChannelDescriptor::new("overflow"), ChannelType::Double) {
                Err(AdmissionError::BudgetExceeded(err)) => err,
                other => panic!("expected budget error, got {other:?}"),
            };
        assert!(err.contains("schema limit"), "{err}");
        // Existing schemas still resolve.
        assert!(reg
            .get_or_register(&ChannelDescriptor::new("c0"), ChannelType::Double)
            .is_ok());
    }

    #[test]
    fn rejects_schema_bytes_over_budget() {
        let reg = registry(1);
        let big_tags = |i: usize| {
            ChannelDescriptor::with_tags(
                format!("c{i}"),
                (0..64).map(|t| (format!("k{t}"), "v".repeat(4_096))),
            )
        };
        let mut registered = 0;
        let err = loop {
            match reg.get_or_register(&big_tags(registered), ChannelType::Double) {
                Ok(_) => registered += 1,
                Err(AdmissionError::BudgetExceeded(e)) => break e,
                Err(e) => panic!("unexpected {e:?}"),
            }
            assert!(registered < MAX_SCHEMAS_PER_STREAM, "byte limit never hit");
        };
        assert!(err.contains("byte budget"), "{err}");
        assert!(reg.schema_bytes_for_stream(0) <= MAX_SCHEMA_BYTES_PER_STREAM);
        assert_eq!(reg.schema_count_for_stream(0), registered);
    }
}
