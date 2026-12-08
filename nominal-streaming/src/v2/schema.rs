//! Pass-1 schema identity, deterministic stream sharding, and per-stream schema budgets.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use parking_lot::RwLock;
use prost::Message;

use super::config::MAX_SCHEMAS_PER_STREAM;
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

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv1a(hash: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *hash ^= u64::from(*b);
        *hash = hash.wrapping_mul(FNV_PRIME);
    }
}

/// Deterministically maps a schema key to one of `pool_size` streams (FNV-1a 64-bit).
pub(crate) fn stream_index_for_key(key: &SchemaKey, pool_size: usize) -> usize {
    let mut hash = FNV_OFFSET;
    fnv1a(&mut hash, key.channel.as_bytes());
    fnv1a(&mut hash, &[0xff]);
    if let Some(tags) = &key.tags {
        // BTreeMap iterates in sorted key order.
        for (k, v) in tags.iter() {
            fnv1a(&mut hash, k.as_bytes());
            fnv1a(&mut hash, &[0x00]);
            fnv1a(&mut hash, v.as_bytes());
            fnv1a(&mut hash, &[0xff]);
        }
    }
    fnv1a(&mut hash, &(key.channel_type as i32).to_le_bytes());
    (hash % pool_size as u64) as usize
}

#[derive(Debug)]
struct RegisteredSchema {
    proto: Schema,
    descriptor: ChannelDescriptor,
    #[allow(dead_code)]
    stream_index: usize,
}

#[derive(Debug)]
struct RegistryInner {
    by_key: HashMap<SchemaKey, (u32, usize)>,
    by_id: HashMap<u32, RegisteredSchema>,
    stream_counts: Vec<usize>,
    stream_bytes: Vec<usize>,
    next_schema_id: u32,
}

/// Pool-wide schema registry. Schema ids are unique across the pool; each schema is pinned to
/// one stream and counted against that stream's schema count and byte budgets.
#[derive(Debug)]
pub(crate) struct PoolSchemaRegistry {
    dataset_rid: String,
    pool_size: usize,
    inner: RwLock<RegistryInner>,
}

impl PoolSchemaRegistry {
    /// Panics if `pool_size == 0`.
    pub(crate) fn new(dataset_rid: String, pool_size: usize) -> Arc<Self> {
        assert!(pool_size > 0, "pool_size must be greater than zero");
        Arc::new(Self {
            dataset_rid,
            pool_size,
            inner: RwLock::new(RegistryInner {
                by_key: HashMap::new(),
                by_id: HashMap::new(),
                stream_counts: vec![0; pool_size],
                stream_bytes: vec![0; pool_size],
                // 0 is invalid per the proto's `uint32.gt = 0`.
                next_schema_id: 1,
            }),
        })
    }

    /// Returns `(schema_id, stream_index)`, registering the schema if it is new.
    pub(crate) fn get_or_register(
        &self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
    ) -> Result<(u32, usize), String> {
        let key = SchemaKey::from_descriptor(descriptor, channel_type);
        if let Some(found) = self.inner.read().by_key.get(&key) {
            return Ok(*found);
        }

        let mut inner = self.inner.write();
        if let Some(found) = inner.by_key.get(&key) {
            return Ok(*found);
        }

        let stream_index = stream_index_for_key(&key, self.pool_size);
        let schema_id = inner.next_schema_id;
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

        if inner.stream_counts[stream_index] + 1 > MAX_SCHEMAS_PER_STREAM {
            return Err(format!(
                "v2 stream {stream_index} schema limit of {MAX_SCHEMAS_PER_STREAM} reached \
                 while registering channel '{}'",
                key.channel
            ));
        }
        if inner.stream_bytes[stream_index] + encoded > MAX_SCHEMA_BYTES_PER_STREAM {
            return Err(format!(
                "v2 stream {stream_index} schema byte budget of {MAX_SCHEMA_BYTES_PER_STREAM} \
                 bytes exceeded while registering channel '{}'",
                key.channel
            ));
        }
        if schema_id == u32::MAX {
            return Err("v2 schema id space exhausted".to_string());
        }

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

    fn registry(pool_size: usize) -> Arc<PoolSchemaRegistry> {
        PoolSchemaRegistry::new("ri.catalog.main.dataset.test".to_string(), pool_size)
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
    fn hashing_is_deterministic() {
        let key = SchemaKey::from_descriptor(
            &ChannelDescriptor::with_tags("c", [("b", "2"), ("a", "1")]),
            ChannelType::Double,
        );
        let idx = stream_index_for_key(&key, 7);
        for _ in 0..10 {
            assert_eq!(stream_index_for_key(&key, 7), idx);
        }
        assert!(idx < 7);
        // Insertion order of tags must not matter.
        let other = SchemaKey::from_descriptor(
            &ChannelDescriptor::with_tags("c", [("a", "1"), ("b", "2")]),
            ChannelType::Double,
        );
        assert_eq!(stream_index_for_key(&other, 7), idx);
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
        let err = reg
            .get_or_register(&ChannelDescriptor::new("overflow"), ChannelType::Double)
            .unwrap_err();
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
                Err(e) => break e,
            }
            assert!(registered < MAX_SCHEMAS_PER_STREAM, "byte limit never hit");
        };
        assert!(err.contains("byte budget"), "{err}");
        assert!(reg.schema_bytes_for_stream(0) <= MAX_SCHEMA_BYTES_PER_STREAM);
        assert_eq!(reg.schema_count_for_stream(0), registered);
    }
}
