//! Schema keys, schema ids and pinning a key to a stream.

use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;
use nominal_api::tonic::nominal::channel_writer::v2::Schema;
use parking_lot::RwLock;
use prost::Message;

use crate::types::ChannelDescriptor;
use crate::write_stream::limits::check_dataset_rid;
use crate::write_stream::limits::check_schema;
use crate::write_stream::SchemaEntry;
use crate::write_stream::SchemaId;
use crate::write_stream::SchemaKey;
use crate::write_stream::WriteStreamError;
use crate::write_stream::MAX_SCHEMAS_PER_STREAM;
use crate::write_stream::MAX_SCHEMA_BYTES_PER_STREAM;

type Answer = Result<Arc<SchemaEntry>, WriteStreamError>;

/// The client-side map from a schema key (channel + tags + type) to its [`SchemaEntry`].
///
/// One registry per pool. Ids are unique within the pool and start at 1. Each key is pinned to
/// one stream by a stable hash of the key, and stays there. A key that would push its stream
/// over `MAX_SCHEMAS_PER_STREAM` or `MAX_SCHEMA_BYTES_PER_STREAM` is refused.
///
/// Shared by the two batch threads, so it synchronises internally. Lookups of known keys take a
/// read lock and don't block each other.
///
/// # Refusals
///
/// A refused key arrives again on every flush, and is refused again every time:
///
/// - A key that breaks a proto limit is checked again on each call, with the same result. The
///   check reads only the key and costs no more than the lookup before it, and remembering the
///   key would mean storing the very names and tags that are too large.
/// - A key refused for the budget is remembered with its error, so it is answered like a
///   registered key. A stream's usage never goes down, so the key stays refused for the life of
///   the pool. At most `streams * MAX_SCHEMAS_PER_STREAM` refusals are remembered, as many as
///   there can be schemas, which stops a producer that keeps inventing channels from growing
///   the registry without bound. A refusal past that is worked out again on each call. It is
///   still a refusal, for the same reason, but it reports the stream's usage at that time.
#[derive(Debug)]
pub(crate) struct SchemaRegistry {
    dataset_rid: String,
    /// Set when the dataset rid breaks a proto rule, which would invalidate every declaration.
    dataset_refusal: Option<WriteStreamError>,
    streams: usize,
    state: RwLock<State>,
}

#[derive(Debug)]
struct State {
    /// Keyed by descriptor and then by type, not by [`SchemaKey`], so that a lookup can borrow
    /// the caller's descriptor instead of cloning it into a key.
    channels: HashMap<ChannelDescriptor, Answers>,
    /// What is pinned to each stream.
    usage: Vec<StreamUsage>,
    /// Schemas registered so far. Ids are handed out in order, so this is also the last id.
    registered: SchemaId,
    /// Budget refusals held in `channels`.
    remembered_refusals: usize,
    max_remembered_refusals: usize,
}

/// The answers for one descriptor, by type. Nearly every channel has a single type, so the first
/// answer is stored inline and `rest` stays unallocated.
#[derive(Debug)]
struct Answers {
    first: (ChannelType, Answer),
    rest: Vec<(ChannelType, Answer)>,
}

#[derive(Debug, Clone, Copy, Default)]
struct StreamUsage {
    schemas: usize,
    /// The sum of `SchemaEntry::encoded_len` over the stream's schemas.
    schema_bytes: usize,
}

impl SchemaRegistry {
    pub fn new(dataset_rid: &ResourceIdentifier, streams: usize) -> Self {
        // `WriteStreamOpts::validate` rejects zero streams. Should one get here anyway, a single
        // stream is better than dividing by zero on a batch thread.
        let streams = streams.max(1);
        Self {
            dataset_rid: dataset_rid.as_str().to_owned(),
            dataset_refusal: check_dataset_rid(dataset_rid).err(),
            streams,
            state: RwLock::new(State {
                channels: HashMap::new(),
                usage: vec![StreamUsage::default(); streams],
                registered: 0,
                remembered_refusals: 0,
                max_remembered_refusals: streams.saturating_mul(MAX_SCHEMAS_PER_STREAM),
            }),
        }
    }

    /// The number of streams keys are pinned across.
    pub fn streams(&self) -> usize {
        self.streams
    }

    /// Returns the entry for this key, registering it on first use.
    ///
    /// Fails with [`WriteStreamError::SchemaBudgetExhausted`] when the key is new and its stream
    /// has no room, or [`WriteStreamError::LimitExceeded`] when the channel name or tags break a
    /// proto limit. Both answers are stable: asking again gives the same error. The one exception
    /// is described under "Refusals" on the type.
    pub fn get_or_register(
        &self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
    ) -> Result<Arc<SchemaEntry>, WriteStreamError> {
        // A statement of its own, so the read lock is released before `register` asks for the
        // write lock.
        let known = self.state.read().lookup(descriptor, channel_type);
        match known {
            Some(answer) => answer,
            None => self.register(descriptor, channel_type),
        }
    }

    #[cold]
    fn register(&self, descriptor: &ChannelDescriptor, channel_type: ChannelType) -> Answer {
        // None of this reads the registry's state, so it runs before the write lock, which holds
        // up the other batch thread's lookups. A key refused here is not remembered.
        if let Some(refusal) = &self.dataset_refusal {
            return Err(refusal.clone());
        }
        check_schema(descriptor, channel_type)?;
        let stream_index = self.pin(descriptor, channel_type);

        let mut state = self.state.write();
        // The other batch thread may have registered the key between the two locks.
        if let Some(answer) = state.lookup(descriptor, channel_type) {
            return answer;
        }
        let answer = state.admit(descriptor, channel_type, stream_index, &self.dataset_rid);
        state.remember(descriptor, channel_type, &answer);
        answer
    }

    /// The stream a key belongs to.
    ///
    /// `DefaultHasher::new()` has fixed keys, unlike the `RandomState` of a `HashMap`, so a key
    /// lands on the same stream in every pool and every run of one build. Nothing outlives the
    /// process, so it doesn't matter that the algorithm can change between Rust releases.
    fn pin(&self, descriptor: &ChannelDescriptor, channel_type: ChannelType) -> usize {
        let mut hasher = DefaultHasher::new();
        descriptor.hash(&mut hasher);
        channel_type.hash(&mut hasher);
        (hasher.finish() % self.streams as u64) as usize
    }
}

impl State {
    fn lookup(&self, descriptor: &ChannelDescriptor, channel_type: ChannelType) -> Option<Answer> {
        let answers = self.channels.get(descriptor)?;
        if answers.first.0 == channel_type {
            return Some(answers.first.1.clone());
        }
        answers
            .rest
            .iter()
            .find(|(known_type, _)| *known_type == channel_type)
            .map(|(_, answer)| answer.clone())
    }

    /// Registers a new key on `stream_index` if the stream's budget has room for it.
    fn admit(
        &mut self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
        stream_index: usize,
        dataset_rid: &str,
    ) -> Answer {
        let usage = &mut self.usage[stream_index];
        let exhausted = |usage: &StreamUsage| WriteStreamError::SchemaBudgetExhausted {
            stream_index,
            schemas: usage.schemas,
            schema_bytes: usage.schema_bytes,
        };

        // Checked before the declaration is built: a stream that is full by count is the usual
        // refusal, and this way it costs one comparison.
        if usage.schemas >= MAX_SCHEMAS_PER_STREAM {
            return Err(exhausted(usage));
        }
        // Only an admitted schema uses up an id, so refusals can't run the ids out.
        let Some(id) = self.registered.checked_add(1) else {
            return Err(exhausted(usage));
        };

        let proto = Schema {
            schema_id: id,
            dataset_rid: dataset_rid.to_owned(),
            session_name: None,
            channel: descriptor.name.clone(),
            tags: descriptor
                .tags
                .as_deref()
                .map(|tags| {
                    tags.iter()
                        .map(|(name, value)| (name.clone(), value.clone()))
                        .collect()
                })
                .unwrap_or_default(),
            r#type: i32::from(channel_type),
            unit: None,
        };
        // channel-writer allows a stream 8 MiB of schema data. The proto doesn't say how it
        // measures that, so this is an assumption: the encoded size of each declared `Schema`.
        let encoded_len = proto.encoded_len();
        if usage.schema_bytes + encoded_len > MAX_SCHEMA_BYTES_PER_STREAM {
            return Err(exhausted(usage));
        }

        usage.schemas += 1;
        usage.schema_bytes += encoded_len;
        self.registered = id;
        Ok(Arc::new(SchemaEntry {
            id,
            key: SchemaKey {
                descriptor: descriptor.clone(),
                channel_type,
            },
            stream_index,
            proto,
            encoded_len,
            refusal: Default::default(),
        }))
    }

    fn remember(
        &mut self,
        descriptor: &ChannelDescriptor,
        channel_type: ChannelType,
        answer: &Answer,
    ) {
        if answer.is_err() {
            if self.remembered_refusals >= self.max_remembered_refusals {
                return;
            }
            self.remembered_refusals += 1;
        }
        let answer = (channel_type, answer.clone());
        match self.channels.get_mut(descriptor) {
            Some(answers) => answers.rest.push(answer),
            None => {
                self.channels.insert(
                    descriptor.clone(),
                    Answers {
                        first: answer,
                        rest: Vec::new(),
                    },
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::HashSet;
    use std::thread;

    use super::*;

    const DATASET: &str = "ri.catalog.main.dataset.schema-tests";

    fn registry(streams: usize) -> SchemaRegistry {
        SchemaRegistry::new(&ResourceIdentifier::new(DATASET).unwrap(), streams)
    }

    fn channel(index: usize) -> ChannelDescriptor {
        ChannelDescriptor::new(format!("channel.{index}"))
    }

    /// A descriptor whose schema encodes to about 260 KiB: 64 tags with 4096-byte values.
    fn heavy_channel(index: usize, tags: &Arc<BTreeMap<String, String>>) -> ChannelDescriptor {
        ChannelDescriptor {
            name: format!("heavy.{index}"),
            tags: Some(Arc::clone(tags)),
        }
    }

    fn heavy_tags() -> Arc<BTreeMap<String, String>> {
        Arc::new(
            (0..64)
                .map(|i| (format!("tag{i}"), "v".repeat(4096)))
                .collect(),
        )
    }

    #[test]
    fn builds_the_declaration_from_the_key() {
        let registry = registry(4);
        let descriptor =
            ChannelDescriptor::with_tags("engine.rpm", [("vehicle", "x1"), ("side", "left")]);

        let entry = registry
            .get_or_register(&descriptor, ChannelType::Double)
            .unwrap();

        assert_eq!(entry.id, 1);
        assert_eq!(entry.key.descriptor, descriptor);
        assert_eq!(entry.key.channel_type, ChannelType::Double);
        assert!(entry.stream_index < 4);
        assert_eq!(
            entry.proto,
            Schema {
                schema_id: 1,
                dataset_rid: DATASET.to_string(),
                session_name: None,
                channel: "engine.rpm".to_string(),
                tags: HashMap::from([
                    ("vehicle".to_string(), "x1".to_string()),
                    ("side".to_string(), "left".to_string()),
                ]),
                r#type: ChannelType::Double as i32,
                unit: None,
            }
        );
        assert_eq!(entry.encoded_len, entry.proto.encoded_len());

        let untagged = registry
            .get_or_register(&channel(0), ChannelType::String)
            .unwrap();
        assert_eq!(untagged.id, 2);
        assert!(untagged.proto.tags.is_empty());
    }

    #[test]
    fn a_key_keeps_its_entry_and_a_second_type_is_a_second_schema() {
        let registry = registry(4);
        let descriptor = channel(0);

        let double = registry
            .get_or_register(&descriptor, ChannelType::Double)
            .unwrap();
        let again = registry
            .get_or_register(&descriptor, ChannelType::Double)
            .unwrap();
        assert!(Arc::ptr_eq(&double, &again));

        let int = registry
            .get_or_register(&descriptor, ChannelType::Int64)
            .unwrap();
        let string = registry
            .get_or_register(&descriptor, ChannelType::String)
            .unwrap();
        assert_eq!((double.id, int.id, string.id), (1, 2, 3));
        assert_eq!(int.proto.r#type, ChannelType::Int64 as i32);
        assert_eq!(int.proto.channel, double.proto.channel);

        // Every type of the descriptor is still found once it has several.
        for (channel_type, entry) in [
            (ChannelType::Double, &double),
            (ChannelType::Int64, &int),
            (ChannelType::String, &string),
        ] {
            let found = registry.get_or_register(&descriptor, channel_type).unwrap();
            assert!(Arc::ptr_eq(&found, entry));
        }

        // The unit is not part of the key, and neither is anything else: same name and tags in
        // a different descriptor value is the same schema.
        let same = registry
            .get_or_register(&channel(0), ChannelType::Double)
            .unwrap();
        assert!(Arc::ptr_eq(&same, &double));
    }

    #[test]
    fn pinning_is_deterministic_and_spread_over_the_streams() {
        let streams = 4;
        let first = registry(streams);
        let second = registry(streams);
        let mut per_stream = vec![0usize; streams];

        // Registered in opposite orders: the pin depends on the key alone.
        let keys: Vec<_> = (0..2000).map(channel).collect();
        for descriptor in &keys {
            first
                .get_or_register(descriptor, ChannelType::Double)
                .unwrap();
        }
        for descriptor in keys.iter().rev() {
            second
                .get_or_register(descriptor, ChannelType::Double)
                .unwrap();
        }
        for descriptor in &keys {
            let a = first
                .get_or_register(descriptor, ChannelType::Double)
                .unwrap();
            let b = second
                .get_or_register(descriptor, ChannelType::Double)
                .unwrap();
            assert_eq!(a.stream_index, b.stream_index);
            per_stream[a.stream_index] += 1;
        }

        // 500 expected per stream. A hash that used one stream, or skipped one, fails this.
        for count in per_stream {
            assert!((350..=650).contains(&count), "uneven pinning: {count}");
        }
    }

    #[test]
    fn refuses_keys_past_the_schema_count_and_keeps_refusing() {
        let registry = registry(2);
        let keys: Vec<_> = (0..2600).map(channel).collect();

        let answers: Vec<_> = keys
            .iter()
            .map(|descriptor| registry.get_or_register(descriptor, ChannelType::Double))
            .collect();

        let mut per_stream = [0usize; 2];
        let mut ids = HashSet::new();
        let mut refused = 0;
        for answer in &answers {
            match answer {
                Ok(entry) => {
                    per_stream[entry.stream_index] += 1;
                    assert!(ids.insert(entry.id));
                }
                Err(WriteStreamError::SchemaBudgetExhausted {
                    stream_index,
                    schemas,
                    ..
                }) => {
                    refused += 1;
                    assert!(*stream_index < 2);
                    assert_eq!(*schemas, MAX_SCHEMAS_PER_STREAM);
                }
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        // 2600 keys over two streams overfill both.
        assert_eq!(per_stream, [MAX_SCHEMAS_PER_STREAM; 2]);
        assert_eq!(refused, 600);
        // Refusals used no ids.
        assert_eq!(ids, (1..=2000).collect::<HashSet<SchemaId>>());

        // Asking again changes nothing: the same entries and the same errors.
        for (descriptor, before) in keys.iter().zip(&answers) {
            let after = registry.get_or_register(descriptor, ChannelType::Double);
            match (before, &after) {
                (Ok(before), Ok(after)) => assert!(Arc::ptr_eq(before, after)),
                (Err(before), Err(after)) => assert_eq!(before, after),
                _ => panic!("the answer changed: {before:?} then {after:?}"),
            }
        }
    }

    #[test]
    fn refuses_keys_past_the_schema_byte_budget() {
        let registry = registry(1);
        let tags = heavy_tags();

        let mut admitted = Vec::new();
        let (refused_index, refusal) = loop {
            let index = admitted.len();
            match registry.get_or_register(&heavy_channel(index, &tags), ChannelType::Double) {
                Ok(entry) => admitted.push(entry),
                Err(error) => break (index, error),
            }
        };

        let schema_bytes: usize = admitted.iter().map(|entry| entry.encoded_len).sum();
        let next_len = admitted[0].encoded_len;
        assert!(admitted.len() < MAX_SCHEMAS_PER_STREAM);
        assert!(schema_bytes <= MAX_SCHEMA_BYTES_PER_STREAM);
        assert!(schema_bytes + next_len > MAX_SCHEMA_BYTES_PER_STREAM);
        assert_eq!(
            refusal,
            WriteStreamError::SchemaBudgetExhausted {
                stream_index: 0,
                schemas: admitted.len(),
                schema_bytes,
            }
        );

        // A schema that fits in what is left is still admitted, and the refused key stays
        // refused, with the error it got the first time.
        let small = registry
            .get_or_register(&channel(0), ChannelType::Double)
            .unwrap();
        assert_eq!(small.id as usize, admitted.len() + 1);
        assert_eq!(
            registry
                .get_or_register(&heavy_channel(refused_index, &tags), ChannelType::Double)
                .unwrap_err(),
            refusal
        );
    }

    #[test]
    fn remembers_a_bounded_number_of_refusals_and_refuses_the_rest_anyway() {
        let registry = registry(1);
        for index in 0..MAX_SCHEMAS_PER_STREAM {
            registry
                .get_or_register(&channel(index), ChannelType::Double)
                .unwrap();
        }

        let refused = MAX_SCHEMAS_PER_STREAM..MAX_SCHEMAS_PER_STREAM + 1500;
        for _ in 0..2 {
            for index in refused.clone() {
                assert!(matches!(
                    registry.get_or_register(&channel(index), ChannelType::Double),
                    Err(WriteStreamError::SchemaBudgetExhausted {
                        stream_index: 0,
                        schemas: MAX_SCHEMAS_PER_STREAM,
                        ..
                    })
                ));
            }
        }

        let state = registry.state.read();
        assert_eq!(state.remembered_refusals, MAX_SCHEMAS_PER_STREAM);
        assert_eq!(state.channels.len(), 2 * MAX_SCHEMAS_PER_STREAM);
        assert_eq!(state.registered as usize, MAX_SCHEMAS_PER_STREAM);
    }

    #[test]
    fn keys_that_break_a_limit_are_refused_without_using_budget() {
        let registry = registry(1);
        let too_many_tags = ChannelDescriptor::with_tags(
            "channel",
            (0..65).map(|i| (format!("tag{i}"), "v".to_string())),
        );
        let cases = [
            (ChannelDescriptor::new(""), "empty"),
            (ChannelDescriptor::new("n".repeat(513)), "512 characters"),
            (too_many_tags, "64 tags"),
            (
                ChannelDescriptor::with_tags("channel", [("k".repeat(257), "v")]),
                "256 bytes",
            ),
            (
                ChannelDescriptor::with_tags("channel", [("k", "v".repeat(4097))]),
                "4096 bytes",
            ),
        ];

        for (descriptor, limit) in &cases {
            let first = registry
                .get_or_register(descriptor, ChannelType::Double)
                .unwrap_err();
            let WriteStreamError::LimitExceeded(message) = &first else {
                panic!("expected LimitExceeded for {limit}, got {first:?}");
            };
            assert!(message.contains(limit), "{message:?} should name {limit}");
            assert_eq!(
                registry
                    .get_or_register(descriptor, ChannelType::Double)
                    .unwrap_err(),
                first
            );
        }
        assert!(matches!(
            registry.get_or_register(&channel(0), ChannelType::Unspecified),
            Err(WriteStreamError::LimitExceeded(_))
        ));

        {
            let state = registry.state.read();
            assert!(state.channels.is_empty());
            assert_eq!(state.usage[0].schemas, 0);
        }
        // The first valid key still gets the first id.
        let entry = registry
            .get_or_register(&channel(0), ChannelType::Double)
            .unwrap();
        assert_eq!(entry.id, 1);
    }

    #[test]
    fn an_invalid_dataset_rid_refuses_every_key() {
        let rid = ResourceIdentifier::new("ri.scout.main.run.abc").unwrap();
        let registry = SchemaRegistry::new(&rid, 2);

        for _ in 0..2 {
            let answer = registry.get_or_register(&channel(0), ChannelType::Double);
            let Err(WriteStreamError::LimitExceeded(message)) = answer else {
                panic!("expected LimitExceeded, got {answer:?}");
            };
            assert!(message.contains("dataset rid"));
        }
    }

    #[test]
    fn zero_streams_is_treated_as_one() {
        let registry = registry(0);
        assert_eq!(registry.streams(), 1);
        let entry = registry
            .get_or_register(&channel(0), ChannelType::Double)
            .unwrap();
        assert_eq!(entry.stream_index, 0);
    }

    #[test]
    fn concurrent_registration_yields_one_entry_per_key() {
        const THREADS: usize = 8;
        const KEYS: usize = 500;
        let registry = registry(4);

        let per_thread: Vec<Vec<Arc<SchemaEntry>>> = thread::scope(|scope| {
            let handles: Vec<_> = (0..THREADS)
                .map(|thread_index| {
                    let registry = &registry;
                    scope.spawn(move || {
                        // Each thread starts at a different key, so first registrations race.
                        let mut entries: Vec<Option<Arc<SchemaEntry>>> = vec![None; KEYS];
                        for step in 0..KEYS {
                            let index = (step + thread_index * KEYS / THREADS) % KEYS;
                            entries[index] = Some(
                                registry
                                    .get_or_register(&channel(index), ChannelType::Double)
                                    .unwrap(),
                            );
                        }
                        entries.into_iter().map(Option::unwrap).collect()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect()
        });

        for entries in &per_thread[1..] {
            for (entry, expected) in entries.iter().zip(&per_thread[0]) {
                assert!(Arc::ptr_eq(entry, expected));
            }
        }
        let ids: HashSet<SchemaId> = per_thread[0].iter().map(|entry| entry.id).collect();
        assert_eq!(ids, (1..=KEYS as SchemaId).collect());

        let state = registry.state.read();
        assert_eq!(state.registered as usize, KEYS);
        assert_eq!(
            state.usage.iter().map(|usage| usage.schemas).sum::<usize>(),
            KEYS
        );
    }
}
