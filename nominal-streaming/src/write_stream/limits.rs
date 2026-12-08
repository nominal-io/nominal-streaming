//! The per-field limits channel-writer validates, checked on the client.
//!
//! channel-writer runs the proto's `buf.validate` rules on every message before the stream's
//! session sees it, and a violation ends the whole stream with `INVALID_ARGUMENT` instead of
//! rejecting that one message. So nothing that breaks a rule may be sent: a schema that breaks
//! one is refused, and a point that breaks one is dropped on its own.
//!
//! Every number here is from `nominal_channel_writer.proto` (channel_writer/v2) as bundled with
//! nominal-api-proto 0.1558.0. In those rules `max_len` counts Unicode code points and
//! `max_bytes` counts UTF-8 bytes. The limits on whole messages (values per column, channels per
//! chunk, the schema budget) are in the parent module.

use conjure_object::ResourceIdentifier;
use nominal_api::tonic::google::protobuf::Timestamp;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;

use crate::types::ChannelDescriptor;
use crate::write_stream::WriteStreamError;

/// `Schema.dataset_rid`: `string.max_bytes = 256`.
pub(crate) const MAX_DATASET_RID_BYTES: usize = 256;
/// `Schema.channel`: `string = {min_len: 1, max_len: 512}`.
pub(crate) const MAX_CHANNEL_NAME_CHARS: usize = 512;
/// `Schema.tags`: `map.max_pairs = 64`.
pub(crate) const MAX_TAGS: usize = 64;
/// `Schema.tags` keys: `string = {min_bytes: 1, max_bytes: 256}`.
pub(crate) const MAX_TAG_NAME_BYTES: usize = 256;
/// `Schema.tags` values: `string.max_bytes = 4096`.
pub(crate) const MAX_TAG_VALUE_BYTES: usize = 4096;
/// `Strings.values` and `Structs.values` items: `string.max_bytes = 65536`.
pub(crate) const MAX_STRING_BYTES: usize = 65_536;
/// `DoubleArray.values` and `StringArray.values`: `repeated.max_items = 999`.
pub(crate) const MAX_ARRAY_ELEMENTS: usize = 999;
/// `StringArray.values` items: `string.max_bytes = 256`.
pub(crate) const MAX_ARRAY_STRING_BYTES: usize = 256;

const NANOS_PER_SECOND: i32 = 1_000_000_000;

fn limit_exceeded<T>(message: impl Into<String>) -> Result<T, WriteStreamError> {
    Err(WriteStreamError::LimitExceeded(message.into()))
}

/// Checks `Schema.dataset_rid`: at most 256 bytes and matching
/// `^ri[.]catalog[.]([a-z0-9][a-z0-9-]*)?[.]dataset[.][a-zA-Z0-9._-]+$`.
///
/// A [`ResourceIdentifier`] already has that shape for its instance and locator, which leaves
/// the service and the type to check.
pub(crate) fn check_dataset_rid(rid: &ResourceIdentifier) -> Result<(), WriteStreamError> {
    if rid.service() != "catalog" || rid.type_() != "dataset" {
        return limit_exceeded(
            "the dataset rid is not of the form ri.catalog.<instance>.dataset.<id>",
        );
    }
    if rid.as_str().len() > MAX_DATASET_RID_BYTES {
        return limit_exceeded(format!(
            "the dataset rid is longer than {MAX_DATASET_RID_BYTES} bytes"
        ));
    }
    Ok(())
}

/// Checks the rules on `Schema.channel`, `Schema.tags` and `Schema.type`.
///
/// The messages name the limit and not the offending value, so that every channel breaking the
/// same limit reports the same error.
pub(crate) fn check_schema(
    descriptor: &ChannelDescriptor,
    channel_type: ChannelType,
) -> Result<(), WriteStreamError> {
    // `Schema.type`: `enum = {defined_only: true, not_in: [0]}`.
    if channel_type == ChannelType::Unspecified {
        return limit_exceeded("the channel type is unspecified");
    }

    let name = descriptor.name.as_str();
    if name.is_empty() {
        return limit_exceeded("the channel name is empty");
    }
    // A name has at most as many characters as bytes, so only a name over the limit in bytes
    // needs its characters counted.
    if name.len() > MAX_CHANNEL_NAME_CHARS && name.chars().count() > MAX_CHANNEL_NAME_CHARS {
        return limit_exceeded(format!(
            "the channel name is longer than {MAX_CHANNEL_NAME_CHARS} characters"
        ));
    }

    let Some(tags) = descriptor.tags.as_deref() else {
        return Ok(());
    };
    if tags.len() > MAX_TAGS {
        return limit_exceeded(format!("the channel has more than {MAX_TAGS} tags"));
    }
    // The message rule `schema.logs_have_no_tags_or_unit`. The unit is never set in this pass.
    if channel_type == ChannelType::Log && !tags.is_empty() {
        return limit_exceeded("log channels cannot have tags");
    }
    for (tag_name, tag_value) in tags {
        if tag_name.is_empty() {
            return limit_exceeded("a tag name is empty");
        }
        if tag_name.len() > MAX_TAG_NAME_BYTES {
            return limit_exceeded(format!(
                "a tag name is longer than {MAX_TAG_NAME_BYTES} bytes"
            ));
        }
        if tag_value.len() > MAX_TAG_VALUE_BYTES {
            return limit_exceeded(format!(
                "a tag value is longer than {MAX_TAG_VALUE_BYTES} bytes"
            ));
        }
    }
    Ok(())
}

/// Why one point can't be sent.
///
/// A closed set with fixed messages, so the points a channel loses to one limit are counted
/// together and reported once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PointViolation {
    MissingTimestamp,
    TimestampNanos,
    TimestampRange,
    StringTooLong,
    StructTooLong,
    ArrayTooLong,
    ArrayStringTooLong,
}

impl PointViolation {
    /// Every violation, in discriminant order: `ALL[v as usize] == v`.
    pub const ALL: [Self; 7] = [
        Self::MissingTimestamp,
        Self::TimestampNanos,
        Self::TimestampRange,
        Self::StringTooLong,
        Self::StructTooLong,
        Self::ArrayTooLong,
        Self::ArrayStringTooLong,
    ];

    pub fn error(self) -> WriteStreamError {
        WriteStreamError::LimitExceeded(match self {
            Self::MissingTimestamp => "a point has no timestamp".to_string(),
            Self::TimestampNanos => {
                "a timestamp's nanos are not between 0 and 999999999".to_string()
            }
            Self::TimestampRange => {
                "a timestamp does not fit in 64-bit nanoseconds since the epoch".to_string()
            }
            Self::StringTooLong => {
                format!("a string value is longer than {MAX_STRING_BYTES} bytes")
            }
            Self::StructTooLong => {
                format!("a struct value is longer than {MAX_STRING_BYTES} bytes")
            }
            Self::ArrayTooLong => {
                format!("an array has more than {MAX_ARRAY_ELEMENTS} elements")
            }
            Self::ArrayStringTooLong => {
                format!("a string in an array is longer than {MAX_ARRAY_STRING_BYTES} bytes")
            }
        })
    }
}

/// Checks that a timestamp can be stored.
///
/// The proto has no rule for timestamps, but the server stores them as int64 nanoseconds since
/// the epoch (`TimeAxisValues`), which holds 1677-09-21 to 2262-04-11. A timestamp outside
/// that, or whose nanos are not a fraction of a second, has no such value. Whatever the server
/// does with one happens to its whole chunk, so the point is dropped here instead.
#[inline]
pub(crate) fn check_timestamp(timestamp: &Timestamp) -> Result<(), PointViolation> {
    if !(0..NANOS_PER_SECOND).contains(&timestamp.nanos) {
        return Err(PointViolation::TimestampNanos);
    }
    let nanos =
        i128::from(timestamp.seconds) * i128::from(NANOS_PER_SECOND) + i128::from(timestamp.nanos);
    if i64::try_from(nanos).is_err() {
        return Err(PointViolation::TimestampRange);
    }
    Ok(())
}

#[inline]
pub(crate) fn check_string(value: &str) -> Result<(), PointViolation> {
    if value.len() > MAX_STRING_BYTES {
        return Err(PointViolation::StringTooLong);
    }
    Ok(())
}

/// Checks the size of a struct value.
///
/// Whether it is a JSON object is left to the server. That is not a `buf.validate` rule, so a
/// malformed struct costs its chunk and not the stream, and parsing every value here would cost
/// more than the size check does.
#[inline]
pub(crate) fn check_struct(json: &str) -> Result<(), PointViolation> {
    if json.len() > MAX_STRING_BYTES {
        return Err(PointViolation::StructTooLong);
    }
    Ok(())
}

#[inline]
pub(crate) fn check_double_array(values: &[f64]) -> Result<(), PointViolation> {
    if values.len() > MAX_ARRAY_ELEMENTS {
        return Err(PointViolation::ArrayTooLong);
    }
    Ok(())
}

#[inline]
pub(crate) fn check_string_array(values: &[String]) -> Result<(), PointViolation> {
    if values.len() > MAX_ARRAY_ELEMENTS {
        return Err(PointViolation::ArrayTooLong);
    }
    if values
        .iter()
        .any(|value| value.len() > MAX_ARRAY_STRING_BYTES)
    {
        return Err(PointViolation::ArrayStringTooLong);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::*;

    fn message(result: Result<(), WriteStreamError>) -> String {
        match result {
            Err(WriteStreamError::LimitExceeded(message)) => message,
            other => panic!("expected LimitExceeded, got {other:?}"),
        }
    }

    fn with_tags(tags: impl IntoIterator<Item = (String, String)>) -> ChannelDescriptor {
        ChannelDescriptor {
            name: "channel".to_string(),
            tags: Some(Arc::new(tags.into_iter().collect::<BTreeMap<_, _>>())),
        }
    }

    #[test]
    fn dataset_rid_must_be_a_catalog_dataset_within_256_bytes() {
        let rid = |s: &str| ResourceIdentifier::new(s).unwrap();
        assert_eq!(
            check_dataset_rid(&rid("ri.catalog.main.dataset.a1-b2_c3.d4")),
            Ok(())
        );
        assert_eq!(check_dataset_rid(&rid("ri.catalog..dataset.abc")), Ok(()));

        let prefix = "ri.catalog.main.dataset.";
        let longest = format!("{prefix}{}", "a".repeat(256 - prefix.len()));
        assert_eq!(check_dataset_rid(&rid(&longest)), Ok(()));
        assert!(message(check_dataset_rid(&rid(&format!("{longest}a")))).contains("256 bytes"));

        for other in ["ri.scout.main.dataset.abc", "ri.catalog.main.video.abc"] {
            assert!(message(check_dataset_rid(&rid(other))).contains("ri.catalog."));
        }
    }

    #[test]
    fn channel_name_is_limited_in_characters_not_bytes() {
        let check = |name: String| check_schema(&ChannelDescriptor::new(name), ChannelType::Double);

        assert!(message(check(String::new())).contains("empty"));
        assert_eq!(check("a".repeat(512)), Ok(()));
        assert!(message(check("a".repeat(513))).contains("512 characters"));
        // Two bytes per character: over the limit in bytes, at it in characters.
        assert_eq!(check("é".repeat(512)), Ok(()));
        assert!(message(check("é".repeat(513))).contains("512 characters"));
    }

    #[test]
    fn tags_are_limited_in_count_and_size() {
        let check = |descriptor: &ChannelDescriptor| check_schema(descriptor, ChannelType::Double);
        let numbered = |n: usize| with_tags((0..n).map(|i| (format!("tag{i}"), "v".to_string())));

        assert_eq!(check(&numbered(64)), Ok(()));
        assert!(message(check(&numbered(65))).contains("64 tags"));

        assert!(message(check(&with_tags([(String::new(), "v".to_string())]))).contains("empty"));
        assert_eq!(
            check(&with_tags([("k".repeat(256), "v".repeat(4096))])),
            Ok(())
        );
        assert!(
            message(check(&with_tags([("k".repeat(257), "v".to_string())]))).contains("256 bytes")
        );
        assert!(
            message(check(&with_tags([("k".to_string(), "v".repeat(4097))])))
                .contains("4096 bytes")
        );
        // An empty value is allowed: only keys have a minimum.
        assert_eq!(
            check(&with_tags([("k".to_string(), String::new())])),
            Ok(())
        );
    }

    #[test]
    fn channel_type_must_be_specified_and_logs_have_no_tags() {
        let plain = ChannelDescriptor::new("channel");
        let tagged = with_tags([("k".to_string(), "v".to_string())]);

        assert!(message(check_schema(&plain, ChannelType::Unspecified)).contains("unspecified"));
        assert_eq!(check_schema(&plain, ChannelType::Log), Ok(()));
        assert_eq!(check_schema(&with_tags([]), ChannelType::Log), Ok(()));
        assert!(message(check_schema(&tagged, ChannelType::Log)).contains("log channels"));
        assert_eq!(check_schema(&tagged, ChannelType::String), Ok(()));
    }

    #[test]
    fn timestamps_must_fit_in_int64_nanoseconds() {
        let check = |seconds, nanos| check_timestamp(&Timestamp { seconds, nanos });

        assert_eq!(check(0, 0), Ok(()));
        assert_eq!(check(1_700_000_000, 999_999_999), Ok(()));
        assert_eq!(check(-1, 500_000_000), Ok(()));

        assert_eq!(check(0, -1), Err(PointViolation::TimestampNanos));
        assert_eq!(check(0, 1_000_000_000), Err(PointViolation::TimestampNanos));

        // i64::MAX nanoseconds is 9223372036 s + 854775807 ns.
        assert_eq!(check(9_223_372_036, 854_775_807), Ok(()));
        assert_eq!(
            check(9_223_372_036, 854_775_808),
            Err(PointViolation::TimestampRange)
        );
        // i64::MIN nanoseconds is -9223372037 s + 145224192 ns.
        assert_eq!(check(-9_223_372_037, 145_224_192), Ok(()));
        assert_eq!(
            check(-9_223_372_037, 145_224_191),
            Err(PointViolation::TimestampRange)
        );
        assert_eq!(check(i64::MAX, 0), Err(PointViolation::TimestampRange));
        assert_eq!(check(i64::MIN, 0), Err(PointViolation::TimestampRange));
    }

    #[test]
    fn values_are_limited_in_size() {
        assert_eq!(check_string(&"s".repeat(65_536)), Ok(()));
        assert_eq!(
            check_string(&"s".repeat(65_537)),
            Err(PointViolation::StringTooLong)
        );
        assert_eq!(check_struct(&"s".repeat(65_536)), Ok(()));
        assert_eq!(
            check_struct(&"s".repeat(65_537)),
            Err(PointViolation::StructTooLong)
        );

        assert_eq!(check_double_array(&[]), Ok(()));
        assert_eq!(check_double_array(&[0.0; 999]), Ok(()));
        assert_eq!(
            check_double_array(&[0.0; 1000]),
            Err(PointViolation::ArrayTooLong)
        );

        assert_eq!(check_string_array(&vec!["s".repeat(256); 999]), Ok(()));
        assert_eq!(
            check_string_array(&vec![String::new(); 1000]),
            Err(PointViolation::ArrayTooLong)
        );
        assert_eq!(
            check_string_array(&["ok".to_string(), "s".repeat(257)]),
            Err(PointViolation::ArrayStringTooLong)
        );
    }

    #[test]
    fn violations_index_their_own_position_and_name_their_limit() {
        for (index, violation) in PointViolation::ALL.into_iter().enumerate() {
            assert_eq!(violation as usize, index);
        }

        let text = |violation: PointViolation| message(Err(violation.error()));
        assert!(text(PointViolation::MissingTimestamp).contains("no timestamp"));
        assert!(text(PointViolation::TimestampNanos).contains("999999999"));
        assert!(text(PointViolation::TimestampRange).contains("64-bit nanoseconds"));
        assert!(text(PointViolation::StringTooLong).contains("string value"));
        assert!(text(PointViolation::StringTooLong).contains("65536 bytes"));
        assert!(text(PointViolation::StructTooLong).contains("struct value"));
        assert!(text(PointViolation::ArrayTooLong).contains("999 elements"));
        assert!(text(PointViolation::ArrayStringTooLong).contains("256 bytes"));
    }
}
