//! Client-side `buf.validate` pre-validation and encoded-size estimation for v2 points.

use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::nominal::channel_writer::v2::ChannelType;

use super::config::MAX_ARRAY_ELEMENTS;
use super::config::MAX_CHANNEL_NAME_CHARS;
use super::config::MAX_DATASET_RID_BYTES;
use super::config::MAX_STRING_ARRAY_ELEMENT_BYTES;
use super::config::MAX_STRING_VALUE_BYTES;
use super::config::MAX_STRUCT_VALUE_BYTES;
use super::config::MAX_TAG_KEY_BYTES;
use super::config::MAX_TAG_PAIRS;
use super::config::MAX_TAG_VALUE_BYTES;
use crate::types::ChannelDescriptor;

const MISSING_TIMESTAMP: &str = "v2 streaming requires a timestamp on every point";

pub(crate) fn validate_dataset_rid(dataset_rid: &str) -> Result<(), String> {
    let len = dataset_rid.len();
    if len == 0 || len > MAX_DATASET_RID_BYTES {
        return Err(format!(
            "dataset rid must be 1..={MAX_DATASET_RID_BYTES} bytes, got {len}"
        ));
    }
    if !matches_dataset_rid_pattern(dataset_rid) {
        return Err(format!(
            "dataset rid {dataset_rid:?} does not match expected pattern \
             ri.catalog.[instance].dataset.<locator>"
        ));
    }
    Ok(())
}

/// Checks `^ri\.catalog\.([a-z0-9][a-z0-9-]*)?\.dataset\.[a-zA-Z0-9._-]+$` from
/// `nominal.channel_writer.v2.Schema.dataset_rid`.
fn matches_dataset_rid_pattern(rid: &str) -> bool {
    let Some(rest) = rid.strip_prefix("ri.catalog.") else {
        return false;
    };
    let Some((instance, locator)) = rest.split_once(".dataset.") else {
        return false;
    };
    if !instance.is_empty() {
        let mut bytes = instance.bytes();
        let Some(first) = bytes.next() else {
            return false;
        };
        if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
            return false;
        }
        if !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
            return false;
        }
    }
    !locator.is_empty()
        && locator
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub(crate) fn validate_channel_descriptor(desc: &ChannelDescriptor) -> Result<(), String> {
    let chars = desc.name.chars().count();
    if chars == 0 || chars > MAX_CHANNEL_NAME_CHARS {
        return Err(format!(
            "channel name must be 1..={MAX_CHANNEL_NAME_CHARS} characters, got {chars}"
        ));
    }
    if let Some(tags) = &desc.tags {
        if tags.len() > MAX_TAG_PAIRS {
            return Err(format!(
                "channel '{}' has {} tags; at most {MAX_TAG_PAIRS} are allowed",
                desc.name,
                tags.len()
            ));
        }
        for (k, v) in tags.iter() {
            if k.is_empty() || k.len() > MAX_TAG_KEY_BYTES {
                return Err(format!(
                    "tag key on channel '{}' must be 1..={MAX_TAG_KEY_BYTES} bytes, got {}",
                    desc.name,
                    k.len()
                ));
            }
            if v.len() > MAX_TAG_VALUE_BYTES {
                return Err(format!(
                    "tag value for key '{k}' on channel '{}' exceeds {MAX_TAG_VALUE_BYTES} bytes \
                     (got {})",
                    desc.name,
                    v.len()
                ));
            }
        }
    }
    Ok(())
}

/// Maps a points column to its v2 channel type; `None` for an array column with no array type.
pub(crate) fn channel_type_of(points: &PointsType) -> Option<ChannelType> {
    match points {
        PointsType::DoublePoints(_) => Some(ChannelType::Double),
        PointsType::StringPoints(_) => Some(ChannelType::String),
        PointsType::IntegerPoints(_) => Some(ChannelType::Int64),
        PointsType::Uint64Points(_) => Some(ChannelType::Uint64),
        PointsType::StructPoints(_) => Some(ChannelType::Struct),
        PointsType::ArrayPoints(a) => match a.array_type {
            Some(ArrayType::DoubleArrayPoints(_)) => Some(ChannelType::DoubleArray),
            Some(ArrayType::StringArrayPoints(_)) => Some(ChannelType::StringArray),
            None => None,
        },
    }
}

pub(crate) fn validate_points(points: &PointsType) -> Result<(), String> {
    match points {
        PointsType::DoublePoints(p) => {
            for pt in &p.points {
                require_timestamp(pt.timestamp.is_some())?;
            }
        }
        PointsType::IntegerPoints(p) => {
            for pt in &p.points {
                require_timestamp(pt.timestamp.is_some())?;
            }
        }
        PointsType::Uint64Points(p) => {
            for pt in &p.points {
                require_timestamp(pt.timestamp.is_some())?;
            }
        }
        PointsType::StringPoints(p) => {
            for pt in &p.points {
                require_timestamp(pt.timestamp.is_some())?;
                check_max("string value bytes", pt.value.len(), MAX_STRING_VALUE_BYTES)?;
            }
        }
        PointsType::StructPoints(p) => {
            for pt in &p.points {
                require_timestamp(pt.timestamp.is_some())?;
                check_max(
                    "struct value bytes",
                    pt.json_string.len(),
                    MAX_STRUCT_VALUE_BYTES,
                )?;
            }
        }
        PointsType::ArrayPoints(a) => match &a.array_type {
            Some(ArrayType::DoubleArrayPoints(p)) => {
                for pt in &p.points {
                    require_timestamp(pt.timestamp.is_some())?;
                    check_max("array elements", pt.value.len(), MAX_ARRAY_ELEMENTS)?;
                }
            }
            Some(ArrayType::StringArrayPoints(p)) => {
                for pt in &p.points {
                    require_timestamp(pt.timestamp.is_some())?;
                    check_max("array elements", pt.value.len(), MAX_ARRAY_ELEMENTS)?;
                    for s in &pt.value {
                        check_max(
                            "string array element bytes",
                            s.len(),
                            MAX_STRING_ARRAY_ELEMENT_BYTES,
                        )?;
                    }
                }
            }
            None => {}
        },
    }
    Ok(())
}

fn require_timestamp(present: bool) -> Result<(), String> {
    if present {
        Ok(())
    } else {
        Err(MISSING_TIMESTAMP.to_string())
    }
}

fn check_max(what: &str, len: usize, max: usize) -> Result<(), String> {
    if len > max {
        Err(format!("{what} must be at most {max}, got {len}"))
    } else {
        Ok(())
    }
}

/// Per-column framing overhead (field tags and length prefixes).
const COLUMN_OVERHEAD: usize = 8;
/// Tag + length + timestamp message (seconds varint up to 6 B, nanos up to 6 B) per point.
const TIMESTAMP_BYTES: usize = 14;

/// Fast estimate of the encoded size of a points column (RFC §5.1). Returns 0 for no points.
pub(crate) fn estimate_points_encoded_bytes(points: &PointsType) -> usize {
    let body: usize = match points {
        PointsType::DoublePoints(p) => p.points.len() * (TIMESTAMP_BYTES + 8),
        PointsType::IntegerPoints(p) => p.points.len() * (TIMESTAMP_BYTES + 10),
        PointsType::Uint64Points(p) => p.points.len() * (TIMESTAMP_BYTES + 10),
        PointsType::StringPoints(p) => p
            .points
            .iter()
            .map(|pt| TIMESTAMP_BYTES + 3 + pt.value.len())
            .sum(),
        PointsType::StructPoints(p) => p
            .points
            .iter()
            .map(|pt| TIMESTAMP_BYTES + 3 + pt.json_string.len())
            .sum(),
        PointsType::ArrayPoints(a) => match &a.array_type {
            Some(ArrayType::DoubleArrayPoints(p)) => p
                .points
                .iter()
                .map(|pt| TIMESTAMP_BYTES + 3 + 8 * pt.value.len())
                .sum(),
            Some(ArrayType::StringArrayPoints(p)) => p
                .points
                .iter()
                .map(|pt| TIMESTAMP_BYTES + 3 + pt.value.iter().map(|s| 3 + s.len()).sum::<usize>())
                .sum(),
            None => 0,
        },
    };
    if body == 0 {
        0
    } else {
        body + COLUMN_OVERHEAD
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use nominal_api::tonic::google::protobuf::Timestamp;
    use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StringPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::StructPoints;
    use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
    use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Points;

    use super::*;

    fn ts() -> Option<Timestamp> {
        Some(Timestamp {
            seconds: 1,
            nanos: 2,
        })
    }

    fn string_points(value: String, timestamp: Option<Timestamp>) -> PointsType {
        PointsType::StringPoints(StringPoints {
            points: vec![StringPoint { timestamp, value }],
        })
    }

    fn string_array(values: Vec<String>) -> PointsType {
        PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                points: vec![StringArrayPoint {
                    timestamp: ts(),
                    value: values,
                }],
            })),
        })
    }

    fn double_array(n: usize) -> PointsType {
        PointsType::ArrayPoints(ArrayPoints {
            array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                points: vec![DoubleArrayPoint {
                    timestamp: ts(),
                    value: vec![0.0; n],
                }],
            })),
        })
    }

    #[test]
    fn dataset_rid_bounds() {
        assert!(validate_dataset_rid("").is_err());
        assert!(validate_dataset_rid("not-a-rid").is_err());
        assert!(validate_dataset_rid("ri.scout.main.dataset.abc").is_err());
        assert!(validate_dataset_rid("ri.catalog.main.run.abc").is_err());
        assert!(validate_dataset_rid("ri.catalog.UPPER.dataset.abc").is_err());
        assert!(validate_dataset_rid("ri.catalog.-bad.dataset.abc").is_err());
        assert!(validate_dataset_rid("ri.catalog.main.dataset.").is_err());
        assert!(validate_dataset_rid("ri.catalog.main.dataset.bad/char").is_err());

        assert!(validate_dataset_rid("ri.catalog..dataset.abc").is_ok());
        assert!(validate_dataset_rid("ri.catalog.main.dataset.abc-1_2.3").is_ok());
        assert!(validate_dataset_rid("ri.catalog.prod-1.dataset.00000000-0000").is_ok());

        let prefix = "ri.catalog.main.dataset.";
        let max = format!(
            "{prefix}{}",
            "a".repeat(MAX_DATASET_RID_BYTES - prefix.len())
        );
        assert_eq!(max.len(), MAX_DATASET_RID_BYTES);
        assert!(validate_dataset_rid(&max).is_ok());
        let over = format!("{max}a");
        assert!(validate_dataset_rid(&over).is_err());
    }

    #[test]
    fn channel_name_bounds() {
        assert!(validate_channel_descriptor(&ChannelDescriptor::new("")).is_err());
        assert!(validate_channel_descriptor(&ChannelDescriptor::new("a")).is_ok());
        let max = "a".repeat(MAX_CHANNEL_NAME_CHARS);
        assert!(validate_channel_descriptor(&ChannelDescriptor::new(max)).is_ok());
        let over = "a".repeat(MAX_CHANNEL_NAME_CHARS + 1);
        assert!(validate_channel_descriptor(&ChannelDescriptor::new(over)).is_err());
        // Counted in characters, not bytes.
        let multibyte = "é".repeat(MAX_CHANNEL_NAME_CHARS);
        assert!(validate_channel_descriptor(&ChannelDescriptor::new(multibyte)).is_ok());
    }

    #[test]
    fn tag_bounds() {
        let with = |tags: BTreeMap<String, String>| ChannelDescriptor {
            name: "c".to_string(),
            tags: Some(Arc::new(tags)),
        };
        let pairs = |n: usize| (0..n).map(|i| (format!("k{i}"), "v".to_string())).collect();
        assert!(validate_channel_descriptor(&with(pairs(MAX_TAG_PAIRS))).is_ok());
        assert!(validate_channel_descriptor(&with(pairs(MAX_TAG_PAIRS + 1))).is_err());

        let one = |k: String, v: String| with(BTreeMap::from([(k, v)]));
        assert!(validate_channel_descriptor(&one(String::new(), "v".into())).is_err());
        assert!(
            validate_channel_descriptor(&one("k".repeat(MAX_TAG_KEY_BYTES), "v".into())).is_ok()
        );
        assert!(
            validate_channel_descriptor(&one("k".repeat(MAX_TAG_KEY_BYTES + 1), "v".into()))
                .is_err()
        );
        assert!(validate_channel_descriptor(&one("k".into(), String::new())).is_ok());
        assert!(
            validate_channel_descriptor(&one("k".into(), "v".repeat(MAX_TAG_VALUE_BYTES))).is_ok()
        );
        assert!(
            validate_channel_descriptor(&one("k".into(), "v".repeat(MAX_TAG_VALUE_BYTES + 1)))
                .is_err()
        );
    }

    #[test]
    fn string_value_bounds() {
        assert!(validate_points(&string_points("a".repeat(MAX_STRING_VALUE_BYTES), ts())).is_ok());
        assert!(
            validate_points(&string_points("a".repeat(MAX_STRING_VALUE_BYTES + 1), ts())).is_err()
        );
    }

    #[test]
    fn struct_value_bounds() {
        let make = |n: usize| {
            PointsType::StructPoints(StructPoints {
                points: vec![StructPoint {
                    timestamp: ts(),
                    json_string: "a".repeat(n),
                }],
            })
        };
        assert!(validate_points(&make(MAX_STRUCT_VALUE_BYTES)).is_ok());
        assert!(validate_points(&make(MAX_STRUCT_VALUE_BYTES + 1)).is_err());
    }

    #[test]
    fn array_bounds() {
        assert!(validate_points(&double_array(MAX_ARRAY_ELEMENTS)).is_ok());
        assert!(validate_points(&double_array(MAX_ARRAY_ELEMENTS + 1)).is_err());

        let strings = |n: usize| string_array(vec!["a".to_string(); n]);
        assert!(validate_points(&strings(MAX_ARRAY_ELEMENTS)).is_ok());
        assert!(validate_points(&strings(MAX_ARRAY_ELEMENTS + 1)).is_err());

        let long = |n: usize| string_array(vec!["a".repeat(n)]);
        assert!(validate_points(&long(MAX_STRING_ARRAY_ELEMENT_BYTES)).is_ok());
        assert!(validate_points(&long(MAX_STRING_ARRAY_ELEMENT_BYTES + 1)).is_err());
    }

    #[test]
    fn missing_timestamp_fails_for_all_types() {
        let all = [
            PointsType::DoublePoints(DoublePoints {
                points: vec![DoublePoint {
                    timestamp: None,
                    value: 1.0,
                }],
            }),
            PointsType::IntegerPoints(IntegerPoints {
                points: vec![IntegerPoint {
                    timestamp: None,
                    value: 1,
                }],
            }),
            PointsType::Uint64Points(Uint64Points {
                points: vec![Uint64Point {
                    timestamp: None,
                    value: 1,
                }],
            }),
            string_points("a".into(), None),
            PointsType::StructPoints(StructPoints {
                points: vec![StructPoint {
                    timestamp: None,
                    json_string: "{}".into(),
                }],
            }),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::DoubleArrayPoints(DoubleArrayPoints {
                    points: vec![DoubleArrayPoint {
                        timestamp: None,
                        value: vec![],
                    }],
                })),
            }),
            PointsType::ArrayPoints(ArrayPoints {
                array_type: Some(ArrayType::StringArrayPoints(StringArrayPoints {
                    points: vec![StringArrayPoint {
                        timestamp: None,
                        value: vec![],
                    }],
                })),
            }),
        ];
        for p in &all {
            assert_eq!(
                validate_points(p).unwrap_err(),
                "v2 streaming requires a timestamp on every point"
            );
        }
    }

    #[test]
    fn valid_points_and_channel_types_for_all_types() {
        let cases = [
            (
                PointsType::DoublePoints(DoublePoints {
                    points: vec![DoublePoint {
                        timestamp: ts(),
                        value: 1.0,
                    }],
                }),
                ChannelType::Double,
            ),
            (string_points("a".into(), ts()), ChannelType::String),
            (
                PointsType::IntegerPoints(IntegerPoints {
                    points: vec![IntegerPoint {
                        timestamp: ts(),
                        value: 1,
                    }],
                }),
                ChannelType::Int64,
            ),
            (
                PointsType::Uint64Points(Uint64Points {
                    points: vec![Uint64Point {
                        timestamp: ts(),
                        value: 1,
                    }],
                }),
                ChannelType::Uint64,
            ),
            (double_array(3), ChannelType::DoubleArray),
            (string_array(vec!["a".into()]), ChannelType::StringArray),
            (
                PointsType::StructPoints(StructPoints {
                    points: vec![StructPoint {
                        timestamp: ts(),
                        json_string: "{}".into(),
                    }],
                }),
                ChannelType::Struct,
            ),
        ];
        for (points, ty) in &cases {
            assert!(validate_points(points).is_ok());
            assert_eq!(channel_type_of(points), Some(*ty));
            assert!(estimate_points_encoded_bytes(points) > 0);
        }
        let none = PointsType::ArrayPoints(ArrayPoints { array_type: None });
        assert_eq!(channel_type_of(&none), None);
        assert!(validate_points(&none).is_ok());
    }

    #[test]
    fn estimates() {
        let empty = PointsType::DoublePoints(DoublePoints { points: vec![] });
        assert_eq!(estimate_points_encoded_bytes(&empty), 0);

        let doubles = PointsType::DoublePoints(DoublePoints {
            points: vec![
                DoublePoint {
                    timestamp: ts(),
                    value: 1.0,
                };
                10
            ],
        });
        assert_eq!(
            estimate_points_encoded_bytes(&doubles),
            10 * 22 + COLUMN_OVERHEAD
        );
        assert_eq!(
            estimate_points_encoded_bytes(&string_points("abcd".into(), ts())),
            14 + 3 + 4 + COLUMN_OVERHEAD
        );
        assert_eq!(
            estimate_points_encoded_bytes(&double_array(2)),
            14 + 3 + 16 + COLUMN_OVERHEAD
        );
        assert_eq!(
            estimate_points_encoded_bytes(&string_array(vec!["ab".into(), "c".into()])),
            14 + 3 + (3 + 2) + (3 + 1) + COLUMN_OVERHEAD
        );
    }
}
