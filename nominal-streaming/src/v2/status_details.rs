//! Structured details channel-writer attaches to v2 `WriteStream` errors.
//!
//! A `google.rpc.Status` may carry an `ErrorInfo` (a stable reason plus metadata), a `RetryInfo`
//! (how long to wait) and a `BadRequest` (one field violation per bad entry, addressed by a path
//! from `WriteStreamRequest`). Clients switch on these, never on the message text. Servers that
//! predate the enriched contract send none of them, so every field here is optional.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::time::Duration;

use nominal_api::tonic::google::protobuf::Any;
use nominal_api::tonic::google::rpc::Status as RpcStatus;
use prost::Message;

const ERROR_INFO_TYPE_URL: &str = "type.googleapis.com/google.rpc.ErrorInfo";
const RETRY_INFO_TYPE_URL: &str = "type.googleapis.com/google.rpc.RetryInfo";
const BAD_REQUEST_TYPE_URL: &str = "type.googleapis.com/google.rpc.BadRequest";

const CHANNEL_WRITER_DOMAIN: &str = "nominal.channel_writer.v2";
const CHANNEL_WRITER_REASON_PREFIX: &str = "NOMINAL_CHANNEL_WRITER_ERROR_";

/// `ErrorInfo.metadata` key naming which limit a `THROTTLED` error hit.
const LIMIT_METADATA_KEY: &str = "limit";

/// `SCHEMA_LIMIT_EXCEEDED` metadata: the stream's schema byte budget.
pub(crate) const MAX_SCHEMA_BYTES_METADATA_KEY: &str = "maxSchemaBytes";
/// `SCHEMA_LIMIT_EXCEEDED` metadata: schema bytes the stream already holds.
pub(crate) const SCHEMA_BYTES_METADATA_KEY: &str = "schemaBytes";

/// `FieldViolation.reason` suffix for a column whose schema the call has not declared.
const SCHEMA_NOT_DECLARED_REASON: &str = "SCHEMA_NOT_DECLARED";

#[derive(Clone, PartialEq, Message)]
struct ErrorInfoProto {
    #[prost(string, tag = "1")]
    reason: String,
    #[prost(string, tag = "2")]
    domain: String,
    #[prost(map = "string, string", tag = "3")]
    metadata: HashMap<String, String>,
}

#[derive(Clone, PartialEq, Message)]
struct DurationProto {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

#[derive(Clone, PartialEq, Message)]
struct RetryInfoProto {
    #[prost(message, optional, tag = "1")]
    retry_delay: Option<DurationProto>,
}

#[derive(Clone, PartialEq, Message)]
struct FieldViolationProto {
    #[prost(string, tag = "1")]
    field: String,
    #[prost(string, tag = "2")]
    description: String,
    #[prost(string, tag = "3")]
    reason: String,
}

#[derive(Clone, PartialEq, Message)]
struct BadRequestProto {
    #[prost(message, repeated, tag = "1")]
    field_violations: Vec<FieldViolationProto>,
}

/// Channel-writer's stable error reasons that change what the client does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reason {
    Throttled,
    StreamLifetimeExpired,
    SchemaLimitExceeded,
    SchemaIdInUse,
    TokenExpired,
    TokenInvalid,
    DatasetAccessDenied,
    /// A reason this client does not act on, including shared Conjure-domain errors such as
    /// `InvalidTimestamp`.
    Other,
}

impl Reason {
    fn parse(info: &ErrorInfoProto) -> Self {
        if info.domain != CHANNEL_WRITER_DOMAIN {
            return Self::Other;
        }
        match info.reason.strip_prefix(CHANNEL_WRITER_REASON_PREFIX) {
            Some("THROTTLED") => Self::Throttled,
            Some("STREAM_LIFETIME_EXPIRED") => Self::StreamLifetimeExpired,
            Some("SCHEMA_LIMIT_EXCEEDED") => Self::SchemaLimitExceeded,
            Some("SCHEMA_ID_IN_USE") => Self::SchemaIdInUse,
            Some("TOKEN_EXPIRED") => Self::TokenExpired,
            Some("TOKEN_INVALID") => Self::TokenInvalid,
            Some("DATASET_ACCESS_DENIED") => Self::DatasetAccessDenied,
            _ => Self::Other,
        }
    }
}

/// The part of a request a `BadRequest` field violation points at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ViolationTarget {
    /// `declare_schemas.schemas[i]`.
    DeclaredSchema(usize),
    /// `chunk.channels[i]`: the whole column.
    ChunkChannel(usize),
    /// A single point `j` of column `i`, such as `chunk.channels[i].points.axes.time.timestamps[j]`.
    ChunkPoint { channel: usize, point: usize },
}

impl ViolationTarget {
    fn parse(field: &str) -> Option<Self> {
        if let Some(rest) = field.strip_prefix("declare_schemas.schemas[") {
            let (index, tail) = leading_index(rest)?;
            return tail.is_empty().then_some(Self::DeclaredSchema(index));
        }
        let rest = field.strip_prefix("chunk.channels[")?;
        let (channel, tail) = leading_index(rest)?;
        let Some(open) = tail.rfind('[') else {
            return Some(Self::ChunkChannel(channel));
        };
        let (point, end) = leading_index(&tail[open + 1..])?;
        end.is_empty()
            .then_some(Self::ChunkPoint { channel, point })
    }
}

/// Parses `"<digits>]<tail>"` into the index and the tail after `]`.
fn leading_index(text: &str) -> Option<(usize, &str)> {
    let close = text.find(']')?;
    let index = text[..close].parse().ok()?;
    Some((index, &text[close + 1..]))
}

/// Decoded details of one channel-writer error.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ErrorDetails {
    /// Present only when the server attached an `ErrorInfo`.
    pub reason: Option<Reason>,
    pub metadata: HashMap<String, String>,
    pub retry_delay: Option<Duration>,
    pub violations: Vec<ViolationTarget>,
    /// Columns the server rejected because the call never declared their schema.
    pub undeclared_channels: BTreeSet<usize>,
}

impl ErrorDetails {
    /// Details of a per-message `Rejected.status`.
    pub(crate) fn from_rpc_status(status: &RpcStatus) -> Self {
        let mut details = Self::default();
        for any in &status.details {
            details.absorb(any);
        }
        details
    }

    /// Details of the gRPC status that ended a stream, carried in `grpc-status-details-bin`.
    pub(crate) fn from_grpc_status(status: &tonic::Status) -> Self {
        RpcStatus::decode(status.details())
            .map(|rpc| Self::from_rpc_status(&rpc))
            .unwrap_or_default()
    }

    /// The `limit` a `THROTTLED` error names, such as `NEW_CHANNEL_CREATION`.
    pub(crate) fn limit(&self) -> Option<&str> {
        self.metadata.get(LIMIT_METADATA_KEY).map(String::as_str)
    }

    /// Indexes of the whole columns the violations name, ascending.
    pub(crate) fn chunk_channels(&self) -> BTreeSet<usize> {
        self.violations
            .iter()
            .filter_map(|target| match target {
                ViolationTarget::ChunkChannel(index) => Some(*index),
                ViolationTarget::DeclaredSchema(_) | ViolationTarget::ChunkPoint { .. } => None,
            })
            .collect()
    }

    /// Point indexes the violations name, per column.
    pub(crate) fn chunk_points(&self) -> BTreeMap<usize, BTreeSet<usize>> {
        let mut points: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
        for target in &self.violations {
            if let ViolationTarget::ChunkPoint { channel, point } = target {
                points.entry(*channel).or_default().insert(*point);
            }
        }
        points
    }

    fn absorb(&mut self, any: &Any) {
        match any.type_url.as_str() {
            ERROR_INFO_TYPE_URL => {
                if let Ok(info) = ErrorInfoProto::decode(any.value.as_slice()) {
                    self.reason = Some(Reason::parse(&info));
                    self.metadata = info.metadata;
                }
            }
            RETRY_INFO_TYPE_URL => {
                if let Ok(Some(delay)) =
                    RetryInfoProto::decode(any.value.as_slice()).map(|r| r.retry_delay)
                {
                    let seconds = u64::try_from(delay.seconds).unwrap_or(0);
                    let nanos = u32::try_from(delay.nanos).unwrap_or(0);
                    self.retry_delay = Some(Duration::new(seconds, nanos));
                }
            }
            BAD_REQUEST_TYPE_URL => {
                if let Ok(bad) = BadRequestProto::decode(any.value.as_slice()) {
                    for violation in &bad.field_violations {
                        let Some(target) = ViolationTarget::parse(&violation.field) else {
                            continue;
                        };
                        if let ViolationTarget::ChunkChannel(index) = target {
                            if violation.reason.ends_with(SCHEMA_NOT_DECLARED_REASON) {
                                self.undeclared_channels.insert(index);
                            }
                        }
                        self.violations.push(target);
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
fn any<M: Message>(type_url: &str, message: &M) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: message.encode_to_vec(),
    }
}

/// A channel-writer `ErrorInfo` for `reason` without its `NOMINAL_CHANNEL_WRITER_ERROR_` prefix.
#[cfg(test)]
pub(crate) fn error_info(reason: &str, metadata: &[(&str, &str)]) -> Any {
    any(
        ERROR_INFO_TYPE_URL,
        &ErrorInfoProto {
            reason: format!("{CHANNEL_WRITER_REASON_PREFIX}{reason}"),
            domain: CHANNEL_WRITER_DOMAIN.to_string(),
            metadata: metadata
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        },
    )
}

#[cfg(test)]
pub(crate) fn retry_info(delay: Duration) -> Any {
    any(
        RETRY_INFO_TYPE_URL,
        &RetryInfoProto {
            retry_delay: Some(DurationProto {
                seconds: i64::try_from(delay.as_secs()).unwrap_or(i64::MAX),
                nanos: i32::try_from(delay.subsec_nanos()).unwrap_or(0),
            }),
        },
    )
}

#[cfg(test)]
pub(crate) fn bad_request(fields: &[&str]) -> Any {
    let without_reasons: Vec<(&str, &str)> = fields.iter().map(|field| (*field, "")).collect();
    bad_request_with_reasons(&without_reasons)
}

#[cfg(test)]
pub(crate) fn bad_request_with_reasons(violations: &[(&str, &str)]) -> Any {
    any(
        BAD_REQUEST_TYPE_URL,
        &BadRequestProto {
            field_violations: violations
                .iter()
                .map(|(field, reason)| FieldViolationProto {
                    field: field.to_string(),
                    reason: reason.to_string(),
                    ..Default::default()
                })
                .collect(),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(details: Vec<Any>) -> RpcStatus {
        RpcStatus {
            code: tonic::Code::ResourceExhausted as i32,
            message: String::new(),
            details,
        }
    }

    #[test]
    fn decodes_throttle_reason_limit_and_retry_delay() {
        let retry = retry_info(Duration::from_millis(1_500));
        let details = ErrorDetails::from_rpc_status(&status(vec![
            error_info("THROTTLED", &[("limit", "NEW_CHANNEL_CREATION")]),
            retry,
        ]));
        assert_eq!(details.reason, Some(Reason::Throttled));
        assert_eq!(details.limit(), Some("NEW_CHANNEL_CREATION"));
        assert_eq!(details.retry_delay, Some(Duration::from_millis(1_500)));
    }

    #[test]
    fn reasons_from_other_domains_are_not_acted_on() {
        let conjure = any(
            ERROR_INFO_TYPE_URL,
            &ErrorInfoProto {
                reason: "InvalidTimestamp".to_string(),
                domain: "NominalChannelWriter".to_string(),
                metadata: HashMap::new(),
            },
        );
        let details = ErrorDetails::from_rpc_status(&status(vec![conjure]));
        assert_eq!(details.reason, Some(Reason::Other));
    }

    #[test]
    fn older_servers_send_no_details() {
        let details = ErrorDetails::from_grpc_status(&tonic::Status::resource_exhausted("x"));
        assert_eq!(details, ErrorDetails::default());
    }

    #[test]
    fn decodes_details_from_the_grpc_status_trailer() {
        let rpc = status(vec![error_info("STREAM_LIFETIME_EXPIRED", &[])]);
        let grpc = tonic::Status::with_details(
            tonic::Code::ResourceExhausted,
            "lifetime",
            rpc.encode_to_vec().into(),
        );
        assert_eq!(
            ErrorDetails::from_grpc_status(&grpc).reason,
            Some(Reason::StreamLifetimeExpired)
        );
    }

    #[test]
    fn parses_violation_paths_and_skips_unknown_ones() {
        let details = ErrorDetails::from_rpc_status(&status(vec![bad_request(&[
            "declare_schemas.schemas[3]",
            "chunk.channels[17]",
            "chunk.channels[2].points.axes.time.timestamps[40]",
            "chunk.channels[5].logs.timestamps.timestamps[0]",
            "chunk.channels[6].points.values.structs.values[9]",
            "chunk.channels[8].schema_id",
            "sequence_number",
            "chunk.channels[x]",
        ])]));
        assert_eq!(
            details.violations,
            vec![
                ViolationTarget::DeclaredSchema(3),
                ViolationTarget::ChunkChannel(17),
                ViolationTarget::ChunkPoint {
                    channel: 2,
                    point: 40
                },
                ViolationTarget::ChunkPoint {
                    channel: 5,
                    point: 0
                },
                ViolationTarget::ChunkPoint {
                    channel: 6,
                    point: 9
                },
                ViolationTarget::ChunkChannel(8),
            ]
        );
        assert_eq!(details.chunk_channels(), BTreeSet::from([8, 17]));
        assert_eq!(details.chunk_points()[&2], BTreeSet::from([40]));
    }

    #[test]
    fn marks_columns_rejected_for_an_undeclared_schema() {
        let details = ErrorDetails::from_rpc_status(&status(vec![bad_request_with_reasons(&[
            ("chunk.channels[0]", "CHANNEL_TYPE_MISMATCH"),
            ("chunk.channels[4]", "SCHEMA_NOT_DECLARED"),
        ])]));
        assert_eq!(details.chunk_channels(), BTreeSet::from([0, 4]));
        assert_eq!(details.undeclared_channels, BTreeSet::from([4]));
    }
}
