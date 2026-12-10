//! Vendored subset of nominal-api-proto 0.1379.0: nominal.direct_channel_writer.v2
//! (writeNominalColumnarBatches wire types) plus nominal.types.time.Timestamp.
//! Field tags copied verbatim from the published crate.

pub mod time {
    #[derive(Clone, Copy, PartialEq, ::prost::Message)]
    pub struct Timestamp {
        #[prost(int64, optional, tag = "1")]
        pub seconds: ::core::option::Option<i64>,
        #[prost(int64, optional, tag = "2")]
        pub nanos: ::core::option::Option<i64>,
    }
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ArrayPoints {
    #[prost(oneof = "array_points::ArrayType", tags = "1, 2")]
    pub array_type: ::core::option::Option<array_points::ArrayType>,
}
/// Nested message and enum types in `ArrayPoints`.
pub mod array_points {
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum ArrayType {
        #[prost(message, tag = "1")]
        DoubleArrayPoints(super::DoubleArrayPoints),
        #[prost(message, tag = "2")]
        StringArrayPoints(super::StringArrayPoints),
    }
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StringArrayPoints {
    #[prost(message, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<StringArrayPoint>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StringArrayPoint {
    #[prost(string, repeated, tag = "2")]
    pub value: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DoubleArrayPoints {
    #[prost(message, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<DoubleArrayPoint>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DoubleArrayPoint {
    #[prost(double, repeated, tag = "2")]
    pub value: ::prost::alloc::vec::Vec<f64>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct LogPoints {
    #[prost(message, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<LogPoint>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct LogPoint {
    #[prost(message, optional, tag = "2")]
    pub value: ::core::option::Option<LogValue>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StructPoints {
    #[prost(string, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct LogValue {
    #[prost(string, tag = "1")]
    pub message: ::prost::alloc::string::String,
    #[prost(map = "string, string", tag = "2")]
    pub args:
        ::std::collections::HashMap<::prost::alloc::string::String, ::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct StringPoints {
    #[prost(string, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DoublePoints {
    #[prost(double, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<f64>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct IntPoints {
    #[prost(int64, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<i64>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Uint64Points {
    #[prost(uint64, repeated, tag = "1")]
    pub points: ::prost::alloc::vec::Vec<u64>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Points {
    #[prost(message, repeated, tag = "1")]
    pub timestamps: ::prost::alloc::vec::Vec<time::Timestamp>,
    #[prost(oneof = "points::Points", tags = "2, 3, 4, 5, 6, 7, 8")]
    pub points: ::core::option::Option<points::Points>,
}
/// Nested message and enum types in `Points`.
pub mod points {
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Points {
        #[prost(message, tag = "2")]
        DoublePoints(super::DoublePoints),
        #[prost(message, tag = "3")]
        StringPoints(super::StringPoints),
        #[prost(message, tag = "4")]
        LogPoints(super::LogPoints),
        #[prost(message, tag = "5")]
        IntPoints(super::IntPoints),
        #[prost(message, tag = "6")]
        ArrayPoints(super::ArrayPoints),
        #[prost(message, tag = "7")]
        StructPoints(super::StructPoints),
        #[prost(message, tag = "8")]
        Uint64Points(super::Uint64Points),
    }
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct RecordsBatch {
    #[prost(string, tag = "1")]
    pub channel: ::prost::alloc::string::String,
    /// A `BTreeMap`, unlike the published crate's `HashMap`, so batches that
    /// share a tag set encode it to identical bytes and compress against
    /// each other. The wire format is the same.
    #[prost(btree_map = "string, string", tag = "2")]
    pub tags: ::prost::alloc::collections::BTreeMap<
        ::prost::alloc::string::String,
        ::prost::alloc::string::String,
    >,
    #[prost(message, optional, tag = "3")]
    pub points: ::core::option::Option<Points>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct WriteBatchesRequest {
    #[prost(message, repeated, tag = "1")]
    pub batches: ::prost::alloc::vec::Vec<RecordsBatch>,
    #[prost(string, tag = "2")]
    pub data_source_rid: ::prost::alloc::string::String,
}
