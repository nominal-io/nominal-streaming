use std::time::Duration;

/// Proto `buf.validate` and server-enforced limits for channel-writer v2 `WriteStream`.
///
/// Verified against `scout` HEAD (`nominal_channel_writer.proto`, `SchemaRegistryConfiguration`,
/// and `apps/channel-writer/.../App.java`).
pub(crate) const MAX_SCHEMAS_PER_STREAM: usize = 1_000;
pub(crate) const MAX_SCHEMA_BYTES_PER_STREAM: usize = 8 * 1024 * 1024;
pub(crate) const MAX_SCHEMAS_PER_DECLARATION: usize = 100;
pub(crate) const MAX_POINTS_PER_COLUMN: usize = 50_000;
pub(crate) const MAX_CHANNELS_PER_CHUNK: usize = 10_000;
/// Safe upper bound for configured chunk targets, leaving headroom below the 50 MiB server cap.
pub(crate) const MAX_SAFE_CHUNK_BYTES: usize = 48 * 1024 * 1024;

pub(crate) const MAX_DATASET_RID_BYTES: usize = 256;
pub(crate) const MAX_CHANNEL_NAME_CHARS: usize = 512;
pub(crate) const MAX_TAG_PAIRS: usize = 64;
pub(crate) const MAX_TAG_KEY_BYTES: usize = 256;
pub(crate) const MAX_TAG_VALUE_BYTES: usize = 4_096;
pub(crate) const MAX_STRING_VALUE_BYTES: usize = 65_536;
pub(crate) const MAX_STRUCT_VALUE_BYTES: usize = 65_536;
pub(crate) const MAX_ARRAY_ELEMENTS: usize = 999;
pub(crate) const MAX_STRING_ARRAY_ELEMENT_BYTES: usize = 256;

/// Transport used by [`NominalDatasetStream`](crate::stream::NominalDatasetStream) when streaming
/// to Nominal Core.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamTransport {
    /// Existing v1 Conjure HTTP POST path (`/storage/writer/v1/nominal/{rid}`).
    #[default]
    V1Http,
    /// Channel-writer v2 bidirectional gRPC `WriteStream` API.
    V2Grpc,
}

/// Per-message gRPC compression codec for the channel-writer v2 `WriteStream` transport.
///
/// Channel-writer's native gRPC server accepts uncompressed (`None`), `Gzip`, and `Zstd`
/// (`grpc-encoding: zstd`, scout#28646) messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum V2Compression {
    /// Send uncompressed protobuf messages over gRPC.
    #[default]
    None,
    /// Compress each gRPC message with gzip (`grpc-encoding: gzip`).
    Gzip,
    /// Compress each gRPC message with zstd (`grpc-encoding: zstd`).
    Zstd,
}

/// Configuration for the channel-writer v2 gRPC `WriteStream` transport (Pass 1).
///
/// Marked `#[non_exhaustive]` so new options can be added without a breaking change.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct V2StreamOpts {
    /// Fixed number of concurrent bidirectional gRPC streams in this stream's pool (`K`).
    ///
    /// Keep modest: every open stream counts as one in-flight request on channel-writer for its
    /// entire lifetime. Defaults to `4`.
    pub pool_size: usize,
    /// Maximum unacknowledged messages in flight per stream (`W`). Defaults to `4`.
    pub max_in_flight_per_stream: usize,
    /// Target maximum uncompressed encoded protobuf size per `WriteStreamRequest` (`S`), in bytes.
    ///
    /// Must be greater than zero and at most 48 MiB (below the 50 MiB server cap). Defaults to
    /// 4 MiB.
    pub max_chunk_bytes: usize,
    /// Global in-memory byte budget covering buffered, in-flight, and unacknowledged data.
    ///
    /// When full, `push()` / `enqueue()` blocks until acknowledgments free budget. Defaults to
    /// 64 MiB.
    pub global_byte_budget: usize,
    /// Maximum time the head of a stream's unacknowledged FIFO may wait without an acknowledgment
    /// before the stream is treated as dead, cancelled, and reconnected with replay.
    ///
    /// Defaults to 30 seconds.
    pub liveness_timeout: Duration,
    /// Initial backoff delay before reconnecting after a transport or auth failure.
    ///
    /// Clean lifetime expiry (`RESOURCE_EXHAUSTED`) and server drain (`UNAVAILABLE`) reconnect
    /// immediately without backoff on the first attempt. Defaults to 100 ms.
    pub initial_reconnect_backoff: Duration,
    /// Maximum capped exponential backoff delay between reconnect attempts. Defaults to 10 seconds.
    pub max_reconnect_backoff: Duration,
    /// Per-message gRPC compression setting. Defaults to [`V2Compression::None`].
    pub compression: V2Compression,
}

impl Default for V2StreamOpts {
    fn default() -> Self {
        Self {
            pool_size: 4,
            max_in_flight_per_stream: 4,
            max_chunk_bytes: 4 * 1024 * 1024,
            global_byte_budget: 64 * 1024 * 1024,
            liveness_timeout: Duration::from_secs(30),
            initial_reconnect_backoff: Duration::from_millis(100),
            max_reconnect_backoff: Duration::from_secs(10),
            compression: V2Compression::None,
        }
    }
}

impl V2StreamOpts {
    pub fn with_pool_size(mut self, pool_size: usize) -> Self {
        self.pool_size = pool_size;
        self
    }

    pub fn with_max_in_flight_per_stream(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight_per_stream = max_in_flight;
        self
    }

    pub fn with_max_chunk_bytes(mut self, max_chunk_bytes: usize) -> Self {
        self.max_chunk_bytes = max_chunk_bytes;
        self
    }

    pub fn with_global_byte_budget(mut self, global_byte_budget: usize) -> Self {
        self.global_byte_budget = global_byte_budget;
        self
    }

    pub fn with_liveness_timeout(mut self, liveness_timeout: Duration) -> Self {
        self.liveness_timeout = liveness_timeout;
        self
    }

    pub fn with_initial_reconnect_backoff(mut self, backoff: Duration) -> Self {
        self.initial_reconnect_backoff = backoff;
        self
    }

    pub fn with_max_reconnect_backoff(mut self, backoff: Duration) -> Self {
        self.max_reconnect_backoff = backoff;
        self
    }

    pub fn with_compression(mut self, compression: V2Compression) -> Self {
        self.compression = compression;
        self
    }

    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if self.pool_size == 0 {
            return Err("v2 pool_size must be greater than zero");
        }
        if self.max_in_flight_per_stream == 0 {
            return Err("v2 max_in_flight_per_stream must be greater than zero");
        }
        if self.max_chunk_bytes == 0 || self.max_chunk_bytes > MAX_SAFE_CHUNK_BYTES {
            return Err("v2 max_chunk_bytes must be between 1 byte and 48 MiB");
        }
        if self.global_byte_budget < self.max_chunk_bytes {
            return Err("v2 global_byte_budget must be at least max_chunk_bytes");
        }
        if self.liveness_timeout.is_zero() {
            return Err("v2 liveness_timeout must be greater than zero");
        }
        if self.initial_reconnect_backoff.is_zero() {
            return Err("v2 initial_reconnect_backoff must be greater than zero");
        }
        if self.max_reconnect_backoff < self.initial_reconnect_backoff {
            return Err("v2 max_reconnect_backoff must be >= initial_reconnect_backoff");
        }
        Ok(())
    }
}
