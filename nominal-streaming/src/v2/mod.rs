//! Channel-writer v2 bidirectional gRPC `WriteStream` transport (Pass 1).
//!
//! This module implements the minimal async core described in the v2 streaming RFC:
//! - Direct columnar accumulation (`ChannelData` / `PointData`), bypassing v1 `WriteRequestNominal`
//! - Fixed stream pool (`K` streams) sharing one HTTP/2 tonic `Channel` with platform TLS
//! - Single-owner tokio task per stream (no shared locks between send and receive halves)
//! - Deterministic schema key (`channel + tags + type`, no unit) hashed across streams, enforcing
//!   the 1,000-schema / 8 MiB per-stream budget at `push()` / `enqueue()` time
//! - Client-side `buf.validate` pre-validation and prost `encoded_len()` chunk byte capping
//! - Global in-memory byte budget with blocking backpressure and RAII permit accounting
//! - Pipelined unacknowledged FIFO, declare-before-use, head-drop containment on stream-ending
//!   `INVALID_ARGUMENT` / oversized `RESOURCE_EXHAUSTED`, and reconnect + replay on stream end

mod budget;
mod chunk_builder;
mod config;
mod error;
mod metrics;
mod schema;
mod transport;
mod validate;
mod worker;

#[cfg(test)]
mod integration_tests;

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::runtime::Handle;
use tokio::runtime::RuntimeFlavor;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tracing::debug;

use self::budget::ByteBudget;
use self::chunk_builder::StreamBuffer;
use self::metrics::V2StreamMetrics;
use self::schema::PoolSchemaRegistry;
use self::transport::build_tonic_channel;
use self::transport::grpc_origin_from_api_url;
use self::transport::GrpcWriteStreamClient;
use self::validate::channel_type_of;
use self::validate::estimate_points_encoded_bytes;
use self::validate::validate_channel_descriptor;
use self::validate::validate_dataset_rid;
use self::validate::validate_points;
use self::worker::run_stream_owner;
use self::worker::StreamControl;
use self::worker::StreamOwnerContext;
use crate::client::ProductAgent;
use crate::listener::NominalStreamListener;
use crate::stream::batching::points_len;
use crate::types::ChannelDescriptor;
use crate::types::IntoPoints;

pub use self::config::StreamTransport;
pub use self::config::V2Compression;
pub use self::config::V2StreamOpts;
pub use self::error::ChannelPointCount;
pub use self::error::V2StreamError;
pub use self::error::V2StreamErrorKind;
pub use self::metrics::V2StreamMetricsSnapshot;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

struct CompletionLatch {
    remaining: Mutex<usize>,
    condvar: Condvar,
}

impl CompletionLatch {
    fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(count),
            condvar: Condvar::new(),
        })
    }

    fn done_one(&self) {
        let mut remaining = self.remaining.lock();
        *remaining = remaining.saturating_sub(1);
        if *remaining == 0 {
            self.condvar.notify_all();
        }
    }

    fn wait_blocking(&self) {
        let wait = || {
            let mut remaining = self.remaining.lock();
            while *remaining > 0 {
                self.condvar.wait(&mut remaining);
            }
        };

        if let Ok(handle) = Handle::try_current() {
            if handle.runtime_flavor() == RuntimeFlavor::MultiThread {
                tokio::task::block_in_place(wait);
                return;
            }
        }
        wait();
    }
}

struct DoneOnDrop(Arc<CompletionLatch>);

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        self.0.done_one();
    }
}

/// Active v2 gRPC `WriteStream` backend owned by a
/// [`NominalDatasetStream`](crate::stream::NominalDatasetStream).
pub(crate) struct V2Backend {
    registry: Arc<PoolSchemaRegistry>,
    buffers: Vec<Arc<StreamBuffer>>,
    controls: Vec<mpsc::UnboundedSender<StreamControl>>,
    budget: Arc<ByteBudget>,
    metrics: Arc<V2StreamMetrics>,
    listener: Arc<dyn NominalStreamListener>,
    opts: V2StreamOpts,
    max_points_per_record: usize,
    shutting_down: AtomicBool,
    completion: Arc<CompletionLatch>,
}

impl V2Backend {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        base_api_url: &str,
        token: &BearerToken,
        dataset_rid: &ResourceIdentifier,
        agent: &ProductAgent,
        handle: Handle,
        opts: V2StreamOpts,
        max_points_per_record: usize,
        max_request_delay: Duration,
        listener: Arc<dyn NominalStreamListener>,
    ) -> Result<Self, String> {
        let origin = grpc_origin_from_api_url(base_api_url)?;
        // `connect_with_connector_lazy` spawns tonic's connection driver on the ambient Tokio
        // runtime, so enter `handle` to support sync Rust and Python callers outside the runtime.
        let channel = {
            let _guard = handle.enter();
            build_tonic_channel(origin, CONNECT_TIMEOUT)?
        };
        Self::from_channel(
            channel,
            token,
            dataset_rid,
            agent,
            handle,
            opts,
            max_points_per_record,
            max_request_delay,
            listener,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_channel(
        channel: tonic::transport::Channel,
        token: &BearerToken,
        dataset_rid: &ResourceIdentifier,
        agent: &ProductAgent,
        handle: Handle,
        opts: V2StreamOpts,
        max_points_per_record: usize,
        max_request_delay: Duration,
        listener: Arc<dyn NominalStreamListener>,
    ) -> Result<Self, String> {
        opts.validate().map_err(str::to_string)?;
        let dataset_rid_str = dataset_rid.as_str();
        validate_dataset_rid(dataset_rid_str)?;

        let client = GrpcWriteStreamClient::new(channel, token, agent, opts.compression)?;
        let registry = PoolSchemaRegistry::new(dataset_rid_str.to_string(), opts.pool_size);
        let budget = ByteBudget::new(opts.global_byte_budget);
        let metrics = V2StreamMetrics::new();
        let completion = CompletionLatch::new(opts.pool_size);

        let mut buffers = Vec::with_capacity(opts.pool_size);
        let mut controls = Vec::with_capacity(opts.pool_size);

        for stream_index in 0..opts.pool_size {
            let buffer = StreamBuffer::new();
            let (control_tx, control_rx) = mpsc::unbounded_channel();
            let ctx = StreamOwnerContext {
                stream_index,
                client: client.clone(),
                registry: Arc::clone(&registry),
                buffer: Arc::clone(&buffer),
                budget: Arc::clone(&budget),
                metrics: Arc::clone(&metrics),
                listener: Arc::clone(&listener),
                opts: opts.clone(),
                max_request_delay,
                control_rx,
            };
            // Construct the drop guard *before* `async move` so it is captured in the unpolled
            // future state and still fires if the runtime shuts down before the task's first poll.
            let done = DoneOnDrop(Arc::clone(&completion));
            handle.spawn(async move {
                let _done = done;
                run_stream_owner(ctx).await;
            });
            buffers.push(buffer);
            controls.push(control_tx);
        }

        Ok(Self {
            registry,
            buffers,
            controls,
            budget,
            metrics,
            listener,
            opts,
            max_points_per_record,
            shutting_down: AtomicBool::new(false),
            completion,
        })
    }

    pub(crate) fn enqueue(
        &self,
        channel_descriptor: &ChannelDescriptor,
        new_points: impl IntoPoints,
    ) {
        let points = new_points.into_points();
        let count = points_len(&points);
        if count == 0 {
            return;
        }

        if let Err(reason) = validate_channel_descriptor(channel_descriptor) {
            self.report_client_error(
                V2StreamErrorKind::ClientValidation,
                reason,
                channel_descriptor,
                count,
            );
            return;
        }

        let Some(channel_type) = channel_type_of(&points) else {
            self.report_client_error(
                V2StreamErrorKind::ClientValidation,
                "points array type is unset".to_string(),
                channel_descriptor,
                count,
            );
            return;
        };

        if let Err(reason) = validate_points(&points) {
            self.report_client_error(
                V2StreamErrorKind::ClientValidation,
                reason,
                channel_descriptor,
                count,
            );
            return;
        }

        let (schema_id, stream_index) = match self
            .registry
            .get_or_register(channel_descriptor, channel_type)
        {
            Ok(pair) => pair,
            Err(reason) => {
                self.report_client_error(
                    V2StreamErrorKind::SchemaBudgetExceeded,
                    reason,
                    channel_descriptor,
                    count,
                );
                return;
            }
        };

        let estimated = estimate_points_encoded_bytes(&points).max(1);
        let permit = self.budget.acquire_blocking(estimated);
        self.buffers[stream_index].push(
            schema_id,
            points,
            permit,
            self.max_points_per_record,
            self.opts.max_chunk_bytes,
        );
    }

    pub(crate) fn enqueue_many(&self, entries: Vec<(ChannelDescriptor, PointsType)>) {
        for (channel_descriptor, points) in entries {
            self.enqueue(&channel_descriptor, points);
        }
    }

    /// Flushes all buffered points across every stream in the pool and waits until every point
    /// enqueued prior to this call has been acknowledged (or permanently rejected/dropped).
    pub(crate) async fn flush_async(&self) {
        let mut receivers = Vec::with_capacity(self.controls.len());
        for (idx, control) in self.controls.iter().enumerate() {
            let (tx, rx) = oneshot::channel();
            if control.send(StreamControl::Flush(tx)).is_ok() {
                self.buffers[idx].wake();
                receivers.push(rx);
            }
        }
        for rx in receivers {
            let _ = rx.await;
        }
    }

    /// Blocking variant of [`Self::flush_async`].
    pub(crate) fn flush_blocking(&self) {
        let mut receivers = Vec::with_capacity(self.controls.len());
        for (idx, control) in self.controls.iter().enumerate() {
            let (tx, rx) = oneshot::channel();
            if control.send(StreamControl::Flush(tx)).is_ok() {
                self.buffers[idx].wake();
                receivers.push(rx);
            }
        }
        if receivers.is_empty() {
            return;
        }
        let wait = move || {
            let _ = futures::executor::block_on(futures::future::join_all(receivers));
        };
        if let Ok(handle) = Handle::try_current() {
            if handle.runtime_flavor() == RuntimeFlavor::MultiThread {
                tokio::task::block_in_place(wait);
                return;
            }
        }
        wait();
    }

    pub(crate) fn metrics_snapshot(&self) -> V2StreamMetricsSnapshot {
        self.metrics.snapshot(self.budget.used_bytes())
    }

    pub(crate) fn shutdown(&self) {
        if self.shutting_down.swap(true, Ordering::AcqRel) {
            return;
        }
        debug!(
            "starting shutdown for v2 stream pool ({} streams)",
            self.controls.len()
        );
        for (idx, control) in self.controls.iter().enumerate() {
            let _ = control.send(StreamControl::Shutdown);
            self.buffers[idx].wake();
        }
        self.completion.wait_blocking();
    }

    fn report_client_error(
        &self,
        kind: V2StreamErrorKind,
        message: String,
        channel: &ChannelDescriptor,
        points: usize,
    ) {
        self.metrics.record_client_validation_rejected(points);
        let err = V2StreamError::new(
            kind,
            message,
            None,
            vec![ChannelPointCount {
                channel: channel.clone(),
                points,
            }],
        );
        self.listener.on_v2_error(&err);
    }
}

impl Drop for V2Backend {
    fn drop(&mut self) {
        self.shutdown();
    }
}
