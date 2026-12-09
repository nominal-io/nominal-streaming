//! Channel-writer v2 bidirectional gRPC `WriteStream` transport.
//!
//! This module implements the async core described in the v2 streaming RFC:
//! - Direct columnar accumulation (`ChannelData` / `PointData`), bypassing v1 `WriteRequestNominal`
//! - Chunks encoded once into `Bytes` and written by a custom tonic codec, so replays never
//!   re-encode or deep-clone a chunk
//! - Fixed stream pool (`K` streams) sharing one HTTP/2 tonic `Channel` with platform TLS
//! - Single-owner tokio task per stream (no shared locks between send and receive halves)
//! - Schema key (`channel + tags + type`, no unit) pinned to the least-loaded stream when first
//!   seen, enforcing the 1,000-schema / 8 MiB per-stream budget at `push()` / `enqueue()` time
//! - Client-side `buf.validate` pre-validation and prost `encoded_len()` chunk byte capping
//! - Global in-memory byte budget with blocking backpressure and RAII permit accounting
//! - Pipelined unacknowledged FIFO, declare-before-use with one-at-a-time isolation of failed
//!   declarations and permanent refusal, head-drop containment on stream-ending
//!   `INVALID_ARGUMENT` / oversized `RESOURCE_EXHAUSTED`, bounded retries of transient
//!   rejections and auth failures, and reconnect + replay with jittered backoff
//! - A close deadline after which outstanding points are written to the optional Avro file
//!   fallback (or counted as dropped)

mod budget;
mod chunk_builder;
mod config;
mod error;
mod fallback;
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
use tokio::sync::Notify;
use tracing::debug;

use self::budget::ByteBudget;
use self::chunk_builder::StreamBuffer;
use self::error::notify_listener;
use self::metrics::PointLoss;
use self::metrics::V2StreamMetrics;
use self::schema::AdmissionError;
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
use crate::consumer::AvroFileConsumer;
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

/// Counts down outstanding parties (stream tasks, or a flush's per-stream tickets) and wakes
/// both blocking and async waiters once all are done.
struct CompletionLatch {
    remaining: Mutex<usize>,
    condvar: Condvar,
    notify: Notify,
}

impl CompletionLatch {
    fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            remaining: Mutex::new(count),
            condvar: Condvar::new(),
            notify: Notify::new(),
        })
    }

    fn done_one(&self) {
        let mut remaining = self.remaining.lock();
        *remaining = remaining.saturating_sub(1);
        if *remaining == 0 {
            self.condvar.notify_all();
            drop(remaining);
            self.notify.notify_waiters();
        }
    }

    fn is_done(&self) -> bool {
        *self.remaining.lock() == 0
    }

    /// Blocks until done or until `timeout` elapses (`None` waits forever). Returns whether done.
    fn wait_blocking(&self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.map(|timeout| std::time::Instant::now() + timeout);
        let wait = || {
            let mut remaining = self.remaining.lock();
            while *remaining > 0 {
                match deadline {
                    Some(deadline) => {
                        if self
                            .condvar
                            .wait_until(&mut remaining, deadline)
                            .timed_out()
                        {
                            return *remaining == 0;
                        }
                    }
                    None => self.condvar.wait(&mut remaining),
                }
            }
            true
        };

        if let Ok(handle) = Handle::try_current() {
            if handle.runtime_flavor() == RuntimeFlavor::MultiThread {
                return tokio::task::block_in_place(wait);
            }
        }
        wait()
    }

    /// Waits until done.
    async fn wait_async(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            // Register before checking so a `done_one` in between is not missed.
            notified.as_mut().enable();
            if self.is_done() {
                return;
            }
            notified.await;
        }
    }
}

/// Counts one party of a [`CompletionLatch`] as done when dropped, so a stream task that exits
/// or is dropped by a shut-down runtime can never strand a waiter.
pub(crate) struct DoneOnDrop(Arc<CompletionLatch>);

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
    budgets: Vec<Arc<ByteBudget>>,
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
        fallback: Option<AvroFileConsumer>,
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
            fallback,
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
        fallback: Option<AvroFileConsumer>,
    ) -> Result<Self, String> {
        opts.validate().map_err(str::to_string)?;
        let dataset_rid_str = dataset_rid.as_str();
        validate_dataset_rid(dataset_rid_str)?;

        let client = GrpcWriteStreamClient::new(channel, token, agent, opts.compression)?;
        let registry = PoolSchemaRegistry::new(dataset_rid_str.to_string(), opts.pool_size);
        let metrics = V2StreamMetrics::new();
        let completion = CompletionLatch::new(opts.pool_size);

        // Split the total memory budget evenly across streams so one stalled stream can never
        // starve healthy sibling streams.
        let base_budget = (opts.global_byte_budget / opts.pool_size).max(1);
        let extra_bytes = if opts.global_byte_budget >= opts.pool_size {
            opts.global_byte_budget % opts.pool_size
        } else {
            0
        };

        let mut buffers = Vec::with_capacity(opts.pool_size);
        let mut controls = Vec::with_capacity(opts.pool_size);
        let mut budgets = Vec::with_capacity(opts.pool_size);

        for stream_index in 0..opts.pool_size {
            let budget = ByteBudget::new(base_budget + usize::from(stream_index < extra_bytes));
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
                fallback: fallback.clone(),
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
            budgets.push(budget);
        }

        Ok(Self {
            registry,
            buffers,
            controls,
            budgets,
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
            Err(AdmissionError::BudgetExceeded(reason)) => {
                self.report_client_error(
                    V2StreamErrorKind::SchemaBudgetExceeded,
                    reason,
                    channel_descriptor,
                    count,
                );
                return;
            }
            Err(AdmissionError::Refused(reason)) => {
                // Fail fast: the schema is never declared again and holds no byte budget
                // (it still counts toward the per-stream schema limit).
                self.report_client_error(
                    V2StreamErrorKind::DeclarationRejected,
                    reason,
                    channel_descriptor,
                    count,
                );
                return;
            }
        };

        let estimated = estimate_points_encoded_bytes(&points).max(1);
        let permit = self.budgets[stream_index]
            .acquire_blocking_with_wake(estimated, || self.buffers[stream_index].wake());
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

    /// Asks every stream to flush, returning the latch that completes once all of them have
    /// resolved every point enqueued before this call.
    fn request_flush(&self) -> Arc<CompletionLatch> {
        let latch = CompletionLatch::new(self.controls.len());
        for (idx, control) in self.controls.iter().enumerate() {
            // A stream that already exited drops the returned ticket, counting itself done.
            let ticket = DoneOnDrop(Arc::clone(&latch));
            if control.send(StreamControl::Flush(ticket)).is_ok() {
                self.buffers[idx].wake();
            }
        }
        latch
    }

    /// Flushes all buffered points across every stream in the pool and waits, up to
    /// `close_timeout`, until every point enqueued prior to this call has been acknowledged,
    /// spilled to the file fallback, or rejected/dropped.
    pub(crate) async fn flush_async(&self) {
        self.flush_async_with_timeout(self.opts.close_timeout).await;
    }

    /// [`Self::flush_async`] with an explicit timeout. Returns `true` if the flush completed
    /// before `timeout`.
    pub(crate) async fn flush_async_with_timeout(&self, timeout: Duration) -> bool {
        let latch = self.request_flush();
        tokio::time::timeout(timeout, latch.wait_async())
            .await
            .is_ok()
    }

    /// Blocking variant of [`Self::flush_async`].
    pub(crate) fn flush_blocking(&self) {
        self.flush_blocking_with_timeout(self.opts.close_timeout);
    }

    /// Blocking variant of [`Self::flush_async_with_timeout`].
    pub(crate) fn flush_blocking_with_timeout(&self, timeout: Duration) -> bool {
        self.request_flush().wait_blocking(Some(timeout))
    }

    pub(crate) fn metrics_snapshot(&self) -> V2StreamMetricsSnapshot {
        let used_bytes: usize = self.budgets.iter().map(|b| b.used_bytes()).sum();
        self.metrics.snapshot(used_bytes)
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
        // Each stream enforces `close_timeout` itself: past it, whatever is still outstanding is
        // spilled to the file fallback (or dropped) and the stream exits promptly.
        self.completion.wait_blocking(None);
    }

    fn report_client_error(
        &self,
        kind: V2StreamErrorKind,
        message: String,
        channel: &ChannelDescriptor,
        points: usize,
    ) {
        self.metrics
            .record_points_lost(PointLoss::ClientRejected, points);
        let err = V2StreamError::new(
            kind,
            message,
            None,
            vec![ChannelPointCount {
                channel: channel.clone(),
                points,
            }],
        );
        notify_listener(&*self.listener, &err);
    }
}

impl Drop for V2Backend {
    fn drop(&mut self) {
        self.shutdown();
    }
}
