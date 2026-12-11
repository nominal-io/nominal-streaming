//! Channel-writer v2 bidirectional gRPC `WriteStream` transport.
//!
//! This module implements the async core described in the v2 streaming RFC:
//! - Direct columnar accumulation (`ChannelData` / `PointData`), bypassing v1 `WriteRequestNominal`
//! - Chunks encoded once into `Bytes` and written by a custom tonic codec, so replays never
//!   re-encode or deep-clone a chunk
//! - Fixed stream pool (`K` streams) sharing one HTTP/2 tonic `Channel` with platform TLS
//! - Single-owner tokio task per stream (no shared locks between send and receive halves)
//! - Schema key (`channel + tags + type`, no unit) pinned to the first stream with room when first
//!   seen, enforcing the per-stream schema count and 8 MiB budgets at `push()` / `enqueue()` time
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
mod status_details;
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

use self::budget::BudgetPermit;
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
use self::worker::StreamPeer;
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

/// Estimated encoded bytes per point used by [`V2Backend::has_capacity`]: an 8-byte timestamp
/// and 8-byte value plus protobuf framing for a numeric point.
const ESTIMATED_BYTES_PER_POINT: usize = 24;

/// Where one enqueued batch of points goes, decided before any budget is reserved.
enum Admission {
    /// No points to buffer.
    Empty,
    /// Rejected client-side; reported and dropped once the batch is taken.
    Rejected {
        kind: V2StreamErrorKind,
        reason: String,
        count: usize,
    },
    Accepted {
        schema_id: u32,
        stream_index: usize,
        estimated_bytes: usize,
    },
}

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
        tls_config: Option<rustls::ClientConfig>,
    ) -> Result<Self, String> {
        let origin = grpc_origin_from_api_url(base_api_url)?;
        // `connect_with_connector_lazy` spawns tonic's connection driver on the ambient Tokio
        // runtime, so enter `handle` to support sync Rust and Python callers outside the runtime.
        let channel = {
            let _guard = handle.enter();
            build_tonic_channel(origin, CONNECT_TIMEOUT, tls_config)?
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

        let metrics = V2StreamMetrics::new();
        let client = GrpcWriteStreamClient::new(
            channel,
            token,
            agent,
            opts.compression,
            metrics.wire_bytes_counter(),
        )?;
        let registry = PoolSchemaRegistry::new(
            dataset_rid_str.to_string(),
            opts.pool_size,
            opts.max_schemas_per_stream,
        );
        let completion = CompletionLatch::new(opts.pool_size);

        // Split the total memory budget evenly across streams so one stalled stream can never
        // starve healthy sibling streams.
        let base_budget = (opts.global_byte_budget / opts.pool_size).max(1);
        let extra_bytes = if opts.global_byte_budget >= opts.pool_size {
            opts.global_byte_budget % opts.pool_size
        } else {
            0
        };

        let budgets: Vec<Arc<ByteBudget>> = (0..opts.pool_size)
            .map(|stream_index| {
                ByteBudget::new(base_budget + usize::from(stream_index < extra_bytes))
            })
            .collect();
        let buffers: Vec<Arc<StreamBuffer>> =
            (0..opts.pool_size).map(|_| StreamBuffer::new()).collect();
        let peers: Arc<[StreamPeer]> = buffers
            .iter()
            .zip(&budgets)
            .map(|(buffer, budget)| StreamPeer {
                buffer: Arc::clone(buffer),
                budget: Arc::clone(budget),
            })
            .collect();
        let mut controls = Vec::with_capacity(opts.pool_size);

        for stream_index in 0..opts.pool_size {
            let (control_tx, control_rx) = mpsc::unbounded_channel();
            let ctx = StreamOwnerContext {
                stream_index,
                client: client.clone(),
                registry: Arc::clone(&registry),
                buffer: Arc::clone(&buffers[stream_index]),
                budget: Arc::clone(&budgets[stream_index]),
                peers: Arc::clone(&peers),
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
            controls.push(control_tx);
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

    /// Decides where `points` go without reserving budget or reporting anything, so a
    /// non-blocking caller that is turned away can retry the same batch later.
    fn admit(&self, channel_descriptor: &ChannelDescriptor, points: &PointsType) -> Admission {
        let count = points_len(points);
        if count == 0 {
            return Admission::Empty;
        }
        let reject = |kind, reason| Admission::Rejected {
            kind,
            reason,
            count,
        };

        if let Err(reason) = validate_channel_descriptor(channel_descriptor) {
            return reject(V2StreamErrorKind::ClientValidation, reason);
        }
        let Some(channel_type) = channel_type_of(points) else {
            return reject(
                V2StreamErrorKind::ClientValidation,
                "points array type is unset".to_string(),
            );
        };
        if let Err(reason) = validate_points(points) {
            return reject(V2StreamErrorKind::ClientValidation, reason);
        }

        match self
            .registry
            .get_or_register(channel_descriptor, channel_type)
        {
            Ok((schema_id, stream_index)) => Admission::Accepted {
                schema_id,
                stream_index,
                estimated_bytes: estimate_points_encoded_bytes(points).max(1),
            },
            Err(AdmissionError::BudgetExceeded(reason)) => {
                reject(V2StreamErrorKind::SchemaBudgetExceeded, reason)
            }
            // Fail fast: the schema is never declared again and holds no byte budget (it still
            // counts toward the per-stream schema limit).
            Err(AdmissionError::Refused(reason)) => {
                reject(V2StreamErrorKind::DeclarationRejected, reason)
            }
        }
    }

    fn push(&self, schema_id: u32, stream_index: usize, points: PointsType, permit: BudgetPermit) {
        self.buffers[stream_index].push(
            schema_id,
            points,
            permit,
            self.max_points_per_record,
            self.opts.max_chunk_bytes,
        );
    }

    pub(crate) fn enqueue(
        &self,
        channel_descriptor: &ChannelDescriptor,
        new_points: impl IntoPoints,
    ) {
        let points = new_points.into_points();
        match self.admit(channel_descriptor, &points) {
            Admission::Empty => {}
            Admission::Rejected {
                kind,
                reason,
                count,
            } => self.report_client_error(kind, reason, channel_descriptor, count),
            Admission::Accepted {
                schema_id,
                stream_index,
                estimated_bytes,
            } => {
                let permit = self.budgets[stream_index]
                    .acquire_blocking_with_wake(estimated_bytes, || {
                        self.buffers[stream_index].wake()
                    });
                self.push(schema_id, stream_index, points, permit);
            }
        }
    }

    pub(crate) fn enqueue_many(&self, entries: Vec<(ChannelDescriptor, PointsType)>) {
        for (channel_descriptor, points) in entries {
            self.enqueue(&channel_descriptor, points);
        }
    }

    /// Non-blocking [`Self::enqueue`]: hands `points` back when the target stream's byte budget
    /// is full (waking that stream so it flushes, or spills under stall pressure) or the stream
    /// is shutting down. Invalid points are reported and dropped exactly like `enqueue`, and
    /// count as handled so callers never retry them.
    pub(crate) fn try_enqueue(
        &self,
        channel_descriptor: &ChannelDescriptor,
        new_points: impl IntoPoints,
    ) -> Result<(), PointsType> {
        let points = new_points.into_points();
        if self.shutting_down.load(Ordering::Acquire) {
            return Err(points);
        }
        match self.admit(channel_descriptor, &points) {
            Admission::Empty => Ok(()),
            Admission::Rejected {
                kind,
                reason,
                count,
            } => {
                self.report_client_error(kind, reason, channel_descriptor, count);
                Ok(())
            }
            Admission::Accepted {
                schema_id,
                stream_index,
                estimated_bytes,
            } => match self.budgets[stream_index].try_acquire(estimated_bytes) {
                Some(permit) => {
                    self.push(schema_id, stream_index, points, permit);
                    Ok(())
                }
                None => {
                    self.buffers[stream_index].wake();
                    Err(points)
                }
            },
        }
    }

    /// Non-blocking [`Self::enqueue_many`] with all-or-nothing admission: either every entry is
    /// taken (drained from `entries`, keeping its capacity) and `true` returned, or no budget is
    /// kept, nothing is reported, `entries` is left untouched, and `false` is returned.
    pub(crate) fn try_enqueue_many(
        &self,
        entries: &mut Vec<(ChannelDescriptor, PointsType)>,
    ) -> bool {
        if self.shutting_down.load(Ordering::Acquire) {
            return false;
        }
        let admissions: Vec<Admission> = entries
            .iter()
            .map(|(channel_descriptor, points)| self.admit(channel_descriptor, points))
            .collect();

        let mut bytes_per_stream = vec![0usize; self.budgets.len()];
        for admission in &admissions {
            if let Admission::Accepted {
                stream_index,
                estimated_bytes,
                ..
            } = admission
            {
                bytes_per_stream[*stream_index] += estimated_bytes;
            }
        }

        // Reserve every target stream up front; any refusal drops the permits taken so far.
        let mut permits: Vec<Option<BudgetPermit>> = Vec::with_capacity(self.budgets.len());
        let mut full_streams = Vec::new();
        for (stream_index, &bytes) in bytes_per_stream.iter().enumerate() {
            if bytes == 0 {
                permits.push(None);
                continue;
            }
            match self.budgets[stream_index].try_acquire(bytes) {
                Some(permit) => permits.push(Some(permit)),
                None => {
                    permits.push(None);
                    full_streams.push(stream_index);
                }
            }
        }
        if !full_streams.is_empty() {
            drop(permits);
            for stream_index in full_streams {
                self.buffers[stream_index].wake();
            }
            return false;
        }

        for ((channel_descriptor, points), admission) in entries.drain(..).zip(admissions) {
            match admission {
                Admission::Empty => {}
                Admission::Rejected {
                    kind,
                    reason,
                    count,
                } => self.report_client_error(kind, reason, &channel_descriptor, count),
                Admission::Accepted {
                    schema_id,
                    stream_index,
                    estimated_bytes,
                } => {
                    let permit = permits[stream_index]
                        .as_mut()
                        .expect("a permit was reserved for every target stream")
                        .split_off(estimated_bytes);
                    self.push(schema_id, stream_index, points, permit);
                }
            }
        }
        true
    }

    /// Whether a batch of `point_count` points would currently be admitted by every stream's
    /// byte budget without blocking. The byte size is a conservative estimate
    /// ([`ESTIMATED_BYTES_PER_POINT`] per point); actual admission depends on the encoded size.
    pub(crate) fn has_capacity(&self, point_count: usize) -> bool {
        let bytes = point_count.saturating_mul(ESTIMATED_BYTES_PER_POINT);
        !self.shutting_down.load(Ordering::Acquire)
            && self.budgets.iter().all(|budget| budget.has_capacity(bytes))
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
