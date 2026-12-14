# Stream configuration

{.lead}
Stream options set where points go, how they're batched, which transport carries them, and when writes wait for the network. A stream logs the requests that fail, and sends what it has buffered when you close it.

## Stream options

Options go in a {rust:struct}`NominalStreamOpts` in Rust or a {py:class}`~nominal_streaming.PyNominalStreamOpts` in Python, which you pass to the stream when you create it:

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

```rust
use std::time::Duration;

use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;

// Load the API key and base URL that API Keys Setup saved
let config = nominal::Config::load()?;
let profile = config.get_profile("default").ok_or("no profile named default")?;
let token = BearerToken::new(profile.token())?;
let dataset = ResourceIdentifier::new("<ri.catalog.instance.dataset.identifier>")?;

let opts = NominalStreamOpts::default()
    .with_base_api_url(profile.base_url())
    .with_max_points_per_record(100_000)
    .with_max_request_delay(Duration::from_millis(250));

let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_options(opts)
    .with_file_fallback("fallback.avro")
    .build();
```
:::

:::{tab-item} Python
:sync: python

```python
from nominal.config import NominalConfig
from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts

# Load the API key and base URL that API Keys Setup saved
profile = NominalConfig.from_yaml().get_profile("default")

opts = PyNominalStreamOpts(
    base_api_url=profile.base_url,
    max_points_per_batch=100_000,
    max_request_delay_secs=0.25,
)
stream = NominalDatasetStream(auth_header=profile.token, opts=opts)

# ALTERNATE:
# Pass the options straight to create, with no PyNominalStreamOpts
stream = NominalDatasetStream.create(
    profile.token,
    profile.base_url,
    max_points_per_batch=100_000,
    max_request_delay_secs=0.25,
)
```
:::
::::

### Available Options

| Rust (`NominalStreamOpts`) | Python (`PyNominalStreamOpts`) | Default | Sets |
| --- | --- | --- | --- |
| {rust:method}`with_base_api_url <NominalStreamOpts::with_base_api_url>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.base_api_url` | `https://api.gov.nominal.io/api` | The base URL from [API Keys Setup](../api-keys-setup.md) |
| {rust:method}`with_max_points_per_record <NominalStreamOpts::with_max_points_per_record>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.max_points_per_batch` | 250,000 | The most points in one request |
| {rust:method}`with_max_request_delay <NominalStreamOpts::with_max_request_delay>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.max_request_delay_secs` | 100 ms | How long points wait for a fuller request before it's sent anyway |
| {rust:method}`with_max_buffered_requests <NominalStreamOpts::with_max_buffered_requests>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.max_buffered_requests` | 4 | How many requests can wait to be sent before writes wait too |
| {rust:method}`with_request_dispatcher_tasks <NominalStreamOpts::with_request_dispatcher_tasks>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.num_upload_workers` | 8 | How many requests are sent at once |
| | {py:attr}`~nominal_streaming.PyNominalStreamOpts.num_runtime_workers` | 8 | Threads the stream runs on; at least `num_upload_workers` |
| {rust:method}`with_track_metrics <NominalStreamOpts::with_track_metrics>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.track_metrics` | off | [Metric channels](#metrics) about the stream's latency |
| `with_transport` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.transport` | `v1-http` | [How points are sent to Nominal](#choose-the-transport) |
| `with_v2_opts` | | | [Options of the `v2-grpc` transport](#v2-grpc-options) |

The "Sets" column describes the default `v1-http` transport. With `v2-grpc`, `with_max_buffered_requests` and `with_request_dispatcher_tasks` have no effect, because the transport has no request queue; `with_max_points_per_record` and `with_max_request_delay` still bound how many points and how long they are buffered before being cut into a chunk.

### Batching and backpressure

The request size (`with_max_points_per_record`, or `max_points_per_batch` in Python) and the delay (`with_max_request_delay`, or `max_request_delay_secs`) set how points are [batched into requests](write.md#batching-and-backpressure).

The option `with_max_buffered_requests` (`max_buffered_requests` in Python) sets how many requests can wait to be sent before backpressure makes your writes wait too.

## Choose the transport

A stream that sends to Nominal uses one of two transports, set with `NominalStreamOpts::with_transport(StreamTransport::...)`:

| Transport | Status | How points are sent |
| --- | --- | --- |
| `V1Http` (`v1-http`) | Default | One HTTPS request per batch. Works anywhere HTTPS does. |
| `V2Grpc` (`v2-grpc`) | Experimental | Chunks of points on a fixed pool of long-lived gRPC streams, each chunk acknowledged by the server. |

The transport doesn't change how you [write points](write.md). Leave it at `v1-http` unless you have a reason to try `v2-grpc`.

### What `v2-grpc` does

`v2-grpc` sends on the channel-writer v2 `WriteStream` API:

- The stream has a fixed pool of `K` bidirectional gRPC `WriteStream` calls (4 by default). Nothing connects when the stream is built.
- Each channel (name, tags and type) is assigned to the first gRPC stream with room the first time it is seen, and stays there. Filling one stream before the next keeps channels seen together in the same chunks, which compress better. A stream holds at most 8 MiB of encoded schemas, plus at most `max_schemas_per_stream` schemas if you set it. A channel that fits on no stream is rejected and reported as `SchemaBudgetExceeded`.
- A channel's name, tags and type are declared on its stream as a schema before the first chunk that uses it. After that, its points refer to the schema by ID.
- Points are sent in chunks with timestamps and values stored as columns. Up to `max_in_flight_per_stream` chunks are pipelined per stream, in order.
- The server answers each chunk. When a call ends, or no answer arrives within `liveness_timeout`, the client reconnects with capped, jittered exponential backoff, declares the needed schemas again and sends the unanswered chunks again, in order. Delivery is therefore at-least-once.
- Memory is bounded by `global_byte_budget`, which covers buffered, in-flight and unacknowledged data.

### v2-grpc options

Set them with `NominalStreamOpts::with_v2_opts(V2StreamOpts::default().with_...)`. `try_build` returns `StreamBuildError::Invalid` for an out-of-range value.

| `V2StreamOpts` field / method | Default | Sets |
| --- | --- | --- |
| `pool_size` / `with_pool_size` | 4 (`>= 1`) | `K`, the number of gRPC streams. Each open stream counts as one in-flight request on the server for its lifetime, so keep it modest. |
| `max_in_flight_per_stream` / `with_max_in_flight_per_stream` | 2 | Unacknowledged chunks per stream |
| `max_chunk_bytes` / `with_max_chunk_bytes` | 4 MiB (max 48 MiB) | Target encoded size of one chunk |
| `global_byte_budget` / `with_global_byte_budget` | 64 MiB | Total memory budget for buffered, in-flight and unacknowledged data, split evenly across the `K` streams (`global_byte_budget / K` per stream) so one stalled stream cannot starve healthy sibling streams. At least `max_chunk_bytes`. |
| `max_ready_chunks_per_stream` / `with_max_ready_chunks_per_stream` | 4 | Built chunks that can wait for a free in-flight slot on one stream |
| `max_schemas_per_stream` / `with_max_schemas_per_stream` | unlimited (`>= 1`) | Schemas placed on one stream before the next is used. Lower it to spread channels across streams. |
| `liveness_timeout` / `with_liveness_timeout` | 30 s | How long the oldest unacknowledged chunk can wait before the stream is treated as dead and reconnected |
| `initial_reconnect_backoff` / `max_reconnect_backoff` (`with_...`) | 100 ms to 10 s, with jitter | Reconnect delay after a transport or auth failure |
| `close_timeout` / `with_close_timeout` | 30 s | How long closing and `flush` wait for acknowledgments |
| `max_chunk_retries` / `with_max_chunk_retries` | 5 | Retries of a chunk after throttling, transient or auth errors before it is spilled or dropped |
| `compression` / `with_compression` | `V2Compression::None` | Per-message gRPC compression: `None`, `Gzip` or `Zstd`. `Zstd` needs `channel-writer >= 0.1086.0`. |

```rust
use std::time::Duration;

let opts = NominalStreamOpts::default()
    .with_transport(StreamTransport::V2Grpc)
    .with_v2_opts(
        V2StreamOpts::default()
            .with_pool_size(8)
            .with_compression(V2Compression::Zstd)
            .with_close_timeout(Duration::from_secs(10)),
    );

let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_options(opts)
    .with_file_fallback("fallback.avro") // optional, supported with v2-grpc
    .try_build()?;
```

### Requirements

- **gRPC over HTTP/2 to the API host.** A proxy or firewall that passes only HTTP/1.1 blocks it.
- **Nominal as a target, with an optional fallback file.** `stream_to_file` is `v1-http` only; `try_build` returns `StreamBuildError::Invalid` for it with `v2-grpc`. `with_file_fallback` is supported (see [Fallback file](fallback.md#add-a-fallback-file)).
- **A multi-thread Tokio runtime** passed to `stream_to_core`.

### When writes wait (with v2-grpc)

`global_byte_budget` is split evenly across the `K` streams (`global_byte_budget / K` each), so a stalled stream can never block writes to healthy sibling streams. Writes to a stream wait only when *that* stream's byte budget is full:

- **Without a fallback file**, writes block until acknowledgments free budget.
- **With `with_file_fallback`**, healthy streaming still uses normal backpressure (no unnecessary spills), while a stalled stream (backing off, throttled, or silent past `min(liveness_timeout / 4, 2 s)`) spills its oldest queued chunk to the Avro file to keep upstream parsers moving, and transport/liveness outages spill after `max_chunk_retries` while continuing to reconnect in the background.

The `flush()` and `flush_async()` methods wait until buffered and in-flight points are acknowledged, spilled, or rejected, up to `close_timeout`.

### Fallback file and close

With `with_file_fallback`, points that can't be delivered are written to the same lazily created Avro file `v1-http` uses (see [Fallback file](fallback.md)): chunks that exhaust `max_chunk_retries` (including throttling, auth, and transport/liveness outages), hit unrecoverable rejections (`UNIMPLEMENTED`, a permanent rejection, a poison head chunk), are spilled from a stalled stream under backpressure (`BackpressureSpill`), or are still unacknowledged when `close_timeout` expires. Without a fallback file, transport outages keep retrying until close, while unrecoverable rejections and close-timeout leftovers are dropped and reported.

Closing no longer waits forever on a dead server: it waits at most `close_timeout` (default 30 s). Whatever is still unacknowledged or buffered then goes to the fallback file if there is one, and otherwise is reported as `CloseTimeout` and counted in `points_dropped_on_close`.

### How server errors are handled (v2-grpc)

Channel-writer explains its errors with a reason, the parts of the request at fault and a retry delay. The client acts on them as follows. Servers that send none of these fall back to handling by status code.

- **Throttling** waits the server's retry delay plus jitter, or the client's own backoff without one. This includes a stream refused at open because the server is at its concurrency cap. When the server names the channels it throttled, such as new channels past the creation limit, only those wait and the rest of the chunk is sent at once. Throttled channels that exceed the limit on their own are resent in halves.
- **Invalid columns or points** that the server names are dropped and the rest of the chunk is resent. A rejected column's channel is refused for good. A column rejected because its schema was not declared is declared again and resent.
- **A chunk that fails validation** ends the stream. When the server names the columns or points at fault, only those are dropped and the rest of the chunk is replayed on the next stream. Otherwise the whole chunk is dropped.
- **No write access to the dataset** fails every outstanding chunk at once instead of retrying.
- **Stream lifetime expiry** reconnects at once.
- **A full schema budget** (8 MiB per stream by default) moves channels the stream has not declared yet to another stream, along with their queued points.
- **A message too large** for the server is split in half and resent, and later chunks are smaller. Only a single point that is too large is dropped. A `RESOURCE_EXHAUSTED` with no reason and no size wording is treated as a dropped connection and replayed whole.

### Errors and metrics (v2-grpc)

Implement `NominalStreamListener::on_v2_error(&self, error: &V2StreamError)` to see problems. A `V2StreamError` has:

- `kind`: a `V2StreamErrorKind` such as `ClientValidation`, `SchemaBudgetExceeded`, `ServerRejected`, `StreamValidationHeadDropped`, `OversizedMessageHeadDropped`, `Auth` or `CloseTimeout`.
- `spilled_to_fallback`: whether the points were saved to the fallback file instead of dropped.
- `affected_channels`: the channels and point counts involved, plus `message` and `status_code`.

`NominalDatasetStream::v2_metrics()` returns `Option<V2StreamMetricsSnapshot>` (`None` on `v1-http`). It includes:

| Counter | Meaning |
| --- | --- |
| `points_acked` | Acknowledged by the server |
| `points_spilled_to_fallback` | Written to the fallback file |
| `points_client_rejected` | Refused by client-side validation |
| `points_server_rejected` | Rejected by the server |
| `points_head_dropped` | Dropped as an unacknowledged head after a stream-level validation or oversize error |
| `points_dropped_on_close` | Still undelivered when `close_timeout` expired, with no fallback |
| `ack_latency_p50`, `ack_latency_p99` | Acknowledgment latency percentiles |

It also reports chunk, byte, reconnect and replay counters. From Python, [turn on logging](#reporting-and-handling-errors) to see errors; the listener and metrics are Rust APIs.

### What `v2-grpc` doesn't do yet

- It uses a static bearer token, with no token refresh callback.
- The pool is fixed at `K` streams: no dynamic growth past `K × 8 MiB` of schemas.
- No `stream_to_file`, so no writing every point to a file alongside Nominal.
- It doesn't act on `WriteStreamResponse.draining`; a server drain is handled when the stream ends with `UNAVAILABLE` or EOF, until `nominal-api-proto` is bumped.

### Measure what a transport sustains

The `v2_bench` example (`nominal-streaming/examples/v2_bench.rs`) compares encodings offline and can run live against a dataset:

```shell
cargo run --release --example v2_bench -- --profile all --points 50000 --seed 42
cargo run --release --example v2_bench -- --live --transport v2-grpc --profile noisy-signals --points 100000
```

The live run reads `NOMINAL_TOKEN`, `NOMINAL_DATASET_RID` and optionally `NOMINAL_API_URL`. Measure on your own network and data.

## Metrics

With metrics on, the stream adds these channels to the dataset, in the requests it already sends. Each point's timestamp is when its request finished, and its value is in seconds.

| Channel | Value |
| --- | --- |
| `__nominal.metric.request_rtt` | How long the request took, including retries |
| `__nominal.metric.largest_latency_before_request` | Time from the request's oldest point to when it was sent |
| `__nominal.metric.smallest_latency_before_request` | Time from the request's newest point to when it was sent |
| `__nominal.metric.largest_latency_after_request` | Time from the request's oldest point to when it finished |
| `__nominal.metric.smallest_latency_after_request` | Time from the request's newest point to when it finished |

## Reporting and handling errors

A stream retries failed requests. A request that still fails goes to the [fallback file](fallback.md), if configured.

:::{warning}
Your writes don't return streaming errors. Turn on logging to see it.
:::

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

```rust
let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_file_fallback("fallback.avro")
    .enable_logging_with_directive("warn") // or enable_logging() for debug and up
    .try_build()?; // build() panics instead if the stream can't start
```

To handle failures in your own code, add a [`NominalStreamListener`](../ref/rust/nominal_streaming/listener/trait.NominalStreamListener.md) with {rust:method}`add_listener <NominalDatasetStreamBuilder::add_listener>`.
:::

:::{tab-item} Python
:sync: python

```python
stream = (
    NominalDatasetStream(auth_header=profile.token, opts=PyNominalStreamOpts(base_api_url=profile.base_url))
    .enable_logging("warn")  # or "debug" (the default), "info" or "error"
    .with_core_consumer("<ri.catalog.instance.dataset.identifier>")
)
```
:::
::::

Log messages print to standard output. A warning that a request failed means its points went to the fallback file, so [upload it](fallback.md#upload-the-file) when the network is back. An error that a request failed means its points were lost.

With `v2-grpc`, an error that points were dropped means they were lost unless `spilled_to_fallback` says they went to the fallback file. A warning that a write stream failed means it reconnects and sends again what wasn't acknowledged.

## Close the stream

Closing a stream sends what it has buffered.

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

Drop each writer, then the stream. Dropping the stream blocks its thread until the points are flushed. With `v1-http` there is no time limit; with `v2-grpc` it waits at most `close_timeout` (default 30 s).

```rust
drop(rpm);
drop(stream);
```
:::

:::{tab-item} Python
:sync: python

Leaving the `with` block closes the stream. Without `with`, call {py:meth}`~nominal_streaming.NominalDatasetStream.open` before writing and {py:meth}`~nominal_streaming.NominalDatasetStream.close` when done. With `v2-grpc`, `close()` waits at most the close timeout (30 s by default).

:::
::::
