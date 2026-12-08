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
| {rust:method}`with_transport <NominalStreamOpts::with_transport>` | `transport` | `v1-http` | [How points are sent to Nominal](#choose-the-transport) |
| {rust:method}`with_write_stream_opts <NominalStreamOpts::with_write_stream_opts>` | | | [Options of the `v2-grpc` transport](#v2-grpc-options) |

### Batching and backpressure

The request size (`with_max_points_per_record`, or `max_points_per_batch` in Python) and the delay (`with_max_request_delay`, or `max_request_delay_secs`) set how points are [batched into requests](write.md#batching-and-backpressure).

The option `with_max_buffered_requests` (`max_buffered_requests` in Python) sets how many requests can wait to be sent before backpressure makes your writes wait too.

## Choose the transport

A stream that sends to Nominal uses one of two transports:

| Transport | Status | How points are sent |
| --- | --- | --- |
| `v1-http` | Default | One HTTPS request per batch. Works anywhere HTTPS does. |
| `v2-grpc` | Experimental | Chunks of points on long-lived gRPC streams, each chunk acknowledged by the server. |

The transport doesn't change how you [write points](write.md). Leave it at `v1-http` unless you have a reason to try `v2-grpc`.

### What `v2-grpc` does

`v2-grpc` sends on the channel-writer v2 `WriteStream` API:

- The stream opens a fixed number of bidirectional gRPC streams and keeps them open.
- Each channel's name, tags and type are declared once per gRPC stream as a schema. After that, the channel's points refer to the schema by ID.
- Points are sent in chunks, with each channel's timestamps and values stored as columns.
- Chunks are pipelined: several can be sent on a gRPC stream before the first is answered.
- The server acknowledges each chunk. When a gRPC stream ends, the client opens a new one, declares its schemas again, and sends again only the chunks that weren't acknowledged.

Try it when `v1-http` can't keep up with your rate, or when failed requests cost too much on a slow or lossy link, where `v1-http` sends a whole request again. Before you rely on it, measure it on your own network and data with [`write_stream_bench`](#measure-what-a-transport-sustains).

### Requirements

- gRPC over HTTP/2 must reach the root of the API host. The stream connects to the host of your base URL and drops the path, so `https://api.gov.nominal.io/api` connects to `api.gov.nominal.io`. A proxy or firewall that passes only HTTP/1.1, or only paths under `/api`, blocks it.
- The stream must send to Nominal alone. `v2-grpc` can't be combined with a fallback file or a stream file.

### Select the transport

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

```rust
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;

let opts = NominalStreamOpts::default()
    .with_base_api_url(profile.base_url())
    .with_transport(Transport::V2Grpc)
    // Optional: 8 gRPC streams instead of the default 4
    .with_write_stream_opts(WriteStreamOpts::default().with_streams(8));

let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_options(opts)
    .try_build()?;
```

`Transport` also parses from its name, so you can read it from a flag or an environment variable: `"v2-grpc".parse::<Transport>()?`.
:::

:::{tab-item} Python
:sync: python

```python
opts = PyNominalStreamOpts(base_api_url=profile.base_url, transport="v2-grpc")
stream = NominalDatasetStream(auth_header=profile.token, opts=opts)
```

`transport` is `"v1-http"` or `"v2-grpc"`. Python sets the transport only: the [`v2-grpc` options](#v2-grpc-options) keep their defaults.
:::
::::

### `v2-grpc` options

These go in a {rust:struct}`WriteStreamOpts`, which you pass with {rust:method}`with_write_stream_opts <NominalStreamOpts::with_write_stream_opts>`. They have no effect on `v1-http`.

| Rust (`WriteStreamOpts`) | Default | Sets |
| --- | --- | --- |
| {rust:method}`with_streams <WriteStreamOpts::with_streams>` | 4 | How many gRPC streams stay open. The server writes one chunk at a time per gRPC stream, so throughput grows with this number. Each one counts as a request in flight on the server for as long as it's open, so keep the number modest. |
| {rust:method}`with_max_in_flight_messages <WriteStreamOpts::with_max_in_flight_messages>` | 4 | How many chunks can be sent on one gRPC stream before the first is answered. Two or more keeps the stream busy during the round trip. |
| {rust:method}`with_target_chunk_bytes <WriteStreamOpts::with_target_chunk_bytes>` | 1 MiB | The size at which a chunk is closed and sent. At most 50 MiB, the server's limit for one message. The server acknowledges a chunk after writing all of it, so larger chunks take longer to acknowledge and cost more to send again. |
| {rust:method}`with_max_in_flight_bytes <WriteStreamOpts::with_max_in_flight_bytes>` | 64 MiB | The memory for chunks that are queued, sent and not yet acknowledged, or waiting to be sent again. Writes wait when it's full. |
| {rust:method}`with_liveness_timeout <WriteStreamOpts::with_liveness_timeout>` | 30 s | How long the oldest unanswered chunk can wait before its gRPC stream is treated as dead and replaced. |
| {rust:method}`with_reconnect_backoff <WriteStreamOpts::with_reconnect_backoff>` | 100 ms, up to 10 s | The delay before reconnecting after a gRPC stream fails. It doubles with each failure in a row, up to the maximum. A gRPC stream that ends after making progress reconnects at once. |
| {rust:method}`with_connect_timeout <WriteStreamOpts::with_connect_timeout>` | 5 s | How long connecting can take. |
| {rust:method}`with_compression <WriteStreamOpts::with_compression>` | `None` | `WriteStreamCompression::Gzip` compresses each message. The 50 MiB limit applies before compression, so this saves bandwidth and doesn't fit more points in a message. |

With `v2-grpc`, `with_max_buffered_requests` and `with_request_dispatcher_tasks` aren't used: the options above take their place.

### What `v2-grpc` doesn't do yet

This is a first version. Check each of these against what your application needs:

- **No fallback file and no stream file.** Points that can't be sent aren't written to disk.
- **A static token.** The stream sends the token it was built with and doesn't refresh it. If the token expires, the gRPC streams fail to authenticate and keep reconnecting with the same token.
- **A fixed number of gRPC streams.** The number doesn't grow or shrink with load.
- **At-least-once delivery.** If the server writes a chunk and the gRPC stream ends before the acknowledgement arrives, the client sends the chunk again and its points are duplicated.
- **Closing waits without a time limit.** Dropping the stream waits until every chunk is acknowledged. If Nominal stays unreachable, it waits forever.
- **At most 1,000 schemas per gRPC stream.** Every combination of channel name, tags and type is a schema, and a gRPC stream holds at most 1,000 of them, or 8 MiB of schema data. Channels are spread across the gRPC streams, so a dataset with more channels than that needs more streams: raise `with_streams`. Points for a channel that doesn't fit are dropped.
- **Dropped points aren't retried.** Points over a server limit and chunks the server rejects are dropped and reported, as the next section describes. They aren't sent again and aren't saved.

### Dropped points and gRPC stream errors

`v2-grpc` reports what goes wrong to the stream's listeners, through `on_write_stream_event` of [`NominalStreamListener`](../ref/rust/nominal_streaming/listener/trait.NominalStreamListener.md). The listener's `on_error` and `on_success` are about `v1-http` requests. With [logging on](#reporting-and-handling-errors), both kinds of event are logged.

| Event | Means | Logged at |
| --- | --- | --- |
| `WriteStreamEvent::PointsDropped` | Points that won't reach Nominal, with the reason and the number of points per channel. | error |
| `WriteStreamEvent::StreamError` | A gRPC stream failed, with its index and the reason. No points are lost: the client reconnects and sends the unacknowledged chunks again. | warn |

Points are dropped when:

- A value is over a server limit, such as an array of more than 999 elements or a string over 64 KiB. The client finds these before sending.
- A new channel would take its gRPC stream past the schema limit.
- The server rejects a chunk or a schema declaration. A rejected chunk is dropped whole, including its points for other channels.
- A gRPC stream ends on a chunk the server will never accept. That chunk is dropped and the rest are sent again.

```rust
use std::error::Error;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use nominal_streaming::listener::NominalStreamListener;
use nominal_streaming::listener::WriteStreamEvent;
use nominal_streaming::prelude::*;

#[derive(Debug, Default)]
struct DroppedPoints(AtomicU64);

impl NominalStreamListener for DroppedPoints {
    // Called for v1-http requests that failed
    fn on_error(&self, _error: &dyn Error, _request: &WriteRequestNominal) {}

    fn on_write_stream_event(&self, event: &WriteStreamEvent<'_>) {
        if let WriteStreamEvent::PointsDropped { channels, .. } = event {
            let points: usize = channels.iter().map(|(_, points)| points).sum();
            self.0.fetch_add(points as u64, Ordering::Relaxed);
        }
    }
}

let dropped = Arc::new(DroppedPoints::default());
let stream = NominalDatasetStreamBuilder::new()
    .stream_to_core(token, dataset, tokio::runtime::Handle::current())
    .with_options(opts)
    .add_listener(dropped.clone())
    .try_build()?;
```

`on_write_stream_event` runs on the transport's own threads, so it must not block. `WriteStreamEvent` and its errors can gain variants, so match the ones you handle and ignore the rest.

### Transport counters

{rust:method}`write_stream_metrics <NominalDatasetStream::write_stream_metrics>` returns a {rust:struct}`WriteStreamMetricsSnapshot` of the `v2-grpc` counters, or `None` on a stream that uses another transport. The counters are totals since the stream was built, so take two snapshots to get a rate.

| Field | Counts |
| --- | --- |
| `points_sent`, `bytes_sent`, `messages_sent` | Chunks written to a gRPC stream, counted once however often they're sent again. Bytes are before compression. |
| `points_acked`, `bytes_acked`, `messages_acked` | Chunks the server accepted |
| `in_flight_messages` | Chunks sent and not yet answered, now |
| `in_flight_bytes` | How much of `with_max_in_flight_bytes` is in use, now |
| `reconnects` | gRPC streams opened to replace one that ended |
| `stream_errors` | gRPC streams that ended with an error |
| `replayed_messages` | Chunks sent again on a new gRPC stream |
| `rejected_messages` | Chunks the server rejected or that a gRPC stream ended on |
| `dropped_points` | Points in those chunks |
| `client_rejected_points` | Points the client dropped before sending |
| `ack_latency_p50`, `ack_latency_p99` | Time from sending a chunk to its acknowledgement, over the stream's whole life. These are upper bounds, from a histogram with power-of-two buckets, and `None` before the first acknowledgement. |

```rust
if let Some(metrics) = stream.write_stream_metrics() {
    println!(
        "{} points acknowledged, {} dropped, {} bytes in flight",
        metrics.points_acked,
        metrics.dropped_points + metrics.client_rejected_points,
        metrics.in_flight_bytes,
    );
}
```

### Measure what a transport sustains

The crate's `write_stream_bench` example pushes synthetic points through the same writers your application uses, at a rate you set. It reports the rate it sustained, how long writes were blocked, and whether points were dropped. It reads the API key from the `NOMINAL_TOKEN` environment variable.

```shell
# The options, and the data profiles
cargo run --release --example write_stream_bench -- --help
cargo run --release --example write_stream_bench -- --list-profiles

# No server: 100,000 points a second into a stream file, on v1-http
cargo run --release --example write_stream_bench -- \
    --target file:bench.avro --rate 100k --duration 30

# The same load to a dataset, on each transport
cargo run --release --example write_stream_bench -- \
    --target core --dataset-rid "<ri.catalog.instance.dataset.identifier>" \
    --transport v1-http --dispatchers 12 --max-request-delay-ms 250 --rate 100k --duration 30
cargo run --release --example write_stream_bench -- \
    --target core --dataset-rid "<ri.catalog.instance.dataset.identifier>" \
    --transport v2-grpc --streams 4 --window 4 --rate 100k --duration 30
```

With `--target core` it writes its synthetic points to the dataset you name, so use a dataset made for the test.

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

## Close the stream

Closing a stream sends what it has buffered.

::::{tab-set}
:sync-group: lang

:::{tab-item} Rust
:sync: rust

Drop each writer, then the stream. Dropping the stream blocks its thread until the points are flushed, with no time limit.

```rust
drop(rpm);
drop(stream);
```
:::

:::{tab-item} Python
:sync: python

Leaving the `with` block closes the stream. Without `with`, call {py:meth}`~nominal_streaming.NominalDatasetStream.open` before writing and {py:meth}`~nominal_streaming.NominalDatasetStream.close` when done.

:::
::::
