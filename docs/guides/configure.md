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
| {rust:method}`with_transport <NominalStreamOpts::with_transport>` | {py:attr}`~nominal_streaming.PyNominalStreamOpts.transport` | `v1-http` | [How points are sent to Nominal](#choose-the-transport) |
| {rust:method}`with_write_stream_opts <NominalStreamOpts::with_write_stream_opts>` | | | [Options of the `v2-grpc` transport](#v2-grpc-options) |

The "Sets" column describes the default `v1-http` transport. With `v2-grpc`, some of these options [mean something else or aren't used](#general-options-with-v2-grpc).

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

- The stream has a fixed number of gRPC streams, 4 by default, which share one HTTP/2 connection. Each is a bidirectional `WriteStream` call. It's opened when the gRPC stream first has points to send, and replaced by a new call when it ends and there are points to send. Nothing connects when the stream is built.
- Every channel is assigned to one of the gRPC streams by a hash of its name, tags and type, and stays there.
- Each channel's name, tags and type are declared on its gRPC stream as a schema, before the first chunk that uses it. After that, the channel's points refer to the schema by ID.
- Points are sent in chunks, with each channel's timestamps and values stored as columns.
- Chunks are pipelined: several can be sent on a gRPC stream before the first is answered. On each gRPC stream they're sent in the order they were built, and one never overtakes another.
- The server answers each chunk, accepting or rejecting it. When a call ends, or stops answering for longer than the liveness timeout, the client opens a new one, declares again the schemas the unanswered chunks need, and sends those chunks again in the same order.

Try it when `v1-http` can't keep up with your rate, or when failed requests cost too much on a slow or lossy link, where `v1-http` sends a whole request again. Before you rely on it, read [what it doesn't do yet](#what-v2-grpc-doesnt-do-yet), and measure it on your own network and data with [`write_stream_bench`](#measure-what-a-transport-sustains).

### Requirements

- **gRPC over HTTP/2 to the root of the API host.** The stream connects to the scheme, host and port of your base URL and drops the path, so `https://api.gov.nominal.io/api` connects to `api.gov.nominal.io`. It calls `/nominal.channel_writer.v2.NominalChannelWriterService/WriteStream` there. A proxy or firewall that passes only HTTP/1.1, or only paths under `/api`, blocks it. With an `https` URL, a host that doesn't agree to HTTP/2 fails every connection attempt, which the gRPC streams report as [stream errors](#dropped-points-and-grpc-stream-errors). An `http` URL connects without TLS.
- **Nominal as the only target.** `v2-grpc` needs `stream_to_core`, and can't be combined with a fallback file or a stream file. `try_build` returns an error for either, before it creates a file, and `build` panics. In Python, {py:meth}`~nominal_streaming.NominalDatasetStream.open` raises `RuntimeError`.
- **A Tokio runtime that keeps running.** The gRPC streams run as tasks on the runtime you pass to `stream_to_core`. They need a runtime thread of their own while your code is blocked in a write or in dropping the stream, so don't do either on the only thread of a current-thread runtime. If the runtime shuts down first, the points the stream still holds are [dropped and reported](#dropped-points-and-grpc-stream-errors).
- **Enough gRPC streams for your channels.** The default holds about 3,400 channels. See [Size the number of gRPC streams](#size-the-number-of-grpc-streams).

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

Use `try_build` rather than `build`. With `v2-grpc` it returns an error when the stream has a file target or a fallback file, when a [`v2-grpc` option](#v2-grpc-options) is invalid, or when the base URL isn't an `http` or `https` URL with a host.
:::

:::{tab-item} Python
:sync: python

```python
opts = PyNominalStreamOpts(base_api_url=profile.base_url, transport="v2-grpc")
stream = NominalDatasetStream(auth_header=profile.token, opts=opts)
```

`transport` is `"v1-http"` or `"v2-grpc"`. Any other name raises `ValueError`. You can also set it with {py:meth}`~nominal_streaming.PyNominalStreamOpts.with_transport`, or pass `transport=` to {py:meth}`~nominal_streaming.NominalDatasetStream.create`.

Python sets the transport only:

- The [`v2-grpc` options](#v2-grpc-options) keep their defaults. That includes 4 gRPC streams, which hold [about 3,400 channels](#size-the-number-of-grpc-streams).
- The events and counters described below are Rust APIs. From Python, [turn on logging](#reporting-and-handling-errors) to see them: dropped points are logged as errors, and stream errors as warnings.
:::
::::

### `v2-grpc` options

These go in a {rust:struct}`WriteStreamOpts`, which you pass with {rust:method}`with_write_stream_opts <NominalStreamOpts::with_write_stream_opts>`. They have no effect on `v1-http`.

| Rust (`WriteStreamOpts`) | Default | Sets |
| --- | --- | --- |
| {rust:method}`with_streams <WriteStreamOpts::with_streams>` | 4 | How many gRPC streams the stream has, for its whole life. It bounds how many channels the stream can hold, so [size it from your channel count](#size-the-number-of-grpc-streams). The server writes one chunk at a time per gRPC stream, so throughput grows with this number. Each open call counts as a request in flight on the server, so don't set it far above what you need. |
| {rust:method}`with_max_in_flight_messages <WriteStreamOpts::with_max_in_flight_messages>` | 4 | How many messages can be sent on one gRPC stream and not yet answered. Schema declarations count as well as chunks. Two or more keeps the gRPC stream busy during the round trip. |
| {rust:method}`with_target_chunk_bytes <WriteStreamOpts::with_target_chunk_bytes>` | 1 MiB | The size a chunk is filled to. A chunk is closed when the next point would take it past this size, when one channel has 50,000 points in it, and at the end of every flush of a write buffer, so chunks are often smaller. A single point larger than this is sent in a chunk of its own. At most 50 MiB, the server's limit for one message. The client fills no chunk past 64 KiB below that limit. The server acknowledges a chunk after writing all of it, so larger chunks take longer to acknowledge and cost more to send again. |
| {rust:method}`with_max_in_flight_bytes <WriteStreamOpts::with_max_in_flight_bytes>` | 64 MiB | The memory for chunks that aren't answered yet: queued for a gRPC stream, sent, or waiting to be sent again. When it's full, no more chunks are queued and [writes end up waiting](#when-writes-wait). A chunk larger than the whole budget is let through once the budget is empty. |
| {rust:method}`with_liveness_timeout <WriteStreamOpts::with_liveness_timeout>` | 30 s | How long a gRPC stream's oldest unanswered message can wait, counted from when it was sent or from the last answer on that gRPC stream, whichever is later. After that the call is cancelled and replaced, and everything unanswered on it is sent again. |
| {rust:method}`with_reconnect_backoff <WriteStreamOpts::with_reconnect_backoff>` | 100 ms, up to 10 s | The delay before a new call replaces one on which no chunk was answered or dropped. It doubles with each such call in a row, up to the maximum. After a call on which at least one chunk was answered or dropped, the new call opens at once. After an authentication failure it always waits. |
| {rust:method}`with_connect_timeout <WriteStreamOpts::with_connect_timeout>` | 5 s | How long one attempt to connect can take, including the TLS handshake. |
| {rust:method}`with_compression <WriteStreamOpts::with_compression>` | `None` | `WriteStreamCompression::Gzip` compresses each message with gzip. Chunk sizes, the byte budget and the 50 MiB limit are all measured before compression, so this saves bandwidth and doesn't fit more points in a message. |

`try_build` returns an error if `with_streams`, `with_max_in_flight_messages`, `with_target_chunk_bytes` or `with_max_in_flight_bytes` is zero, or if `with_target_chunk_bytes` is over 50 MiB.

The connection is also checked in two ways that aren't options. While a call is open and nothing has arrived for 30 s, the client sends an HTTP/2 ping, and closes the connection if no answer comes within 20 s. TCP keepalive probes start after 60 s without traffic.

#### General options with `v2-grpc`

Some of the [stream options](#available-options) change meaning with `v2-grpc`. The Python names are in that table.

| Option | With `v2-grpc` |
| --- | --- |
| `with_max_points_per_record` | The capacity of each of the stream's two write buffers. It decides when a writer flushes and when a write has to wait for a buffer. It doesn't set the size of a chunk: `with_target_chunk_bytes` does. Zero is an error. |
| `with_max_request_delay` | The same as with `v1-http`: how long points can wait in a write buffer before it's flushed. Every flush is built into chunks. |
| `with_max_buffered_requests` | Not used. There's no request queue. |
| `with_request_dispatcher_tasks` | Not used. `with_streams` sets how much is sent at once. |
| `with_track_metrics` | Ignored. No [metric channels](#metrics) are added. Read the [transport counters](#transport-counters) instead. |

### Size the number of gRPC streams

Every combination of channel name, tags and type is a schema. A channel written with two types is two schemas.

Each gRPC stream holds at most 1,000 schemas, or 8 MiB of schema data. A schema goes to the gRPC stream its hash picks, so the gRPC streams don't fill evenly: one reaches 1,000 while the others still have room. With the default of 4 gRPC streams, channels start to be refused before the stream holds 4,000 schemas.

Set `with_streams` to at least your number of schemas divided by 850, rounded up:

| Schemas | `with_streams` at least |
| --- | --- |
| Up to 1,000 | 1 |
| 1,700 | 2 |
| 3,400 | 4 (the default) |
| 10,000 | 12 |
| 50,000 | 59 |

One gRPC stream alone holds exactly 1,000. With more than one, plan for 850 each: that leaves room for the uneven spread.

Count every schema the stream will ever see, not only the ones in use at once:

- A schema keeps its place until the stream is dropped. A channel that stops sending doesn't free it, and neither does a reconnect.
- The number of gRPC streams can't change on a running stream. To raise it, build a new stream.
- Schema data is the encoded size of each schema: its dataset RID, channel name and tags. Only channels that average more than 8 KB of name and tags reach the 8 MiB before the 1,000.

A new channel whose gRPC stream is full is refused. All of its points are dropped, each time they're flushed, and reported with `WriteStreamError::SchemaBudgetExhausted`, which names the full gRPC stream. Channels already declared keep working.

### When writes wait

`v2-grpc` has no request queue. A write waits when both of the stream's write buffers are full, and the buffers stop emptying when the transport stops taking chunks. That happens in two cases:

- **The byte budget is full.** The chunks that aren't answered yet add up to `with_max_in_flight_bytes`.
- **One gRPC stream is stalled.** A gRPC stream holds up to `with_max_in_flight_messages` chunks, and 4 more wait in its queue. The next chunk for it blocks the thread that is emptying the write buffer, even when the byte budget and the other gRPC streams have room. So one gRPC stream that can't send holds up every writer, not only the channels assigned to it.

Nothing is dropped while Nominal is unreachable. The chunks are kept and sent again, the buffers fill, and writes wait until chunks are answered again. There's no time limit on that wait.

### What `v2-grpc` doesn't do yet

This is a first version. Check each of these against what your application needs:

- **No fallback file and no stream file.** Building a stream with either is an error. Points that can't be delivered are dropped and reported, not written to disk.
- **A static token.** The stream sends the token it was built with and doesn't refresh it. If the token expires, the gRPC streams fail to authenticate, report `WriteStreamError::Auth`, and keep trying with the same token after each reconnect delay. The points are kept, so [writes end up waiting](#when-writes-wait).
- **A fixed number of gRPC streams.** The number doesn't grow or shrink with load, and it [bounds how many channels the stream holds](#size-the-number-of-grpc-streams).
- **At-least-once delivery.** A chunk is sent again when its call ended, or was given up at the liveness timeout, before its answer arrived. If the server had already written the chunk, its points are duplicated.
- **Writes can wait without a time limit**, and a stalled gRPC stream [holds up every writer](#when-writes-wait).
- **Closing waits without a time limit.** Dropping the stream waits until every point is acknowledged, rejected or dropped. If Nominal stays unreachable, it waits forever.
- **Dropped points aren't retried.** Points the client or the server refuses are dropped and reported, as the next section describes. They aren't sent again and aren't saved.
- **No metric channels.** `with_track_metrics` is ignored.
- **Python can't set the `v2-grpc` options**, and can't read the events or counters except in the log.

### Dropped points and gRPC stream errors

`v2-grpc` reports what goes wrong to the stream's listeners, through `on_write_stream_event` of [`NominalStreamListener`](../ref/rust/nominal_streaming/listener/trait.NominalStreamListener.md). It never calls the listener's `on_error` or `on_success`, which are about `v1-http` requests. The stream also logs both kinds of event itself, so with [logging on](#reporting-and-handling-errors) you see them without a listener.

| Event | Means | Logged at |
| --- | --- | --- |
| `WriteStreamEvent::PointsDropped` | Points that won't reach Nominal, with the reason and the number of points per channel. They aren't sent again and aren't saved. | error |
| `WriteStreamEvent::StreamError` | A call ended abnormally, with the index of its gRPC stream and the reason. This event drops no points: the client opens a new call and sends the unanswered chunks again. | warn |

#### Points the client drops before sending

The client checks every point and channel before sending, because a message that breaks one of the server's validation rules ends the whole call. The points it drops are counted in `client_rejected_points`. Each flush of a write buffer reports them in one event per reason, which lists the channels. The reason is `WriteStreamError::LimitExceeded`, except for the schema limit.

| Dropped | When |
| --- | --- |
| One point | It has no timestamp. |
| One point | Its timestamp doesn't fit in 64-bit nanoseconds since 1970, which covers 1677-09-21 to 2262-04-11, or its nanosecond field isn't between 0 and 999,999,999. |
| One point | Its string or struct value is over 65,536 bytes, its array has more than 999 elements, or a string in its array is over 256 bytes. |
| Every point of a channel, on every flush | The channel name is empty or over 512 characters. The channel has more than 64 tags, or a tag with an empty name, a name over 256 bytes, or a value over 4,096 bytes. |
| Every point of a channel, on every flush | The channel is new and [its gRPC stream has no room for another schema](#size-the-number-of-grpc-streams). The reason is `WriteStreamError::SchemaBudgetExhausted`. |
| Every point | The dataset RID isn't of the form `ri.catalog.<instance>.dataset.<id>`, or is over 256 bytes. |

#### Chunks dropped after they're built

A chunk is dropped whole, with its points for every channel in it. These are counted in `rejected_messages` and `dropped_points`.

| Reason | When |
| --- | --- |
| `WriteStreamError::Rejected` | The server answered the chunk with a rejection. The chunk is dropped whatever the status code is, including codes that usually mean "try again later". |
| `WriteStreamError::DeclarationRejected` | The server refused a schema. Every chunk the gRPC stream holds at that moment that uses the schema is dropped. A chunk that arrives later declares the schema again. When the server refuses a declaration of several schemas, the client first declares them again one at a time, so that only the chunks of the refused schema are lost. |
| `WriteStreamError::PoisonMessage` | A call ended with `INVALID_ARGUMENT`, or with `RESOURCE_EXHAUSTED` and a message that says a message was too large. The oldest unanswered chunk is dropped, because the server would end the next call on it too. The rest are sent again. If the oldest unanswered message is a schema declaration, it's handled as a refused schema instead. |
| `WriteStreamError::StreamEnded` | The task that runs the gRPC stream stopped, for example because its Tokio runtime shut down. Every chunk it held is dropped, and so is every chunk built for it afterwards. |

#### Stream errors

A call that ends abnormally is reported as a `StreamError` and counted in `stream_errors`:

| Reason | When |
| --- | --- |
| `WriteStreamError::Auth` | The call ended with `UNAUTHENTICATED` or `PERMISSION_DENIED`. |
| `WriteStreamError::LivenessTimeout` | The oldest unanswered message waited longer than `with_liveness_timeout`. |
| `WriteStreamError::StreamEnded` | The call ended before the server answered anything on it. That includes every failed connection attempt. |
| `WriteStreamError::StreamEnded` | The call ended with any other status than the routine ones below. A call that ended on a `PoisonMessage` chunk is reported this way as well. |
| `WriteStreamError::StreamEnded` | The server answered a message other than the oldest unanswered one. The reason starts with `protocol violation`. |

Routine ends aren't reported and aren't counted. Once the server has answered something on a call, these ends are routine:

- `UNAVAILABLE`, for example when the connection's keepalive timed out.
- `RESOURCE_EXHAUSTED` without a message about size, which the client reads as the call reaching the server's maximum lifetime.
- A clean close by the server.

After a routine end the client opens a new call and sends the unanswered chunks again. Only `reconnects` shows it.

#### Count dropped points

This listener counts the points of every `PointsDropped` event, whichever side dropped them:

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
    // Called for v1-http requests that failed. Never called with v2-grpc.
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

`on_write_stream_event` runs on the threads that empty the write buffers and on the Tokio tasks that run the gRPC streams, so it must not block. `WriteStreamEvent` and its errors can gain variants, so match the ones you handle and ignore the rest.

### Transport counters

{rust:method}`write_stream_metrics <NominalDatasetStream::write_stream_metrics>` returns a {rust:struct}`WriteStreamMetricsSnapshot` of the `v2-grpc` counters, or `None` on a stream that uses another transport. The counters are totals since the stream was built, so take two snapshots to get a rate.

| Field | Counts |
| --- | --- |
| `points_sent`, `bytes_sent`, `messages_sent` | Chunks handed to a call for the first time. A chunk that is sent again isn't counted again. Bytes are the encoded chunks, before compression. |
| `points_acked`, `bytes_acked`, `messages_acked` | Chunks the server accepted |
| `in_flight_messages` | Messages sent and not yet answered, now: chunks and schema declarations |
| `in_flight_bytes` | How much of `with_max_in_flight_bytes` is in use, now: every chunk that is queued and not yet answered, sent or not |
| `reconnects` | Calls opened to replace one that ended, routine ends included |
| `stream_errors` | Calls that ended abnormally: one for each [`StreamError`](#stream-errors) event. Routine ends aren't counted. |
| `replayed_messages` | Chunks sent again on a new call, counted each time |
| `rejected_messages` | Chunks [dropped after they were built](#chunks-dropped-after-theyre-built), whatever the reason |
| `dropped_points` | Points in those chunks |
| `client_rejected_points` | Points the client [dropped before sending](#points-the-client-drops-before-sending) |
| `ack_latency_p50`, `ack_latency_p99` | Time from a chunk's latest send to its acceptance, over the accepted chunks of the stream's whole life. `None` before the first one. Time a chunk waited to be sent, or to be sent again, isn't included. |

Each latency is the upper edge of a histogram bucket, at most 1/16 above the true value. The last bucket has no upper bound: a latency of about 69 minutes or more is reported as about 71 minutes.

Every point the stream takes ends up in exactly one of `points_acked`, `dropped_points` and `client_rejected_points`. Once your writers are dropped, the stream holds nothing more when the three add up to the number of points you wrote.

```rust
if let Some(metrics) = stream.write_stream_metrics() {
    println!(
        "{} points acknowledged, {} dropped, {} bytes of the budget in use",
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

`--transport v2-grpc` needs `--target core`, so there's no way to try `v2-grpc` without a server. For a `v2-grpc` run the report takes its numbers from the [transport counters](#transport-counters): points acknowledged, dropped and refused, acknowledgement latency, reconnects and stream errors. If the server stops answering, the writers block once the stream's buffers are full, and the run goes on past `--duration`. `--drain-timeout` limits the wait for acknowledgements once writing has stopped, not a blocked write.

## Metrics

With metrics on, the stream adds these channels to the dataset, in the requests it already sends. Each point's timestamp is when its request finished, and its value is in seconds. The `v2-grpc` transport ignores this option and adds no channels: read its [transport counters](#transport-counters) instead.

| Channel | Value |
| --- | --- |
| `__nominal.metric.request_rtt` | How long the request took, including retries |
| `__nominal.metric.largest_latency_before_request` | Time from the request's oldest point to when it was sent |
| `__nominal.metric.smallest_latency_before_request` | Time from the request's newest point to when it was sent |
| `__nominal.metric.largest_latency_after_request` | Time from the request's oldest point to when it finished |
| `__nominal.metric.smallest_latency_after_request` | Time from the request's newest point to when it finished |

## Reporting and handling errors

A stream retries failed requests. A request that still fails goes to the [fallback file](fallback.md), if configured.

That describes the default `v1-http` transport. The `v2-grpc` transport has no requests and no fallback file: it reports [dropped points and stream errors](#dropped-points-and-grpc-stream-errors) instead.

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

With `v2-grpc`, an error that points were dropped means they were lost. A warning that a write stream failed means it reconnects, and sends again what wasn't answered.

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

With `v2-grpc`, closing waits until every point is acknowledged, rejected or dropped. If the stream still holds points, it doesn't return while Nominal is unreachable.
