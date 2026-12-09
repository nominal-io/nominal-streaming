# Nominal Streaming

`nominal-streaming` is a Rust library for streaming data into Nominal.

Please refer to the crate documentation at https://docs.rs/nominal-streaming/latest/nominal_streaming/

## Transports

A stream sends points to Nominal over HTTP by default (`v1-http`). An experimental second transport, `v2-grpc`, sends them over a fixed pool of pipelined, acknowledged gRPC `WriteStream` calls. Select it with `NominalStreamOpts::with_transport(StreamTransport::V2Grpc)` and tune it with `NominalStreamOpts::with_v2_opts(V2StreamOpts::default()...)`.

Before you use `v2-grpc`, know how it behaves:

- `with_file_fallback(path)` works with `v2-grpc`. It uses the same lazy Avro file as `v1-http`, created on first spill. Chunks that exhaust their retries, are permanently rejected, or are still unacknowledged when `close_timeout` expires are written to it instead of being dropped.
- `stream_to_file(path)` (a file-only stream, or writing every point to a file as well as Nominal) is `v1-http` only. `try_build` returns `StreamBuildError::Invalid` for it with `v2-grpc`.
- Delivery is at-least-once: a chunk sent again after a reconnect can duplicate points.
- Each channel is assigned to the least-loaded gRPC stream the first time it is seen, and stays there. A pool of `K` streams holds up to `K × 1,000` schemas (each stream also has an 8 MiB limit on encoded schemas). The default pool is 4.
- Closing waits at most `close_timeout` (30 s by default) for Nominal to acknowledge points.
- Static bearer token only, a fixed pool size, and no handling of the `WriteStreamResponse.draining` signal yet. See [what `v2-grpc` doesn't do yet](https://github.com/nominal-io/nominal-streaming/blob/main/docs/guides/configure.md#what-v2-grpc-doesnt-do-yet).

See [Choose the transport](https://github.com/nominal-io/nominal-streaming/blob/main/docs/guides/configure.md#choose-the-transport) for the options, defaults and metrics.

To compare the encoding offline, or to run a live `v1-http` vs `v2-grpc` stream against your own dataset, use the `v2_bench` example:

```shell
cargo run --release --example v2_bench -- --profile all --points 50000 --seed 42
cargo run --release --example v2_bench -- --live --transport v2-grpc --profile noisy-signals --points 100000
```

The live run reads `NOMINAL_TOKEN`, `NOMINAL_DATASET_RID` and optionally `NOMINAL_API_URL`.

## Log streaming

For timestamped messages with per-record arguments, use the dedicated Rust/Python `NominalLogStream`. It provides bounded buffering, protobuf + zstd uploads through the same retrying client as time-series streams, and journal JSON backup of failed deliveries. See [Python log stream usage](py-nominal-streaming/README.md#log-streams).
