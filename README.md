# Nominal Streaming

`nominal-streaming` is a Rust library for streaming data into Nominal.

Please refer to the crate documentation at https://docs.rs/nominal-streaming/latest/nominal_streaming/

## Transports

A stream sends points to Nominal over HTTP by default (`v1-http`). An experimental second transport, `v2-grpc`, sends them over pipelined gRPC streams, where the server answers each chunk and only unanswered chunks are sent again after a reconnect. Select it with `NominalStreamOpts::with_transport(Transport::V2Grpc)`.

Before you use `v2-grpc`, know what it doesn't do yet:

- It has no file fallback and no file output. Building a stream with either is an error.
- Delivery is at-least-once: a chunk that is sent again can duplicate its points.
- Points the client or the server refuses are dropped and reported to listeners. They aren't retried or saved.
- Its default of 4 gRPC streams holds about 3,400 channels. Set `WriteStreamOpts::with_streams` to at least your channel count divided by 850.
- Writes and `Drop` wait, without a time limit, while Nominal doesn't answer.

See [Choose the transport](https://github.com/nominal-io/nominal-streaming/blob/main/docs/guides/configure.md#choose-the-transport) for its requirements, its options and the full list.

To measure what either transport sustains on your network, run the `write_stream_bench` example. It needs no server to try out on `v1-http`. A `v2-grpc` run needs `--target core`:

```shell
cargo run --release --example write_stream_bench -- --help
cargo run --release --example write_stream_bench -- --target file:bench.avro --rate 100k --duration 10
```

## Log streaming

For timestamped messages with per-record arguments, use the dedicated Rust/Python `NominalLogStream`. It provides bounded buffering, protobuf + zstd uploads through the same retrying client as time-series streams, and journal JSON backup of failed deliveries. See [Python log stream usage](py-nominal-streaming/README.md#log-streams).
