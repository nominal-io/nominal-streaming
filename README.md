# Nominal Streaming

`nominal-streaming` is a Rust library for streaming data into Nominal.

Please refer to the crate documentation at https://docs.rs/nominal-streaming/latest/nominal_streaming/

## Transports

A stream sends points to Nominal over HTTP by default (`v1-http`). An experimental second transport, `v2-grpc`, sends them over pipelined gRPC streams, where the server acknowledges each chunk and only unacknowledged chunks are sent again after a reconnect. Select it with `NominalStreamOpts::with_transport(Transport::V2Grpc)`. It has no file fallback yet, and delivery is at-least-once. See [Choose the transport](https://github.com/nominal-io/nominal-streaming/blob/main/docs/guides/configure.md#choose-the-transport) for its options and the full list of what it doesn't do yet.

To measure what either transport sustains on your network, run the `write_stream_bench` example. It needs no server to try out:

```shell
cargo run --release --example write_stream_bench -- --help
cargo run --release --example write_stream_bench -- --target file:bench.avro --rate 100k --duration 10
```

## Log streaming

For timestamped messages with per-record arguments, use the dedicated Rust/Python `NominalLogStream`. It provides bounded buffering, protobuf + zstd uploads through the same retrying client as time-series streams, and journal JSON backup of failed deliveries. See [Python log stream usage](py-nominal-streaming/README.md#log-streams).
