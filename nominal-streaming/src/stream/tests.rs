use super::*;

#[test]
#[should_panic(expected = "mismatched types")]
fn test_mismatched_array_types_panics() {
    // Protects the exhaustive match in SeriesBufferGuard::extend from being
    // silently simplified to a catch-all: pushing a DoubleArray and then a
    // StringArray to the same channel must panic at buffer merge time.
    //
    // Exercise the buffer directly under one lock. Between public enqueue
    // calls, a worker could flush the first array and prevent the mismatch.
    // This also avoids the stream's shutdown hang during panic without using
    // ManuallyDrop, which would leave its workers running.
    let buffer = SeriesBuffer::new(100);
    let mut guard = buffer.lock();
    let descriptor = ChannelDescriptor::new("mixed_array");
    guard.extend(
        &descriptor,
        vec![DoubleArrayPoint {
            timestamp: None,
            value: vec![1.0, 2.0],
        }],
    );
    guard.extend(
        &descriptor,
        vec![StringArrayPoint {
            timestamp: None,
            value: vec!["a".into()],
        }],
    );
}

#[test]
fn empty_batches_do_not_block_waiting_producers() {
    // A zero-point batch must not leave an entry in the buffer: the processor only flushes, and so
    // only notifies waiting producers, when the count is non-zero, so a producer waiting on a
    // buffer holding only empty entries would never be woken.
    let buffer = Arc::new(SeriesBuffer::new(100));
    buffer
        .lock()
        .extend(&ChannelDescriptor::new("empty"), Vec::<DoublePoint>::new());
    assert!(buffer.points.lock().is_empty());
    assert!(buffer.is_empty());

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    std::thread::spawn({
        let buffer = Arc::clone(&buffer);
        move || {
            buffer.on_notify(|mut guard| {
                guard.extend(
                    &ChannelDescriptor::new("value"),
                    vec![DoublePoint {
                        timestamp: None,
                        value: 1.0,
                    }],
                )
            });
            let _ = done_tx.send(());
        }
    });
    done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("on_notify waited on a buffer holding no points");
    assert_eq!(buffer.count(), 1);
}

fn core_builder(runtime: &tokio::runtime::Runtime) -> NominalDatasetStreamBuilder {
    NominalDatasetStreamBuilder::new().stream_to_core(
        BearerToken::new("unused").unwrap(),
        ResourceIdentifier::new("ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000")
            .unwrap(),
        runtime.handle().clone(),
    )
}

#[test]
fn file_fallback_is_not_created_without_a_failed_request() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();

    let stream = core_builder(&runtime)
        .with_file_fallback(directory.path().join("fallback.avro"))
        .try_build()
        .unwrap();
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);

    drop(stream);
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

#[test]
fn existing_file_fallback_is_left_untouched() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fallback.avro");
    std::fs::write(&path, b"undelivered points").unwrap();

    let stream = core_builder(&runtime)
        .with_file_fallback(&path)
        .try_build()
        .unwrap();
    drop(stream);

    assert_eq!(std::fs::read(&path).unwrap(), b"undelivered points");
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
}

#[test]
fn file_fallback_name_includes_the_start_time() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fallback.avro");

    let consumer = core_builder(&runtime)
        .with_file_fallback(&path)
        .fallback_consumer()
        .unwrap()
        .unwrap();

    let used = consumer.path();
    let name = used.file_name().unwrap().to_str().unwrap();
    assert_eq!(used.parent(), path.parent());
    assert!(
        name.starts_with("fallback_") && name.ends_with(".avro"),
        "{name}"
    );
    assert_ne!(used, path);
}

#[test]
fn start_time_is_appended_to_names_without_an_extension() {
    let name = with_start_time(std::path::Path::new("dir/fallback"));
    let name = name.to_str().unwrap();
    assert!(name.starts_with("dir/fallback_"), "{name}");
    assert!(!name.contains('.'), "{name}");
}

#[test]
fn unusable_file_fallback_leaves_stream_to_file_untouched() {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");
    let parent = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(&file, b"previous data").unwrap();

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(&file)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
    assert_eq!(std::fs::read(&file).unwrap(), b"previous data");
}

#[test]
fn try_build_returns_error_when_file_fallback_cannot_be_opened() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let parent = tempfile::NamedTempFile::new().unwrap();

    let result = core_builder(&runtime)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
}

#[test]
fn try_build_returns_error_when_stream_to_file_cannot_be_opened() {
    let parent = tempfile::NamedTempFile::new().unwrap();

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(parent.path().join("data.avro"))
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::File { .. })));
}

#[test]
fn try_build_returns_error_for_invalid_targets() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let no_target = NominalDatasetStreamBuilder::new().try_build();
    assert!(matches!(no_target, Err(StreamBuildError::Invalid(_))));

    let all_targets = core_builder(&runtime)
        .stream_to_file(&file)
        .with_file_fallback(directory.path().join("fallback.avro"))
        .try_build();
    assert!(matches!(all_targets, Err(StreamBuildError::Invalid(_))));
    assert!(!file.exists());
}

#[test]
#[should_panic(expected = "failed to open")]
fn build_panics_when_file_fallback_cannot_be_opened() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let parent = tempfile::NamedTempFile::new().unwrap();

    core_builder(&runtime)
        .with_file_fallback(parent.path().join("fallback.avro"))
        .build();
}

#[test]
fn try_build_returns_error_for_invalid_base_api_url() {
    let runtime = tokio::runtime::Runtime::new().unwrap();

    let result = core_builder(&runtime)
        .with_options(NominalStreamOpts::default().with_base_api_url("not a url"))
        .try_build();

    let Err(StreamBuildError::InvalidUrl { url, .. }) = result else {
        panic!("expected an invalid url error");
    };
    assert_eq!(url, "not a url");
}

#[rstest::rstest]
#[case::zero_record_limit(NominalStreamOpts::default().with_max_points_per_record(0))]
#[case::zero_dispatchers(NominalStreamOpts::default().with_request_dispatcher_tasks(0))]
fn try_build_rejects_zero_options_before_creating_files(#[case] opts: NominalStreamOpts) {
    let directory = tempfile::tempdir().unwrap();
    let file = directory.path().join("data.avro");

    let result = NominalDatasetStreamBuilder::new()
        .stream_to_file(&file)
        .with_options(opts)
        .try_build();

    assert!(matches!(result, Err(StreamBuildError::Invalid(_))));
    assert!(!file.exists());
}

#[test]
#[should_panic(expected = "request_dispatcher_tasks must be greater than zero")]
fn new_with_consumer_rejects_zero_dispatchers() {
    NominalDatasetStream::new_with_consumer(
        DiscardingConsumer,
        NominalStreamOpts::default().with_request_dispatcher_tasks(0),
    );
}

#[derive(Debug)]
struct DiscardingConsumer;

impl WriteRequestConsumer for DiscardingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Ok(())
    }
}

#[test]
fn try_enqueue_many_admits_an_oversized_batch_into_an_empty_buffer() {
    let stream = NominalDatasetStream::new_with_consumer(
        DiscardingConsumer,
        NominalStreamOpts::default().with_max_points_per_record(10),
    );
    assert!(
        stream.has_capacity(1_000),
        "an empty buffer admits any batch"
    );
    let mut entries = Vec::with_capacity(4);
    entries.push((
        ChannelDescriptor::new("large"),
        vec![DoublePoint::default(); 25].into_points(),
    ));
    entries.push((
        ChannelDescriptor::new("small"),
        vec![DoublePoint::default(); 5].into_points(),
    ));
    assert!(stream.try_enqueue_many(&mut entries));
    assert!(entries.is_empty());
    assert_eq!(
        entries.capacity(),
        4,
        "the caller's allocation is kept for reuse"
    );
    assert!(stream.flush_with_timeout(Duration::from_secs(5)));
}

#[test]
fn with_tls_config_is_rejected_on_the_v1_transport() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let tls_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(rustls::RootCertStore::empty())
    .with_no_client_auth();
    let result = core_builder(&runtime)
        .with_tls_config(tls_config)
        .try_build();
    assert!(
        matches!(result, Err(StreamBuildError::Invalid(message)) if message.contains("v2-grpc")),
        "custom TLS must not be silently ignored on v1"
    );
}

#[derive(Debug)]
struct FailingConsumer;

impl WriteRequestConsumer for FailingConsumer {
    fn consume(&self, _request: &WriteRequestNominal) -> crate::consumer::ConsumerResult<()> {
        Err(crate::consumer::ConsumerError::RequestError(
            "unavailable".to_string(),
        ))
    }
}

#[test]
fn bandwidth_snapshot_counts_points_a_custom_consumer_failed() {
    let stream = NominalDatasetStream::new_with_consumer(
        FailingConsumer,
        NominalStreamOpts::default().with_max_request_delay(Duration::from_millis(5)),
    );
    stream.enqueue(
        &ChannelDescriptor::new("lost"),
        vec![DoublePoint::default(); 7],
    );
    stream.flush();

    let snapshot = stream.bandwidth_snapshot();
    assert_eq!(snapshot.transport, StreamTransport::V1Http);
    assert_eq!(snapshot.points_failed, 7);
    assert_eq!(
        (
            snapshot.points_sent,
            snapshot.points_acked,
            snapshot.points_spilled_to_fallback,
            snapshot.wire_bytes_sent,
        ),
        (0, 0, 0, 0),
        "only the Core consumer counts sends"
    );
}

/// A minimal HTTP/1.1 server that answers every request with `204 No Content` and records the
/// `Content-Length` of each request body.
fn start_recording_http_server() -> (String, Arc<Mutex<Vec<usize>>>) {
    use std::io::BufRead;
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Write;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/api", listener.local_addr().unwrap());
    let body_lengths = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&body_lengths);
    thread::spawn(move || {
        for connection in listener.incoming() {
            let Ok(connection) = connection else { return };
            let recorded = Arc::clone(&recorded);
            thread::spawn(move || {
                let mut writer = connection.try_clone().unwrap();
                let mut reader = BufReader::new(connection);
                loop {
                    let mut content_length = 0;
                    let mut line = String::new();
                    loop {
                        line.clear();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let header = line.trim_end();
                        if header.is_empty() {
                            break;
                        }
                        if let Some((name, value)) = header.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                content_length = value.trim().parse().unwrap();
                            }
                        }
                    }
                    let mut body = vec![0; content_length];
                    if reader.read_exact(&mut body).is_err() {
                        return;
                    }
                    recorded.lock().push(content_length);
                    if writer
                        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                        .is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (url, body_lengths)
}

#[test]
fn core_stream_reports_exact_request_body_bytes_and_acks() {
    let (url, body_lengths) = start_recording_http_server();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let stream = core_builder(&runtime)
        .with_options(
            NominalStreamOpts::default()
                .with_base_api_url(url)
                .with_max_points_per_record(400),
        )
        .try_build()
        .unwrap();
    for start in (0..1_000).step_by(100) {
        let points: Vec<DoublePoint> = (start..start + 100)
            .map(|i| DoublePoint {
                timestamp: Some(Duration::from_millis(1_700_000_000_000 + i).into_timestamp()),
                value: 1.0,
            })
            .collect();
        stream.enqueue(&ChannelDescriptor::new("constant"), points);
    }
    stream.flush();

    let snapshot = stream.bandwidth_snapshot();
    let body_lengths = body_lengths.lock().clone();
    assert_eq!(snapshot.points_sent, 1_000);
    assert_eq!(snapshot.points_acked, 1_000);
    assert_eq!(
        (snapshot.points_spilled_to_fallback, snapshot.points_failed),
        (0, 0)
    );
    assert_eq!(snapshot.requests_or_chunks_sent, body_lengths.len() as u64);
    assert_eq!(
        snapshot.wire_bytes_sent,
        body_lengths.iter().sum::<usize>() as u64,
        "wire bytes are the request bodies the server received"
    );
    assert!(
        snapshot.compression_ratio().unwrap() > 1.0,
        "constant values compress: {snapshot:?}"
    );
}

#[rstest::rstest]
#[case::with_fallback(true)]
#[case::without_fallback(false)]
fn core_failures_count_as_spilled_or_failed(#[case] with_fallback: bool) {
    // Nothing listens on a port that was just released, so every request fails to connect.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let mut builder = core_builder(&runtime).with_options(
        NominalStreamOpts::default().with_base_api_url(format!("http://127.0.0.1:{port}/api")),
    );
    if with_fallback {
        builder = builder.with_file_fallback(directory.path().join("fallback.avro"));
    }
    let stream = builder.try_build().unwrap();
    // The Avro fallback requires timestamps.
    let points: Vec<DoublePoint> = (0..5)
        .map(|i| DoublePoint {
            timestamp: Some(Duration::from_secs(1_700_000_000 + i).into_timestamp()),
            value: i as f64,
        })
        .collect();
    stream.enqueue(&ChannelDescriptor::new("undeliverable"), points);
    stream.flush();

    let snapshot = stream.bandwidth_snapshot();
    assert_eq!(
        snapshot.points_sent, 5,
        "the Core consumer attempted the request"
    );
    assert!(snapshot.wire_bytes_sent > 0);
    assert_eq!(snapshot.points_acked, 0);
    let (spilled, failed) = if with_fallback { (5, 0) } else { (0, 5) };
    assert_eq!(snapshot.points_spilled_to_fallback, spilled);
    assert_eq!(snapshot.points_failed, failed);
}
