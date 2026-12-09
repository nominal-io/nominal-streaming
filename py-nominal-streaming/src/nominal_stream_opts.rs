//! The Python-exposed stream configuration class (Rust side).

use std::fmt;
use std::time::Duration;

use nominal_streaming::client::ProductAgent;
use nominal_streaming::stream::NominalStreamOpts;
use nominal_streaming::v2::StreamTransport;
use nominal_streaming::v2::V2Compression;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

use crate::nominal_dataset_stream::DICT_METRIC_CHANNELS;

fn parse_transport(value: &str) -> PyResult<StreamTransport> {
    match value {
        "v1-http" => Ok(StreamTransport::V1Http),
        "v2-grpc" => Ok(StreamTransport::V2Grpc),
        other => Err(PyValueError::new_err(format!(
            "invalid transport {other:?}: expected 'v1-http' or 'v2-grpc'"
        ))),
    }
}

fn format_transport(transport: StreamTransport) -> &'static str {
    match transport {
        StreamTransport::V1Http => "v1-http",
        StreamTransport::V2Grpc => "v2-grpc",
        _ => "unknown",
    }
}

fn parse_v2_compression(value: &str) -> PyResult<V2Compression> {
    match value {
        "none" => Ok(V2Compression::None),
        "gzip" => Ok(V2Compression::Gzip),
        "zstd" => Ok(V2Compression::Zstd),
        other => Err(PyValueError::new_err(format!(
            "invalid v2 compression {other:?}: expected 'none', 'gzip', or 'zstd'"
        ))),
    }
}

// `from_py_object` opts in to the derived `FromPyObject`, which pyo3 0.29 deprecates as an
// implicit behaviour for `Clone` pyclasses. It is required here: `NominalDatasetStream` takes
// this class by value (see `nominal_dataset_stream.rs`).
#[pyclass(from_py_object)]
#[derive(Debug, Clone)]
pub struct PyNominalStreamOpts {
    pub inner: NominalStreamOpts,

    #[pyo3(get)]
    pub num_runtime_workers: usize,
}

impl fmt::Display for PyNominalStreamOpts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "NominalStreamOpts(max_points_per_batch={}, max_request_delay_secs{}, max_buffered_requests={}, num_upload_workers={}, num_runtime_workers={}, base_api_url='{}', track_metrics={}, user_agent='{}', transport='{}')",
            self.inner.max_points_per_record,
            self.inner.max_request_delay.as_secs_f64(),
            self.inner.max_buffered_requests,
            self.inner.request_dispatcher_tasks,
            self.num_runtime_workers,
            self.inner.base_api_url,
            self.inner.track_metrics,
            self.inner.user_agent,
            format_transport(self.inner.transport),
        )
    }
}

#[pymethods]
impl PyNominalStreamOpts {
    #[new]
    #[pyo3(signature = (
        *,
        max_points_per_batch=250_000,
        max_request_delay_secs=0.1,
        max_buffered_requests=4,
        num_upload_workers=8,
        num_runtime_workers=8,
        base_api_url="https://api.gov.nominal.io/api",
        track_metrics=false,
        transport="v1-http",
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        max_points_per_batch: usize,
        max_request_delay_secs: f64,
        max_buffered_requests: usize,
        num_upload_workers: usize,
        num_runtime_workers: usize,
        base_api_url: &str,
        track_metrics: bool,
        transport: &str,
    ) -> PyResult<Self> {
        let transport = parse_transport(transport)?;
        Ok(PyNominalStreamOpts {
            inner: NominalStreamOpts::default()
                .with_max_points_per_record(max_points_per_batch)
                .with_max_request_delay(Duration::from_secs_f64(max_request_delay_secs))
                .with_max_buffered_requests(max_buffered_requests)
                .with_request_dispatcher_tasks(num_upload_workers)
                .with_base_api_url(base_api_url)
                .with_track_metrics(track_metrics)
                .with_additional_metric_channels(DICT_METRIC_CHANNELS)
                .with_transport(transport),
            num_runtime_workers,
        })
    }

    #[getter]
    fn transport(&self) -> &'static str {
        format_transport(self.inner.transport)
    }

    fn with_transport<'py>(
        mut slf: PyRefMut<'py, Self>,
        transport: &str,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.inner.transport = parse_transport(transport)?;
        Ok(slf)
    }

    fn with_v2_pool_size(mut slf: PyRefMut<'_, Self>, n: usize) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.v2_opts.pool_size = n;
        Ok(slf)
    }

    fn with_v2_max_in_flight_per_stream(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.v2_opts.max_in_flight_per_stream = n;
        Ok(slf)
    }

    fn with_v2_max_chunk_bytes(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.v2_opts.max_chunk_bytes = n;
        Ok(slf)
    }

    fn with_v2_global_byte_budget(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.v2_opts.global_byte_budget = n;
        Ok(slf)
    }

    /// Maximum time `close()` waits for outstanding acknowledgments, in seconds.
    fn with_v2_close_timeout_secs(
        mut slf: PyRefMut<'_, Self>,
        secs: f64,
    ) -> PyResult<PyRefMut<'_, Self>> {
        if !secs.is_finite() || secs <= 0.0 {
            return Err(PyValueError::new_err(format!(
                "close timeout must be a finite number of seconds > 0, got {secs}"
            )));
        }
        let duration = Duration::try_from_secs_f64(secs).map_err(|e| {
            PyValueError::new_err(format!("invalid close timeout seconds {secs}: {e}"))
        })?;
        slf.inner.v2_opts = slf.inner.v2_opts.clone().with_close_timeout(duration);
        Ok(slf)
    }

    fn with_v2_max_chunk_retries(
        mut slf: PyRefMut<'_, Self>,
        retries: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.v2_opts = slf.inner.v2_opts.clone().with_max_chunk_retries(retries);
        Ok(slf)
    }

    fn with_v2_max_ready_chunks_per_stream(
        mut slf: PyRefMut<'_, Self>,
        max_chunks: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        if max_chunks < 1 {
            return Err(PyValueError::new_err(
                "max ready chunks per stream must be >= 1",
            ));
        }
        slf.inner.v2_opts = slf
            .inner
            .v2_opts
            .clone()
            .with_max_ready_chunks_per_stream(max_chunks);
        Ok(slf)
    }

    fn with_v2_compression<'py>(
        mut slf: PyRefMut<'py, Self>,
        compression: &str,
    ) -> PyResult<PyRefMut<'py, Self>> {
        slf.inner.v2_opts.compression = parse_v2_compression(compression)?;
        Ok(slf)
    }

    #[getter]
    fn track_metrics(&self) -> bool {
        self.inner.track_metrics
    }

    fn with_track_metrics(mut slf: PyRefMut<'_, Self>, enabled: bool) -> PyRefMut<'_, Self> {
        slf.inner.track_metrics = enabled;
        slf
    }

    #[getter]
    fn max_points_per_batch(&self) -> PyResult<usize> {
        Ok(self.inner.max_points_per_record)
    }

    #[getter]
    fn max_request_delay_secs(&self) -> PyResult<f64> {
        Ok(self.inner.max_request_delay.as_secs_f64())
    }

    #[getter]
    fn max_buffered_requests(&self) -> PyResult<usize> {
        Ok(self.inner.max_buffered_requests)
    }

    #[getter]
    fn num_upload_workers(&self) -> PyResult<usize> {
        Ok(self.inner.request_dispatcher_tasks)
    }

    #[getter]
    fn base_api_url(&self) -> PyResult<String> {
        Ok(self.inner.base_api_url.clone())
    }

    fn with_max_points_per_batch(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.max_points_per_record = n;
        Ok(slf)
    }

    fn with_max_request_delay_secs(
        mut slf: PyRefMut<'_, Self>,
        delay_secs: f64,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.max_request_delay = Duration::from_secs_f64(delay_secs);
        Ok(slf)
    }

    fn with_max_buffered_requests(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.max_buffered_requests = n;
        Ok(slf)
    }

    fn with_num_upload_workers(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.request_dispatcher_tasks = n;
        Ok(slf)
    }

    fn with_num_runtime_workers(
        mut slf: PyRefMut<'_, Self>,
        n: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.num_runtime_workers = n;
        Ok(slf)
    }

    fn with_api_base_url(mut slf: PyRefMut<'_, Self>, url: String) -> PyResult<PyRefMut<'_, Self>> {
        slf.inner.base_api_url = url;
        Ok(slf)
    }

    #[getter]
    fn user_agent(&self) -> String {
        self.inner.user_agent.to_string()
    }

    fn with_user_agent<'py>(
        mut slf: PyRefMut<'py, Self>,
        name: &str,
        version: &str,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let agent =
            ProductAgent::new(name, version).map_err(|e| PyValueError::new_err(e.to_string()))?;
        slf.inner.user_agent = agent;
        Ok(slf)
    }

    fn __repr__(&self) -> PyResult<String> {
        Ok(self.to_string())
    }

    fn __str__(&self) -> String {
        self.to_string()
    }
}
