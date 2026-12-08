"""Transport option tests; run after maturin develop with fastavro installed.

No test needs a server: streams to Core point at a loopback port that refuses connections.
"""

import pathlib
import signal
import socket
import subprocess
import sys
import tempfile
import unittest

from fastavro import reader
from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts
from nominal_streaming._nominal_streaming import PyNominalDatasetStream

TRANSPORTS = ("v1-http", "v2-grpc")
UNKNOWN_TRANSPORTS = ("grpc", "V2-GRPC", "v2_grpc", " v2-grpc", "")
DATASET_RID = "ri.catalog.main.dataset.00000000-0000-0000-0000-000000000000"

# A stream that hangs in native code can do so while holding the GIL, where nothing in this
# process could time it out. Streams that talk to Core therefore run in a child process, which
# is killed after this long.
HARD_TIMEOUT_SECS = 30

# Streams `points` points to Core through the public wrapper. `file` and `fallback` are paths
# for `to_file` and `with_file_fallback`, or empty to leave those unset.
CORE_STREAM_SCRIPT = """
import pathlib
import sys

from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts

transport, base_api_url, dataset_rid, file, fallback, points = sys.argv[1:]
opts = PyNominalStreamOpts(transport=transport, base_api_url=base_api_url)
stream = NominalDatasetStream("token", opts).with_core_consumer(dataset_rid)
if file:
    stream = stream.to_file(pathlib.Path(file))
if fallback:
    stream = stream.with_file_fallback(pathlib.Path(fallback))
with stream:
    print("opened", flush=True)
    for index in range(int(points)):
        stream.enqueue("channel", index + 1, 1.0)
print("closed", flush=True)
"""


def unreachable_base_api_url():
    """A base API URL on a loopback port that was reserved and released, so nothing listens on it."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    return f"http://127.0.0.1:{port}/api"


def read_records(path):
    with path.open("rb") as file:
        return [(record["channel"], record["timestamps"], record["values"]) for record in reader(file)]


class TransportTests(unittest.TestCase):
    def test_default_is_v1_http(self):
        opts = PyNominalStreamOpts()
        self.assertEqual(opts.transport, "v1-http")
        self.assertIn("transport='v1-http'", repr(opts))

    def test_constructor_argument(self):
        for name in TRANSPORTS:
            with self.subTest(name=name):
                opts = PyNominalStreamOpts(transport=name)
                self.assertEqual(opts.transport, name)
                self.assertIn(f"transport='{name}'", repr(opts))
                self.assertEqual(str(opts), repr(opts))
        with self.assertRaises(TypeError):
            PyNominalStreamOpts("v2-grpc")

    def test_fluent_setter(self):
        opts = PyNominalStreamOpts()
        for name in ("v2-grpc", "v1-http"):
            with self.subTest(name=name):
                self.assertIs(opts.with_transport(name), opts)
                self.assertEqual(opts.transport, name)
                self.assertIn(f"transport='{name}'", repr(opts))
        chained = PyNominalStreamOpts().with_transport("v2-grpc").with_track_metrics(True)
        self.assertEqual(chained.transport, "v2-grpc")

    def test_getter_is_read_only(self):
        opts = PyNominalStreamOpts()
        with self.assertRaises(AttributeError):
            setattr(opts, "transport", "v2-grpc")
        self.assertEqual(opts.transport, "v1-http")

    def test_unknown_name_raises_value_error(self):
        for name in UNKNOWN_TRANSPORTS:
            with self.subTest(name=name):
                message = f'unknown transport "{name}", expected "v1-http" or "v2-grpc"'
                with self.assertRaises(ValueError) as raised:
                    PyNominalStreamOpts(transport=name)
                self.assertEqual(str(raised.exception), message)
                opts = PyNominalStreamOpts(transport="v2-grpc")
                with self.assertRaises(ValueError) as raised:
                    opts.with_transport(name)
                self.assertEqual(str(raised.exception), message)
                self.assertEqual(opts.transport, "v2-grpc")

    def test_non_string_name_raises_type_error(self):
        with self.assertRaises(TypeError):
            PyNominalStreamOpts(transport=None)
        opts = PyNominalStreamOpts()
        with self.assertRaises(TypeError):
            opts.with_transport(2)
        self.assertEqual(opts.transport, "v1-http")

    def test_factory_forwards_transport(self):
        default = NominalDatasetStream.create("unused", "https://example.invalid")
        self.assertEqual(default._opts.transport, "v1-http")
        stream = NominalDatasetStream.create("unused", "https://example.invalid", transport="v2-grpc")
        self.assertEqual(stream._opts.transport, "v2-grpc")
        with self.assertRaisesRegex(ValueError, "unknown transport"):
            NominalDatasetStream.create("unused", "https://example.invalid", transport="grpc")


class FileTargetTests(unittest.TestCase):
    """What each transport does with `to_file` and `with_file_fallback`."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = pathlib.Path(directory.name)
        self.base_api_url = unreachable_base_api_url()

    def native_stream(self, transport):
        return PyNominalDatasetStream(PyNominalStreamOpts(transport=transport, base_api_url=self.base_api_url))

    def assert_open_rejected(self, stream, message):
        """The configuration is only checked by `open()`, which must not create any file."""
        for _ in range(2):
            with self.assertRaises(RuntimeError) as raised:
                stream.open()
            self.assertEqual(str(raised.exception), f"invalid stream configuration: {message}")
        self.assertEqual(list(self.directory.iterdir()), [])

    def run_core_stream(self, transport, *, file="", fallback="", points=0):
        """Open, write to and close a stream to Core in a child process, failing if it does not finish."""
        isolated = ["-I"] if sys.flags.isolated else []
        arguments = [transport, self.base_api_url, DATASET_RID, str(file), str(fallback), str(points)]
        try:
            finished = subprocess.run(
                [sys.executable, *isolated, "-c", CORE_STREAM_SCRIPT, *arguments],
                capture_output=True,
                text=True,
                timeout=HARD_TIMEOUT_SECS,
                check=False,
            )
        except subprocess.TimeoutExpired as hung:
            raise self.failureException(
                f"{transport} stream still running after {HARD_TIMEOUT_SECS}s; it had printed {hung.stdout!r}"
            ) from None
        self.assertEqual((finished.returncode, finished.stderr), (0, ""))
        self.assertEqual(finished.stdout.split(), ["opened", "closed"])

    def test_v2_grpc_to_file_alone_fails_at_open_without_creating_the_file(self):
        path = self.directory / "data.avro"
        stream = self.native_stream("v2-grpc").to_file(path)
        self.assert_open_rejected(stream, "the v2-grpc transport requires stream_to_core")
        self.assertFalse(path.exists())

    def test_v2_grpc_core_with_to_file_fails_at_open_without_creating_the_file(self):
        path = self.directory / "data.avro"
        stream = self.native_stream("v2-grpc").with_core_consumer(DATASET_RID, "token").to_file(path)
        self.assert_open_rejected(stream, "stream_to_file is not supported with the v2-grpc transport")
        self.assertFalse(path.exists())

    def test_v2_grpc_core_with_file_fallback_fails_at_open(self):
        fallback = self.directory / "fallback.avro"
        stream = self.native_stream("v2-grpc").with_core_consumer(DATASET_RID, "token").with_file_fallback(fallback)
        self.assert_open_rejected(stream, "with_file_fallback is not supported with the v2-grpc transport")

    def test_v2_grpc_rejection_reaches_the_public_wrapper(self):
        path = self.directory / "data.avro"
        sigint_handler = signal.getsignal(signal.SIGINT)
        stream = NominalDatasetStream(opts=PyNominalStreamOpts(transport="v2-grpc")).to_file(path)
        with self.assertRaisesRegex(RuntimeError, "the v2-grpc transport requires stream_to_core"):
            with stream:
                self.fail("the stream opened")
        self.assertIs(signal.getsignal(signal.SIGINT), sigint_handler)
        self.assertFalse(path.exists())

    def test_stream_rejected_for_v2_grpc_opens_once_switched_to_v1_http(self):
        path = self.directory / "data.avro"
        stream = self.native_stream("v2-grpc").to_file(path)
        with self.assertRaises(RuntimeError):
            stream.open()
        stream.with_options(PyNominalStreamOpts(transport="v1-http")).open()
        stream.enqueue("channel", 1, 1.0)
        stream.close()
        self.assertEqual(read_records(path), [("channel", [1], [1.0])])

    def test_idle_v2_grpc_stream_opens_and_closes_while_core_is_unreachable(self):
        self.run_core_stream("v2-grpc")

    def test_v1_http_to_file_alone_still_writes_the_file(self):
        path = self.directory / "data.avro"
        stream = self.native_stream("v1-http").to_file(path)
        stream.open()
        stream.enqueue("channel", 1, 1.0)
        stream.close()
        self.assertEqual(read_records(path), [("channel", [1], [1.0])])

    def test_v1_http_core_with_to_file_still_writes_the_file(self):
        path = self.directory / "data.avro"
        self.run_core_stream("v1-http", file=path, points=1)
        self.assertEqual(read_records(path), [("channel", [1], [1.0])])

    def test_v1_http_core_with_file_fallback_still_falls_back(self):
        fallback = self.directory / "fallback.avro"
        self.run_core_stream("v1-http", fallback=fallback)
        self.assertEqual(list(self.directory.iterdir()), [])
        self.run_core_stream("v1-http", fallback=fallback, points=1)
        (written,) = self.directory.iterdir()
        self.assertRegex(written.name, r"^fallback_\d{8}_\d{6}\.avro$")
        self.assertEqual(read_records(written), [("channel", [1], [1.0])])


if __name__ == "__main__":
    unittest.main()
