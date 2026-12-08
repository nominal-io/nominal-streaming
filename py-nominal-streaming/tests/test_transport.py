"""Transport option tests; run after maturin develop. Nothing here opens a v2 stream."""

import pathlib
import tempfile
import unittest

from nominal_streaming import NominalDatasetStream, PyNominalStreamOpts
from nominal_streaming._nominal_streaming import PyNominalDatasetStream

TRANSPORTS = ("v1-http", "v2-grpc")
UNKNOWN_TRANSPORTS = ("grpc", "V2-GRPC", "v2_grpc", " v2-grpc", "")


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

    def test_explicit_v1_http_streams_to_a_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "data.avro"
            stream = PyNominalDatasetStream(PyNominalStreamOpts(transport="v1-http")).to_file(path)
            stream.open()
            stream.enqueue("channel", 1, 1.0)
            stream.close()
            self.assertGreater(path.stat().st_size, 0)


if __name__ == "__main__":
    unittest.main()
