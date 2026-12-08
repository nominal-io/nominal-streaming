from __future__ import annotations

import unittest

from nominal_streaming import PyNominalStreamOpts


class TestV2TransportOpts(unittest.TestCase):
    def test_default_transport_is_v1_http(self) -> None:
        opts = PyNominalStreamOpts()
        self.assertEqual(opts.transport, "v1-http")
        self.assertIn("transport='v1-http'", str(opts))

    def test_constructor_accepts_v2_grpc(self) -> None:
        opts = PyNominalStreamOpts(transport="v2-grpc")
        self.assertEqual(opts.transport, "v2-grpc")
        self.assertIn("transport='v2-grpc'", str(opts))

    def test_with_transport_fluent_setter(self) -> None:
        opts = PyNominalStreamOpts().with_transport("v2-grpc")
        self.assertEqual(opts.transport, "v2-grpc")
        opts = opts.with_transport("v1-http")
        self.assertEqual(opts.transport, "v1-http")

    def test_invalid_transport_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            PyNominalStreamOpts(transport="v3-quic")
        with self.assertRaises(ValueError):
            PyNominalStreamOpts().with_transport("grpc")

    def test_v2_tuning_setters(self) -> None:
        opts = (
            PyNominalStreamOpts(transport="v2-grpc")
            .with_v2_pool_size(2)
            .with_v2_max_in_flight_per_stream(8)
            .with_v2_max_chunk_bytes(1024 * 1024)
            .with_v2_global_byte_budget(16 * 1024 * 1024)
            .with_v2_compression("gzip")
            .with_v2_compression("zstd")
        )
        self.assertEqual(opts.transport, "v2-grpc")

        with self.assertRaises(ValueError):
            opts.with_v2_compression("lz4")


if __name__ == "__main__":
    unittest.main()
