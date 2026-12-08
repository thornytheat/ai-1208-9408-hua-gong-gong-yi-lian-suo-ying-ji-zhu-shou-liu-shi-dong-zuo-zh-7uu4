from __future__ import annotations

import unittest

from chem_interlock_stream.reactor_pipe import (
    PipeConfig,
    PipeError,
    PipeErrorCode,
    PipeState,
    ReactorPipeService,
)


class TestReactorPipe(unittest.TestCase):
    def test_register_and_push_pull_offsets(self) -> None:
        pipe = ReactorPipeService(PipeConfig(max_buffer_bytes=256, max_chunk_bytes=128))
        pipe.register_session("r01")
        e1 = pipe.push_chunk("r01", b"abcde")
        e2 = pipe.push_chunk("r01", b"123456")
        self.assertEqual((e1.byte_start, e1.byte_end), (0, 5))
        self.assertEqual((e2.byte_start, e2.byte_end), (5, 11))

        pulled = pipe.pull_chunks("r01")
        self.assertEqual(b"".join(p.data for p in pulled), b"abcde123456")
        metrics = pipe.get_metrics("r01")
        self.assertEqual(metrics.buffered_bytes, 0)
        self.assertEqual(metrics.total_bytes_in, 11)
        self.assertEqual(metrics.total_bytes_out, 11)

    def test_backpressure_watermark_hysteresis(self) -> None:
        pipe = ReactorPipeService(
            PipeConfig(
                max_buffer_bytes=100,
                high_watermark_ratio=0.8,
                low_watermark_ratio=0.3,
                max_chunk_bytes=50,
            )
        )
        pipe.register_session("r02")
        c1 = pipe.push_chunk("r02", b"x" * 40)
        self.assertFalse(c1.backpressure_active)
        c2 = pipe.push_chunk("r02", b"y" * 45)
        self.assertTrue(c2.backpressure_active)
        self.assertEqual(pipe.get_metrics("r02").state, PipeState.BACKPRESSURE)
        self.assertEqual(pipe.get_metrics("r02").backpressure_events, 1)

        # Drain only 40 bytes -> 45 remaining (> low watermark 30), stays in BACKPRESSURE.
        pulled1 = pipe.pull_chunks("r02", max_bytes=40)
        self.assertEqual(len(pulled1[0].data), 40)
        self.assertEqual(pipe.get_metrics("r02").state, PipeState.BACKPRESSURE)

        # Drain 20 more -> 25 remaining (<= low watermark 30), returns to OPEN.
        pulled2 = pipe.pull_chunks("r02", max_bytes=20)
        self.assertEqual(len(pulled2[0].data), 20)
        self.assertEqual(pipe.get_metrics("r02").state, PipeState.OPEN)

    def test_buffer_overflow_guard_preserves_existing_queue(self) -> None:
        pipe = ReactorPipeService(PipeConfig(max_buffer_bytes=64, max_chunk_bytes=64))
        pipe.register_session("r03")
        pipe.push_chunk("r03", b"a" * 50)
        with self.assertRaises(PipeError) as ctx:
            pipe.push_chunk("r03", b"b" * 20)
        self.assertEqual(ctx.exception.code, PipeErrorCode.BUFFER_OVERFLOW)
        self.assertEqual(pipe.get_metrics("r03").buffered_bytes, 50)
        drained = pipe.pull_chunks("r03")
        self.assertEqual(b"".join(c.data for c in drained), b"a" * 50)

    def test_abort_drops_buffered_bytes_and_blocks_pushes(self) -> None:
        pipe = ReactorPipeService(PipeConfig(max_buffer_bytes=128, max_chunk_bytes=64))
        pipe.register_session("r04")
        pipe.push_chunk("r04", b"pending-payload")
        dropped = pipe.abort_session("r04")
        self.assertEqual(dropped, len(b"pending-payload"))
        self.assertEqual(pipe.get_metrics("r04").state, PipeState.ABORTED)
        with self.assertRaises(PipeError) as ctx:
            pipe.push_chunk("r04", b"more")
        self.assertEqual(ctx.exception.code, PipeErrorCode.SESSION_NOT_WRITABLE)

    def test_multi_reactor_isolation(self) -> None:
        pipe = ReactorPipeService()
        pipe.register_session("r-alpha")
        pipe.register_session("r-beta")
        pipe.push_chunk("r-alpha", b"alpha-frame")
        pipe.push_chunk("r-beta", b"beta-frame")
        pipe.abort_session("r-alpha")
        self.assertEqual(pipe.get_metrics("r-alpha").state, PipeState.ABORTED)
        self.assertEqual(pipe.get_metrics("r-beta").state, PipeState.OPEN)
        beta_data = b"".join(c.data for c in pipe.pull_chunks("r-beta"))
        self.assertEqual(beta_data, b"beta-frame")

    def test_draining_transitions_to_closed_after_pull(self) -> None:
        pipe = ReactorPipeService()
        pipe.register_session("r05")
        pipe.push_chunk("r05", b"tail")
        pipe.mark_draining("r05")
        self.assertEqual(pipe.get_metrics("r05").state, PipeState.DRAINING)
        with self.assertRaises(PipeError) as ctx:
            pipe.push_chunk("r05", b"extra")
        self.assertEqual(ctx.exception.code, PipeErrorCode.SESSION_NOT_WRITABLE)
        pulled = pipe.pull_chunks("r05")
        self.assertEqual(pulled[0].data, b"tail")
        self.assertEqual(pipe.get_metrics("r05").state, PipeState.CLOSED)


if __name__ == "__main__":
    unittest.main()
