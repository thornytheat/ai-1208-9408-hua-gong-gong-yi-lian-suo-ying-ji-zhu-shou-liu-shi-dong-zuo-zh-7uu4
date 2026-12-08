from __future__ import annotations

import unittest

from chem_interlock_stream.stress_probe import SplitMode, StressProbeService


class TestStressProbe(unittest.TestCase):
    def test_split_equivalence_across_all_four_modes(self) -> None:
        payload = StressProbeService.build_realistic_payload(20, seed=11, include_bom=True)
        report = StressProbeService.run_split_equivalence(payload, seed=11)
        self.assertTrue(report.passed, msg=f"Mismatches: {report.mismatches}")
        self.assertEqual(report.frame_count, 20)
        self.assertEqual(
            report.modes_checked,
            (
                SplitMode.WHOLE.value,
                SplitMode.ONE_BYTE.value,
                SplitMode.RANDOM_CUT.value,
                SplitMode.UTF8_BOUNDARY.value,
            ),
        )

    def test_split_equivalence_with_corrupted_fragments_and_resync(self) -> None:
        valid = StressProbeService.build_realistic_payload(6, seed=3, include_bom=False)
        corrupted = b"[ACT:99|monitor|note=\"broken\n" + b"\xff\xfe" + valid
        report = StressProbeService.run_split_equivalence(corrupted, seed=5)
        self.assertTrue(report.passed, msg=f"Mismatches: {report.mismatches}")
        self.assertEqual(report.frame_count, 6)

    def test_benchmark_reports_throughput_p95_and_bounded_memory(self) -> None:
        report = StressProbeService.run_benchmark(items=250, chunk_size=64, seed=9)
        self.assertEqual(report.committed_count, 250)
        self.assertEqual(report.quarantined_count, 0)
        self.assertGreater(report.throughput_frames_per_sec, 100.0)
        self.assertGreater(report.p95_latency_us, 0.0)
        self.assertGreater(report.peak_memory_bytes, 0)
        self.assertLess(report.peak_memory_bytes, 64 * 1024 * 1024)

    def test_adversarial_fuzz_recovers_valid_trailing_frames(self) -> None:
        report = StressProbeService.run_adversarial_fuzz(cases=24, seed=42)
        self.assertTrue(report.equivalence_passed)
        self.assertEqual(report.cases_executed, 24)
        self.assertEqual(report.valid_frames_recovered, 24)
        self.assertGreaterEqual(report.quarantined_anomalies, 24)
        self.assertGreater(report.breaker_trips, 0)
        self.assertIn("CRC_MISMATCH", report.error_code_histogram)
        self.assertIn("UNTERMINATED_STRING", report.error_code_histogram)

    def test_realistic_payload_contains_multibyte_labels_and_bom(self) -> None:
        raw = StressProbeService.build_realistic_payload(5, seed=1, include_bom=True)
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        decoded = raw[3:].decode("utf-8")
        self.assertIn("硝化反应釜-R01", decoded)
        self.assertIn("valve={", decoded)

    def test_fuzz_is_deterministic_for_fixed_seed(self) -> None:
        r1 = StressProbeService.run_adversarial_fuzz(cases=12, seed=123)
        r2 = StressProbeService.run_adversarial_fuzz(cases=12, seed=123)
        self.assertEqual(r1, r2)


if __name__ == "__main__":
    unittest.main()
