from __future__ import annotations

import unittest

from chem_interlock_stream.abort_bin import (
    AbortBinConfig,
    AbortBinService,
    QuarantineCategory,
)
from chem_interlock_stream.frame_lexer import LexerAnomaly, LexerErrorCode
from chem_interlock_stream.hazard_fsm import FsmRejectCode, FsmRejection, InterlockCommand
from chem_interlock_stream.param_breaker import (
    BreakerDecision,
    BreakerVerdict,
    NormalizedMetrics,
    TripReasonCode,
)
from chem_interlock_stream.plant_ledger import LedgerError, LedgerErrorCode


class TestAbortBin(unittest.TestCase):
    def test_quarantine_lexer_anomaly_and_summary_counts(self) -> None:
        sink = AbortBinService()
        anomaly = LexerAnomaly(
            session_id="s1",
            code=LexerErrorCode.FRAME_TOO_LARGE,
            raw_fragment="[ACT:1|quench|" + ("x" * 300),
            byte_start=10,
            byte_end=350,
            codepoint_start=10,
            codepoint_end=350,
            resynced=True,
        )
        ticket = sink.quarantine_lexer_anomaly(anomaly, envelope_version=1)
        self.assertEqual(ticket.category, QuarantineCategory.LEXER_CORRUPTION)
        self.assertLessEqual(len(ticket.raw_excerpt), 180)
        summary = sink.get_summary("s1")
        self.assertEqual(summary.total_tickets, 1)
        self.assertEqual(summary.quarantined_bytes, 340)

    def test_quarantine_fsm_rejection_maps_categories(self) -> None:
        sink = AbortBinService()
        crc_rej = FsmRejection(
            session_id="s1",
            seq_text="2",
            command_text="quench",
            code=FsmRejectCode.CRC_MISMATCH,
            detail="bad crc",
            envelope_version=1,
            byte_start=0,
            byte_end=30,
        )
        stale_rej = FsmRejection(
            session_id="s1",
            seq_text="3",
            command_text="vent",
            code=FsmRejectCode.STALE_ENVELOPE_VERSION,
            detail="stale version",
            envelope_version=1,
            byte_start=30,
            byte_end=60,
        )
        t1 = sink.quarantine_fsm_rejection(crc_rej)
        t2 = sink.quarantine_fsm_rejection(stale_rej)
        self.assertEqual(t1.category, QuarantineCategory.CRC_FAILURE)
        self.assertEqual(t2.category, QuarantineCategory.ENVELOPE_STALE)

    def test_quarantine_breaker_trip_and_ledger_conflict(self) -> None:
        sink = AbortBinService()
        verdict = BreakerVerdict(
            session_id="s2",
            seq=4,
            command=InterlockCommand.VENT,
            decision=BreakerDecision.TRIP_CIRCUIT,
            envelope_version=2,
            metrics=NormalizedMetrics(230.0, 9.0, None, 50.0, "R01"),
            trip_reasons=(TripReasonCode.TEMP_OVER_ENVELOPE,),
            detail="TEMP_OVER_ENVELOPE",
            early_emit_allowed=False,
        )
        t1 = sink.quarantine_breaker_trip(verdict, byte_start=100, byte_end=150)
        self.assertEqual(t1.category, QuarantineCategory.BREAKER_TRIP)
        self.assertEqual(t1.reason_code, "TEMP_OVER_ENVELOPE")

        err = LedgerError(LedgerErrorCode.STALE_ENVELOPE_REVISION, "revision mismatch")
        t2 = sink.quarantine_ledger_conflict("s2", err, 150, 200, envelope_version=2)
        self.assertEqual(t2.category, QuarantineCategory.ENVELOPE_STALE)
        self.assertEqual(t2.reason_code, "STALE_ENVELOPE_REVISION")

    def test_compute_resync_plan_locates_next_frame_marker(self) -> None:
        sink = AbortBinService()
        corrupted = b"###garbage_bytes###[ACT:7|monitor|temp_c=120#1234]"
        plan = sink.compute_resync_plan("s3", corrupted, start_offset=1000)
        self.assertTrue(plan.marker_found)
        self.assertEqual(plan.dropped_bytes, 19)
        self.assertEqual(plan.next_valid_offset, 1019)
        self.assertTrue(plan.recovered_tail.startswith(b"[ACT:7|monitor"))

    def test_compute_resync_plan_when_marker_absent(self) -> None:
        sink = AbortBinService()
        noise = b"no frame marker here at all"
        plan = sink.compute_resync_plan("s3", noise, start_offset=50)
        self.assertFalse(plan.marker_found)
        self.assertEqual(plan.dropped_bytes, len(noise))
        self.assertEqual(plan.next_valid_offset, 50 + len(noise))
        self.assertEqual(plan.recovered_tail, b"")

    def test_bounded_ticket_ring_buffer_drops_oldest_safely(self) -> None:
        sink = AbortBinService(AbortBinConfig(max_tickets_per_session=3))
        for idx in range(5):
            sink.quarantine_session_abort("s4", f"reason-{idx}", 1, idx * 10, dropped_bytes=5)
        tickets = sink.get_tickets("s4")
        self.assertEqual(len(tickets), 3)
        self.assertEqual(tickets[0].detail, "reason-2")
        summary = sink.get_summary("s4")
        self.assertEqual(summary.total_tickets, 5)
        self.assertEqual(summary.dropped_overflow_tickets, 2)


if __name__ == "__main__":
    unittest.main()
