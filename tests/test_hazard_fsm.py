from __future__ import annotations

import unittest

from chem_interlock_stream.frame_lexer import FrameLexerService, encode_action_frame
from chem_interlock_stream.hazard_fsm import (
    FsmRejectCode,
    HazardFsmService,
    InterlockPhase,
)
from chem_interlock_stream.plant_ledger import SafetyEnvelope
from chem_interlock_stream.text_rejoiner import TextRejoinerService


class TestHazardFsm(unittest.TestCase):
    def _env(self, version: int = 1) -> SafetyEnvelope:
        return SafetyEnvelope(
            envelope_id="env-1",
            version=version,
            revision=version,
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
            require_quench_before_vent=True,
            forbidden_params=("bypass_interlock",),
            created_at=0.0,
        )

    def _make_frame(self, text: str, session_id: str = "s1"):
        rejoiner = TextRejoinerService()
        lexer = FrameLexerService()
        batch = lexer.feed(rejoiner.feed(session_id, text.encode("utf-8"), final=True))
        self.assertEqual(len(batch.frames), 1)
        return batch.frames[0]

    def test_valid_emergency_phase_progression(self) -> None:
        fsm = HazardFsmService()
        env = self._env(1)
        fsm.init_session("s1", envelope_version=1)

        seq_cmds = [
            (1, "monitor", InterlockPhase.MONITOR),
            (2, "quench", InterlockPhase.QUENCH),
            (3, "vent", InterlockPhase.VENT),
            (4, "depressurize", InterlockPhase.DEPRESSURIZE),
        ]
        for seq, cmd, expected_phase in seq_cmds:
            frame = self._make_frame(encode_action_frame(seq, cmd, {"temp_c": "150"}))
            res = fsm.evaluate(frame, env)
            self.assertTrue(res.ok)
            self.assertEqual(res.accepted.next_phase, expected_phase)

        snap = fsm.get_snapshot("s1")
        self.assertTrue(snap.quench_completed)
        self.assertTrue(snap.vent_completed)
        self.assertEqual(snap.last_seq, 4)

    def test_illegal_phase_jump_monitor_to_vent_rejected(self) -> None:
        fsm = HazardFsmService()
        env = self._env(1)
        fsm.init_session("s1", envelope_version=1)
        f1 = self._make_frame(encode_action_frame(1, "monitor", {"temp_c": "150"}))
        self.assertTrue(fsm.evaluate(f1, env).ok)

        f2 = self._make_frame(encode_action_frame(2, "vent", {"temp_c": "150"}))
        res = fsm.evaluate(f2, env)
        self.assertFalse(res.ok)
        self.assertEqual(res.rejected.code, FsmRejectCode.ILLEGAL_PHASE_TRANSITION)

    def test_crc_mismatch_rejected(self) -> None:
        fsm = HazardFsmService()
        env = self._env(1)
        fsm.init_session("s1", envelope_version=1)
        bad = self._make_frame(
            encode_action_frame(1, "quench", {"temp_c": "160"}, override_crc="1234")
        )
        res = fsm.evaluate(bad, env)
        self.assertFalse(res.ok)
        self.assertEqual(res.rejected.code, FsmRejectCode.CRC_MISMATCH)

    def test_duplicate_seq_idempotent_vs_conflicting_payload(self) -> None:
        fsm = HazardFsmService()
        env = self._env(1)
        fsm.init_session("s1", envelope_version=1)

        raw_ok = encode_action_frame(1, "quench", {"temp_c": "170"})
        res1 = fsm.evaluate(self._make_frame(raw_ok), env)
        self.assertTrue(res1.ok)
        self.assertFalse(res1.accepted.duplicate_seq)

        # Identical replay is accepted as idempotent duplicate.
        res_dup = fsm.evaluate(self._make_frame(raw_ok), env)
        self.assertTrue(res_dup.ok)
        self.assertTrue(res_dup.accepted.duplicate_seq)

        # Different payload reusing seq=1 is rejected.
        conflict = encode_action_frame(1, "quench", {"temp_c": "175"})
        res_bad = fsm.evaluate(self._make_frame(conflict), env)
        self.assertFalse(res_bad.ok)
        self.assertEqual(res_bad.rejected.code, FsmRejectCode.CONFLICTING_DUPLICATE_SEQ)

    def test_stale_envelope_version_blocks_frame_until_sync(self) -> None:
        fsm = HazardFsmService()
        fsm.init_session("s1", envelope_version=1)
        f1 = self._make_frame(encode_action_frame(1, "monitor", {"temp_c": "140"}))
        res = fsm.evaluate(f1, self._env(version=2))
        self.assertFalse(res.ok)
        self.assertEqual(res.rejected.code, FsmRejectCode.STALE_ENVELOPE_VERSION)

        fsm.sync_envelope_version("s1", 2)
        res_after = fsm.evaluate(f1, self._env(version=2))
        self.assertTrue(res_after.ok)

    def test_terminal_abort_blocks_subsequent_frames(self) -> None:
        fsm = HazardFsmService()
        env = self._env(1)
        fsm.init_session("s1", envelope_version=1)
        f_abort = self._make_frame(encode_action_frame(1, "abort", {"reason": "manual"}))
        self.assertTrue(fsm.evaluate(f_abort, env).ok)

        f_next = self._make_frame(encode_action_frame(2, "monitor", {"temp_c": "100"}))
        res = fsm.evaluate(f_next, env)
        self.assertFalse(res.ok)
        self.assertEqual(res.rejected.code, FsmRejectCode.SESSION_ABORTED)


if __name__ == "__main__":
    unittest.main()
