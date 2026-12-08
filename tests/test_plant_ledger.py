from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from chem_interlock_stream.plant_ledger import (
    LedgerError,
    LedgerErrorCode,
    PlantLedgerService,
)


class TestPlantLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="chem_ledger_test_")
        self.db_path = Path(self._tmp.name) / "ledger.db"
        self.ledger = PlantLedgerService(self.db_path)

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_sqlite_wal_mode_and_envelope_creation(self) -> None:
        self.assertEqual(self.ledger.get_journal_mode(), "wal")
        env = self.ledger.create_or_update_envelope(
            envelope_id="env-a",
            max_temp_c=210.0,
            quench_temp_c=160.0,
            max_press_bar=11.0,
            vent_press_bar=8.0,
            max_depressurize_rate=1.6,
            forbidden_params=("bypass_interlock",),
        )
        self.assertEqual(env.version, 1)
        self.assertEqual(env.revision, 1)
        loaded = self.ledger.get_active_envelope("env-a")
        self.assertEqual(loaded, env)

    def test_optimistic_lock_rejects_stale_envelope_revision(self) -> None:
        v1 = self.ledger.create_or_update_envelope(
            envelope_id="env-b",
            max_temp_c=210.0,
            quench_temp_c=160.0,
            max_press_bar=11.0,
            vent_press_bar=8.0,
            max_depressurize_rate=1.6,
        )
        v2 = self.ledger.create_or_update_envelope(
            envelope_id="env-b",
            max_temp_c=200.0,
            quench_temp_c=155.0,
            max_press_bar=10.0,
            vent_press_bar=7.5,
            max_depressurize_rate=1.4,
            expected_revision=v1.revision,
        )
        self.assertEqual((v2.version, v2.revision), (2, 2))

        with self.assertRaises(LedgerError) as ctx:
            self.ledger.create_or_update_envelope(
                envelope_id="env-b",
                max_temp_c=190.0,
                quench_temp_c=150.0,
                max_press_bar=9.5,
                vent_press_bar=7.0,
                max_depressurize_rate=1.2,
                expected_revision=v1.revision,
            )
        self.assertEqual(ctx.exception.code, LedgerErrorCode.STALE_ENVELOPE_REVISION)

    def test_idempotent_commit_and_conflicting_seq_rejection(self) -> None:
        env = self.ledger.create_or_update_envelope(
            envelope_id="env-c",
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
        )
        self.ledger.open_session("sess-1", "R-01", env.envelope_id)
        c1 = self.ledger.commit_interlock_command(
            session_id="sess-1",
            reactor_id="R-01",
            seq=1,
            command="quench",
            envelope_version=env.version,
            payload_hash="hash_aaa",
            params={"temp_c": "175"},
            decision="ALLOW_ACTUATE",
            next_phase="QUENCH",
            byte_watermark=48,
            codepoint_watermark=44,
        )
        self.assertFalse(c1.idempotent_replay)

        c1_replay = self.ledger.commit_interlock_command(
            session_id="sess-1",
            reactor_id="R-01",
            seq=1,
            command="quench",
            envelope_version=env.version,
            payload_hash="hash_aaa",
            params={"temp_c": "175"},
            decision="ALLOW_ACTUATE",
            next_phase="QUENCH",
            byte_watermark=48,
            codepoint_watermark=44,
        )
        self.assertTrue(c1_replay.idempotent_replay)
        self.assertEqual(c1_replay.commit_id, c1.commit_id)
        self.assertEqual(len(self.ledger.list_commits("sess-1")), 1)

        with self.assertRaises(LedgerError) as ctx:
            self.ledger.commit_interlock_command(
                session_id="sess-1",
                reactor_id="R-01",
                seq=1,
                command="quench",
                envelope_version=env.version,
                payload_hash="hash_different",
                params={"temp_c": "185"},
                decision="ALLOW_ACTUATE",
                next_phase="QUENCH",
                byte_watermark=48,
                codepoint_watermark=44,
            )
        self.assertEqual(ctx.exception.code, LedgerErrorCode.CONFLICTING_SEQ_PAYLOAD)

    def test_stale_envelope_version_blocks_commit_and_sync_recovers(self) -> None:
        v1 = self.ledger.create_or_update_envelope(
            envelope_id="env-d",
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
        )
        self.ledger.open_session("sess-2", "R-02", v1.envelope_id)
        v2 = self.ledger.create_or_update_envelope(
            envelope_id="env-d",
            max_temp_c=205.0,
            quench_temp_c=155.0,
            max_press_bar=11.0,
            vent_press_bar=8.0,
            max_depressurize_rate=1.5,
            expected_revision=v1.revision,
        )
        with self.assertRaises(LedgerError) as ctx:
            self.ledger.commit_interlock_command(
                session_id="sess-2",
                reactor_id="R-02",
                seq=1,
                command="monitor",
                envelope_version=v1.version,
                payload_hash="hash_1",
                params={"temp_c": "150"},
                decision="ALLOW_TELEMETRY",
                next_phase="MONITOR",
                byte_watermark=30,
                codepoint_watermark=30,
            )
        self.assertEqual(ctx.exception.code, LedgerErrorCode.STALE_ENVELOPE_REVISION)

        synced = self.ledger.sync_session_envelope("sess-2", v2.version)
        self.assertEqual(synced.envelope_version, 2)

    def test_checkpoint_persists_across_ledger_reopen(self) -> None:
        env = self.ledger.create_or_update_envelope(
            envelope_id="env-e",
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
        )
        self.ledger.open_session("sess-3", "R-03", env.envelope_id)
        self.ledger.save_checkpoint("sess-3", 512, 490, 6, "VENT")
        self.ledger.record_quarantine("sess-3", "CRC_MISMATCH", "bad crc", "raw", 200, 1)
        self.ledger.close()

        reopened = PlantLedgerService(self.db_path)
        try:
            sess = reopened.get_session("sess-3")
            self.assertEqual(sess.byte_watermark, 512)
            self.assertEqual(sess.last_seq, 6)
            self.assertEqual(sess.last_phase, "VENT")
            self.assertEqual(len(reopened.list_quarantine("sess-3")), 1)
        finally:
            reopened.close()

    def test_aborted_session_blocks_new_commits(self) -> None:
        env = self.ledger.create_or_update_envelope(
            envelope_id="env-f",
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
        )
        self.ledger.open_session("sess-4", "R-04", env.envelope_id)
        self.ledger.mark_session_aborted("sess-4")
        with self.assertRaises(LedgerError) as ctx:
            self.ledger.commit_interlock_command(
                session_id="sess-4",
                reactor_id="R-04",
                seq=1,
                command="monitor",
                envelope_version=env.version,
                payload_hash="h1",
                params={},
                decision="ALLOW_TELEMETRY",
                next_phase="MONITOR",
                byte_watermark=10,
                codepoint_watermark=10,
            )
        self.assertEqual(ctx.exception.code, LedgerErrorCode.SESSION_ABORTED)


if __name__ == "__main__":
    unittest.main()
