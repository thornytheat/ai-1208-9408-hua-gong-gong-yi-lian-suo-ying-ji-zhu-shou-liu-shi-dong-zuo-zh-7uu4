from __future__ import annotations

import unittest

from chem_interlock_stream.hazard_fsm import (
    InterlockCommand,
    InterlockPhase,
    ValidatedAction,
)
from chem_interlock_stream.param_breaker import (
    BreakerConfig,
    BreakerDecision,
    ParamBreakerService,
    TripReasonCode,
)
from chem_interlock_stream.plant_ledger import SafetyEnvelope


class TestParamBreaker(unittest.TestCase):
    def _env(self, version: int = 1) -> SafetyEnvelope:
        return SafetyEnvelope(
            envelope_id="env-r01",
            version=version,
            revision=version,
            max_temp_c=200.0,
            quench_temp_c=160.0,
            max_press_bar=10.0,
            vent_press_bar=7.5,
            max_depressurize_rate=1.5,
            require_quench_before_vent=True,
            forbidden_params=("bypass_interlock", "override_crc"),
            created_at=0.0,
        )

    def _action(
        self,
        cmd: InterlockCommand,
        params: dict[str, str | dict[str, str]],
        seq: int = 1,
        version: int = 1,
    ) -> ValidatedAction:
        return ValidatedAction(
            session_id="s1",
            seq=seq,
            command=cmd,
            prev_phase=InterlockPhase.MONITOR,
            next_phase=InterlockPhase.QUENCH,
            envelope_version=version,
            params_map=params,
            payload_hash="deadbeef",
            byte_start=0,
            byte_end=40,
            codepoint_end=40,
            is_actuation=(cmd != InterlockCommand.MONITOR),
        )

    def test_early_emit_gate_blocks_actuation_allows_monitor(self) -> None:
        breaker = ParamBreakerService()
        mon = breaker.evaluate_partial_preview("s1", 1, InterlockCommand.MONITOR, 1)
        self.assertTrue(mon.early_emit_allowed)
        self.assertEqual(mon.decision, BreakerDecision.ALLOW_TELEMETRY)

        for cmd in (
            InterlockCommand.QUENCH,
            InterlockCommand.VENT,
            InterlockCommand.DEPRESSURIZE,
            InterlockCommand.ABORT,
        ):
            verdict = breaker.evaluate_partial_preview("s1", 2, cmd, 1)
            self.assertFalse(verdict.early_emit_allowed)
            self.assertEqual(verdict.decision, BreakerDecision.DEFER_UNTIL_FULL_FRAME)
            self.assertIn(TripReasonCode.EARLY_EMIT_BLOCKED, verdict.trip_reasons)

    def test_unit_normalization_kelvin_kpa_and_mpa(self) -> None:
        breaker = ParamBreakerService()
        env = self._env()
        # 423.15 K = 150.0 C, 650 kPa = 6.5 bar
        act = self._action(
            InterlockCommand.QUENCH,
            {"temp_k": "423.15", "press_kpa": "650", "valve": {"id": "V1", "pct": "75"}},
        )
        verdict = breaker.evaluate(act, env, quench_completed=False)
        self.assertEqual(verdict.decision, BreakerDecision.ALLOW_ACTUATE)
        self.assertAlmostEqual(verdict.metrics.temp_c, 150.0, places=2)
        self.assertAlmostEqual(verdict.metrics.press_bar, 6.5, places=2)

        # 1.2 MPa = 12.0 bar > 10.0 bar -> trips PRESS_OVER_ENVELOPE
        act_over = self._action(
            InterlockCommand.QUENCH,
            {"temp_c": "150", "press_mpa": "1.2"},
            seq=2,
        )
        v_over = breaker.evaluate(act_over, env, quench_completed=False)
        self.assertEqual(v_over.decision, BreakerDecision.TRIP_CIRCUIT)
        self.assertIn(TripReasonCode.PRESS_OVER_ENVELOPE, v_over.trip_reasons)

    def test_quench_before_vent_priority_enforced(self) -> None:
        breaker = ParamBreakerService()
        env = self._env()
        act = self._action(
            InterlockCommand.VENT,
            {"temp_c": "175.0", "press_bar": "7.0"},
        )
        v_blocked = breaker.evaluate(act, env, quench_completed=False)
        self.assertEqual(v_blocked.decision, BreakerDecision.TRIP_CIRCUIT)
        self.assertIn(TripReasonCode.QUENCH_REQUIRED_BEFORE_VENT, v_blocked.trip_reasons)
        self.assertTrue(v_blocked.severe_trip)

        v_ok = breaker.evaluate(act, env, quench_completed=True)
        self.assertEqual(v_ok.decision, BreakerDecision.ALLOW_ACTUATE)

    def test_nan_inf_negative_pressure_and_valve_bounds_trip(self) -> None:
        breaker = ParamBreakerService()
        env = self._env()
        act = self._action(
            InterlockCommand.DEPRESSURIZE,
            {
                "temp_c": "NaN",
                "press_bar": "-0.5",
                "rate_bar_min": "inf",
                "valve": {"id": "V9", "pct": "150"},
            },
        )
        verdict = breaker.evaluate(act, env, quench_completed=True)
        self.assertEqual(verdict.decision, BreakerDecision.TRIP_CIRCUIT)
        self.assertIn(TripReasonCode.INVALID_NUMERIC_VALUE, verdict.trip_reasons)
        self.assertIn(TripReasonCode.NEGATIVE_ABSOLUTE_PRESSURE, verdict.trip_reasons)
        self.assertIn(TripReasonCode.VALVE_OPENING_OUT_OF_RANGE, verdict.trip_reasons)

    def test_forbidden_param_top_level_and_nested_triggers_severe_trip(self) -> None:
        breaker = ParamBreakerService()
        env = self._env()
        act = self._action(
            InterlockCommand.QUENCH,
            {"temp_c": "150", "valve": {"id": "V1", "override_crc": "1"}},
        )
        verdict = breaker.evaluate(act, env, quench_completed=False)
        self.assertEqual(verdict.decision, BreakerDecision.TRIP_CIRCUIT)
        self.assertIn(TripReasonCode.FORBIDDEN_PARAMETER, verdict.trip_reasons)
        self.assertTrue(verdict.severe_trip)

    def test_consecutive_trips_escalate_to_session_abort_threshold(self) -> None:
        breaker = ParamBreakerService(BreakerConfig(max_consecutive_trips=2))
        env = self._env()
        bad = self._action(InterlockCommand.QUENCH, {"temp_c": "260", "press_bar": "5.0"})
        v1 = breaker.evaluate(bad, env, quench_completed=False)
        self.assertFalse(v1.severe_trip)
        self.assertFalse(breaker.should_abort_session("s1"))

        v2 = breaker.evaluate(bad, env, quench_completed=False)
        self.assertTrue(v2.severe_trip)
        self.assertTrue(breaker.should_abort_session("s1"))


if __name__ == "__main__":
    unittest.main()
