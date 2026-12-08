from __future__ import annotations

import math

from chem_interlock_stream.hazard_fsm.contracts import (
    InterlockCommand,
    ValidatedAction,
)
from chem_interlock_stream.param_breaker.contracts import (
    BreakerConfig,
    BreakerDecision,
    BreakerVerdict,
    NormalizedMetrics,
    TripReasonCode,
)
from chem_interlock_stream.plant_ledger.contracts import SafetyEnvelope


class ParamBreakerService:
    """Safety circuit breaker enforcing early-emit gates and reactor thermal/pressure envelopes."""

    def __init__(self, config: BreakerConfig | None = None) -> None:
        self._config = config or BreakerConfig()
        self._consecutive_trips: dict[str, int] = {}

    def reset_session(self, session_id: str) -> None:
        self._consecutive_trips.pop(session_id, None)

    def get_consecutive_trips(self, session_id: str) -> int:
        return self._consecutive_trips.get(session_id, 0)

    def should_abort_session(self, session_id: str) -> bool:
        return self._consecutive_trips.get(session_id, 0) >= self._config.max_consecutive_trips

    @staticmethod
    def can_early_emit(command_text: str) -> bool:
        """Only passive telemetry may emit a preview before full-frame CRC and safety checks."""
        return command_text.strip().lower() == InterlockCommand.MONITOR.value

    @staticmethod
    def _parse_finite_float(raw: object) -> float | None:
        if isinstance(raw, (int, float)):
            val = float(raw)
            return val if math.isfinite(val) else None
        if isinstance(raw, str):
            text = raw.strip()
            if not text:
                return None
            try:
                val = float(text)
            except ValueError:
                return None
            return val if math.isfinite(val) else None
        return None

    @classmethod
    def _extract_metrics(
        cls,
        params: dict[str, str | dict[str, str]],
    ) -> tuple[NormalizedMetrics, list[TripReasonCode]]:
        reasons: list[TripReasonCode] = []
        temp_c: float | None = None
        press_bar: float | None = None
        rate_bar_min: float | None = None
        valve_pct: float | None = None
        unit_label = str(params.get("unit", ""))

        if "temp_c" in params:
            parsed = cls._parse_finite_float(params["temp_c"])
            if parsed is None or parsed < -273.15:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            else:
                temp_c = parsed
        elif "temp_k" in params:
            parsed = cls._parse_finite_float(params["temp_k"])
            if parsed is None or parsed < 0.0:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            else:
                temp_c = parsed - 273.15

        if "press_bar" in params:
            parsed = cls._parse_finite_float(params["press_bar"])
            if parsed is None:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            elif parsed < 0.0:
                reasons.append(TripReasonCode.NEGATIVE_ABSOLUTE_PRESSURE)
            else:
                press_bar = parsed
        elif "press_kpa" in params:
            parsed = cls._parse_finite_float(params["press_kpa"])
            if parsed is None:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            elif parsed < 0.0:
                reasons.append(TripReasonCode.NEGATIVE_ABSOLUTE_PRESSURE)
            else:
                press_bar = parsed / 100.0
        elif "press_mpa" in params:
            parsed = cls._parse_finite_float(params["press_mpa"])
            if parsed is None:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            elif parsed < 0.0:
                reasons.append(TripReasonCode.NEGATIVE_ABSOLUTE_PRESSURE)
            else:
                press_bar = parsed * 10.0

        if "rate_bar_min" in params:
            parsed = cls._parse_finite_float(params["rate_bar_min"])
            if parsed is None or parsed < 0.0:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            else:
                rate_bar_min = parsed

        valve_spec = params.get("valve")
        if isinstance(valve_spec, dict) and "pct" in valve_spec:
            parsed = cls._parse_finite_float(valve_spec["pct"])
            if parsed is None:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            elif not (0.0 <= parsed <= 100.0):
                reasons.append(TripReasonCode.VALVE_OPENING_OUT_OF_RANGE)
            else:
                valve_pct = parsed
        elif "valve_pct" in params:
            parsed = cls._parse_finite_float(params["valve_pct"])
            if parsed is None:
                reasons.append(TripReasonCode.INVALID_NUMERIC_VALUE)
            elif not (0.0 <= parsed <= 100.0):
                reasons.append(TripReasonCode.VALVE_OPENING_OUT_OF_RANGE)
            else:
                valve_pct = parsed

        return (
            NormalizedMetrics(
                temp_c=temp_c,
                press_bar=press_bar,
                rate_bar_min=rate_bar_min,
                valve_pct=valve_pct,
                unit_label=unit_label,
            ),
            reasons,
        )

    @staticmethod
    def _find_forbidden_keys(
        params: dict[str, str | dict[str, str]],
        forbidden: tuple[str, ...],
    ) -> list[str]:
        forbidden_set = {k.lower() for k in forbidden}
        hits: list[str] = []
        for key, val in params.items():
            if key.lower() in forbidden_set:
                hits.append(key)
            if isinstance(val, dict):
                for sub_key in val:
                    if sub_key.lower() in forbidden_set:
                        hits.append(f"{key}.{sub_key}")
        return hits

    def evaluate_partial_preview(
        self,
        session_id: str,
        seq: int,
        command: InterlockCommand,
        envelope_version: int,
    ) -> BreakerVerdict:
        empty_metrics = NormalizedMetrics(
            temp_c=None,
            press_bar=None,
            rate_bar_min=None,
            valve_pct=None,
            unit_label="",
        )
        if self.can_early_emit(command.value):
            return BreakerVerdict(
                session_id=session_id,
                seq=seq,
                command=command,
                decision=BreakerDecision.ALLOW_TELEMETRY,
                envelope_version=envelope_version,
                metrics=empty_metrics,
                trip_reasons=(),
                detail="Passive monitor telemetry eligible for early preview",
                early_emit_allowed=True,
                severe_trip=False,
            )
        return BreakerVerdict(
            session_id=session_id,
            seq=seq,
            command=command,
            decision=BreakerDecision.DEFER_UNTIL_FULL_FRAME,
            envelope_version=envelope_version,
            metrics=empty_metrics,
            trip_reasons=(TripReasonCode.EARLY_EMIT_BLOCKED,),
            detail=f"Actuation command {command.value} deferred until full-frame CRC and safety checks complete",
            early_emit_allowed=False,
            severe_trip=False,
        )

    def evaluate(
        self,
        action: ValidatedAction,
        envelope: SafetyEnvelope,
        quench_completed: bool,
    ) -> BreakerVerdict:
        metrics, reasons = self._extract_metrics(action.params_map)
        severe = False

        if action.envelope_version != envelope.version:
            reasons.append(TripReasonCode.ENVELOPE_VERSION_MISMATCH)

        forbidden_hits = self._find_forbidden_keys(action.params_map, envelope.forbidden_params)
        if forbidden_hits:
            reasons.append(TripReasonCode.FORBIDDEN_PARAMETER)
            severe = True

        if action.command != InterlockCommand.ABORT:
            if (
                self._config.require_sensor_for_actuation
                and action.command
                in (
                    InterlockCommand.QUENCH,
                    InterlockCommand.VENT,
                    InterlockCommand.DEPRESSURIZE,
                )
                and metrics.temp_c is None
                and metrics.press_bar is None
            ):
                reasons.append(TripReasonCode.MISSING_REQUIRED_PARAM)

            if metrics.temp_c is not None and metrics.temp_c > envelope.max_temp_c:
                reasons.append(TripReasonCode.TEMP_OVER_ENVELOPE)

            if metrics.press_bar is not None and metrics.press_bar > envelope.max_press_bar:
                reasons.append(TripReasonCode.PRESS_OVER_ENVELOPE)

            if action.command == InterlockCommand.VENT:
                if (
                    envelope.require_quench_before_vent
                    and not quench_completed
                    and (metrics.temp_c is None or metrics.temp_c >= envelope.quench_temp_c)
                ):
                    reasons.append(TripReasonCode.QUENCH_REQUIRED_BEFORE_VENT)
                    severe = True

            if action.command == InterlockCommand.DEPRESSURIZE:
                if (
                    metrics.rate_bar_min is not None
                    and metrics.rate_bar_min > envelope.max_depressurize_rate
                ):
                    reasons.append(TripReasonCode.DEPRESSURIZE_RATE_EXCEEDED)

        deduped = tuple(dict.fromkeys(reasons))
        if deduped:
            self._consecutive_trips[action.session_id] = (
                self._consecutive_trips.get(action.session_id, 0) + 1
            )
            detail_parts = [r.value for r in deduped]
            if forbidden_hits:
                detail_parts.append(f"forbidden={','.join(forbidden_hits)}")
            return BreakerVerdict(
                session_id=action.session_id,
                seq=action.seq,
                command=action.command,
                decision=BreakerDecision.TRIP_CIRCUIT,
                envelope_version=envelope.version,
                metrics=metrics,
                trip_reasons=deduped,
                detail="; ".join(detail_parts),
                early_emit_allowed=False,
                severe_trip=severe or self.should_abort_session(action.session_id),
            )

        self._consecutive_trips[action.session_id] = 0
        decision = (
            BreakerDecision.ALLOW_TELEMETRY
            if action.command == InterlockCommand.MONITOR
            else BreakerDecision.ALLOW_ACTUATE
        )
        return BreakerVerdict(
            session_id=action.session_id,
            seq=action.seq,
            command=action.command,
            decision=decision,
            envelope_version=envelope.version,
            metrics=metrics,
            trip_reasons=(),
            detail=f"Validated {action.command.value} within safety envelope v{envelope.version}",
            early_emit_allowed=(action.command == InterlockCommand.MONITOR),
            severe_trip=False,
        )
