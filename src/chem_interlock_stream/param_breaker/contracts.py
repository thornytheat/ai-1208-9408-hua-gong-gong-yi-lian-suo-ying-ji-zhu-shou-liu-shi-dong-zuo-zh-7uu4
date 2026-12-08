from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

from chem_interlock_stream.hazard_fsm.contracts import InterlockCommand


class BreakerDecision(str, Enum):
    ALLOW_ACTUATE = "ALLOW_ACTUATE"
    ALLOW_TELEMETRY = "ALLOW_TELEMETRY"
    TRIP_CIRCUIT = "TRIP_CIRCUIT"
    DEFER_UNTIL_FULL_FRAME = "DEFER_UNTIL_FULL_FRAME"


class TripReasonCode(str, Enum):
    TEMP_OVER_ENVELOPE = "TEMP_OVER_ENVELOPE"
    PRESS_OVER_ENVELOPE = "PRESS_OVER_ENVELOPE"
    DEPRESSURIZE_RATE_EXCEEDED = "DEPRESSURIZE_RATE_EXCEEDED"
    QUENCH_REQUIRED_BEFORE_VENT = "QUENCH_REQUIRED_BEFORE_VENT"
    FORBIDDEN_PARAMETER = "FORBIDDEN_PARAMETER"
    INVALID_NUMERIC_VALUE = "INVALID_NUMERIC_VALUE"
    NEGATIVE_ABSOLUTE_PRESSURE = "NEGATIVE_ABSOLUTE_PRESSURE"
    EARLY_EMIT_BLOCKED = "EARLY_EMIT_BLOCKED"
    ENVELOPE_VERSION_MISMATCH = "ENVELOPE_VERSION_MISMATCH"
    MISSING_REQUIRED_PARAM = "MISSING_REQUIRED_PARAM"
    VALVE_OPENING_OUT_OF_RANGE = "VALVE_OPENING_OUT_OF_RANGE"


@dataclass(frozen=True)
class BreakerConfig:
    max_consecutive_trips: int = 3
    require_sensor_for_actuation: bool = True


@dataclass(frozen=True)
class NormalizedMetrics:
    temp_c: float | None
    press_bar: float | None
    rate_bar_min: float | None
    valve_pct: float | None
    unit_label: str

    def to_dict(self) -> dict[str, object]:
        return {
            "temp_c": self.temp_c,
            "press_bar": self.press_bar,
            "rate_bar_min": self.rate_bar_min,
            "valve_pct": self.valve_pct,
            "unit_label": self.unit_label,
        }


@dataclass(frozen=True)
class BreakerVerdict:
    session_id: str
    seq: int
    command: InterlockCommand
    decision: BreakerDecision
    envelope_version: int
    metrics: NormalizedMetrics
    trip_reasons: tuple[TripReasonCode, ...]
    detail: str
    early_emit_allowed: bool
    severe_trip: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "seq": self.seq,
            "command": self.command.value,
            "decision": self.decision.value,
            "envelope_version": self.envelope_version,
            "metrics": self.metrics.to_dict(),
            "trip_reasons": [r.value for r in self.trip_reasons],
            "detail": self.detail,
            "early_emit_allowed": self.early_emit_allowed,
            "severe_trip": self.severe_trip,
        }
