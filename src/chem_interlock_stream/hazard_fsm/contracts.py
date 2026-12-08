from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class InterlockPhase(str, Enum):
    IDLE = "IDLE"
    MONITOR = "MONITOR"
    QUENCH = "QUENCH"
    VENT = "VENT"
    DEPRESSURIZE = "DEPRESSURIZE"
    HOLD = "HOLD"
    ABORTED = "ABORTED"


class InterlockCommand(str, Enum):
    MONITOR = "monitor"
    QUENCH = "quench"
    VENT = "vent"
    DEPRESSURIZE = "depressurize"
    HOLD = "hold"
    ABORT = "abort"


class FsmRejectCode(str, Enum):
    CRC_MISMATCH = "CRC_MISMATCH"
    INVALID_SEQ = "INVALID_SEQ"
    NON_MONOTONIC_SEQ = "NON_MONOTONIC_SEQ"
    CONFLICTING_DUPLICATE_SEQ = "CONFLICTING_DUPLICATE_SEQ"
    UNKNOWN_COMMAND = "UNKNOWN_COMMAND"
    ILLEGAL_PHASE_TRANSITION = "ILLEGAL_PHASE_TRANSITION"
    SESSION_ABORTED = "SESSION_ABORTED"
    STALE_ENVELOPE_VERSION = "STALE_ENVELOPE_VERSION"


@dataclass(frozen=True)
class ValidatedAction:
    session_id: str
    seq: int
    command: InterlockCommand
    prev_phase: InterlockPhase
    next_phase: InterlockPhase
    envelope_version: int
    params_map: dict[str, str | dict[str, str]]
    payload_hash: str
    byte_start: int
    byte_end: int
    codepoint_end: int
    is_actuation: bool
    duplicate_seq: bool = False


@dataclass(frozen=True)
class FsmRejection:
    session_id: str
    seq_text: str
    command_text: str
    code: FsmRejectCode
    detail: str
    envelope_version: int
    byte_start: int
    byte_end: int


@dataclass(frozen=True)
class FsmEvalResult:
    accepted: ValidatedAction | None
    rejected: FsmRejection | None

    @property
    def ok(self) -> bool:
        return self.accepted is not None


@dataclass(frozen=True)
class SessionFsmSnapshot:
    session_id: str
    phase: InterlockPhase
    last_seq: int
    envelope_version: int
    quench_completed: bool
    vent_completed: bool
    aborted: bool
