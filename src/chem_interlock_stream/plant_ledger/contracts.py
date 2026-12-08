from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class LedgerErrorCode(str, Enum):
    STALE_ENVELOPE_REVISION = "STALE_ENVELOPE_REVISION"
    ENVELOPE_NOT_FOUND = "ENVELOPE_NOT_FOUND"
    SESSION_NOT_FOUND = "SESSION_NOT_FOUND"
    CONFLICTING_SEQ_PAYLOAD = "CONFLICTING_SEQ_PAYLOAD"
    SESSION_ABORTED = "SESSION_ABORTED"
    INVALID_ENVELOPE_BOUNDS = "INVALID_ENVELOPE_BOUNDS"


class LedgerError(Exception):
    def __init__(self, code: LedgerErrorCode, detail: str) -> None:
        super().__init__(f"{code.value}: {detail}")
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class SafetyEnvelope:
    envelope_id: str
    version: int
    revision: int
    max_temp_c: float
    quench_temp_c: float
    max_press_bar: float
    vent_press_bar: float
    max_depressurize_rate: float
    require_quench_before_vent: bool
    forbidden_params: tuple[str, ...]
    created_at: float

    def to_dict(self) -> dict[str, object]:
        return {
            "envelope_id": self.envelope_id,
            "version": self.version,
            "revision": self.revision,
            "max_temp_c": self.max_temp_c,
            "quench_temp_c": self.quench_temp_c,
            "max_press_bar": self.max_press_bar,
            "vent_press_bar": self.vent_press_bar,
            "max_depressurize_rate": self.max_depressurize_rate,
            "require_quench_before_vent": self.require_quench_before_vent,
            "forbidden_params": list(self.forbidden_params),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class SessionRecord:
    session_id: str
    reactor_id: str
    envelope_id: str
    envelope_version: int
    status: str
    last_seq: int
    last_phase: str
    byte_watermark: int
    codepoint_watermark: int
    updated_at: float

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "reactor_id": self.reactor_id,
            "envelope_id": self.envelope_id,
            "envelope_version": self.envelope_version,
            "status": self.status,
            "last_seq": self.last_seq,
            "last_phase": self.last_phase,
            "byte_watermark": self.byte_watermark,
            "codepoint_watermark": self.codepoint_watermark,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class InterlockCommit:
    commit_id: str
    session_id: str
    reactor_id: str
    seq: int
    command: str
    envelope_version: int
    payload_hash: str
    params_json: str
    decision: str
    created_at: float
    idempotent_replay: bool = False

    def to_dict(self) -> dict[str, object]:
        return {
            "commit_id": self.commit_id,
            "session_id": self.session_id,
            "reactor_id": self.reactor_id,
            "seq": self.seq,
            "command": self.command,
            "envelope_version": self.envelope_version,
            "payload_hash": self.payload_hash,
            "params_json": self.params_json,
            "decision": self.decision,
            "created_at": self.created_at,
            "idempotent_replay": self.idempotent_replay,
        }


@dataclass(frozen=True)
class QuarantineEntry:
    entry_id: str
    session_id: str
    reason_code: str
    detail: str
    raw_excerpt: str
    byte_offset: int
    envelope_version: int
    created_at: float

    def to_dict(self) -> dict[str, object]:
        return {
            "entry_id": self.entry_id,
            "session_id": self.session_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "byte_offset": self.byte_offset,
            "envelope_version": self.envelope_version,
            "created_at": self.created_at,
        }
