from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class QuarantineCategory(str, Enum):
    LEXER_CORRUPTION = "LEXER_CORRUPTION"
    CRC_FAILURE = "CRC_FAILURE"
    FSM_VIOLATION = "FSM_VIOLATION"
    BREAKER_TRIP = "BREAKER_TRIP"
    ENVELOPE_STALE = "ENVELOPE_STALE"
    SESSION_ABORT = "SESSION_ABORT"


@dataclass(frozen=True)
class AbortBinConfig:
    max_tickets_per_session: int = 512
    max_excerpt_chars: int = 180
    sync_marker: bytes = b"[ACT:"


@dataclass(frozen=True)
class QuarantineTicket:
    ticket_id: str
    session_id: str
    category: QuarantineCategory
    reason_code: str
    detail: str
    raw_excerpt: str
    byte_start: int
    byte_end: int
    envelope_version: int
    resync_offset: int
    created_at: float

    def to_dict(self) -> dict[str, object]:
        return {
            "ticket_id": self.ticket_id,
            "session_id": self.session_id,
            "category": self.category.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "raw_excerpt": self.raw_excerpt,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "envelope_version": self.envelope_version,
            "resync_offset": self.resync_offset,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ResyncPlan:
    session_id: str
    dropped_bytes: int
    next_valid_offset: int
    marker_found: bool
    recovered_tail: bytes


@dataclass(frozen=True)
class AbortSummary:
    session_id: str
    total_tickets: int
    dropped_overflow_tickets: int
    by_category: dict[str, int]
    by_reason: dict[str, int]
    last_reason: str | None
    quarantined_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "total_tickets": self.total_tickets,
            "dropped_overflow_tickets": self.dropped_overflow_tickets,
            "by_category": dict(self.by_category),
            "by_reason": dict(self.by_reason),
            "last_reason": self.last_reason,
            "quarantined_bytes": self.quarantined_bytes,
        }
