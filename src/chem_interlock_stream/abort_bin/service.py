from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import hashlib
import threading
import time

from chem_interlock_stream.abort_bin.contracts import (
    AbortBinConfig,
    AbortSummary,
    QuarantineCategory,
    QuarantineTicket,
    ResyncPlan,
)
from chem_interlock_stream.frame_lexer.contracts import LexerAnomaly
from chem_interlock_stream.hazard_fsm.contracts import FsmRejectCode, FsmRejection
from chem_interlock_stream.param_breaker.contracts import BreakerVerdict, TripReasonCode
from chem_interlock_stream.plant_ledger.contracts import LedgerError


@dataclass
class _SessionQuarantine:
    tickets: deque[QuarantineTicket] = field(default_factory=deque)
    dropped_overflow: int = 0
    quarantined_bytes: int = 0
    total_recorded: int = 0
    by_category: dict[str, int] = field(default_factory=dict)
    by_reason: dict[str, int] = field(default_factory=dict)
    last_reason: str | None = None


class AbortBinService:
    """Quarantine sink and resynchronization planner isolating faults without stalling streams."""

    def __init__(self, config: AbortBinConfig | None = None) -> None:
        self._config = config or AbortBinConfig()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionQuarantine] = {}

    def _bucket(self, session_id: str) -> _SessionQuarantine:
        bucket = self._sessions.get(session_id)
        if bucket is None:
            bucket = _SessionQuarantine()
            self._sessions[session_id] = bucket
        return bucket

    def _append(
        self,
        session_id: str,
        category: QuarantineCategory,
        reason_code: str,
        detail: str,
        raw_excerpt: str,
        byte_start: int,
        byte_end: int,
        envelope_version: int,
        resync_offset: int,
    ) -> QuarantineTicket:
        now = time.time()
        clipped = raw_excerpt[: self._config.max_excerpt_chars]
        with self._lock:
            bucket = self._bucket(session_id)
            bucket.total_recorded += 1
            ticket_id = hashlib.sha256(
                f"{session_id}:{bucket.total_recorded}:{reason_code}:{byte_start}".encode("utf-8")
            ).hexdigest()[:16]
            ticket = QuarantineTicket(
                ticket_id=ticket_id,
                session_id=session_id,
                category=category,
                reason_code=reason_code,
                detail=detail[:320],
                raw_excerpt=clipped,
                byte_start=max(0, byte_start),
                byte_end=max(byte_start, byte_end),
                envelope_version=envelope_version,
                resync_offset=max(0, resync_offset),
                created_at=now,
            )
            if len(bucket.tickets) >= self._config.max_tickets_per_session:
                bucket.tickets.popleft()
                bucket.dropped_overflow += 1
            bucket.tickets.append(ticket)
            bucket.quarantined_bytes += max(0, byte_end - byte_start)
            bucket.by_category[category.value] = bucket.by_category.get(category.value, 0) + 1
            bucket.by_reason[reason_code] = bucket.by_reason.get(reason_code, 0) + 1
            bucket.last_reason = reason_code
            return ticket

    def quarantine_lexer_anomaly(
        self,
        anomaly: LexerAnomaly,
        envelope_version: int,
    ) -> QuarantineTicket:
        return self._append(
            session_id=anomaly.session_id,
            category=QuarantineCategory.LEXER_CORRUPTION,
            reason_code=anomaly.code.value,
            detail=f"Lexer anomaly {anomaly.code.value} (resynced={anomaly.resynced})",
            raw_excerpt=anomaly.raw_fragment,
            byte_start=anomaly.byte_start,
            byte_end=anomaly.byte_end,
            envelope_version=envelope_version,
            resync_offset=anomaly.byte_end,
        )

    def quarantine_fsm_rejection(
        self,
        rejection: FsmRejection,
        raw_excerpt: str = "",
    ) -> QuarantineTicket:
        if rejection.code == FsmRejectCode.CRC_MISMATCH:
            category = QuarantineCategory.CRC_FAILURE
        elif rejection.code == FsmRejectCode.STALE_ENVELOPE_VERSION:
            category = QuarantineCategory.ENVELOPE_STALE
        elif rejection.code == FsmRejectCode.SESSION_ABORTED:
            category = QuarantineCategory.SESSION_ABORT
        else:
            category = QuarantineCategory.FSM_VIOLATION
        return self._append(
            session_id=rejection.session_id,
            category=category,
            reason_code=rejection.code.value,
            detail=rejection.detail,
            raw_excerpt=raw_excerpt or f"{rejection.seq_text}|{rejection.command_text}",
            byte_start=rejection.byte_start,
            byte_end=rejection.byte_end,
            envelope_version=rejection.envelope_version,
            resync_offset=rejection.byte_end,
        )

    def quarantine_breaker_trip(
        self,
        verdict: BreakerVerdict,
        byte_start: int,
        byte_end: int,
        raw_excerpt: str = "",
    ) -> QuarantineTicket:
        primary_reason = (
            verdict.trip_reasons[0].value if verdict.trip_reasons else "BREAKER_TRIP"
        )
        category = (
            QuarantineCategory.ENVELOPE_STALE
            if TripReasonCode.ENVELOPE_VERSION_MISMATCH in verdict.trip_reasons
            else QuarantineCategory.BREAKER_TRIP
        )
        return self._append(
            session_id=verdict.session_id,
            category=category,
            reason_code=primary_reason,
            detail=verdict.detail,
            raw_excerpt=raw_excerpt or f"{verdict.seq}|{verdict.command.value}",
            byte_start=byte_start,
            byte_end=byte_end,
            envelope_version=verdict.envelope_version,
            resync_offset=byte_end,
        )

    def quarantine_ledger_conflict(
        self,
        session_id: str,
        error: LedgerError,
        byte_start: int,
        byte_end: int,
        envelope_version: int,
        raw_excerpt: str = "",
    ) -> QuarantineTicket:
        return self._append(
            session_id=session_id,
            category=QuarantineCategory.ENVELOPE_STALE,
            reason_code=error.code.value,
            detail=error.detail,
            raw_excerpt=raw_excerpt,
            byte_start=byte_start,
            byte_end=byte_end,
            envelope_version=envelope_version,
            resync_offset=byte_end,
        )

    def quarantine_session_abort(
        self,
        session_id: str,
        reason: str,
        envelope_version: int,
        byte_offset: int,
        dropped_bytes: int = 0,
    ) -> QuarantineTicket:
        return self._append(
            session_id=session_id,
            category=QuarantineCategory.SESSION_ABORT,
            reason_code="SESSION_ABORTED",
            detail=reason,
            raw_excerpt=f"dropped_bytes={dropped_bytes}",
            byte_start=byte_offset,
            byte_end=byte_offset + max(0, dropped_bytes),
            envelope_version=envelope_version,
            resync_offset=byte_offset + max(0, dropped_bytes),
        )

    def compute_resync_plan(
        self,
        session_id: str,
        raw_buffer: bytes,
        start_offset: int = 0,
    ) -> ResyncPlan:
        marker = self._config.sync_marker
        idx = raw_buffer.find(marker)
        if idx == -1:
            return ResyncPlan(
                session_id=session_id,
                dropped_bytes=len(raw_buffer),
                next_valid_offset=start_offset + len(raw_buffer),
                marker_found=False,
                recovered_tail=b"",
            )
        return ResyncPlan(
            session_id=session_id,
            dropped_bytes=idx,
            next_valid_offset=start_offset + idx,
            marker_found=True,
            recovered_tail=raw_buffer[idx:],
        )

    def get_tickets(self, session_id: str) -> list[QuarantineTicket]:
        with self._lock:
            bucket = self._sessions.get(session_id)
            return list(bucket.tickets) if bucket is not None else []

    def get_summary(self, session_id: str) -> AbortSummary:
        with self._lock:
            bucket = self._sessions.get(session_id)
            if bucket is None:
                return AbortSummary(
                    session_id=session_id,
                    total_tickets=0,
                    dropped_overflow_tickets=0,
                    by_category={},
                    by_reason={},
                    last_reason=None,
                    quarantined_bytes=0,
                )
            return AbortSummary(
                session_id=session_id,
                total_tickets=bucket.total_recorded,
                dropped_overflow_tickets=bucket.dropped_overflow,
                by_category=dict(bucket.by_category),
                by_reason=dict(bucket.by_reason),
                last_reason=bucket.last_reason,
                quarantined_bytes=bucket.quarantined_bytes,
            )

    def clear_session(self, session_id: str) -> None:
        with self._lock:
            self._sessions.pop(session_id, None)
