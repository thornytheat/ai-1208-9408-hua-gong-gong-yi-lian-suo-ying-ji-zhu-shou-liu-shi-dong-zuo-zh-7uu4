from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import threading
import time
from pathlib import Path

from chem_interlock_stream.plant_ledger.contracts import (
    InterlockCommit,
    LedgerError,
    LedgerErrorCode,
    QuarantineEntry,
    SafetyEnvelope,
    SessionRecord,
)


class PlantLedgerService:
    """SQLite WAL persistence for safety envelope versions, sessions, and idempotent commits."""

    def __init__(self, db_path: str | Path) -> None:
        self._db_path = Path(db_path)
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            str(self._db_path),
            check_same_thread=False,
            isolation_level=None,
        )
        self._conn.row_factory = sqlite3.Row
        self._configure_and_migrate()

    def _configure_and_migrate(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS safety_envelopes (
                    envelope_id TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    revision INTEGER NOT NULL,
                    max_temp_c REAL NOT NULL,
                    quench_temp_c REAL NOT NULL,
                    max_press_bar REAL NOT NULL,
                    vent_press_bar REAL NOT NULL,
                    max_depressurize_rate REAL NOT NULL,
                    require_quench_before_vent INTEGER NOT NULL,
                    forbidden_params_json TEXT NOT NULL,
                    is_active INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (envelope_id, version)
                );

                CREATE TABLE IF NOT EXISTS reactor_sessions (
                    session_id TEXT PRIMARY KEY,
                    reactor_id TEXT NOT NULL,
                    envelope_id TEXT NOT NULL,
                    envelope_version INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    last_seq INTEGER NOT NULL,
                    last_phase TEXT NOT NULL,
                    byte_watermark INTEGER NOT NULL,
                    codepoint_watermark INTEGER NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS interlock_commits (
                    commit_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    reactor_id TEXT NOT NULL,
                    seq INTEGER NOT NULL,
                    command TEXT NOT NULL,
                    envelope_version INTEGER NOT NULL,
                    payload_hash TEXT NOT NULL,
                    params_json TEXT NOT NULL,
                    decision TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    UNIQUE (session_id, seq)
                );

                CREATE TABLE IF NOT EXISTS quarantine_entries (
                    entry_id TEXT PRIMARY KEY,
                    session_id TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    raw_excerpt TEXT NOT NULL,
                    byte_offset INTEGER NOT NULL,
                    envelope_version INTEGER NOT NULL,
                    created_at REAL NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_commits_session_seq
                    ON interlock_commits(session_id, seq);
                CREATE INDEX IF NOT EXISTS idx_quarantine_session
                    ON quarantine_entries(session_id, created_at);
                """
            )

    @staticmethod
    def _validate_envelope_bounds(
        max_temp_c: float,
        quench_temp_c: float,
        max_press_bar: float,
        vent_press_bar: float,
        max_depressurize_rate: float,
    ) -> None:
        values = (
            max_temp_c,
            quench_temp_c,
            max_press_bar,
            vent_press_bar,
            max_depressurize_rate,
        )
        if any(not math.isfinite(val) for val in values):
            raise LedgerError(
                LedgerErrorCode.INVALID_ENVELOPE_BOUNDS,
                "All safety envelope numeric limits must be finite",
            )
        if max_temp_c <= -273.15 or quench_temp_c > max_temp_c:
            raise LedgerError(
                LedgerErrorCode.INVALID_ENVELOPE_BOUNDS,
                "quench_temp_c must not exceed max_temp_c and must stay above absolute zero",
            )
        if max_press_bar <= 0.0 or vent_press_bar <= 0.0 or vent_press_bar > max_press_bar:
            raise LedgerError(
                LedgerErrorCode.INVALID_ENVELOPE_BOUNDS,
                "Pressure limits must be positive and vent_press_bar <= max_press_bar",
            )
        if max_depressurize_rate <= 0.0:
            raise LedgerError(
                LedgerErrorCode.INVALID_ENVELOPE_BOUNDS,
                "max_depressurize_rate must be positive",
            )

    @staticmethod
    def _row_to_envelope(row: sqlite3.Row) -> SafetyEnvelope:
        forbidden = tuple(json.loads(row["forbidden_params_json"]))
        return SafetyEnvelope(
            envelope_id=row["envelope_id"],
            version=int(row["version"]),
            revision=int(row["revision"]),
            max_temp_c=float(row["max_temp_c"]),
            quench_temp_c=float(row["quench_temp_c"]),
            max_press_bar=float(row["max_press_bar"]),
            vent_press_bar=float(row["vent_press_bar"]),
            max_depressurize_rate=float(row["max_depressurize_rate"]),
            require_quench_before_vent=bool(row["require_quench_before_vent"]),
            forbidden_params=forbidden,
            created_at=float(row["created_at"]),
        )

    @staticmethod
    def _row_to_session(row: sqlite3.Row) -> SessionRecord:
        return SessionRecord(
            session_id=row["session_id"],
            reactor_id=row["reactor_id"],
            envelope_id=row["envelope_id"],
            envelope_version=int(row["envelope_version"]),
            status=row["status"],
            last_seq=int(row["last_seq"]),
            last_phase=row["last_phase"],
            byte_watermark=int(row["byte_watermark"]),
            codepoint_watermark=int(row["codepoint_watermark"]),
            updated_at=float(row["updated_at"]),
        )

    @staticmethod
    def _row_to_commit(row: sqlite3.Row, idempotent_replay: bool = False) -> InterlockCommit:
        return InterlockCommit(
            commit_id=row["commit_id"],
            session_id=row["session_id"],
            reactor_id=row["reactor_id"],
            seq=int(row["seq"]),
            command=row["command"],
            envelope_version=int(row["envelope_version"]),
            payload_hash=row["payload_hash"],
            params_json=row["params_json"],
            decision=row["decision"],
            created_at=float(row["created_at"]),
            idempotent_replay=idempotent_replay,
        )

    def create_or_update_envelope(
        self,
        envelope_id: str,
        max_temp_c: float,
        quench_temp_c: float,
        max_press_bar: float,
        vent_press_bar: float,
        max_depressurize_rate: float,
        require_quench_before_vent: bool = True,
        forbidden_params: tuple[str, ...] = (),
        expected_revision: int | None = None,
    ) -> SafetyEnvelope:
        self._validate_envelope_bounds(
            max_temp_c,
            quench_temp_c,
            max_press_bar,
            vent_press_bar,
            max_depressurize_rate,
        )
        now = time.time()
        clean_forbidden = tuple(sorted({p.strip().lower() for p in forbidden_params if p.strip()}))
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                current = self._conn.execute(
                    """
                    SELECT * FROM safety_envelopes
                    WHERE envelope_id = ? AND is_active = 1
                    ORDER BY version DESC LIMIT 1
                    """,
                    (envelope_id,),
                ).fetchone()
                if current is None:
                    if expected_revision is not None and expected_revision != 0:
                        raise LedgerError(
                            LedgerErrorCode.STALE_ENVELOPE_REVISION,
                            f"Envelope {envelope_id} does not exist; expected_revision={expected_revision}",
                        )
                    next_version = 1
                    next_revision = 1
                else:
                    cur_rev = int(current["revision"])
                    if expected_revision is None or expected_revision != cur_rev:
                        raise LedgerError(
                            LedgerErrorCode.STALE_ENVELOPE_REVISION,
                            f"Envelope {envelope_id} revision conflict: expected={expected_revision}, actual={cur_rev}",
                        )
                    next_version = int(current["version"]) + 1
                    next_revision = cur_rev + 1
                    self._conn.execute(
                        "UPDATE safety_envelopes SET is_active = 0 WHERE envelope_id = ?",
                        (envelope_id,),
                    )

                self._conn.execute(
                    """
                    INSERT INTO safety_envelopes (
                        envelope_id, version, revision, max_temp_c, quench_temp_c,
                        max_press_bar, vent_press_bar, max_depressurize_rate,
                        require_quench_before_vent, forbidden_params_json, is_active, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?)
                    """,
                    (
                        envelope_id,
                        next_version,
                        next_revision,
                        float(max_temp_c),
                        float(quench_temp_c),
                        float(max_press_bar),
                        float(vent_press_bar),
                        float(max_depressurize_rate),
                        1 if require_quench_before_vent else 0,
                        json.dumps(list(clean_forbidden)),
                        now,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM safety_envelopes WHERE envelope_id = ? AND version = ?",
                    (envelope_id, next_version),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_envelope(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_active_envelope(self, envelope_id: str) -> SafetyEnvelope:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM safety_envelopes
                WHERE envelope_id = ? AND is_active = 1
                ORDER BY version DESC LIMIT 1
                """,
                (envelope_id,),
            ).fetchone()
            if row is None:
                raise LedgerError(
                    LedgerErrorCode.ENVELOPE_NOT_FOUND,
                    f"Active envelope not found: {envelope_id}",
                )
            return self._row_to_envelope(row)

    def get_envelope_by_version(self, envelope_id: str, version: int) -> SafetyEnvelope:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM safety_envelopes WHERE envelope_id = ? AND version = ?",
                (envelope_id, version),
            ).fetchone()
            if row is None:
                raise LedgerError(
                    LedgerErrorCode.ENVELOPE_NOT_FOUND,
                    f"Envelope {envelope_id} version {version} not found",
                )
            return self._row_to_envelope(row)

    def open_session(
        self,
        session_id: str,
        reactor_id: str,
        envelope_id: str,
    ) -> SessionRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                env_row = self._conn.execute(
                    """
                    SELECT version FROM safety_envelopes
                    WHERE envelope_id = ? AND is_active = 1
                    ORDER BY version DESC LIMIT 1
                    """,
                    (envelope_id,),
                ).fetchone()
                if env_row is None:
                    raise LedgerError(
                        LedgerErrorCode.ENVELOPE_NOT_FOUND,
                        f"Cannot open session with missing envelope {envelope_id}",
                    )
                active_version = int(env_row["version"])
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO reactor_sessions (
                        session_id, reactor_id, envelope_id, envelope_version,
                        status, last_seq, last_phase, byte_watermark,
                        codepoint_watermark, updated_at
                    ) VALUES (?, ?, ?, ?, 'active', 0, 'IDLE', 0, 0, ?)
                    """,
                    (session_id, reactor_id, envelope_id, active_version, now),
                )
                row = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_session(row)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def get_session(self, session_id: str) -> SessionRecord:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reactor_sessions WHERE session_id = ?",
                (session_id,),
            ).fetchone()
            if row is None:
                raise LedgerError(
                    LedgerErrorCode.SESSION_NOT_FOUND,
                    f"Session not found: {session_id}",
                )
            return self._row_to_session(row)

    def sync_session_envelope(self, session_id: str, new_version: int) -> SessionRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                sess = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if sess is None:
                    raise LedgerError(
                        LedgerErrorCode.SESSION_NOT_FOUND,
                        f"Session not found: {session_id}",
                    )
                if sess["status"] == "aborted":
                    raise LedgerError(
                        LedgerErrorCode.SESSION_ABORTED,
                        f"Cannot sync envelope for aborted session {session_id}",
                    )
                env = self._conn.execute(
                    """
                    SELECT version FROM safety_envelopes
                    WHERE envelope_id = ? AND version = ? AND is_active = 1
                    """,
                    (sess["envelope_id"], new_version),
                ).fetchone()
                if env is None:
                    raise LedgerError(
                        LedgerErrorCode.STALE_ENVELOPE_REVISION,
                        f"Version {new_version} is not active for {sess['envelope_id']}",
                    )
                self._conn.execute(
                    """
                    UPDATE reactor_sessions
                    SET envelope_version = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (new_version, now, session_id),
                )
                updated = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_session(updated)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def mark_session_aborted(self, session_id: str) -> SessionRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if cur is None:
                    raise LedgerError(
                        LedgerErrorCode.SESSION_NOT_FOUND,
                        f"Session not found: {session_id}",
                    )
                self._conn.execute(
                    """
                    UPDATE reactor_sessions
                    SET status = 'aborted', last_phase = 'ABORTED', updated_at = ?
                    WHERE session_id = ?
                    """,
                    (now, session_id),
                )
                updated = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_session(updated)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def commit_interlock_command(
        self,
        session_id: str,
        reactor_id: str,
        seq: int,
        command: str,
        envelope_version: int,
        payload_hash: str,
        params: dict[str, object],
        decision: str,
        next_phase: str,
        byte_watermark: int,
        codepoint_watermark: int,
    ) -> InterlockCommit:
        now = time.time()
        params_json = json.dumps(params, sort_keys=True, ensure_ascii=False)
        commit_id = hashlib.sha256(
            f"{session_id}:{seq}:{payload_hash}".encode("utf-8")
        ).hexdigest()[:16]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                sess = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if sess is None:
                    raise LedgerError(
                        LedgerErrorCode.SESSION_NOT_FOUND,
                        f"Session not found: {session_id}",
                    )
                if sess["status"] == "aborted":
                    raise LedgerError(
                        LedgerErrorCode.SESSION_ABORTED,
                        f"Session {session_id} is aborted",
                    )

                active_env = self._conn.execute(
                    """
                    SELECT version FROM safety_envelopes
                    WHERE envelope_id = ? AND is_active = 1
                    ORDER BY version DESC LIMIT 1
                    """,
                    (sess["envelope_id"],),
                ).fetchone()
                if active_env is None or int(active_env["version"]) != envelope_version:
                    actual_v = int(active_env["version"]) if active_env else -1
                    raise LedgerError(
                        LedgerErrorCode.STALE_ENVELOPE_REVISION,
                        f"Stale envelope version {envelope_version}; active is {actual_v}",
                    )

                existing = self._conn.execute(
                    "SELECT * FROM interlock_commits WHERE session_id = ? AND seq = ?",
                    (session_id, seq),
                ).fetchone()
                if existing is not None:
                    if existing["payload_hash"] == payload_hash:
                        self._conn.execute("COMMIT")
                        return self._row_to_commit(existing, idempotent_replay=True)
                    raise LedgerError(
                        LedgerErrorCode.CONFLICTING_SEQ_PAYLOAD,
                        f"Sequence {seq} already committed with different payload hash",
                    )

                self._conn.execute(
                    """
                    INSERT INTO interlock_commits (
                        commit_id, session_id, reactor_id, seq, command,
                        envelope_version, payload_hash, params_json, decision, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        commit_id,
                        session_id,
                        reactor_id,
                        seq,
                        command,
                        envelope_version,
                        payload_hash,
                        params_json,
                        decision,
                        now,
                    ),
                )
                next_status = "aborted" if next_phase == "ABORTED" else sess["status"]
                self._conn.execute(
                    """
                    UPDATE reactor_sessions
                    SET status = ?, last_seq = ?, last_phase = ?,
                        byte_watermark = ?, codepoint_watermark = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (
                        next_status,
                        max(int(sess["last_seq"]), seq),
                        next_phase,
                        max(int(sess["byte_watermark"]), byte_watermark),
                        max(int(sess["codepoint_watermark"]), codepoint_watermark),
                        now,
                        session_id,
                    ),
                )
                row = self._conn.execute(
                    "SELECT * FROM interlock_commits WHERE commit_id = ?",
                    (commit_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_commit(row, idempotent_replay=False)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def record_quarantine(
        self,
        session_id: str,
        reason_code: str,
        detail: str,
        raw_excerpt: str,
        byte_offset: int,
        envelope_version: int,
    ) -> QuarantineEntry:
        now = time.time()
        clipped = raw_excerpt[:240]
        entry_id = hashlib.sha256(
            f"{session_id}:{reason_code}:{byte_offset}:{now:.6f}".encode("utf-8")
        ).hexdigest()[:16]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO quarantine_entries (
                        entry_id, session_id, reason_code, detail,
                        raw_excerpt, byte_offset, envelope_version, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entry_id,
                        session_id,
                        reason_code,
                        detail[:400],
                        clipped,
                        int(byte_offset),
                        int(envelope_version),
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return QuarantineEntry(
            entry_id=entry_id,
            session_id=session_id,
            reason_code=reason_code,
            detail=detail[:400],
            raw_excerpt=clipped,
            byte_offset=int(byte_offset),
            envelope_version=int(envelope_version),
            created_at=now,
        )

    def save_checkpoint(
        self,
        session_id: str,
        byte_watermark: int,
        codepoint_watermark: int,
        last_seq: int,
        last_phase: str,
    ) -> SessionRecord:
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                if cur is None:
                    raise LedgerError(
                        LedgerErrorCode.SESSION_NOT_FOUND,
                        f"Session not found: {session_id}",
                    )
                self._conn.execute(
                    """
                    UPDATE reactor_sessions
                    SET byte_watermark = ?, codepoint_watermark = ?,
                        last_seq = ?, last_phase = ?, updated_at = ?
                    WHERE session_id = ?
                    """,
                    (
                        max(int(cur["byte_watermark"]), byte_watermark),
                        max(int(cur["codepoint_watermark"]), codepoint_watermark),
                        max(int(cur["last_seq"]), last_seq),
                        last_phase,
                        now,
                        session_id,
                    ),
                )
                updated = self._conn.execute(
                    "SELECT * FROM reactor_sessions WHERE session_id = ?",
                    (session_id,),
                ).fetchone()
                self._conn.execute("COMMIT")
                return self._row_to_session(updated)
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_commits(self, session_id: str) -> list[InterlockCommit]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM interlock_commits WHERE session_id = ? ORDER BY seq ASC",
                (session_id,),
            ).fetchall()
            return [self._row_to_commit(row) for row in rows]

    def list_quarantine(self, session_id: str) -> list[QuarantineEntry]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM quarantine_entries WHERE session_id = ? ORDER BY created_at ASC",
                (session_id,),
            ).fetchall()
            return [
                QuarantineEntry(
                    entry_id=row["entry_id"],
                    session_id=row["session_id"],
                    reason_code=row["reason_code"],
                    detail=row["detail"],
                    raw_excerpt=row["raw_excerpt"],
                    byte_offset=int(row["byte_offset"]),
                    envelope_version=int(row["envelope_version"]),
                    created_at=float(row["created_at"]),
                )
                for row in rows
            ]

    def get_journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""

    def close(self) -> None:
        with self._lock:
            self._conn.close()
