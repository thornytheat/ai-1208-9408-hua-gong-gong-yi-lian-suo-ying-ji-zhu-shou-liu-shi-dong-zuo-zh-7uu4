from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import tempfile
import uuid

from chem_interlock_stream.abort_bin import AbortBinService, QuarantineTicket
from chem_interlock_stream.frame_lexer import (
    FrameLexerService,
    LexerConfig,
    PreviewHeader,
)
from chem_interlock_stream.hazard_fsm import (
    HazardFsmService,
    InterlockCommand,
    InterlockPhase,
)
from chem_interlock_stream.param_breaker import (
    BreakerConfig,
    BreakerDecision,
    ParamBreakerService,
)
from chem_interlock_stream.plant_ledger import (
    InterlockCommit,
    LedgerError,
    LedgerErrorCode,
    PlantLedgerService,
    SafetyEnvelope,
    SessionRecord,
)
from chem_interlock_stream.reactor_pipe import PipeConfig, ReactorPipeService
from chem_interlock_stream.text_rejoiner import TextRejoinerService


@dataclass(frozen=True)
class IngestResult:
    session_id: str
    committed: tuple[InterlockCommit, ...]
    previews: tuple[dict[str, object], ...]
    quarantined: tuple[QuarantineTicket, ...]
    backpressure_active: bool
    session_aborted: bool

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "committed": [item.to_dict() for item in self.committed],
            "previews": list(self.previews),
            "quarantined": [item.to_dict() for item in self.quarantined],
            "backpressure_active": self.backpressure_active,
            "session_aborted": self.session_aborted,
        }


def _resolve_default_data_dir() -> Path:
    env_dir = os.environ.get("APP_DATA_DIR")
    if env_dir:
        return Path(env_dir)
    return Path(tempfile.gettempdir()) / "chem_interlock_stream_data"


def _load_profile(profile_path: Path | None = None) -> dict[str, object]:
    candidates: list[Path] = []
    if profile_path is not None:
        candidates.append(profile_path)
    repo_root = Path(__file__).resolve().parents[2]
    candidates.append(repo_root / "configs" / "profile.json")
    for path in candidates:
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    return {}


class InterlockStreamEngine:
    """Coordinated runtime wiring all 8 domain modules with versioned safety propagation."""

    def __init__(
        self,
        data_dir: str | Path | None = None,
        profile_path: Path | None = None,
    ) -> None:
        self._data_dir = Path(data_dir) if data_dir is not None else _resolve_default_data_dir()
        self._data_dir.mkdir(parents=True, exist_ok=True)
        profile = _load_profile(profile_path)

        pipe_cfg_raw = profile.get("pipe", {}) if isinstance(profile, dict) else {}
        lexer_cfg_raw = profile.get("lexer", {}) if isinstance(profile, dict) else {}
        breaker_cfg_raw = profile.get("breaker", {}) if isinstance(profile, dict) else {}

        self.ledger = PlantLedgerService(self._data_dir / "plant_ledger.db")
        self.pipe = ReactorPipeService(
            PipeConfig(
                max_buffer_bytes=int(pipe_cfg_raw.get("max_buffer_bytes", 16384)),
                high_watermark_ratio=float(pipe_cfg_raw.get("high_watermark_ratio", 0.75)),
                low_watermark_ratio=float(pipe_cfg_raw.get("low_watermark_ratio", 0.25)),
                max_chunk_bytes=int(pipe_cfg_raw.get("max_chunk_bytes", 4096)),
            )
        )
        self.rejoiner = TextRejoinerService()
        self.lexer = FrameLexerService(
            LexerConfig(
                max_frame_bytes=int(lexer_cfg_raw.get("max_frame_bytes", 4096)),
                max_params_per_frame=int(lexer_cfg_raw.get("max_params_per_frame", 32)),
            )
        )
        self.fsm = HazardFsmService()
        self.breaker = ParamBreakerService(
            BreakerConfig(
                max_consecutive_trips=int(breaker_cfg_raw.get("max_consecutive_trips", 3))
            )
        )
        self.abort_bin = AbortBinService()
        self._default_envelope_id = self._bootstrap_default_envelope(profile)

    def _bootstrap_default_envelope(self, profile: dict[str, object]) -> str:
        env_raw = profile.get("default_envelope", {}) if isinstance(profile, dict) else {}
        env_id = str(env_raw.get("envelope_id", "plant-r01-default"))
        try:
            self.ledger.get_active_envelope(env_id)
        except LedgerError:
            self.ledger.create_or_update_envelope(
                envelope_id=env_id,
                max_temp_c=float(env_raw.get("max_temp_c", 220.0)),
                quench_temp_c=float(env_raw.get("quench_temp_c", 165.0)),
                max_press_bar=float(env_raw.get("max_press_bar", 12.0)),
                vent_press_bar=float(env_raw.get("vent_press_bar", 8.5)),
                max_depressurize_rate=float(env_raw.get("max_depressurize_rate", 1.8)),
                require_quench_before_vent=bool(env_raw.get("require_quench_before_vent", True)),
                forbidden_params=tuple(
                    env_raw.get(
                        "forbidden_params",
                        ["bypass_interlock", "override_crc", "force_open_all"],
                    )
                ),
            )
        return env_id

    @property
    def default_envelope_id(self) -> str:
        return self._default_envelope_id

    def publish_envelope(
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
        return self.ledger.create_or_update_envelope(
            envelope_id=envelope_id,
            max_temp_c=max_temp_c,
            quench_temp_c=quench_temp_c,
            max_press_bar=max_press_bar,
            vent_press_bar=vent_press_bar,
            max_depressurize_rate=max_depressurize_rate,
            require_quench_before_vent=require_quench_before_vent,
            forbidden_params=forbidden_params,
            expected_revision=expected_revision,
        )

    def open_reactor_session(
        self,
        reactor_id: str,
        envelope_id: str | None = None,
        session_id: str | None = None,
    ) -> SessionRecord:
        target_env = envelope_id or self._default_envelope_id
        sid = session_id or f"{reactor_id}-{uuid.uuid4().hex[:8]}"
        record = self.ledger.open_session(sid, reactor_id, target_env)
        self.pipe.ensure_session(sid)
        self.rejoiner.reset_session(sid)
        self.lexer.reset_session(sid)
        self.breaker.reset_session(sid)
        self.abort_bin.clear_session(sid)
        self.fsm.init_session(sid, envelope_version=record.envelope_version)
        return record

    def sync_session_envelope(self, session_id: str) -> SessionRecord:
        session = self.ledger.get_session(session_id)
        active = self.ledger.get_active_envelope(session.envelope_id)
        updated = self.ledger.sync_session_envelope(session_id, active.version)
        self.fsm.sync_envelope_version(session_id, active.version)
        return updated

    def abort_reactor_session(self, session_id: str, reason: str) -> QuarantineTicket:
        session = self.ledger.get_session(session_id)
        dropped_bytes = 0
        try:
            dropped_bytes = self.pipe.abort_session(session_id)
        except Exception:
            dropped_bytes = 0
        self.fsm.force_abort(session_id)
        self.ledger.mark_session_aborted(session_id)
        ticket = self.abort_bin.quarantine_session_abort(
            session_id=session_id,
            reason=reason,
            envelope_version=session.envelope_version,
            byte_offset=session.byte_watermark,
            dropped_bytes=dropped_bytes,
        )
        self.ledger.record_quarantine(
            session_id=session_id,
            reason_code=ticket.reason_code,
            detail=ticket.detail,
            raw_excerpt=ticket.raw_excerpt,
            byte_offset=ticket.byte_start,
            envelope_version=session.envelope_version,
        )
        return ticket

    def _hydrate_session_if_needed(self, session: SessionRecord) -> None:
        self.pipe.ensure_session(session.session_id)
        if self.fsm.get_snapshot(session.session_id) is None:
            phase = InterlockPhase(session.last_phase)
            self.fsm.init_session(
                session.session_id,
                envelope_version=session.envelope_version,
                initial_phase=phase,
                last_seq=session.last_seq,
                quench_completed=(
                    phase in (InterlockPhase.QUENCH, InterlockPhase.VENT, InterlockPhase.DEPRESSURIZE)
                ),
                vent_completed=(phase in (InterlockPhase.VENT, InterlockPhase.DEPRESSURIZE)),
            )

    def _handle_preview(
        self,
        preview: PreviewHeader,
        envelope_version: int,
    ) -> dict[str, object]:
        seq_val = int(preview.seq_text) if preview.seq_text.isdigit() else 0
        try:
            cmd = InterlockCommand(preview.command_text)
        except ValueError:
            return {
                "seq": seq_val,
                "command": preview.command_text,
                "early_emit_allowed": False,
                "decision": BreakerDecision.DEFER_UNTIL_FULL_FRAME.value,
            }
        verdict = self.breaker.evaluate_partial_preview(
            session_id=preview.session_id,
            seq=seq_val,
            command=cmd,
            envelope_version=envelope_version,
        )
        return {
            "seq": seq_val,
            "command": cmd.value,
            "early_emit_allowed": verdict.early_emit_allowed,
            "decision": verdict.decision.value,
        }

    def ingest_chunk(
        self,
        session_id: str,
        chunk: bytes,
        flush: bool = False,
    ) -> IngestResult:
        session = self.ledger.get_session(session_id)
        self._hydrate_session_if_needed(session)
        active_envelope = self.ledger.get_active_envelope(session.envelope_id)

        if session.status == "aborted":
            ticket = self.abort_bin.quarantine_session_abort(
                session_id=session_id,
                reason="Rejected chunk for already aborted session",
                envelope_version=session.envelope_version,
                byte_offset=session.byte_watermark,
                dropped_bytes=len(chunk),
            )
            return IngestResult(
                session_id=session_id,
                committed=(),
                previews=(),
                quarantined=(ticket,),
                backpressure_active=False,
                session_aborted=True,
            )

        env_chunk = self.pipe.push_chunk(session_id, chunk)
        pulled_chunks = self.pipe.pull_chunks(session_id)

        committed: list[InterlockCommit] = []
        previews: list[dict[str, object]] = []
        quarantined: list[QuarantineTicket] = []
        session_aborted = False

        batches = []
        for item in pulled_chunks:
            rejoined = self.rejoiner.feed(session_id, item.data)
            batches.append(self.lexer.feed(rejoined))
        if flush:
            tail_slice = self.rejoiner.flush(session_id)
            if tail_slice.spans:
                batches.append(self.lexer.feed(tail_slice))
            batches.append(self.lexer.flush(session_id))

        for batch in batches:
            for preview in batch.previews:
                previews.append(self._handle_preview(preview, active_envelope.version))

            for anomaly in batch.anomalies:
                ticket = self.abort_bin.quarantine_lexer_anomaly(anomaly, active_envelope.version)
                self.ledger.record_quarantine(
                    session_id=session_id,
                    reason_code=ticket.reason_code,
                    detail=ticket.detail,
                    raw_excerpt=ticket.raw_excerpt,
                    byte_offset=ticket.byte_start,
                    envelope_version=active_envelope.version,
                )
                quarantined.append(ticket)

            for frame in batch.frames:
                active_envelope = self.ledger.get_active_envelope(session.envelope_id)
                snap = self.fsm.get_snapshot(session_id)
                quench_done = snap.quench_completed if snap is not None else False
                eval_res = self.fsm.evaluate(frame, active_envelope, commit_transition=False)
                if eval_res.rejected is not None:
                    ticket = self.abort_bin.quarantine_fsm_rejection(
                        eval_res.rejected,
                        raw_excerpt=frame.raw_body,
                    )
                    self.ledger.record_quarantine(
                        session_id=session_id,
                        reason_code=ticket.reason_code,
                        detail=ticket.detail,
                        raw_excerpt=ticket.raw_excerpt,
                        byte_offset=ticket.byte_start,
                        envelope_version=active_envelope.version,
                    )
                    quarantined.append(ticket)
                    continue

                assert eval_res.accepted is not None
                action = eval_res.accepted
                verdict = self.breaker.evaluate(
                    action,
                    active_envelope,
                    quench_completed=quench_done,
                )
                if verdict.decision == BreakerDecision.TRIP_CIRCUIT:
                    ticket = self.abort_bin.quarantine_breaker_trip(
                        verdict,
                        byte_start=frame.byte_start,
                        byte_end=frame.byte_end,
                        raw_excerpt=frame.raw_body,
                    )
                    self.ledger.record_quarantine(
                        session_id=session_id,
                        reason_code=ticket.reason_code,
                        detail=ticket.detail,
                        raw_excerpt=ticket.raw_excerpt,
                        byte_offset=ticket.byte_start,
                        envelope_version=active_envelope.version,
                    )
                    quarantined.append(ticket)
                    if verdict.severe_trip and self.breaker.should_abort_session(session_id):
                        abort_ticket = self.abort_reactor_session(
                            session_id,
                            f"Repeated breaker trips: {verdict.detail}",
                        )
                        quarantined.append(abort_ticket)
                        session_aborted = True
                    continue

                try:
                    commit = self.ledger.commit_interlock_command(
                        session_id=session_id,
                        reactor_id=session.reactor_id,
                        seq=action.seq,
                        command=action.command.value,
                        envelope_version=action.envelope_version,
                        payload_hash=action.payload_hash,
                        params=action.params_map,
                        decision=verdict.decision.value,
                        next_phase=action.next_phase.value,
                        byte_watermark=action.byte_end,
                        codepoint_watermark=action.codepoint_end,
                    )
                    self.fsm.apply_accepted(action)
                    committed.append(commit)
                    if action.command == InterlockCommand.ABORT:
                        self.pipe.abort_session(session_id)
                        session_aborted = True
                except LedgerError as exc:
                    ticket = self.abort_bin.quarantine_ledger_conflict(
                        session_id=session_id,
                        error=exc,
                        byte_start=frame.byte_start,
                        byte_end=frame.byte_end,
                        envelope_version=active_envelope.version,
                        raw_excerpt=frame.raw_body,
                    )
                    self.ledger.record_quarantine(
                        session_id=session_id,
                        reason_code=ticket.reason_code,
                        detail=ticket.detail,
                        raw_excerpt=ticket.raw_excerpt,
                        byte_offset=ticket.byte_start,
                        envelope_version=active_envelope.version,
                    )
                    quarantined.append(ticket)
                    if exc.code == LedgerErrorCode.SESSION_ABORTED:
                        session_aborted = True

        return IngestResult(
            session_id=session_id,
            committed=tuple(committed),
            previews=tuple(previews),
            quarantined=tuple(quarantined),
            backpressure_active=env_chunk.backpressure_active,
            session_aborted=session_aborted,
        )

    def get_session_status(self, session_id: str) -> dict[str, object]:
        session = self.ledger.get_session(session_id)
        active_env = self.ledger.get_active_envelope(session.envelope_id)
        commits = self.ledger.list_commits(session_id)
        quarantine_rows = self.ledger.list_quarantine(session_id)
        return {
            "session": session.to_dict(),
            "active_envelope": active_env.to_dict(),
            "envelope_stale": session.envelope_version != active_env.version,
            "commands": [c.to_dict() for c in commits],
            "quarantine": [q.to_dict() for q in quarantine_rows],
            "abort_summary": self.abort_bin.get_summary(session_id).to_dict(),
        }

    def close(self) -> None:
        self.ledger.close()
