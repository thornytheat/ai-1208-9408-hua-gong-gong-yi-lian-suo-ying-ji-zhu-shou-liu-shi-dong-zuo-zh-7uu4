from __future__ import annotations

from dataclasses import dataclass, field
import hashlib

from chem_interlock_stream.frame_lexer.contracts import RawActionFrame
from chem_interlock_stream.hazard_fsm.contracts import (
    FsmEvalResult,
    FsmRejectCode,
    FsmRejection,
    InterlockCommand,
    InterlockPhase,
    SessionFsmSnapshot,
    ValidatedAction,
)
from chem_interlock_stream.plant_ledger.contracts import SafetyEnvelope

_ACTUATION_COMMANDS = frozenset(
    {
        InterlockCommand.QUENCH,
        InterlockCommand.VENT,
        InterlockCommand.DEPRESSURIZE,
        InterlockCommand.HOLD,
        InterlockCommand.ABORT,
    }
)

_COMMAND_TO_PHASE: dict[InterlockCommand, InterlockPhase] = {
    InterlockCommand.MONITOR: InterlockPhase.MONITOR,
    InterlockCommand.QUENCH: InterlockPhase.QUENCH,
    InterlockCommand.VENT: InterlockPhase.VENT,
    InterlockCommand.DEPRESSURIZE: InterlockPhase.DEPRESSURIZE,
    InterlockCommand.HOLD: InterlockPhase.HOLD,
    InterlockCommand.ABORT: InterlockPhase.ABORTED,
}

_BASE_TRANSITIONS: dict[InterlockPhase, frozenset[InterlockCommand]] = {
    InterlockPhase.IDLE: frozenset(
        {
            InterlockCommand.MONITOR,
            InterlockCommand.QUENCH,
            InterlockCommand.HOLD,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.MONITOR: frozenset(
        {
            InterlockCommand.MONITOR,
            InterlockCommand.QUENCH,
            InterlockCommand.HOLD,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.QUENCH: frozenset(
        {
            InterlockCommand.QUENCH,
            InterlockCommand.VENT,
            InterlockCommand.HOLD,
            InterlockCommand.MONITOR,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.VENT: frozenset(
        {
            InterlockCommand.VENT,
            InterlockCommand.DEPRESSURIZE,
            InterlockCommand.QUENCH,
            InterlockCommand.HOLD,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.DEPRESSURIZE: frozenset(
        {
            InterlockCommand.DEPRESSURIZE,
            InterlockCommand.HOLD,
            InterlockCommand.MONITOR,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.HOLD: frozenset(
        {
            InterlockCommand.MONITOR,
            InterlockCommand.QUENCH,
            InterlockCommand.HOLD,
            InterlockCommand.ABORT,
        }
    ),
    InterlockPhase.ABORTED: frozenset(),
}


@dataclass
class _ReactorFsmState:
    session_id: str
    envelope_version: int
    phase: InterlockPhase = InterlockPhase.IDLE
    last_seq: int = 0
    quench_completed: bool = False
    vent_completed: bool = False
    aborted: bool = False
    seq_hashes: dict[int, str] = field(default_factory=dict)


class HazardFsmService:
    """Chemical reactor emergency action state machine with CRC and sequence validation."""

    def __init__(self) -> None:
        self._states: dict[str, _ReactorFsmState] = {}

    def init_session(
        self,
        session_id: str,
        envelope_version: int,
        initial_phase: InterlockPhase = InterlockPhase.IDLE,
        last_seq: int = 0,
        quench_completed: bool = False,
        vent_completed: bool = False,
    ) -> SessionFsmSnapshot:
        state = _ReactorFsmState(
            session_id=session_id,
            envelope_version=envelope_version,
            phase=initial_phase,
            last_seq=last_seq,
            quench_completed=quench_completed,
            vent_completed=vent_completed,
            aborted=(initial_phase == InterlockPhase.ABORTED),
        )
        self._states[session_id] = state
        return self._snapshot(state)

    def _get_or_init(self, session_id: str, envelope_version: int) -> _ReactorFsmState:
        state = self._states.get(session_id)
        if state is None:
            state = _ReactorFsmState(
                session_id=session_id,
                envelope_version=envelope_version,
            )
            self._states[session_id] = state
        return state

    @staticmethod
    def _snapshot(state: _ReactorFsmState) -> SessionFsmSnapshot:
        return SessionFsmSnapshot(
            session_id=state.session_id,
            phase=state.phase,
            last_seq=state.last_seq,
            envelope_version=state.envelope_version,
            quench_completed=state.quench_completed,
            vent_completed=state.vent_completed,
            aborted=state.aborted,
        )

    def get_snapshot(self, session_id: str) -> SessionFsmSnapshot | None:
        state = self._states.get(session_id)
        return self._snapshot(state) if state is not None else None

    def sync_envelope_version(self, session_id: str, new_version: int) -> SessionFsmSnapshot | None:
        state = self._states.get(session_id)
        if state is None:
            return None
        state.envelope_version = new_version
        return self._snapshot(state)

    def force_abort(self, session_id: str) -> SessionFsmSnapshot | None:
        state = self._states.get(session_id)
        if state is None:
            return None
        state.phase = InterlockPhase.ABORTED
        state.aborted = True
        return self._snapshot(state)

    def _is_transition_allowed(
        self,
        state: _ReactorFsmState,
        command: InterlockCommand,
    ) -> bool:
        if command in _BASE_TRANSITIONS[state.phase]:
            return True
        if state.phase == InterlockPhase.HOLD:
            if command == InterlockCommand.VENT and state.quench_completed:
                return True
            if command == InterlockCommand.DEPRESSURIZE and state.vent_completed:
                return True
        return False

    @staticmethod
    def _payload_hash(frame: RawActionFrame) -> str:
        return hashlib.sha256(frame.raw_body.encode("utf-8")).hexdigest()[:24]

    def evaluate(
        self,
        frame: RawActionFrame,
        active_envelope: SafetyEnvelope,
        commit_transition: bool = True,
    ) -> FsmEvalResult:
        state = self._get_or_init(frame.session_id, active_envelope.version)

        if state.aborted or state.phase == InterlockPhase.ABORTED:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.SESSION_ABORTED,
                    detail="Session is already in terminal ABORTED phase",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        if not frame.crc_valid:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.CRC_MISMATCH,
                    detail=f"CRC mismatch: frame={frame.crc_hex}, computed={frame.computed_crc_hex}",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        if state.envelope_version != active_envelope.version:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.STALE_ENVELOPE_VERSION,
                    detail=(
                        f"Session pinned to envelope v{state.envelope_version} "
                        f"but plant active envelope is v{active_envelope.version}"
                    ),
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        if not frame.seq_text.isdigit() or int(frame.seq_text) <= 0:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.INVALID_SEQ,
                    detail=f"Sequence must be a positive integer, got {frame.seq_text!r}",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )
        seq = int(frame.seq_text)

        try:
            command = InterlockCommand(frame.command_text.lower())
        except ValueError:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.UNKNOWN_COMMAND,
                    detail=f"Unsupported interlock command {frame.command_text!r}",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        payload_hash = self._payload_hash(frame)
        if seq in state.seq_hashes:
            if state.seq_hashes[seq] == payload_hash:
                return FsmEvalResult(
                    accepted=ValidatedAction(
                        session_id=frame.session_id,
                        seq=seq,
                        command=command,
                        prev_phase=state.phase,
                        next_phase=_COMMAND_TO_PHASE[command],
                        envelope_version=active_envelope.version,
                        params_map=frame.params_dict(),
                        payload_hash=payload_hash,
                        byte_start=frame.byte_start,
                        byte_end=frame.byte_end,
                        codepoint_end=frame.codepoint_end,
                        is_actuation=(command in _ACTUATION_COMMANDS),
                        duplicate_seq=True,
                    ),
                    rejected=None,
                )
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.CONFLICTING_DUPLICATE_SEQ,
                    detail=f"Duplicate sequence {seq} carries conflicting payload hash",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        if seq <= state.last_seq:
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.NON_MONOTONIC_SEQ,
                    detail=f"Out-of-order sequence {seq} <= last_seq {state.last_seq}",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        if not self._is_transition_allowed(state, command):
            return FsmEvalResult(
                accepted=None,
                rejected=FsmRejection(
                    session_id=frame.session_id,
                    seq_text=frame.seq_text,
                    command_text=frame.command_text,
                    code=FsmRejectCode.ILLEGAL_PHASE_TRANSITION,
                    detail=f"Transition {state.phase.value} -> {command.value} is not permitted",
                    envelope_version=state.envelope_version,
                    byte_start=frame.byte_start,
                    byte_end=frame.byte_end,
                ),
            )

        prev_phase = state.phase
        next_phase = _COMMAND_TO_PHASE[command]
        action = ValidatedAction(
            session_id=frame.session_id,
            seq=seq,
            command=command,
            prev_phase=prev_phase,
            next_phase=next_phase,
            envelope_version=active_envelope.version,
            params_map=frame.params_dict(),
            payload_hash=payload_hash,
            byte_start=frame.byte_start,
            byte_end=frame.byte_end,
            codepoint_end=frame.codepoint_end,
            is_actuation=(command in _ACTUATION_COMMANDS),
            duplicate_seq=False,
        )
        if commit_transition:
            self.apply_accepted(action)
        return FsmEvalResult(accepted=action, rejected=None)

    def apply_accepted(self, action: ValidatedAction) -> SessionFsmSnapshot:
        state = self._get_or_init(action.session_id, action.envelope_version)
        if action.duplicate_seq:
            return self._snapshot(state)
        state.last_seq = max(state.last_seq, action.seq)
        state.seq_hashes[action.seq] = action.payload_hash
        state.phase = action.next_phase
        if action.command == InterlockCommand.QUENCH:
            state.quench_completed = True
        elif action.command == InterlockCommand.VENT:
            state.vent_completed = True
        elif action.command == InterlockCommand.ABORT:
            state.aborted = True
        return self._snapshot(state)
