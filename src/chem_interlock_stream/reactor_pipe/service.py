from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import threading
import time

from chem_interlock_stream.reactor_pipe.contracts import (
    ChunkEnvelope,
    PipeConfig,
    PipeError,
    PipeErrorCode,
    PipeMetrics,
    PipeState,
)


@dataclass
class _SessionBuffer:
    session_id: str
    config: PipeConfig
    state: PipeState = PipeState.OPEN
    queue: deque[ChunkEnvelope] = field(default_factory=deque)
    buffered_bytes: int = 0
    total_bytes_in: int = 0
    total_bytes_out: int = 0
    chunks_in: int = 0
    chunks_out: int = 0
    backpressure_events: int = 0
    peak_buffered_bytes: int = 0


class ReactorPipeService:
    """Multi-reactor bounded byte ingestion service with watermark backpressure."""

    def __init__(self, default_config: PipeConfig | None = None) -> None:
        self._default_config = default_config or PipeConfig()
        self._default_config.validate()
        self._lock = threading.RLock()
        self._sessions: dict[str, _SessionBuffer] = {}

    def register_session(
        self,
        session_id: str,
        config: PipeConfig | None = None,
    ) -> PipeMetrics:
        cfg = config or self._default_config
        cfg.validate()
        with self._lock:
            if session_id in self._sessions:
                raise PipeError(
                    PipeErrorCode.SESSION_EXISTS,
                    f"Session {session_id} already registered",
                )
            buf = _SessionBuffer(session_id=session_id, config=cfg)
            self._sessions[session_id] = buf
            return self._snapshot(buf)

    def ensure_session(
        self,
        session_id: str,
        config: PipeConfig | None = None,
    ) -> PipeMetrics:
        with self._lock:
            if session_id in self._sessions:
                return self._snapshot(self._sessions[session_id])
            return self.register_session(session_id, config=config)

    def _require(self, session_id: str) -> _SessionBuffer:
        buf = self._sessions.get(session_id)
        if buf is None:
            raise PipeError(
                PipeErrorCode.SESSION_UNKNOWN,
                f"Unknown reactor pipe session: {session_id}",
            )
        return buf

    @staticmethod
    def _snapshot(buf: _SessionBuffer) -> PipeMetrics:
        return PipeMetrics(
            session_id=buf.session_id,
            state=buf.state,
            buffered_bytes=buf.buffered_bytes,
            max_buffer_bytes=buf.config.max_buffer_bytes,
            total_bytes_in=buf.total_bytes_in,
            total_bytes_out=buf.total_bytes_out,
            chunks_in=buf.chunks_in,
            chunks_out=buf.chunks_out,
            backpressure_events=buf.backpressure_events,
            peak_buffered_bytes=buf.peak_buffered_bytes,
        )

    def push_chunk(self, session_id: str, data: bytes) -> ChunkEnvelope:
        if not isinstance(data, (bytes, bytearray)):
            raise PipeError(
                PipeErrorCode.CHUNK_TOO_LARGE,
                "Chunk payload must be bytes or bytearray",
            )
        raw = bytes(data)
        now = time.time()
        with self._lock:
            buf = self._require(session_id)
            if buf.state in (PipeState.ABORTED, PipeState.CLOSED, PipeState.DRAINING):
                raise PipeError(
                    PipeErrorCode.SESSION_NOT_WRITABLE,
                    f"Session {session_id} is in state {buf.state.value}",
                )
            size = len(raw)
            if size > buf.config.max_chunk_bytes:
                raise PipeError(
                    PipeErrorCode.CHUNK_TOO_LARGE,
                    f"Chunk size {size} exceeds max_chunk_bytes={buf.config.max_chunk_bytes}",
                )
            if buf.buffered_bytes + size > buf.config.max_buffer_bytes:
                raise PipeError(
                    PipeErrorCode.BUFFER_OVERFLOW,
                    f"Buffer limit exceeded ({buf.buffered_bytes + size} > {buf.config.max_buffer_bytes})",
                )
            byte_start = buf.total_bytes_in
            byte_end = byte_start + size
            buf.total_bytes_in = byte_end
            buf.buffered_bytes += size
            buf.chunks_in += 1
            if buf.buffered_bytes > buf.peak_buffered_bytes:
                buf.peak_buffered_bytes = buf.buffered_bytes

            high_mark = int(buf.config.max_buffer_bytes * buf.config.high_watermark_ratio)
            if buf.buffered_bytes >= high_mark and buf.state != PipeState.BACKPRESSURE:
                buf.state = PipeState.BACKPRESSURE
                buf.backpressure_events += 1

            envelope = ChunkEnvelope(
                session_id=session_id,
                chunk_index=buf.chunks_in,
                data=raw,
                byte_start=byte_start,
                byte_end=byte_end,
                received_at=now,
                backpressure_active=(buf.state == PipeState.BACKPRESSURE),
            )
            buf.queue.append(envelope)
            return envelope

    def pull_chunks(
        self,
        session_id: str,
        max_bytes: int | None = None,
    ) -> list[ChunkEnvelope]:
        with self._lock:
            buf = self._require(session_id)
            pulled: list[ChunkEnvelope] = []
            consumed = 0
            while buf.queue:
                head = buf.queue[0]
                if max_bytes is not None and pulled and consumed + len(head.data) > max_bytes:
                    break
                if max_bytes is not None and not pulled and len(head.data) > max_bytes:
                    # Split head envelope cleanly when caller asks for a smaller pull budget.
                    split_data = head.data[:max_bytes]
                    rem_data = head.data[max_bytes:]
                    buf.queue.popleft()
                    rem_env = ChunkEnvelope(
                        session_id=head.session_id,
                        chunk_index=head.chunk_index,
                        data=rem_data,
                        byte_start=head.byte_start + max_bytes,
                        byte_end=head.byte_end,
                        received_at=head.received_at,
                        backpressure_active=head.backpressure_active,
                    )
                    buf.queue.appendleft(rem_env)
                    piece = ChunkEnvelope(
                        session_id=head.session_id,
                        chunk_index=head.chunk_index,
                        data=split_data,
                        byte_start=head.byte_start,
                        byte_end=head.byte_start + max_bytes,
                        received_at=head.received_at,
                        backpressure_active=head.backpressure_active,
                    )
                    pulled.append(piece)
                    consumed += len(split_data)
                    buf.buffered_bytes -= len(split_data)
                    buf.total_bytes_out += len(split_data)
                    buf.chunks_out += 1
                    break

                item = buf.queue.popleft()
                pulled.append(item)
                chunk_len = len(item.data)
                consumed += chunk_len
                buf.buffered_bytes -= chunk_len
                buf.total_bytes_out += chunk_len
                buf.chunks_out += 1

            low_mark = int(buf.config.max_buffer_bytes * buf.config.low_watermark_ratio)
            if buf.state == PipeState.BACKPRESSURE and buf.buffered_bytes <= low_mark:
                buf.state = PipeState.OPEN
            elif buf.state == PipeState.DRAINING and not buf.queue:
                buf.state = PipeState.CLOSED
            return pulled

    def mark_draining(self, session_id: str) -> PipeMetrics:
        with self._lock:
            buf = self._require(session_id)
            if buf.state != PipeState.ABORTED:
                buf.state = PipeState.CLOSED if not buf.queue else PipeState.DRAINING
            return self._snapshot(buf)

    def abort_session(self, session_id: str) -> int:
        with self._lock:
            buf = self._require(session_id)
            dropped = buf.buffered_bytes
            buf.queue.clear()
            buf.buffered_bytes = 0
            buf.state = PipeState.ABORTED
            return dropped

    def get_metrics(self, session_id: str) -> PipeMetrics:
        with self._lock:
            return self._snapshot(self._require(session_id))

    def list_sessions(self) -> list[PipeMetrics]:
        with self._lock:
            return [self._snapshot(buf) for buf in self._sessions.values()]
