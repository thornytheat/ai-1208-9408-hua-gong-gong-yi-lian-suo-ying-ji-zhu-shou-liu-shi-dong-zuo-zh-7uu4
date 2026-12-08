from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class PipeState(str, Enum):
    OPEN = "OPEN"
    BACKPRESSURE = "BACKPRESSURE"
    DRAINING = "DRAINING"
    ABORTED = "ABORTED"
    CLOSED = "CLOSED"


class PipeErrorCode(str, Enum):
    SESSION_EXISTS = "SESSION_EXISTS"
    SESSION_UNKNOWN = "SESSION_UNKNOWN"
    BUFFER_OVERFLOW = "BUFFER_OVERFLOW"
    CHUNK_TOO_LARGE = "CHUNK_TOO_LARGE"
    SESSION_NOT_WRITABLE = "SESSION_NOT_WRITABLE"
    INVALID_CONFIG = "INVALID_CONFIG"


class PipeError(Exception):
    def __init__(self, code: PipeErrorCode, detail: str) -> None:
        super().__init__(f"{code.value}: {detail}")
        self.code = code
        self.detail = detail


@dataclass(frozen=True)
class PipeConfig:
    max_buffer_bytes: int = 16384
    high_watermark_ratio: float = 0.75
    low_watermark_ratio: float = 0.25
    max_chunk_bytes: int = 4096

    def validate(self) -> None:
        if self.max_buffer_bytes <= 0 or self.max_chunk_bytes <= 0:
            raise PipeError(
                PipeErrorCode.INVALID_CONFIG,
                "max_buffer_bytes and max_chunk_bytes must be positive",
            )
        if not (0.0 < self.low_watermark_ratio < self.high_watermark_ratio <= 1.0):
            raise PipeError(
                PipeErrorCode.INVALID_CONFIG,
                "Expected 0 < low_watermark_ratio < high_watermark_ratio <= 1",
            )


@dataclass(frozen=True)
class ChunkEnvelope:
    session_id: str
    chunk_index: int
    data: bytes
    byte_start: int
    byte_end: int
    received_at: float
    backpressure_active: bool


@dataclass(frozen=True)
class PipeMetrics:
    session_id: str
    state: PipeState
    buffered_bytes: int
    max_buffer_bytes: int
    total_bytes_in: int
    total_bytes_out: int
    chunks_in: int
    chunks_out: int
    backpressure_events: int
    peak_buffered_bytes: int

    def to_dict(self) -> dict[str, object]:
        return {
            "session_id": self.session_id,
            "state": self.state.value,
            "buffered_bytes": self.buffered_bytes,
            "max_buffer_bytes": self.max_buffer_bytes,
            "total_bytes_in": self.total_bytes_in,
            "total_bytes_out": self.total_bytes_out,
            "chunks_in": self.chunks_in,
            "chunks_out": self.chunks_out,
            "backpressure_events": self.backpressure_events,
            "peak_buffered_bytes": self.peak_buffered_bytes,
        }
