from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class SplitMode(str, Enum):
    WHOLE = "WHOLE"
    ONE_BYTE = "ONE_BYTE"
    RANDOM_CUT = "RANDOM_CUT"
    UTF8_BOUNDARY = "UTF8_BOUNDARY"


@dataclass(frozen=True)
class EquivalenceReport:
    passed: bool
    payload_bytes: int
    frame_count: int
    modes_checked: tuple[str, ...]
    mismatches: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "passed": self.passed,
            "payload_bytes": self.payload_bytes,
            "frame_count": self.frame_count,
            "modes_checked": list(self.modes_checked),
            "mismatches": list(self.mismatches),
        }


@dataclass(frozen=True)
class BenchmarkReport:
    items: int
    chunks: int
    total_bytes: int
    elapsed_ms: float
    throughput_frames_per_sec: float
    p50_latency_us: float
    p95_latency_us: float
    p99_latency_us: float
    peak_memory_bytes: int
    committed_count: int
    quarantined_count: int

    def to_dict(self) -> dict[str, object]:
        return {
            "items": self.items,
            "chunks": self.chunks,
            "total_bytes": self.total_bytes,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_frames_per_sec": round(self.throughput_frames_per_sec, 2),
            "p50_latency_us": round(self.p50_latency_us, 2),
            "p95_latency_us": round(self.p95_latency_us, 2),
            "p99_latency_us": round(self.p99_latency_us, 2),
            "peak_memory_bytes": self.peak_memory_bytes,
            "committed_count": self.committed_count,
            "quarantined_count": self.quarantined_count,
        }


@dataclass(frozen=True)
class FuzzReport:
    seed: int
    cases_executed: int
    equivalence_passed: bool
    valid_frames_recovered: int
    quarantined_anomalies: int
    breaker_trips: int
    error_code_histogram: dict[str, int]

    def to_dict(self) -> dict[str, object]:
        return {
            "seed": self.seed,
            "cases_executed": self.cases_executed,
            "equivalence_passed": self.equivalence_passed,
            "valid_frames_recovered": self.valid_frames_recovered,
            "quarantined_anomalies": self.quarantined_anomalies,
            "breaker_trips": self.breaker_trips,
            "error_code_histogram": dict(self.error_code_histogram),
        }
