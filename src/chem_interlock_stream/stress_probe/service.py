from __future__ import annotations

from pathlib import Path
import random
import tempfile
import time
import tracemalloc

from chem_interlock_stream.abort_bin import AbortBinService
from chem_interlock_stream.frame_lexer import (
    FrameLexerService,
    LexerConfig,
    encode_action_frame,
)
from chem_interlock_stream.hazard_fsm import HazardFsmService
from chem_interlock_stream.param_breaker import (
    BreakerDecision,
    ParamBreakerService,
)
from chem_interlock_stream.plant_ledger import PlantLedgerService, SafetyEnvelope
from chem_interlock_stream.reactor_pipe import PipeConfig, ReactorPipeService
from chem_interlock_stream.stress_probe.contracts import (
    BenchmarkReport,
    EquivalenceReport,
    FuzzReport,
    SplitMode,
)
from chem_interlock_stream.text_rejoiner import TextRejoinerService

_REACTOR_LABELS = (
    "硝化反应釜-R01",
    "加氢反应釜-H02",
    "聚合反应釜-P03",
    "酯化反应釜-E04",
)


class StressProbeService:
    """Split-invariance equivalence harness, benchmark runner, and adversarial fuzzer."""

    @staticmethod
    def _default_envelope() -> SafetyEnvelope:
        return SafetyEnvelope(
            envelope_id="stress-envelope",
            version=1,
            revision=1,
            max_temp_c=220.0,
            quench_temp_c=165.0,
            max_press_bar=12.0,
            vent_press_bar=8.5,
            max_depressurize_rate=1.8,
            require_quench_before_vent=True,
            forbidden_params=("bypass_interlock", "override_crc", "force_open_all"),
            created_at=0.0,
        )

    @classmethod
    def build_realistic_payload(
        cls,
        frame_count: int,
        seed: int = 42,
        include_bom: bool = True,
    ) -> bytes:
        rng = random.Random(seed)
        phase_cycle = ("monitor", "quench", "vent", "depressurize", "hold")
        chunks: list[str] = []
        for idx in range(frame_count):
            seq = idx + 1
            cmd = phase_cycle[idx % len(phase_cycle)]
            label = _REACTOR_LABELS[idx % len(_REACTOR_LABELS)]
            temp_c = round(125.0 + (idx % 35) * 1.4, 2)
            press_bar = round(4.0 + (idx % 12) * 0.45, 2)
            params: dict[str, object] = {
                "unit": label,
                "temp_c": f"{temp_c:.2f}",
                "press_bar": f"{press_bar:.2f}",
                "note": f'batch_{idx};stage|"{cmd}"#ok',
            }
            if cmd in ("quench", "vent", "depressurize"):
                params["valve"] = {
                    "id": f"V{idx % 6 + 1}",
                    "pct": str(rng.randint(25, 95)),
                }
            if cmd == "depressurize":
                params["rate_bar_min"] = f"{round(0.4 + (idx % 7) * 0.15, 2):.2f}"
            chunks.append(encode_action_frame(seq, cmd, params))
        raw = "".join(chunks).encode("utf-8")
        return (b"\xef\xbb\xbf" + raw) if include_bom else raw

    @staticmethod
    def _split_payload(payload: bytes, mode: SplitMode, seed: int) -> list[bytes]:
        if mode == SplitMode.WHOLE:
            return [payload]
        if mode == SplitMode.ONE_BYTE:
            return [payload[i : i + 1] for i in range(len(payload))]
        if mode == SplitMode.UTF8_BOUNDARY:
            pieces: list[bytes] = []
            idx = 0
            n = len(payload)
            while idx < n:
                # Deliberately cut through multi-byte UTF-8 sequences and escape tokens.
                step = 2 if (payload[idx] >= 0x80 or payload[idx : idx + 1] in (b"\\", b"#", b"[")) else 7
                pieces.append(payload[idx : idx + step])
                idx += step
            return pieces
        rng = random.Random(seed)
        pieces = []
        idx = 0
        n = len(payload)
        while idx < n:
            step = rng.randint(1, 19)
            pieces.append(payload[idx : idx + step])
            idx += step
        return pieces

    @classmethod
    def _execute_pipeline_trace(
        cls,
        chunks: list[bytes],
        envelope: SafetyEnvelope,
    ) -> list[tuple[object, ...]]:
        session_id = "equiv-session"
        pipe = ReactorPipeService(
            PipeConfig(
                max_buffer_bytes=max(65536, sum(len(c) for c in chunks) + 128),
                max_chunk_bytes=max(65536, sum(len(c) for c in chunks) + 128),
            )
        )
        pipe.register_session(session_id)
        rejoiner = TextRejoinerService()
        lexer = FrameLexerService(LexerConfig())
        fsm = HazardFsmService()
        fsm.init_session(session_id, envelope_version=envelope.version)
        breaker = ParamBreakerService()

        trace: list[tuple[object, ...]] = []
        for chunk in chunks:
            pipe.push_chunk(session_id, chunk)
            for env_chunk in pipe.pull_chunks(session_id):
                rejoined = rejoiner.feed(session_id, env_chunk.data)
                batch = lexer.feed(rejoined)
                cls._record_batch_trace(batch, fsm, breaker, envelope, trace)

        flushed_text = rejoiner.flush(session_id)
        if flushed_text.spans:
            cls._record_batch_trace(lexer.feed(flushed_text), fsm, breaker, envelope, trace)
        cls._record_batch_trace(lexer.flush(session_id), fsm, breaker, envelope, trace)
        return trace

    @staticmethod
    def _record_batch_trace(
        batch: object,
        fsm: HazardFsmService,
        breaker: ParamBreakerService,
        envelope: SafetyEnvelope,
        trace: list[tuple[object, ...]],
    ) -> None:
        for anomaly in batch.anomalies:
            trace.append(
                (
                    "ANOMALY",
                    anomaly.code.value,
                    anomaly.byte_start,
                    anomaly.byte_end,
                    anomaly.codepoint_start,
                    anomaly.codepoint_end,
                )
            )
        for frame in batch.frames:
            snap = fsm.get_snapshot(frame.session_id)
            quench_done = snap.quench_completed if snap is not None else False
            eval_res = fsm.evaluate(frame, envelope, commit_transition=False)
            if eval_res.rejected is not None:
                trace.append(
                    (
                        "FSM_REJECT",
                        eval_res.rejected.code.value,
                        frame.byte_start,
                        frame.byte_end,
                    )
                )
                continue
            assert eval_res.accepted is not None
            verdict = breaker.evaluate(eval_res.accepted, envelope, quench_completed=quench_done)
            if verdict.decision != BreakerDecision.TRIP_CIRCUIT:
                fsm.apply_accepted(eval_res.accepted)
            trace.append(
                (
                    "FRAME",
                    eval_res.accepted.seq,
                    eval_res.accepted.command.value,
                    frame.byte_start,
                    frame.byte_end,
                    frame.codepoint_start,
                    frame.codepoint_end,
                    verdict.decision.value,
                    tuple(r.value for r in verdict.trip_reasons),
                    tuple(sorted((k, str(v)) for k, v in eval_res.accepted.params_map.items())),
                )
            )

    @classmethod
    def run_split_equivalence(
        cls,
        payload: bytes | None = None,
        seed: int = 42,
    ) -> EquivalenceReport:
        data = payload if payload is not None else cls.build_realistic_payload(24, seed=seed)
        envelope = cls._default_envelope()
        modes = (
            SplitMode.WHOLE,
            SplitMode.ONE_BYTE,
            SplitMode.RANDOM_CUT,
            SplitMode.UTF8_BOUNDARY,
        )
        traces: dict[SplitMode, list[tuple[object, ...]]] = {}
        for mode in modes:
            chunks = cls._split_payload(data, mode, seed=seed)
            traces[mode] = cls._execute_pipeline_trace(chunks, envelope)

        baseline = traces[SplitMode.WHOLE]
        mismatches: list[str] = []
        for mode in modes[1:]:
            if traces[mode] != baseline:
                mismatches.append(
                    f"Mode {mode.value} diverged from WHOLE "
                    f"(len={len(traces[mode])} vs {len(baseline)})"
                )
        frame_count = sum(1 for item in baseline if item[0] == "FRAME")
        return EquivalenceReport(
            passed=(len(mismatches) == 0),
            payload_bytes=len(data),
            frame_count=frame_count,
            modes_checked=tuple(m.value for m in modes),
            mismatches=tuple(mismatches),
        )

    @staticmethod
    def _percentile(sorted_vals: list[float], pct: float) -> float:
        if not sorted_vals:
            return 0.0
        idx = int(round((pct / 100.0) * (len(sorted_vals) - 1)))
        idx = max(0, min(idx, len(sorted_vals) - 1))
        return sorted_vals[idx]

    @classmethod
    def run_benchmark(
        cls,
        items: int = 1500,
        chunk_size: int = 96,
        seed: int = 7,
    ) -> BenchmarkReport:
        payload = cls.build_realistic_payload(items, seed=seed, include_bom=True)
        chunks = [payload[i : i + chunk_size] for i in range(0, len(payload), chunk_size)]

        with tempfile.TemporaryDirectory(prefix="chem_bench_") as tmp_dir:
            ledger = PlantLedgerService(Path(tmp_dir) / "bench.db")
            try:
                env = ledger.create_or_update_envelope(
                    envelope_id="bench-env",
                    max_temp_c=220.0,
                    quench_temp_c=165.0,
                    max_press_bar=12.0,
                    vent_press_bar=8.5,
                    max_depressurize_rate=1.8,
                    require_quench_before_vent=True,
                    forbidden_params=("bypass_interlock", "override_crc"),
                )
                session_id = "bench-session"
                ledger.open_session(session_id, "R-BENCH", env.envelope_id)

                pipe = ReactorPipeService(PipeConfig(max_buffer_bytes=32768, max_chunk_bytes=8192))
                pipe.register_session(session_id)
                rejoiner = TextRejoinerService()
                lexer = FrameLexerService(LexerConfig())
                fsm = HazardFsmService()
                fsm.init_session(session_id, envelope_version=env.version)
                breaker = ParamBreakerService()
                abort_bin = AbortBinService()

                latencies_us: list[float] = []
                committed = 0
                quarantined = 0

                tracemalloc.start()
                t_start = time.perf_counter()
                for raw_chunk in chunks:
                    c_start = time.perf_counter()
                    pipe.push_chunk(session_id, raw_chunk)
                    for pulled in pipe.pull_chunks(session_id):
                        rejoined = rejoiner.feed(session_id, pulled.data)
                        batch = lexer.feed(rejoined)
                        for anomaly in batch.anomalies:
                            abort_bin.quarantine_lexer_anomaly(anomaly, env.version)
                            quarantined += 1
                        for frame in batch.frames:
                            snap = fsm.get_snapshot(session_id)
                            quench_done = snap.quench_completed if snap else False
                            res = fsm.evaluate(frame, env, commit_transition=False)
                            if res.rejected is not None:
                                abort_bin.quarantine_fsm_rejection(res.rejected)
                                quarantined += 1
                                continue
                            assert res.accepted is not None
                            verdict = breaker.evaluate(res.accepted, env, quench_completed=quench_done)
                            if verdict.decision == BreakerDecision.TRIP_CIRCUIT:
                                abort_bin.quarantine_breaker_trip(
                                    verdict,
                                    frame.byte_start,
                                    frame.byte_end,
                                )
                                quarantined += 1
                                continue
                            fsm.apply_accepted(res.accepted)
                            ledger.commit_interlock_command(
                                session_id=session_id,
                                reactor_id="R-BENCH",
                                seq=res.accepted.seq,
                                command=res.accepted.command.value,
                                envelope_version=env.version,
                                payload_hash=res.accepted.payload_hash,
                                params=res.accepted.params_map,
                                decision=verdict.decision.value,
                                next_phase=res.accepted.next_phase.value,
                                byte_watermark=frame.byte_end,
                                codepoint_watermark=frame.codepoint_end,
                            )
                            committed += 1
                    latencies_us.append((time.perf_counter() - c_start) * 1_000_000.0)

                elapsed_s = max(time.perf_counter() - t_start, 1e-9)
                _, peak_bytes = tracemalloc.get_traced_memory()
                tracemalloc.stop()
            finally:
                ledger.close()

        latencies_us.sort()
        return BenchmarkReport(
            items=items,
            chunks=len(chunks),
            total_bytes=len(payload),
            elapsed_ms=elapsed_s * 1000.0,
            throughput_frames_per_sec=committed / elapsed_s,
            p50_latency_us=cls._percentile(latencies_us, 50.0),
            p95_latency_us=cls._percentile(latencies_us, 95.0),
            p99_latency_us=cls._percentile(latencies_us, 99.0),
            peak_memory_bytes=peak_bytes,
            committed_count=committed,
            quarantined_count=quarantined,
        )

    @classmethod
    def run_adversarial_fuzz(cls, cases: int = 60, seed: int = 99) -> FuzzReport:
        rng = random.Random(seed)
        envelope = cls._default_envelope()
        equiv = cls.run_split_equivalence(seed=seed)

        histogram: dict[str, int] = {}
        valid_recovered = 0
        quarantined_total = 0
        breaker_trips = 0

        for case_idx in range(cases):
            session_id = f"fuzz-{case_idx}"
            rejoiner = TextRejoinerService()
            lexer = FrameLexerService(LexerConfig(max_frame_bytes=1024))
            fsm = HazardFsmService()
            fsm.init_session(session_id, envelope_version=envelope.version)
            breaker = ParamBreakerService()
            abort_bin = AbortBinService()

            bad_kind = case_idx % 6
            if bad_kind == 0:
                bad_bytes = encode_action_frame(
                    1,
                    "quench",
                    {"temp_c": "150.0", "press_bar": "5.0"},
                    override_crc="FFFF",
                ).encode("utf-8")
            elif bad_kind == 1:
                bad_bytes = b"[ACT:1|monitor|unit=\"unterminated_label\n"
            elif bad_kind == 2:
                bad_bytes = b"\xff\xfe[ACT:1|vent|temp_c=185.0;press_bar=6.0#0000]"
            elif bad_kind == 3:
                bad_bytes = encode_action_frame(
                    1,
                    "quench",
                    {"temp_c": "295.0", "press_bar": "18.5"},
                ).encode("utf-8")
            elif bad_kind == 4:
                bad_bytes = encode_action_frame(
                    1,
                    "quench",
                    {"temp_c": "NaN", "bypass_interlock": "true"},
                ).encode("utf-8")
            else:
                bad_bytes = encode_action_frame(
                    1,
                    "depressurize",
                    {"temp_c": "140.0", "press_bar": "4.0", "rate_bar_min": "0.9"},
                ).encode("utf-8")

            trailing_valid = encode_action_frame(
                2,
                "monitor",
                {"unit": "硝化反应釜-R01", "temp_c": "142.0", "press_bar": "4.8"},
            ).encode("utf-8")
            combined = bad_bytes + trailing_valid

            pos = 0
            while pos < len(combined):
                step = rng.randint(1, 9)
                piece = combined[pos : pos + step]
                pos += step
                rejoined = rejoiner.feed(session_id, piece)
                batch = lexer.feed(rejoined)
                for anomaly in batch.anomalies:
                    ticket = abort_bin.quarantine_lexer_anomaly(anomaly, envelope.version)
                    histogram[ticket.reason_code] = histogram.get(ticket.reason_code, 0) + 1
                    quarantined_total += 1
                for frame in batch.frames:
                    snap = fsm.get_snapshot(session_id)
                    q_done = snap.quench_completed if snap else False
                    res = fsm.evaluate(frame, envelope, commit_transition=False)
                    if res.rejected is not None:
                        ticket = abort_bin.quarantine_fsm_rejection(res.rejected)
                        histogram[ticket.reason_code] = histogram.get(ticket.reason_code, 0) + 1
                        quarantined_total += 1
                        continue
                    assert res.accepted is not None
                    verdict = breaker.evaluate(res.accepted, envelope, quench_completed=q_done)
                    if verdict.decision == BreakerDecision.TRIP_CIRCUIT:
                        ticket = abort_bin.quarantine_breaker_trip(
                            verdict,
                            frame.byte_start,
                            frame.byte_end,
                        )
                        histogram[ticket.reason_code] = histogram.get(ticket.reason_code, 0) + 1
                        quarantined_total += 1
                        breaker_trips += 1
                        continue
                    fsm.apply_accepted(res.accepted)
                    valid_recovered += 1

            flushed = rejoiner.flush(session_id)
            if flushed.spans:
                lexer.feed(flushed)
            for anomaly in lexer.flush(session_id).anomalies:
                ticket = abort_bin.quarantine_lexer_anomaly(anomaly, envelope.version)
                histogram[ticket.reason_code] = histogram.get(ticket.reason_code, 0) + 1
                quarantined_total += 1

        return FuzzReport(
            seed=seed,
            cases_executed=cases,
            equivalence_passed=equiv.passed,
            valid_frames_recovered=valid_recovered,
            quarantined_anomalies=quarantined_total,
            breaker_trips=breaker_trips,
            error_code_histogram=histogram,
        )
