from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile

from chem_interlock_stream.frame_lexer import encode_action_frame
from chem_interlock_stream.runtime import InterlockStreamEngine
from chem_interlock_stream.server import create_server
from chem_interlock_stream.stress_probe import StressProbeService


def run_demo(data_dir: str | None = None) -> dict[str, object]:
    tmp_ctx = tempfile.TemporaryDirectory(prefix="chem_demo_") if data_dir is None else None
    target_dir = Path(data_dir) if data_dir is not None else Path(tmp_ctx.name)  # type: ignore[union-attr]
    engine = InterlockStreamEngine(data_dir=target_dir)
    try:
        session = engine.open_reactor_session(
            reactor_id="R-01-NITRATION",
            session_id="demo-r01",
        )
        frames = [
            encode_action_frame(
                1,
                "monitor",
                {
                    "unit": "硝化反应釜-R01",
                    "temp_c": "155.2",
                    "press_bar": "5.4",
                    "note": 'phase="warmup";tag|ok',
                },
            ),
            encode_action_frame(
                2,
                "quench",
                {
                    "unit": "硝化反应釜-R01",
                    "temp_c": "178.5",
                    "press_bar": "7.2",
                    "valve": {"id": "QV-01", "pct": "85"},
                },
            ),
            # Illegal temperature spike that must trip the circuit breaker without stalling next frame.
            encode_action_frame(
                3,
                "vent",
                {
                    "unit": "硝化反应釜-R01",
                    "temp_c": "268.0",
                    "press_bar": "9.1",
                    "valve": {"id": "VV-02", "pct": "50"},
                },
            ),
            encode_action_frame(
                3,
                "vent",
                {
                    "unit": "硝化反应釜-R01",
                    "temp_c": "160.4",
                    "press_bar": "7.9",
                    "valve": {"id": "VV-02", "pct": "45"},
                },
            ),
            encode_action_frame(
                4,
                "depressurize",
                {
                    "unit": "硝化反应釜-R01",
                    "temp_c": "132.0",
                    "press_bar": "4.2",
                    "rate_bar_min": "1.1",
                    "valve": {"id": "DV-03", "pct": "60"},
                },
            ),
        ]
        stream_bytes = b"\xef\xbb\xbf" + "".join(frames).encode("utf-8")

        committed_total = 0
        quarantined_total = 0
        preview_total = 0
        step = 11
        for idx in range(0, len(stream_bytes), step):
            chunk = stream_bytes[idx : idx + step]
            is_last = idx + step >= len(stream_bytes)
            res = engine.ingest_chunk(session.session_id, chunk, flush=is_last)
            committed_total += len(res.committed)
            quarantined_total += len(res.quarantined)
            preview_total += len(res.previews)

        # Publish stricter envelope v2 and confirm stale session frame gets quarantined.
        env_v1 = engine.ledger.get_active_envelope(engine.default_envelope_id)
        env_v2 = engine.publish_envelope(
            envelope_id=env_v1.envelope_id,
            max_temp_c=195.0,
            quench_temp_c=155.0,
            max_press_bar=10.5,
            vent_press_bar=7.5,
            max_depressurize_rate=1.5,
            require_quench_before_vent=True,
            forbidden_params=env_v1.forbidden_params,
            expected_revision=env_v1.revision,
        )
        stale_frame = encode_action_frame(
            5,
            "hold",
            {"unit": "硝化反应釜-R01", "temp_c": "125.0", "press_bar": "3.2"},
        ).encode("utf-8")
        stale_res = engine.ingest_chunk(session.session_id, stale_frame, flush=True)
        quarantined_total += len(stale_res.quarantined)

        status = engine.get_session_status(session.session_id)
        return {
            "mode": "demo",
            "session_id": session.session_id,
            "stream_bytes": len(stream_bytes),
            "chunk_step_bytes": step,
            "committed_commands": committed_total,
            "quarantined_events": quarantined_total,
            "previews_seen": preview_total,
            "envelope_versions": [env_v1.version, env_v2.version],
            "envelope_stale_detected": status["envelope_stale"],
            "final_phase": status["session"]["last_phase"],
        }
    finally:
        engine.close()
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="chem_interlock_stream",
        description="Chemical reactor interlock streaming action-frame parser and safety breaker CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    demo_p = sub.add_parser("demo", help="Run end-to-end streaming interlock demonstration.")
    demo_p.add_argument("--data-dir", default=None, help="Optional persistence directory.")

    bench_p = sub.add_parser("bench", help="Run throughput, P95 latency, and memory benchmark.")
    bench_p.add_argument("--items", type=int, default=1500, help="Number of frames to process.")
    bench_p.add_argument("--chunk-size", type=int, default=96, help="Chunk size in bytes.")
    bench_p.add_argument("--seed", type=int, default=7, help="Deterministic RNG seed.")

    fuzz_p = sub.add_parser("fuzz", help="Run split-equivalence and adversarial corruption fuzzer.")
    fuzz_p.add_argument("--cases", type=int, default=60, help="Adversarial fuzz cases.")
    fuzz_p.add_argument("--seed", type=int, default=99, help="Deterministic RNG seed.")

    serve_p = sub.add_parser("serve", help="Run HTTP API server.")
    serve_p.add_argument("--host", default="0.0.0.0", help="Bind host.")
    serve_p.add_argument("--port", type=int, default=8000, help="Bind port.")
    serve_p.add_argument("--data-dir", default=None, help="Optional persistence directory.")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        payload = run_demo(data_dir=args.data_dir)
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if args.command == "bench":
        report = StressProbeService.run_benchmark(
            items=args.items,
            chunk_size=args.chunk_size,
            seed=args.seed,
        )
        print(json.dumps({"mode": "bench", **report.to_dict()}, ensure_ascii=False, indent=2))
        return 0

    if args.command == "fuzz":
        report = StressProbeService.run_adversarial_fuzz(
            cases=args.cases,
            seed=args.seed,
        )
        print(json.dumps({"mode": "fuzz", **report.to_dict()}, ensure_ascii=False, indent=2))
        return 0 if report.equivalence_passed else 1

    if args.command == "serve":
        httpd = create_server(host=args.host, port=args.port, data_dir=args.data_dir)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()
            httpd.engine.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
