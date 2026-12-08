> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# chem_interlock_stream

Incremental action-frame parser, phase state machine, and parameter safety circuit breaker for chemical reactor interlock emergency streams.

## Overview

`chem_interlock_stream` processes streaming assistant action frames encoded in the `[ACT:seq|cmd|k=v;...#crc4]` wire format across arbitrary chunk boundaries (including 1-byte cuts, split multi-byte UTF-8 chemical labels, escaped delimiters, quoted strings, and nested valve parameter blocks). Validated interlock commands are persisted idempotently in a SQLite WAL ledger bound to versioned safety envelopes, while corrupted frames, illegal phase jumps, stale envelope revisions, and unsafe parameters are isolated into a quarantine and resynchronization sink without blocking subsequent valid frames.

## Architecture

The package contains 8 independent domain sub-packages arranged in an acyclic dependency graph:

1. `reactor_pipe`: Multi-reactor session ingestion with bounded byte buffers and backpressure watermarks.
2. `text_rejoiner`: Incremental UTF-8 and BOM decoder tracking exact byte and codepoint spans across split sequences.
3. `frame_lexer`: Incremental character-level tokenizer for `[ACT:seq|cmd|k=v;...#crc4]` with quote, escape, and nested brace tracking.
4. `hazard_fsm`: Reactor emergency phase state machine (`monitor -> quench -> vent -> depressurize`, `hold`, `abort`) with CRC and monotonic sequence verification.
5. `param_breaker`: Early-emit gate and full-frame safety circuit breaker enforcing thermal/pressure envelopes, quench-before-vent priority, and forbidden parameter blocks.
6. `abort_bin`: Quarantine ticket store and resynchronization planner for corrupted frames, breaker trips, and aborted sessions.
7. `plant_ledger`: SQLite WAL persistence for versioned safety envelopes, optimistic revision locking, idempotent commits, and checkpoints.
8. `stress_probe`: Split-invariance equivalence harness (`whole`, `1-byte`, `random-cut`, `utf8-boundary`), throughput/latency/memory benchmark runner, and adversarial fuzzer.

## Quick Start

Python 3.11+ standard library only (zero external packages):

```bash
# Run unit tests
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# Run end-to-end demonstration
PYTHONPATH=src python3 -m chem_interlock_stream.cli demo

# Run throughput, P95 latency, and tracemalloc benchmark
PYTHONPATH=src python3 -m chem_interlock_stream.cli bench --items 1500

# Run adversarial split/corruption fuzzer
PYTHONPATH=src python3 -m chem_interlock_stream.cli fuzz --cases 60

# Start HTTP API server on port 8000
PYTHONPATH=src python3 -m chem_interlock_stream.cli serve --host 0.0.0.0 --port 8000
```

## HTTP Endpoints

- `GET /healthz`: Liveness probe and active safety envelope version.
- `GET /routes`: Supported HTTP route catalog.
- `POST /api/v1/reactors/sessions`: Open a reactor emergency session pinned to an active envelope version.
- `POST /api/v1/reactors/<session_id>/frames`: Feed an incremental byte or text chunk into a session stream.
- `GET /api/v1/reactors/<session_id>/commands`: Query committed interlock commands, quarantine records, and session checkpoint.
- `POST /api/v1/envelopes`: Create or update a plant safety envelope with optimistic `expected_revision` locking.

## Container Deployment

```bash
docker compose up -d --build
curl http://127.0.0.1:18307/healthz
```
