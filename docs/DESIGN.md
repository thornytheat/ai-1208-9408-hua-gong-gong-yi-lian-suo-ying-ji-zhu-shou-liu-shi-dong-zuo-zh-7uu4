# Design Document: chem_interlock_stream

## 1. System Topology and Dependency Graph

Each domain sub-package exposes explicit data contracts (`contracts.py`) and stateful domain logic (`service.py`), wired together by `runtime.py`:

```
plant_ledger (L0)    reactor_pipe (L0)    text_rejoiner (L0)
       |                                         |
       |                                    frame_lexer (L1)
       |                                         |
       +-----------------> hazard_fsm (L2) <-----+
       |                       |
       +-------------> param_breaker (L3)
       |                       |
       +----------------> abort_bin (L4) <-------+
                               |
                         stress_probe (L5)
```

Cross-module imports only target public facades (`__init__`, `contracts`, `service`), avoiding circular dependencies and private-symbol coupling.

## 2. Incremental Stream Processing Pipeline

1. **Bounded Ingestion (`reactor_pipe`)**: Incoming network chunks are buffered per reactor session with explicit byte-span accounting. High and low watermarks toggle backpressure without dropping already-accepted chunks, and overflow pushes are rejected deterministically.
2. **UTF-8 Reassembly (`text_rejoiner`)**: Raw bytes pass through an explicit incremental UTF-8 decoder that buffers 1 to 3 trailing bytes of incomplete multi-byte characters across chunk boundaries. Leading UTF-8 BOM sequences are stripped even when cut across 1-byte chunks, while byte offsets remain monotonic and exact per emitted codepoint.
3. **Chunk-Invariant Lexing (`frame_lexer`)**: A character-level finite state machine parses `[ACT:seq|cmd|k=v;...#crc4]`. Quote state, backslash escape state, and nested `{k:v,...}` brace depth are preserved across chunks so delimiters (`|`, `;`, `#`, `]`) inside quoted strings or nested blocks never split a frame prematurely. Unescaped newlines or oversized unclosed frames emit structured lexer anomalies and resynchronize cleanly on the next `[ACT:` header.
4. **Phase and Integrity Validation (`hazard_fsm`)**: Completed frames are checked for CRC-16/CCITT-style (`crc32 & 0xFFFF`) integrity, positive monotonic sequence ordering, duplicate-sequence idempotency, active safety envelope version matching, and legal chemical emergency phase transitions (`monitor -> quench -> vent -> depressurize`, with `hold` and terminal `abort`).
5. **Safety Circuit Breaking (`param_breaker`)**: Actuation commands (`quench`, `vent`, `depressurize`, `hold`, `abort`) are strictly prohibited from early emission prior to full-frame validation; only passive `monitor` telemetry allows early preview. Physical parameters are normalized across temperature (`C`/`K`) and pressure (`bar`/`kPa`/`MPa`) units, checked for finite numeric values and non-negative absolute pressures, inspected for forbidden keys, and validated against the active envelope thresholds and quench-before-vent priority lock.
6. **Quarantine and Resynchronization (`abort_bin`)**: All lexer anomalies, CRC mismatches, illegal phase jumps, stale envelope rejections, and circuit breaker trips produce bounded `QuarantineTicket` entries and deterministic resync offsets so subsequent valid frames continue uninterrupted.

## 3. Version Propagation and Persistence

`plant_ledger` persists safety envelopes, sessions, idempotent interlock commits, and quarantine entries in SQLite WAL mode. Updating a safety envelope requires the current `expected_revision` (optimistic locking). When a new envelope version is published:
- Existing sessions pinned to the older version trigger `STALE_ENVELOPE_VERSION` during `hazard_fsm` and `param_breaker` checks and are blocked at commit time inside `plant_ledger`.
- In-flight stale frames are isolated to `abort_bin` and logged in the ledger quarantine table until the session explicitly synchronizes to the new version or is aborted.
- Repeated consecutive circuit-breaker trips coordinate session abort across `reactor_pipe`, `hazard_fsm`, `abort_bin`, and `plant_ledger`.
