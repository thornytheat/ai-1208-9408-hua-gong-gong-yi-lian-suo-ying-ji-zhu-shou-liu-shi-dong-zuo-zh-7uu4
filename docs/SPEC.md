# Protocol and Interface Specification

## 1. Action Frame Wire Format

```
[ACT:<seq>|<cmd>|<params>#<crc4>]
```

- **Prefix**: Literal ASCII `[ACT:`.
- **Sequence (`<seq>`)**: Base-10 positive integer (`>= 1`). Must be strictly increasing for new commands; repeating `(session_id, seq)` with an identical payload hash is treated as an idempotent replay, whereas reusing `<seq>` with a different payload is rejected.
- **Command (`<cmd>`)**: Case-insensitive command token normalized to one of:
  - `monitor`: Telemetry observation (eligible for early preview).
  - `quench`: Emergency cooling / quenching actuation.
  - `vent`: Controlled vapor relief actuation.
  - `depressurize`: Controlled pressure letdown actuation.
  - `hold`: Maintain current interlock state.
  - `abort`: Terminal fail-stop command locking the session.
- **Parameters (`<params>`)**: Semicolon-separated `key=value` entries.
  - Quoted values use double quotes (`"..."`) supporting `\"` and `\\` escapes; separators (`|`, `;`, `=`, `#`, `]`) inside quotes are treated as literal text.
  - Unquoted values support backslash escapes (`\|`, `\;`, `\#`, `\]`, `\\`).
  - Nested objects use `{k1:v1,k2:v2}` syntax (for example `valve={id:QV-01,pct:85}`).
- **Checksum (`#<crc4>`)**: `#` followed by 4 hexadecimal characters representing `zlib.crc32(body_utf8) & 0xFFFF`, where `body_utf8` is the exact UTF-8 byte encoding of `<seq>|<cmd>|<params>`.
- **Suffix**: Literal ASCII `]`.

## 2. Phase Transition Rules

| Current Phase | Permitted Next Commands |
|---------------|-------------------------|
| `IDLE` | `monitor`, `quench`, `hold`, `abort` |
| `MONITOR` | `monitor`, `quench`, `hold`, `abort` |
| `QUENCH` | `quench`, `vent`, `hold`, `monitor`, `abort` |
| `VENT` | `vent`, `depressurize`, `quench`, `hold`, `abort` |
| `DEPRESSURIZE` | `depressurize`, `hold`, `monitor`, `abort` |
| `HOLD` | `monitor`, `quench`, `hold`, `abort`, `vent` (if quenched), `depressurize` (if vented) |
| `ABORTED` | None (terminal until explicit new session) |

## 3. Safety Envelope Parameters

- `max_temp_c`: Upper temperature limit in Celsius.
- `quench_temp_c`: Temperature threshold above which `vent` requires prior `quench` completion.
- `max_press_bar`: Upper absolute pressure limit in bar.
- `vent_press_bar`: Reference venting pressure threshold in bar.
- `max_depressurize_rate`: Maximum allowed pressure drop rate (`bar/min`) for `depressurize`.
- `require_quench_before_vent`: Boolean flag enforcing quench-before-vent priority.
- `forbidden_params`: Tuple of parameter keys that immediately trip the circuit breaker when present at top level or nested level.

## 4. HTTP API Contracts

- `POST /api/v1/reactors/sessions`:
  - Request: `{"reactor_id": "R-01", "envelope_id": "plant-r01-default"}`
  - Response (`201`): Session record pinned to active envelope version.
- `POST /api/v1/reactors/<session_id>/frames`:
  - Request: `{"chunk_text": "...", "flush": false}` or `{"chunk_b64": "...", "flush": false}`
  - Response (`200`): `{"committed": [...], "previews": [...], "quarantined": [...], "session_aborted": false}`
- `GET /api/v1/reactors/<session_id>/commands`:
  - Response (`200`): Session checkpoint, active envelope version, committed commands, and quarantine tickets.
- `POST /api/v1/envelopes`:
  - Request: `{"envelope_id": "...", "expected_revision": 1, "max_temp_c": 210.0, ...}`
  - Response (`200` / `201`): Updated safety envelope (`409` on revision conflict).
