from __future__ import annotations

import json
import base64
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
from typing import Any
from urllib.parse import urlparse

from chem_interlock_stream.plant_ledger import LedgerError, LedgerErrorCode
from chem_interlock_stream.reactor_pipe import PipeError, PipeErrorCode
from chem_interlock_stream.runtime import InterlockStreamEngine

_FRAMES_ROUTE = re.compile(r"^/api/v1/reactors/([^/]+)/frames$")
_COMMANDS_ROUTE = re.compile(r"^/api/v1/reactors/([^/]+)/commands$")
_SYNC_ROUTE = re.compile(r"^/api/v1/reactors/([^/]+)/sync-envelope$")

SUPPORTED_ROUTES: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active envelope version"},
    {"method": "GET", "path": "/routes", "summary": "List supported HTTP routes"},
    {"method": "POST", "path": "/api/v1/reactors/sessions", "summary": "Open reactor session"},
    {"method": "POST", "path": "/api/v1/reactors/<id>/frames", "summary": "Ingest action frame chunk"},
    {"method": "GET", "path": "/api/v1/reactors/<id>/commands", "summary": "List committed commands"},
    {"method": "POST", "path": "/api/v1/reactors/<id>/sync-envelope", "summary": "Sync session to latest envelope"},
    {"method": "POST", "path": "/api/v1/envelopes", "summary": "Create or update safety envelope"},
)


class InterlockHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        engine: InterlockStreamEngine,
    ) -> None:
        self.engine = engine
        super().__init__(server_address, InterlockRequestHandler)


class InterlockRequestHandler(BaseHTTPRequestHandler):
    server: InterlockHTTPServer

    def log_message(self, format: str, *args: object) -> None:
        return

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> dict[str, Any]:
        length_header = self.headers.get("Content-Length", "0")
        try:
            length = int(length_header)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if length < 0 or length > 1_048_576:
            raise ValueError("Request body size out of bounds")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise ValueError("Malformed JSON body") from exc
        if not isinstance(data, dict):
            raise ValueError("JSON body must be an object")
        return data

    def _map_ledger_error(self, exc: LedgerError) -> int:
        if exc.code in (LedgerErrorCode.SESSION_NOT_FOUND, LedgerErrorCode.ENVELOPE_NOT_FOUND):
            return HTTPStatus.NOT_FOUND
        if exc.code in (
            LedgerErrorCode.STALE_ENVELOPE_REVISION,
            LedgerErrorCode.CONFLICTING_SEQ_PAYLOAD,
            LedgerErrorCode.SESSION_ABORTED,
        ):
            return HTTPStatus.CONFLICT
        return HTTPStatus.BAD_REQUEST

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        if path == "/healthz":
            env = self.server.engine.ledger.get_active_envelope(
                self.server.engine.default_envelope_id
            )
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "service": "chem_interlock_stream",
                    "default_envelope_id": env.envelope_id,
                    "active_envelope_version": env.version,
                    "journal_mode": self.server.engine.ledger.get_journal_mode(),
                },
            )
            return

        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": list(SUPPORTED_ROUTES)})
            return

        cmd_match = _COMMANDS_ROUTE.match(path)
        if cmd_match:
            session_id = cmd_match.group(1)
            try:
                status_payload = self.server.engine.get_session_status(session_id)
                self._send_json(HTTPStatus.OK, status_payload)
            except LedgerError as exc:
                self._send_json(
                    self._map_ledger_error(exc),
                    {"error": exc.code.value, "detail": exc.detail},
                )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "BAD_REQUEST", "detail": str(exc)})
            return

        if path == "/api/v1/reactors/sessions":
            reactor_id = str(body.get("reactor_id", "")).strip()
            if not reactor_id:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "MISSING_REACTOR_ID", "detail": "reactor_id is required"},
                )
                return
            envelope_id = body.get("envelope_id")
            session_id = body.get("session_id")
            try:
                record = self.server.engine.open_reactor_session(
                    reactor_id=reactor_id,
                    envelope_id=str(envelope_id) if envelope_id else None,
                    session_id=str(session_id) if session_id else None,
                )
                self._send_json(HTTPStatus.CREATED, record.to_dict())
            except LedgerError as exc:
                self._send_json(
                    self._map_ledger_error(exc),
                    {"error": exc.code.value, "detail": exc.detail},
                )
            return

        if path == "/api/v1/envelopes":
            envelope_id = str(body.get("envelope_id", self.server.engine.default_envelope_id)).strip()
            try:
                forbidden_raw = body.get("forbidden_params", [])
                forbidden = tuple(str(item) for item in forbidden_raw) if isinstance(forbidden_raw, list) else ()
                expected_rev = body.get("expected_revision")
                env = self.server.engine.publish_envelope(
                    envelope_id=envelope_id,
                    max_temp_c=float(body["max_temp_c"]),
                    quench_temp_c=float(body["quench_temp_c"]),
                    max_press_bar=float(body["max_press_bar"]),
                    vent_press_bar=float(body["vent_press_bar"]),
                    max_depressurize_rate=float(body["max_depressurize_rate"]),
                    require_quench_before_vent=bool(body.get("require_quench_before_vent", True)),
                    forbidden_params=forbidden,
                    expected_revision=int(expected_rev) if expected_rev is not None else None,
                )
                status = HTTPStatus.CREATED if env.version == 1 else HTTPStatus.OK
                self._send_json(status, env.to_dict())
            except (KeyError, TypeError, ValueError) as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "INVALID_ENVELOPE_PAYLOAD", "detail": str(exc)},
                )
            except LedgerError as exc:
                self._send_json(
                    self._map_ledger_error(exc),
                    {"error": exc.code.value, "detail": exc.detail},
                )
            return

        frame_match = _FRAMES_ROUTE.match(path)
        if frame_match:
            session_id = frame_match.group(1)
            flush = bool(body.get("flush", False))
            if "chunk_b64" in body:
                try:
                    raw_chunk = base64.b64decode(str(body["chunk_b64"]), validate=True)
                except Exception as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "INVALID_BASE64", "detail": str(exc)},
                    )
                    return
            elif "chunk_text" in body:
                raw_chunk = str(body["chunk_text"]).encode("utf-8")
            else:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "MISSING_CHUNK", "detail": "chunk_text or chunk_b64 is required"},
                )
                return

            try:
                result = self.server.engine.ingest_chunk(session_id, raw_chunk, flush=flush)
                self._send_json(HTTPStatus.OK, result.to_dict())
            except LedgerError as exc:
                self._send_json(
                    self._map_ledger_error(exc),
                    {"error": exc.code.value, "detail": exc.detail},
                )
            except PipeError as exc:
                code = (
                    HTTPStatus.TOO_MANY_REQUESTS
                    if exc.code == PipeErrorCode.BUFFER_OVERFLOW
                    else HTTPStatus.BAD_REQUEST
                )
                self._send_json(code, {"error": exc.code.value, "detail": exc.detail})
            return

        sync_match = _SYNC_ROUTE.match(path)
        if sync_match:
            session_id = sync_match.group(1)
            try:
                updated = self.server.engine.sync_session_envelope(session_id)
                self._send_json(HTTPStatus.OK, updated.to_dict())
            except LedgerError as exc:
                self._send_json(
                    self._map_ledger_error(exc),
                    {"error": exc.code.value, "detail": exc.detail},
                )
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})


def create_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    data_dir: str | Path | None = None,
) -> InterlockHTTPServer:
    engine = InterlockStreamEngine(data_dir=data_dir)
    return InterlockHTTPServer((host, port), engine)
