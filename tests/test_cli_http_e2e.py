from __future__ import annotations

import base64
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from chem_interlock_stream.cli import main as cli_main
from chem_interlock_stream.frame_lexer import encode_action_frame
from chem_interlock_stream.runtime import InterlockStreamEngine
from chem_interlock_stream.server import create_server


class TestCliAndHttpE2E(unittest.TestCase):
    def _request_json(
        self,
        url: str,
        method: str = "GET",
        payload: dict[str, object] | None = None,
    ) -> tuple[int, dict[str, object]]:
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = Request(url, data=data, headers=headers, method=method)
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_cli_demo_returns_structured_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["demo"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "demo")
        self.assertEqual(data["committed_commands"], 4)
        self.assertGreaterEqual(data["quarantined_events"], 2)
        self.assertTrue(data["envelope_stale_detected"])

    def test_cli_bench_returns_metrics_json(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["bench", "--items", "200", "--chunk-size", "64"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "bench")
        self.assertEqual(data["committed_count"], 200)
        self.assertGreater(data["throughput_frames_per_sec"], 0.0)
        self.assertGreater(data["peak_memory_bytes"], 0)

    def test_cli_fuzz_returns_equivalence_pass(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(["fuzz", "--cases", "18", "--seed", "77"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertEqual(data["mode"], "fuzz")
        self.assertTrue(data["equivalence_passed"])
        self.assertEqual(data["valid_frames_recovered"], 18)

    def test_runtime_cross_module_version_propagation_and_abort(self) -> None:
        with tempfile.TemporaryDirectory(prefix="chem_rt_") as tmp_dir:
            engine = InterlockStreamEngine(data_dir=Path(tmp_dir))
            try:
                sess = engine.open_reactor_session("R-09", session_id="s-prop")
                f1 = encode_action_frame(
                    1,
                    "monitor",
                    {"unit": "硝化釜-R09", "temp_c": "140", "press_bar": "4.5"},
                ).encode("utf-8")
                r1 = engine.ingest_chunk(sess.session_id, f1)
                self.assertEqual(len(r1.committed), 1)
                self.assertTrue(r1.previews[0]["early_emit_allowed"])

                # Update safety envelope -> in-flight frame under v1 must be quarantined.
                cur_env = engine.ledger.get_active_envelope(engine.default_envelope_id)
                engine.publish_envelope(
                    envelope_id=cur_env.envelope_id,
                    max_temp_c=190.0,
                    quench_temp_c=150.0,
                    max_press_bar=10.0,
                    vent_press_bar=7.5,
                    max_depressurize_rate=1.4,
                    forbidden_params=cur_env.forbidden_params,
                    expected_revision=cur_env.revision,
                )
                f2 = encode_action_frame(
                    2,
                    "quench",
                    {"temp_c": "165", "press_bar": "6.0"},
                ).encode("utf-8")
                r2 = engine.ingest_chunk(sess.session_id, f2)
                self.assertEqual(len(r2.committed), 0)
                self.assertEqual(len(r2.quarantined), 1)
                self.assertEqual(r2.quarantined[0].reason_code, "STALE_ENVELOPE_VERSION")

                # Sync session to v2 and re-send -> commits cleanly.
                engine.sync_session_envelope(sess.session_id)
                r3 = engine.ingest_chunk(sess.session_id, f2)
                self.assertEqual(len(r3.committed), 1)
                self.assertEqual(r3.committed[0].envelope_version, 2)
            finally:
                engine.close()

    def test_http_server_healthz_routes_and_split_frame_api(self) -> None:
        with tempfile.TemporaryDirectory(prefix="chem_http_") as tmp_dir:
            httpd = create_server(host="127.0.0.1", port=0, data_dir=Path(tmp_dir))
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, health = self._request_json(f"{base}/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["journal_mode"], "wal")

                st, routes = self._request_json(f"{base}/routes")
                self.assertEqual(st, 200)
                self.assertGreaterEqual(len(routes["routes"]), 5)

                st, sess = self._request_json(
                    f"{base}/api/v1/reactors/sessions",
                    method="POST",
                    payload={"reactor_id": "R-01", "session_id": "http-s1"},
                )
                self.assertEqual(st, 201)
                self.assertEqual(sess["session_id"], "http-s1")

                full = (
                    encode_action_frame(
                        1,
                        "monitor",
                        {"unit": "硝化反应釜-R01", "temp_c": "148.0", "press_bar": "4.9"},
                    )
                    + encode_action_frame(
                        2,
                        "quench",
                        {
                            "unit": "硝化反应釜-R01",
                            "temp_c": "172.0",
                            "press_bar": "6.8",
                            "valve": {"id": "QV-1", "pct": "80"},
                        },
                    )
                ).encode("utf-8")

                # Split right inside a 3-byte Chinese UTF-8 character and send via base64.
                cut = full.index("硝".encode("utf-8")) + 1
                st1, res1 = self._request_json(
                    f"{base}/api/v1/reactors/http-s1/frames",
                    method="POST",
                    payload={"chunk_b64": base64.b64encode(full[:cut]).decode("ascii")},
                )
                self.assertEqual(st1, 200)
                self.assertEqual(len(res1["committed"]), 0)

                st2, res2 = self._request_json(
                    f"{base}/api/v1/reactors/http-s1/frames",
                    method="POST",
                    payload={
                        "chunk_b64": base64.b64encode(full[cut:]).decode("ascii"),
                        "flush": True,
                    },
                )
                self.assertEqual(st2, 200)
                self.assertEqual(len(res2["committed"]), 2)

                st3, cmd_list = self._request_json(f"{base}/api/v1/reactors/http-s1/commands")
                self.assertEqual(st3, 200)
                self.assertEqual(len(cmd_list["commands"]), 2)
                self.assertEqual(cmd_list["session"]["last_phase"], "QUENCH")
            finally:
                httpd.shutdown()
                httpd.server_close()
                httpd.engine.close()

    def test_http_envelope_optimistic_lock_conflict_returns_409(self) -> None:
        with tempfile.TemporaryDirectory(prefix="chem_http_env_") as tmp_dir:
            httpd = create_server(host="127.0.0.1", port=0, data_dir=Path(tmp_dir))
            port = httpd.server_address[1]
            thread = threading.Thread(target=httpd.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st_ok, env_v2 = self._request_json(
                    f"{base}/api/v1/envelopes",
                    method="POST",
                    payload={
                        "envelope_id": "plant-r01-default",
                        "expected_revision": 1,
                        "max_temp_c": 205.0,
                        "quench_temp_c": 158.0,
                        "max_press_bar": 11.0,
                        "vent_press_bar": 8.0,
                        "max_depressurize_rate": 1.6,
                        "forbidden_params": ["bypass_interlock"],
                    },
                )
                self.assertEqual(st_ok, 200)
                self.assertEqual(env_v2["version"], 2)

                st_conflict, err = self._request_json(
                    f"{base}/api/v1/envelopes",
                    method="POST",
                    payload={
                        "envelope_id": "plant-r01-default",
                        "expected_revision": 1,
                        "max_temp_c": 190.0,
                        "quench_temp_c": 150.0,
                        "max_press_bar": 9.5,
                        "vent_press_bar": 7.0,
                        "max_depressurize_rate": 1.2,
                    },
                )
                self.assertEqual(st_conflict, 409)
                self.assertEqual(err["error"], "STALE_ENVELOPE_REVISION")
            finally:
                httpd.shutdown()
                httpd.server_close()
                httpd.engine.close()


if __name__ == "__main__":
    unittest.main()
