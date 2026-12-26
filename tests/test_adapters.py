import hashlib
import json
import math
import os
import sys
import tempfile
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from fractions import Fraction
from pathlib import Path
from unittest.mock import patch

from gnn_orchestrate.adapters import AdapterError, AmbiguousCall, invoke


def record():
    return {
        "schema": "gnn-model-record/v1",
        "compliant": True,
        "source": {"sha256": "sha256:" + hashlib.sha256(b"example").hexdigest()},
        "extraction_errors": [],
        "extraction": {
            "extraction_schema_version": "1.0.0",
            "num_states": 2,
            "num_observations": 2,
            "num_actions": 2,
            "A_matrix": [[0.9, 0.2], [0.1, 0.8]],
            "D_vector": [0.5, 0.5],
            "B_matrix": [[[1, 0], [0, 1]], [[0, 1], [1, 0]]],
            "model_parameters": {"b_tensor_order": "next_state_previous_state_action"},
        },
    }


@contextmanager
def endpoint(disconnected=None):
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def trickle(self, headers):
            # Keep each receive active within the client's timeout while
            # stretching one header or chunk-size line beyond the total budget.
            prefix = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n"
            chunk = b"{}\r\n0\r\n\r\n"
            begin, end = (
                (b"X-Fixture: ", b"\r\n\r\n2\r\n" + chunk)
                if headers
                else (b"\r\n2;fixture=", b"\r\n" + chunk)
            )
            self.connection.settimeout(0.025)
            try:
                self.wfile.write(prefix + begin)
                for _ in range(40):
                    try:
                        if not self.connection.recv(1):
                            disconnected.set()
                            return
                    except TimeoutError:
                        self.wfile.write(b"x")
                self.wfile.write(end)
            except (BrokenPipeError, ConnectionResetError):
                disconnected.set()

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append(
                (
                    self.path,
                    body,
                    self.headers.get("Authorization"),
                    self.headers["Idempotency-Key"],
                )
            )
            if self.path == "/redirect":
                self.send_response(307)
                self.send_header("Location", "/unexpected")
                self.end_headers()
                return
            if self.path in ("/trickle-headers", "/trickle-body"):
                self.trickle(headers=self.path == "/trickle-headers")
                return
            payloads = {
                "/call": {"result": body.get("inputs")},
                "/truncated": {"result": body.get("inputs")},
                "/v1/chat/completions": {
                    "choices": [{"message": {"content": "remote result"}}]
                },
                "/api/chat": {"message": {"content": "local result"}},
            }
            data = json.dumps(payloads.get(self.path, {})).encode()
            self.send_response(503 if self.path == "/broken" else 200)
            if self.path == "/truncated":
                self.send_header("Content-Length", str(len(data) + 1))
            self.end_headers()
            self.wfile.write(data)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", seen
        finally:
            server.shutdown()
            thread.join()


class AdapterTests(unittest.TestCase):
    def test_reject_lossy_keys_before_dispatch(self):
        for kind, target in [("exec", "_exec"), ("http", "_external"), ("gnn", "_inference")]:
            with self.subTest(kind=kind), patch("gnn_orchestrate.adapters." + target) as call:
                with self.assertRaisesRegex(AdapterError, "string"):
                    invoke({"kind": kind}, {"x": [{"1": 4, 1: 5}]}, call_id="first")
                call.assert_not_called()

    def test_condition_and_propagate(self):
        rec = record()
        spec = {"kind": "gnn", "model": rec, "source_sha256": rec["source"]["sha256"]}
        posterior = invoke(spec, {"observation": 0}, call_id="c")["belief"]
        self.assertAlmostEqual(posterior[0], 9 / 11)
        self.assertAlmostEqual(posterior[1], 2 / 11)
        self.assertEqual(
            invoke(spec, {"prior": posterior}, call_id="d")["belief"], posterior
        )
        self.assertEqual(
            invoke(spec, {"prior": [0.3, 0.7], "action": 1}, call_id="e")["belief"],
            [0.7, 0.3],
        )

    def test_checked_in_v6_records(self):
        folder = Path(__file__).resolve().parents[1] / "examples/acceptance/models"
        for name, expected in [("beacon", 0.8), ("relay", 7 / 11)]:
            with self.subTest(model=name):
                rec = json.loads((folder / f"{name}.record.json").read_text())
                digest = (
                    "sha256:"
                    + hashlib.sha256(
                        (folder / f"{name}.gnn.md").read_bytes()
                    ).hexdigest()
                )
                self.assertEqual(
                    rec["gnn"]["commit"], "574a43ed25670d52e1e6c0a8418ab25cb2f47041"
                )
                out = invoke(
                    {"kind": "gnn", "model": rec, "source_sha256": digest},
                    {"observation": 0},
                    call_id=name,
                )
                self.assertAlmostEqual(out["belief"][0], expected)

    def test_each_transition_orientation(self):
        ordered = [[[0.8, 0.5], [0.3, 0.4]], [[0.2, 0.5], [0.7, 0.6]]]
        for name, order in [
            ("next_state_previous_state_action", (0, 1, 2)),
            ("action_previous_state_next_state", (2, 1, 0)),
            ("action_next_state_previous_state", (2, 0, 1)),
        ]:
            with self.subTest(order=name):
                rec = record()
                ext = rec["extraction"]
                ext["B_matrix"] = [[[0.0, 0.0] for _ in range(2)] for _ in range(2)]
                for n in range(2):
                    for p in range(2):
                        for a in range(2):
                            v = (n, p, a)
                            i, j, k = (v[idx] for idx in order)
                            ext["B_matrix"][i][j][k] = ordered[n][p][a]
                ext["matrix_provenance"] = {"B": {"stored_order": name}}
                result = invoke(
                    {"kind": "gnn", "model": rec},
                    {"prior": [0.25, 0.75], "action": 0},
                    call_id="x",
                )
                self.assertAlmostEqual(result["belief"][0], 0.25 * 0.8 + 0.75 * 0.3)

    def test_coordinate_bounds_apply_before_sum_tolerance(self):
        for name, value, inputs in [
            ("D_vector", [1 + 1e-10, 0], {}),
            ("D_vector", [10**400, 0], {}),
            ("A_matrix", [[1 + 1e-10, 0], [0, 1]], {"observation": 0}),
            # Check action 1 even when only action 0 is requested.
            ("B_matrix", [[[1, 0], [0, 1]], [[0, 1 + 1e-10], [1, 0]]], {"action": 0}),
        ]:
            rec = record()
            rec["extraction"][name] = value
            with self.subTest(field=name), self.assertRaises(AdapterError):
                invoke({"kind": "gnn", "model": rec}, inputs, call_id="bounds")

    def test_rare_observations_preserve_relative_support(self):
        tiny = math.ulp(0.0)
        for prior, row in [
            ([0.4, 0.6], [tiny, tiny]),
            ([0.4, 0.6], [tiny, 2 * tiny]),
            ([1e-200, 1], [1e-200, 0]),
            ([0, 1], [0, tiny]),
        ]:
            rec = record()
            rec["extraction"]["A_matrix"] = [row, [1 - x for x in row]]
            weights = [
                Fraction(p) * Fraction(likelihood)
                for p, likelihood in zip(prior, row, strict=True)
            ]
            expected = [float(x / sum(weights)) for x in weights]
            with self.subTest(prior=prior, likelihood=row):
                out = invoke(
                    {"kind": "gnn", "model": rec},
                    {"prior": prior, "observation": 0},
                    call_id="rare",
                )
                self.assertEqual(out["belief"], expected)
                self.assertEqual(json.loads(json.dumps(out)), out)

    def test_subnormal_prediction_keeps_support_through_conditioning(self):
        # P(next=0) = prior[0] * B[0,0,0] = 1e-400. Only next=0 can
        # emit observation 0. Its probability falls below binary64 range.
        for name, axes in [
            ("next_state_previous_state_action", (0, 1, 2)),
            ("action_previous_state_next_state", (2, 1, 0)),
            ("action_next_state_previous_state", (2, 0, 1)),
        ]:
            rec = record()
            ext = rec["extraction"]
            ext["A_matrix"] = [[1, 0], [0, 1]]
            ext["matrix_provenance"] = {"B": {"stored_order": name}}
            ext["B_matrix"] = [[[0.5, 0.5] for _ in range(2)] for _ in range(2)]
            for previous in range(2):
                for following in range(2):
                    coords = (following, previous, 0)
                    i, j, k = (coords[x] for x in axes)
                    ext["B_matrix"][i][j][k] = (
                        float(following) if previous else [1e-200, 1.0][following]
                    )
            spec = {"kind": "gnn", "model": rec}
            inputs = {"prior": [1e-200, 1], "action": 0}
            with self.subTest(order=name):
                result = invoke(spec, {**inputs, "observation": 0}, call_id="rare")
                self.assertEqual(result["belief"], [1.0, 0.0])
                self.assertEqual(
                    invoke(spec, inputs, call_id="predict")["belief"], [0.0, 1.0]
                )
                with self.assertRaisesRegex(AdapterError, "zero evidence"):
                    invoke(
                        spec,
                        {"prior": [0, 1], "action": 0, "observation": 0},
                        call_id="impossible",
                    )

    def test_reject_invalid_model_and_impossible_observation(self):
        with self.assertRaisesRegex(AdapterError, "digest mismatch"):
            invoke(
                {"kind": "gnn", "model": record(), "source_sha256": "wrong"},
                {},
                call_id="s",
            )
        for updates, inputs in [
            ({"A_matrix": [[0, 0], [1, 1]]}, {"observation": 0}),
            ({"A_matrix": [[0.2, 0.5], [0.3, 0.5]]}, {"observation": 0}),
            ({"model_parameters": {}}, {"action": 0}),
            ({"num_observation_modalities": 2}, {}),
            ({"B_matrix": [[]]}, {"action": 1}),
            ({"D_vector": [float("nan"), 0]}, {}),
            ({}, {"observation": True}),
            ({}, {"unknown": 1}),
        ]:
            rec = record()
            rec["extraction"].update(updates)
            with (
                self.subTest(updates=updates, inputs=inputs),
                self.assertRaises(AdapterError),
            ):
                invoke({"kind": "gnn", "model": rec}, inputs, call_id="s")

    def test_record_from_file_and_output_binding(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "record.json"
            path.write_text(json.dumps(record()))
            spec = {
                "kind": "gnn",
                "model": str(path),
                "output_port": "posterior",
                "prior_port": "incoming",
            }
            self.assertEqual(
                invoke(spec, {"incoming": [0.4, 0.6]}, call_id="s"),
                {"posterior": [0.4, 0.6]},
            )

    def test_exec_json_and_credential_isolation(self):
        code = (
            "import json,os,sys; v=json.load(sys.stdin); "
            "print(json.dumps({'result':v['inputs']['x']+1,'id':v['call_id'],"
            "'credential_visible':'GNN_PRIVATE_TEST' in os.environ}))"
        )
        with patch.dict(os.environ, GNN_PRIVATE_TEST="hidden"):
            result = invoke(
                {"kind": "exec", "argv": [sys.executable, "-c", code]},
                {"x": 2},
                call_id="c1",
            )
        self.assertEqual(result, {"result": 3, "id": "c1", "credential_visible": False})

    def test_exec_timeout_size_and_format(self):
        for code, msg in [
            ("import time;time.sleep(5)", "timed out"),
            ("print('x'*(2**20+1))", "1 MiB"),
            ("print('bad')", "invalid JSON"),
        ]:
            with self.subTest(code=code), self.assertRaisesRegex(AmbiguousCall, msg):
                invoke(
                    {
                        "kind": "exec",
                        "argv": [sys.executable, "-c", code],
                        "timeout": 0.7,
                    },
                    {},
                    call_id="c",
                )

    def test_three_actual_http_protocols(self):
        with (
            endpoint() as (base, seen),
            patch.dict(os.environ, MODEL_TEST_TOKEN="testing"),
        ):
            result = invoke(
                {
                    "kind": "http",
                    "url": base + "/call",
                    "token_env": "MODEL_TEST_TOKEN",
                },
                {"n": 3},
                call_id="http1",
            )
            self.assertEqual(result, {"result": {"n": 3}})
            for kind, path, expected in [
                ("openai", "/v1/chat/completions", "remote result"),
                ("ollama", "/api/chat", "local result"),
            ]:
                with self.subTest(kind=kind):
                    result = invoke(
                        {"kind": kind, "url": base + path, "model": "fixture"},
                        {"prompt": {"belief": [0.25, 0.75]}},
                        call_id=kind,
                    )
                    self.assertEqual(result, {"text": expected})
                    request = seen[-1][1]
                    self.assertEqual(
                        json.loads(request["messages"][0]["content"]),
                        {"belief": [0.25, 0.75]},
                    )
                    self.assertIs(request["stream"], False)
            self.assertEqual(
                seen[0],
                (
                    "/call",
                    {"call_id": "http1", "inputs": {"n": 3}},
                    "Bearer testing",
                    "http1",
                ),
            )

    def test_http_deadline_closes_a_response_with_trickling_headers_or_body(self):
        for path in ("/trickle-headers", "/trickle-body"):
            with self.subTest(path=path):
                disconnected = threading.Event()
                with endpoint(disconnected) as (base, seen):
                    with self.assertRaisesRegex(AmbiguousCall, "timed out"):
                        invoke(
                            {"kind": "http", "url": base + path, "timeout": 0.2},
                            {},
                            call_id="trickle",
                        )
                    self.assertTrue(
                        disconnected.wait(0.5), "response stayed open past the deadline"
                    )
                    self.assertEqual(
                        seen, [(path, {"call_id": "trickle", "inputs": {}}, None, "trickle")]
                    )

    def test_http_does_not_accept_json_from_a_truncated_response(self):
        with endpoint() as (base, seen):
            with self.assertRaisesRegex(AmbiguousCall, "truncated"):
                invoke(
                    {"kind": "http", "url": base + "/truncated", "timeout": 2},
                    {"n": 3},
                    call_id="truncated-call",
                )
            self.assertEqual(
                seen,
                [
                    (
                        "/truncated",
                        {"call_id": "truncated-call", "inputs": {"n": 3}},
                        None,
                        "truncated-call",
                    )
                ],
            )

    def test_http_rejects_redirect_and_marks_ambiguous(self):
        with endpoint() as (base, seen):
            with self.assertRaisesRegex(AdapterError, "307"):
                invoke({"kind": "http", "url": base + "/redirect"}, {}, call_id="c")
            self.assertEqual(len(seen), 1)
            with self.assertRaisesRegex(AmbiguousCall, "503"):
                invoke({"kind": "http", "url": base + "/broken"}, {}, call_id="c")
        for url in (
            "http://example.org/call",
            "https://token@example.org",
            "https://example.org?secret=x",
        ):
            with self.subTest(url=url), self.assertRaises(AdapterError):
                invoke({"kind": "http", "url": url}, {}, call_id="c")
