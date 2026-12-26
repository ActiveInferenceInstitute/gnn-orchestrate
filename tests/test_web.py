import json
import sqlite3
import threading
import unittest
import urllib.error
import urllib.request

from gnn_orchestrate.web import make_server


class Tasks:
    def __init__(self):
        self.calls = []
        self.error = None

    def _fail(self):
        if self.error is not None:
            raise self.error

    def tasks(self, role, actor):
        self._fail()
        self.calls.append(("list", role, actor))
        return [
            {
                "id": "task-1",
                "run_id": "r1",
                "participant": "review",
                "state": "pending",
                "inputs": {"x": 3},
                "spec": {"question": "Confirm?", "concealed": "do not send"},
            }
        ]

    def claim(self, call_id, role, actor, lease_seconds):
        self.calls.append(("claim", call_id, role, actor, lease_seconds))
        return {"id": call_id, "state": "claimed"}

    def respond(self, call_id, role, actor, outputs, *, resume=True):
        self._fail()
        self.calls.append(("respond", call_id, role, actor, outputs, resume))
        return {"id": call_id, "state": "done"}

    def reject(self, call_id, role, actor, reason, *, resume=True):
        self._fail()
        self.calls.append(("reject", call_id, role, actor, reason, resume))
        return {"id": call_id, "state": "rejected"}


class InboxTests(unittest.TestCase):
    def setUp(self):
        self.store = Tasks()
        env = {
            "GNN_HUMAN_TOKEN": "one",
            "GNN_WORKER_TOKEN": "two",
            "ALICE_TOKEN": "three",
            "GNN_INBOX_BINDINGS": json.dumps(
                [{"role": "human", "actor": "alice", "token_env": "ALICE_TOKEN"}]
            ),
        }
        self.server = make_server(self.store, port=0, environ=env)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.thread.join()
        self.server.server_close()

    def request(self, path, token=None, body=None):
        headers = {"Authorization": "Bearer " + token} if token else {}
        if body is not None:
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.url + path,
            headers=headers,
            data=json.dumps(body).encode() if body is not None else None,
        )
        try:
            response = urllib.request.urlopen(req)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            return response.status, response.read()

    def test_human_inbox(self):
        self.assertIn(b"Human inbox", self.request("/inbox")[1])
        self.assertIn(b"encodeURIComponent", self.request("/inbox.js")[1])
        status, data = self.request("/api/human/tasks", "three")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(data)["tasks"][0]["question"], "Confirm?")
        self.assertNotIn(b"concealed", data)
        self.assertEqual(self.store.calls[-1], ("list", "human", "alice"))
        path = "/api/human/tasks/task-1"
        self.assertEqual(self.request(path + "/claim", "three", {})[0], 200)
        self.assertEqual(
            self.store.calls[-1], ("claim", "task-1", "human", "alice", 60)
        )
        self.assertEqual(
            self.request(path + "/respond", "three", {"outputs": {"decision": "go"}})[
                0
            ],
            200,
        )
        self.assertEqual(
            self.store.calls[-1],
            ("respond", "task-1", "human", "alice", {"decision": "go"}, False),
        )
        self.assertEqual(
            self.request(path + "/reject", "three", {"reason": "no evidence"})[0], 200
        )
        self.assertEqual(
            self.store.calls[-1],
            ("reject", "task-1", "human", "alice", "no evidence", False),
        )

    def test_http_decisions_never_resume_inline(self):
        class Promptly(Tasks):
            def respond(self, call_id, role, actor, outputs, *, resume=True):
                if resume:
                    raise AssertionError("HTTP respond must defer resume")
                return super().respond(
                    call_id, role, actor, outputs, resume=resume
                )

        store = Promptly()
        env = {
            "GNN_HUMAN_TOKEN": "one",
            "ALICE_TOKEN": "three",
            "GNN_INBOX_BINDINGS": json.dumps(
                [{"role": "human", "actor": "alice", "token_env": "ALICE_TOKEN"}]
            ),
        }
        server = make_server(store, port=0, environ=env)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{server.server_port}"
            req = urllib.request.Request(
                url + "/api/human/tasks/task-1/respond",
                headers={
                    "Authorization": "Bearer three",
                    "Content-Type": "application/json",
                },
                data=json.dumps({"outputs": {}}).encode(),
            )
            with urllib.request.urlopen(req) as response:
                self.assertEqual(response.status, 200)
            self.assertEqual(
                store.calls[-1],
                ("respond", "task-1", "human", "alice", {}, False),
            )
        finally:
            server.shutdown()
            thread.join()
            server.server_close()

    def test_task_detail_path_is_unknown_endpoint(self):
        status, data = self.request("/api/human/tasks/task-1", "three")
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(data), {"error": "unknown endpoint"})
        self.assertEqual(self.store.calls, [])

    def test_credential_scope(self):
        self.assertEqual(self.request("/api/worker/tasks")[0], 401)
        self.assertEqual(self.request("/api/worker/tasks", "invalid")[0], 401)
        self.assertEqual(self.request("/api/worker/tasks", "one")[0], 403)
        self.assertEqual(
            self.request("/api/human/tasks/task-1/respond", "two", {"outputs": {}})[0],
            403,
        )
        self.assertEqual(self.store.calls, [])
        self.assertEqual(self.request("/api/worker/tasks", "two")[0], 200)
        self.assertEqual(self.store.calls[-1], ("list", "worker", "worker"))

    def test_invalid_operation_input(self):
        path = "/api/worker/tasks/task-1"
        for action, value in [
            ("claim", {"lease_seconds": False}),
            ("claim", {"lease_seconds": -1}),
            ("respond", {"outputs": []}),
            ("reject", {"reason": " "}),
        ]:
            with self.subTest(action=action, value=value):
                self.assertEqual(
                    self.request(path + "/" + action, "two", value)[0], 400
                )
        self.assertEqual(self.store.calls, [])

    def test_claim_lease_bounds_match_store(self):
        path = "/api/worker/tasks/task-1/claim"
        for lease in (7200, 86400):
            with self.subTest(lease=lease):
                self.assertEqual(
                    self.request(path, "two", {"lease_seconds": lease})[0], 200
                )
                self.assertEqual(
                    self.store.calls[-1],
                    ("claim", "task-1", "worker", "worker", lease),
                )
        self.assertEqual(
            self.request(path, "two", {"lease_seconds": 86401})[0], 400
        )
        self.assertEqual(len(self.store.calls), 2)

    def test_store_and_transport_failures_are_json_errors(self):
        cases = (
            ("/api/human/tasks", None, sqlite3.OperationalError("locked"), 503),
            (
                "/api/human/tasks/task-1/respond",
                {"outputs": {}},
                TimeoutError("slow body"),
                408,
            ),
            ("/api/human/tasks", None, OSError("down"), 503),
        )
        for path, body, exc, status in cases:
            with self.subTest(exc=type(exc).__name__):
                self.store.error = exc
                code, data = self.request(path, "three", body)
                self.assertEqual(code, status)
                self.assertIn("error", json.loads(data))
        self.store.error = None

    def test_ambiguous_identity_bindings_fail_at_startup(self):
        with self.assertRaisesRegex(ValueError, "distinct"):
            make_server(
                self.store,
                port=0,
                environ={"GNN_HUMAN_TOKEN": "same", "GNN_WORKER_TOKEN": "same"},
            )
        with self.assertRaisesRegex(ValueError, "binding"):
            make_server(self.store, port=0, environ={})
