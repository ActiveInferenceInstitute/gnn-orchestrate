"""Authenticated task inbox and polling-worker HTTP API for the SQLite coordinator."""

from __future__ import annotations

import hmac
import json
import os
import re
import sqlite3
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from .jsonio import loads as strict_loads

LIMIT = 1024 * 1024
TASK_PATH = re.compile(
    r"/api/(human|worker)/tasks(?:/([^/]+)/(claim|respond|reject))?\Z"
)
HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>GNN human inbox</title><link rel="stylesheet" href="/inbox.css"><script src="/inbox.js" defer></script></head>
<body><main><h1>Human inbox</h1>
<form id="access"><label for="token">Access token</label><input id="token" type="password" required autocomplete="off">
<button>Open inbox</button></form><div id="actions" hidden><button id="refresh">Refresh</button>
<button id="lock">Lock inbox</button></div><p id="status" role="status"></p><div id="tasks"></div>
</main></body></html>"""
CSS = """html{color-scheme:light dark}body{font:1rem/1.55 system-ui,sans-serif;margin:0}
main{max-width:48rem;margin:3rem auto;padding:0 1rem}article{padding:1.2rem 0;border-top:1px solid #777}
pre{white-space:pre-wrap;overflow-wrap:anywhere}input,textarea,button{font:inherit;padding:.45rem}
label{display:block;font-weight:600}textarea{display:block;width:95%;min-height:5rem;margin:.4rem 0}
button{margin-right:.6rem;cursor:pointer}h2{overflow-wrap:anywhere}#status{min-height:1.5rem}"""
JS = """
'use strict';

const find = id => document.getElementById(id);
let token = '';

function element(tag, text) {
  const node = document.createElement(tag);
  node.textContent = text;
  return node;
}

async function requestTask(path, body) {
  const options = {method: 'GET', headers: {Authorization: 'Bearer ' + token}};
  if (body !== undefined) {
    options.method = 'POST';
    options.headers['Content-Type'] = 'application/json';
    options.body = JSON.stringify(body);
  }
  const response = await fetch('/api/human/tasks' + path, options);
  const result = await response.json();
  if (!response.ok) throw Error(result.error || 'Request failed');
  return result;
}

function taskCard(task) {
  const article = document.createElement('article');
  article.append(
    element('h2', task.question || task.participant),
    element('p', 'Run ' + task.run_id + ' · ' + task.state),
    element('h3', 'Input evidence'),
    element('pre', JSON.stringify(task.inputs, null, 2))
  );
  if (task.consequence) article.append(element('p', task.consequence));
  if (task.response_schema) {
    article.append(element('h3', 'Expected response'));
    article.append(element('pre', JSON.stringify(task.response_schema, null, 2)));
  }
  const answerLabel = element('label', 'Output ports and values (JSON object)');
  const answer = document.createElement('textarea');
  answerLabel.append(answer);
  const reasonLabel = element('label', 'Reason for rejecting');
  const reason = document.createElement('input');
  reasonLabel.append(reason);
  article.append(answerLabel, reasonLabel);

  const submit = element('button', 'Submit response');
  const reject = element('button', 'Reject task');
  const taskPath = '/' + encodeURIComponent(task.id);
  async function decide(action) {
    submit.disabled = reject.disabled = true;
    try {
      const body = action === 'respond'
        ? {outputs: JSON.parse(answer.value)}
        : {reason: reason.value.trim()};
      if (action === 'respond' && (!body.outputs || typeof body.outputs !== 'object' || Array.isArray(body.outputs))) {
        throw Error('Enter a JSON object with named output ports.');
      }
      if (action === 'reject' && !body.reason) throw Error('Enter a reason for rejection.');
      await requestTask(taskPath + '/claim', {});
      await requestTask(taskPath + '/' + action, body);
      await load();
    } catch (error) {
      find('status').textContent = error.message;
    } finally {
      submit.disabled = reject.disabled = false;
    }
  }
  submit.addEventListener('click', () => decide('respond'));
  reject.addEventListener('click', () => decide('reject'));
  article.append(submit, reject);
  return article;
}

async function load() {
  const currentToken = token;
  const {tasks} = await requestTask('');
  if (token !== currentToken || !token) return;
  find('tasks').replaceChildren(...tasks.map(taskCard));
  find('status').textContent = tasks.length ? '' : 'No pending tasks.';
  find('access').hidden = true;
  find('actions').hidden = false;
}

find('access').onsubmit = async event => {
  event.preventDefault();
  token = find('token').value;
  find('token').value = '';
  try {
    await load();
  } catch (error) {
    token = '';
    find('status').textContent = error.message;
  }
};
find('refresh').onclick = () => load().catch(error => {
  find('status').textContent = error.message;
});
find('lock').onclick = () => {
  token = '';
  find('tasks').replaceChildren();
  find('status').textContent = 'Inbox locked.';
  find('actions').hidden = true;
  find('access').hidden = false;
  find('token').focus();
};
"""


class InboxConfigError(ValueError):
    """The operator's inbox identity mapping is invalid."""


def _bindings(environ):
    # Authentication is deliberately separate from the workflow and its replayable snapshot.
    entries = [
        (role, role, f"GNN_{role.upper()}_TOKEN") for role in ("human", "worker")
    ]
    configured = strict_loads(environ.get("GNN_INBOX_BINDINGS", "[]"))
    if not isinstance(configured, list):
        raise InboxConfigError("GNN_INBOX_BINDINGS must be a list")
    for item in configured:
        if not isinstance(item, dict):
            raise InboxConfigError("invalid inbox identity binding")
        role, actor, env = (item.get(k) for k in ("role", "actor", "token_env"))
        if (
            role not in ("human", "worker")
            or not isinstance(actor, str)
            or not actor.strip()
        ):
            raise ValueError("invalid role or actor in inbox identity binding")
        if (
            not isinstance(env, str)
            or not re.fullmatch("[a-zA-Z_][a-zA-Z_0-9]*", env)
            or not environ.get(env)
        ):
            raise ValueError("inbox token environment binding is unavailable")
        entries.append((role, actor, env))
    result = []
    for role, actor, env in entries:
        raw = environ.get(env)
        if not raw:
            continue
        secret = raw.encode()
        if any(hmac.compare_digest(secret, known) for _, _, known in result):
            raise ValueError("each inbox identity requires a distinct token")
        result.append((role, actor, secret))
    if not result:
        raise ValueError("supply an inbox token binding before starting the API")
    return result


def _visible(task, role):
    # Never expose adapter credentials, other participants, or the complete workflow.
    record = {
        key: task[key]
        for key in (
            "id",
            "run_id",
            "participant",
            "state",
            "inputs",
            "assigned_to",
            "expires",
            "lease",
            "tick",
        )
        if key in task
    }
    spec = task.get("spec") or {}
    for key in ("question", "consequence", "response_schema"):
        if key in spec:
            record[key] = spec[key]
    if role == "worker" and "operation" in spec:
        record["operation"] = spec["operation"]
    return record


def make_server(store, host="127.0.0.1", port=8080, *, environ=None):
    identities = _bindings(os.environ if environ is None else environ)

    class InboxHandler(BaseHTTPRequestHandler):
        server_version = "gnn-orchestrate"
        timeout = 15

        def log_message(self, fmt, *args):
            # Request URLs and auth material do not enter the coordinator event log.
            pass

        def reply(self, status, payload, kind="application/json"):
            data = (
                json.dumps(payload, ensure_ascii=False, allow_nan=False).encode()
                if kind == "application/json"
                else payload.encode()
            )
            self.send_response(status)
            self.send_header("Content-Type", kind + "; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'self'; base-uri 'none'",
            )
            if status == HTTPStatus.UNAUTHORIZED:
                self.send_header("WWW-Authenticate", 'Bearer realm="GNN coordinator"')
            self.end_headers()
            self.wfile.write(data)

        def dispatch(self, method):
            path = urlsplit(self.path).path
            static = {
                "/": (HTML, "text/html"),
                "/inbox": (HTML, "text/html"),
                "/inbox.js": (JS, "text/javascript"),
                "/inbox.css": (CSS, "text/css"),
            }
            if method == "GET" and path in static:
                return self.reply(200, *static[path])
            match = TASK_PATH.fullmatch(path)
            if not match:
                return self.reply(404, {"error": "unknown endpoint"})
            role, identifier, action = match.groups()
            authorization = self.headers.get("Authorization", "")
            scheme, _, credential = authorization.partition(" ")
            identity = None
            if scheme.lower() == "bearer" and credential:
                for bound_role, actor, secret in identities:
                    if hmac.compare_digest(credential.encode(), secret):
                        identity = (bound_role, actor)
            if identity is None:
                return self.reply(401, {"error": "a valid bearer token is required"})
            if identity[0] != role:
                return self.reply(
                    403, {"error": "token role cannot access this endpoint"}
                )
            actor = identity[1]
            if method == "GET" and action is None and identifier is None:
                return self.reply(
                    200,
                    {
                        "tasks": [
                            _visible(task, role) for task in store.tasks(role, actor)
                        ]
                    },
                )
            if method != "POST" or identifier is None:
                return self.reply(405, {"error": "unsupported method"})
            if self.headers.get_content_type() != "application/json":
                return self.reply(415, {"error": "send application/json"})
            if self.headers.get("Transfer-Encoding"):
                return self.reply(400, {"error": "send a fixed-length body"})
            try:
                size = int(self.headers.get("Content-Length", ""))
            except ValueError:
                return self.reply(411, {"error": "Content-Length required"})
            if not 0 <= size <= LIMIT:
                return self.reply(413, {"error": "body exceeds 1 MiB"})
            try:
                body = strict_loads(self.rfile.read(size))
            except ValueError, UnicodeError:
                return self.reply(400, {"error": "invalid JSON"})
            if not isinstance(body, dict):
                return self.reply(400, {"error": "expected a JSON object"})
            task_id = unquote(identifier)
            if action == "claim":
                lease = body.get("lease_seconds", 60)
                if type(lease) is not int or not 1 <= lease <= 86400:
                    return self.reply(
                        400, {"error": "lease_seconds must be in [1,86400]"}
                    )
                result = store.claim(task_id, role, actor, lease_seconds=lease)
            elif action == "respond":
                if not isinstance(body.get("outputs"), dict):
                    return self.reply(
                        400, {"error": "supply named output ports in outputs"}
                    )
                result = store.respond(
                    task_id, role, actor, body["outputs"], resume=False
                )
            else:
                reason = body.get("reason")
                if not isinstance(reason, str) or not reason.strip():
                    return self.reply(400, {"error": "supply a reason for rejection"})
                result = store.reject(task_id, role, actor, reason, resume=False)
            response = (
                _visible(result, role)
                if isinstance(result, dict) and result.get("id") == task_id
                else {"id": task_id}
            )
            return self.reply(200, response)

        def handle_method(self):
            try:
                self.dispatch(self.command)
            except KeyError:
                self.reply(404, {"error": "task unavailable"})
            except PermissionError:
                self.reply(403, {"error": "task belongs to another identity"})
            except ValueError as exc:
                self.reply(409, {"error": str(exc)})
            except BrokenPipeError, ConnectionResetError:
                pass
            except sqlite3.Error:
                self.reply(503, {"error": "task store unavailable"})
            except TimeoutError:
                self.reply(408, {"error": "request timed out"})
            except OSError:
                self.reply(503, {"error": "service unavailable"})

        do_GET = do_POST = handle_method

    return ThreadingHTTPServer((host, port), InboxHandler)


def serve(store, host="127.0.0.1", port=8080):
    """Serve until stopped. Use a TLS reverse proxy when exposing the inbox remotely."""
    with make_server(store, host, port) as server:
        server.serve_forever()
