"""Concrete participants. Only explicitly configured adapters can execute a call."""

from __future__ import annotations

import http.client
import io
import ipaddress
import json
import math
import os
import re
import selectors
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from fractions import Fraction
from functools import partial
from pathlib import Path
from typing import Any

from .jsonio import check_keys
from .jsonio import loads as strict_loads

LIMIT = 1024 * 1024
RECORD_LIMIT = 16 * LIMIT


class AdapterError(ValueError):
    """The call cannot succeed with the supplied adapter configuration or input."""


class AmbiguousCall(AdapterError):
    """The external participant may have accepted or completed the call."""


def _encode(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode()


def _decode(value: bytes | bytearray) -> Any:
    return strict_loads(value)


def _index(value: Any, size: int, name: str) -> int:
    if type(value) is not int or not 0 <= value < size:
        raise AdapterError(f"{name} must be an integer in [0,{size})")
    return value


def _dim(value: Any, name: str) -> int:
    if type(value) is not int or value < 1:
        raise AdapterError(f"missing positive {name} in the model record")
    return value


def _law(values: Any, size: int, name: str) -> list[float]:
    if not isinstance(values, list) or len(values) != size:
        raise AdapterError(f"{name} must have {size} entries")
    if any(type(x) not in (int, float) or not 0 <= x <= 1 for x in values):
        raise AdapterError(f"{name} contains an invalid probability")
    if not math.isclose(math.fsum(values), 1.0, abs_tol=1e-8):
        raise AdapterError(f"{name} must sum to one")
    return values


def _record(spec: dict) -> dict:
    record = spec.get("model")
    if isinstance(record, str):
        with Path(record).open("rb") as stream:
            data = stream.read(RECORD_LIMIT + 1)
        if len(data) > RECORD_LIMIT:
            raise AdapterError("model record exceeds 16 MiB")
        record = _decode(data)
    if not isinstance(record, dict) or record.get("schema") != "gnn-model-record/v1":
        raise AdapterError("expected gnn-model-record/v1")
    if record.get("compliant") is not True or record.get("extraction_errors"):
        raise AdapterError("model record failed upstream qualification")
    digest = record.get("source", {}).get("sha256", "")
    if not isinstance(digest, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", digest):
        raise AdapterError("model record lacks a valid source digest")
    if spec.get("source_sha256", digest) != digest:
        raise AdapterError("model source digest mismatch")
    ext = record.get("extraction")
    if not isinstance(ext, dict) or ext.get("extraction_schema_version") != "1.0.0":
        raise AdapterError("unsupported GNN extraction schema")
    if any(
        (ext.get(key) or 0) > 1
        for key in (
            "num_state_factors",
            "num_observation_modalities",
            "num_control_factors",
        )
    ):
        raise AdapterError(
            "this step requires a single state factor, modality and control factor"
        )
    return ext


def _predict(ext: dict, prior: list, action: Any) -> list:
    n = len(prior)
    actions = _dim(ext.get("num_actions"), "num_actions")
    action = _index(action, actions, "action")
    prov = (ext.get("matrix_provenance") or {}).get("B") or {}
    params = ext.get("model_parameters") or {}
    order = (
        prov.get("stored_order")
        or params.get("b_tensor_order")
        or prov.get("detected_order")
    )
    if isinstance(order, list):
        order = "_".join(order)
    orders = {
        "next_state_previous_state_action": (0, 1, 2),
        "action_previous_state_next_state": (2, 1, 0),
        "action_next_state_previous_state": (2, 0, 1),
    }
    if order not in orders or (
        prov.get("contradiction") and not prov.get("stored_order")
    ):
        raise AdapterError("a consistent B tensor axis declaration is required")
    axes = orders[order]
    b = ext.get("B_matrix")
    dims = [n, n, actions]
    first, second, third = (dims[index] for index in axes)
    if (
        not isinstance(b, list)
        or len(b) != first
        or any(
            not isinstance(row, list)
            or len(row) != second
            or any(not isinstance(cell, list) or len(cell) != third for cell in row)
            for row in b
        )
    ):
        raise AdapterError("B_matrix dimensions disagree with its axis declaration")

    def transition(nxt, prev, u):
        indices = (nxt, prev, u)
        i, j, k = (indices[a] for a in axes)
        return b[i][j][k]

    result = [0.0] * n
    rare = set()
    for u in range(actions):
        for prev in range(n):
            column = [transition(nxt, prev, u) for nxt in range(n)]
            _law(column, n, "B[:,previous,action]")
            if u == action:
                for nxt, p in enumerate(column):
                    mass = p * prior[prev]
                    if p and prior[prev] and mass < sys.float_info.min:
                        rare.add(nxt)
                    result[nxt] += mass
    # A later observation can amplify a transition below binary64 range.
    # Recompute only affected rows and keep them exact through conditioning.
    for nxt in rare:
        result[nxt] = sum(
            Fraction(transition(nxt, prev, action)) * Fraction(weight)
            for prev, weight in enumerate(prior)
        )
    return result


def _condition(prior, row):
    weighted = [p * likelihood for p, likelihood in zip(prior, row, strict=True)]
    if any(
        isinstance(p, Fraction) or (p and likelihood and mass < sys.float_info.min)
        for p, likelihood, mass in zip(prior, row, weighted, strict=True)
    ):
        # Binary64 can turn a positive product into zero, or round two
        # distinct subnormal products to the same value before division.
        weighted = [
            Fraction(p) * Fraction(likelihood)
            for p, likelihood in zip(prior, row, strict=True)
        ]
        evidence = sum(weighted)
    else:
        evidence = math.fsum(weighted)
    if evidence == 0:
        raise AdapterError("zero evidence for observation under predicted prior")
    return [float(w / evidence) for w in weighted]


def _inference(spec: dict, inputs: dict) -> dict:
    ext = _record(spec)
    n = _dim(ext.get("num_states"), "num_states")
    m = _dim(ext.get("num_observations"), "num_observations")
    prior_key = spec.get("prior_port", "prior")
    obs_key = spec.get("observation_port", "observation")
    action_key = spec.get("action_port", "action")
    if set(inputs) - {prior_key, obs_key, action_key}:
        raise AdapterError("unbound input to discrete GNN participant")
    prior = _law(inputs.get(prior_key, ext.get("D_vector")), n, "prior")
    if action_key in inputs:
        prior = _predict(ext, prior, inputs[action_key])
    if obs_key in inputs:
        obs = _index(inputs[obs_key], m, "observation")
        a = ext.get("A_matrix")
        if (
            not isinstance(a, list)
            or len(a) != m
            or any(not isinstance(row, list) or len(row) != n for row in a)
        ):
            raise AdapterError("A_matrix must be observation by state")
        for column in zip(*a, strict=True):
            _law(list(column), m, "A[:,state]")
        prior = _condition(prior, a[obs])
    elif action_key in inputs:
        prior = [float(p) for p in prior]
    return {spec.get("output_port", "belief"): prior}


def _timeout(spec: dict) -> float:
    timeout = spec.get("timeout", 30)
    if type(timeout) not in (int, float) or not 0 < timeout <= 300:
        raise AdapterError("timeout must be greater than zero and at most 300 seconds")
    return timeout


def _exec(spec: dict, inputs: dict, call_id: str) -> dict:
    argv = spec.get("argv")
    if (
        not isinstance(argv, list)
        or not argv
        or not all(isinstance(v, str) and v for v in argv)
    ):
        raise AdapterError("exec requires a nonempty argv list")
    payload = _encode({"call_id": call_id, "inputs": inputs})
    if len(payload) > LIMIT:
        raise AdapterError("participant input exceeds 1 MiB")
    deadline = time.monotonic() + _timeout(spec)
    env = {
        key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ
    }
    with tempfile.TemporaryFile() as stdin:
        stdin.write(payload)
        stdin.seek(0)
        with subprocess.Popen(
            argv,
            stdin=stdin,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=env,
            start_new_session=True,
        ) as process:
            try:
                with selectors.DefaultSelector() as selector:
                    assert process.stdout is not None
                    selector.register(process.stdout, selectors.EVENT_READ)
                    output = bytearray()
                    while True:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0 or not selector.select(remaining):
                            raise AmbiguousCall("local process timed out")
                        chunk = os.read(
                            process.stdout.fileno(), min(65536, LIMIT + 1 - len(output))
                        )
                        if not chunk:
                            break
                        output.extend(chunk)
                        if len(output) > LIMIT:
                            raise AmbiguousCall("local response exceeded 1 MiB")
                if process.wait(timeout=max(0, deadline - time.monotonic())):
                    raise AmbiguousCall("local participant exited unsuccessfully")
                return _outputs(output)
            except subprocess.TimeoutExpired as exc:
                raise AmbiguousCall("local process timed out") from exc
            finally:
                # A timed-out descendant may still own stdout after its parent exited.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


def _outputs(data: bytes | bytearray) -> dict:
    try:
        result = _decode(data)
    except (ValueError, UnicodeError) as exc:
        raise AmbiguousCall("external participant produced invalid JSON") from exc
    if not isinstance(result, dict):
        raise AmbiguousCall("external participant must return a JSON object")
    return result


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("external response timed out")
    return remaining


class _DeadlineReceiveStream(io.RawIOBase):
    """Apply the deadline below buffering, including reads within a single header."""

    def __init__(self, sock, deadline):
        self._sock = sock
        self._deadline = deadline
        self._stream = sock.makefile("rb", buffering=0)

    def makefile(self, mode):
        # HTTPResponse requests one buffered binary reader from its socket.
        return io.BufferedReader(self)

    def readable(self):
        return True

    def readinto(self, buffer):
        self._sock.settimeout(_remaining(self._deadline))
        return self._stream.readinto(buffer)

    def close(self):
        self._stream.close()
        super().close()


class _DeadlineConnection:
    def __init__(self, host, *, deadline, **kwargs):
        super().__init__(host, **kwargs)
        self._deadline = deadline
        self._create_connection = self._connect_before_deadline

    def _connect_before_deadline(self, address, timeout, source_address):
        # Unlike socket.create_connection, do not grant each address a full timeout.
        _remaining(self._deadline)
        last_error = OSError("getaddrinfo returned no addresses")
        for family, kind, proto, _, target in socket.getaddrinfo(
            *address, type=socket.SOCK_STREAM
        ):
            remaining = _remaining(self._deadline)
            sock = None
            try:
                sock = socket.socket(family, kind, proto)
                sock.settimeout(remaining)
                if source_address is not None:
                    sock.bind(source_address)
                sock.connect(target)
            except OSError as exc:
                if sock is not None:
                    sock.close()
                last_error = exc
            else:
                return sock
        raise last_error

    def send(self, data):
        if self.sock is None and self.auto_open:
            self.connect()
        if self.sock is not None:
            self.sock.settimeout(_remaining(self._deadline))
        super().send(data)

    def response_class(self, sock, *args, **kwargs):
        return http.client.HTTPResponse(
            _DeadlineReceiveStream(sock, self._deadline), *args, **kwargs
        )


class _DeadlineHTTPConnection(_DeadlineConnection, http.client.HTTPConnection):
    pass


class _DeadlineHTTPSConnection(_DeadlineConnection, http.client.HTTPSConnection):
    def connect(self):
        # Keep the standard TCP/proxy tunnel path and the handler's TLS context.
        http.client.HTTPConnection.connect(self)
        self.sock.settimeout(_remaining(self._deadline))
        self.sock = self._context.wrap_socket(
            self.sock, server_hostname=self._tunnel_host or self.host
        )


class _DeadlineHandler(urllib.request.HTTPHandler, urllib.request.HTTPSHandler):
    def __init__(self, deadline):
        super().__init__()
        self._deadline = deadline

    def http_open(self, request):
        return self.do_open(
            partial(_DeadlineHTTPConnection, deadline=self._deadline), request
        )

    def https_open(self, request):
        return self.do_open(
            partial(_DeadlineHTTPSConnection, deadline=self._deadline),
            request,
            context=self._context,
        )


def _external(spec: dict, inputs: dict, call_id: str) -> dict:
    kind = spec["kind"]
    url = spec.get("url")
    if not isinstance(url, str):
        raise AdapterError("an explicit endpoint URL is required")
    parsed = urllib.parse.urlsplit(url)
    try:
        loopback = ipaddress.ip_address(parsed.hostname or "").is_loopback
    except ValueError:
        loopback = parsed.hostname == "localhost"
    if (
        not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
        or parsed.query
        or (parsed.scheme != "https" and not (loopback and parsed.scheme == "http"))
    ):
        raise AdapterError(
            "use HTTPS or a loopback HTTP endpoint without embedded credentials"
        )
    headers = {"Content-Type": "application/json", "Idempotency-Key": call_id}
    binding = spec.get("token_env")
    if binding is not None:
        if not isinstance(binding, str) or not re.fullmatch(
            "[A-Za-z_][A-Za-z_0-9]*", binding
        ):
            raise AdapterError("invalid token environment reference")
        token = os.environ.get(binding)
        if not token or not re.fullmatch(r"[A-Za-z0-9._~+/=-]+", token):
            raise AdapterError(
                "participant bearer credential binding is missing or malformed"
            )
        headers["Authorization"] = f"Bearer {token}"
    if kind in ("http", "openai") and not loopback and not binding:
        raise AdapterError("remote service needs an explicit credential binding")
    request_body: dict = {"call_id": call_id, "inputs": inputs}
    if kind in ("openai", "ollama"):
        port = spec.get("input_port", "prompt")
        if set(inputs) != {port}:
            raise AdapterError("LLM participant requires one bound prompt input")
        prompt = (
            inputs[port]
            if isinstance(inputs[port], str)
            else _encode(inputs[port]).decode()
        )
        model = spec.get("model")
        if not isinstance(model, str) or not model:
            raise AdapterError("LLM participant requires a model name")
        request_body = {
            "model": model,
            "messages": [{"role": "user", "content": prompt}],
            "stream": False,
        }
    payload = _encode(request_body)
    if len(payload) > LIMIT:
        raise AdapterError("participant input exceeds 1 MiB")
    request = urllib.request.Request(url, data=payload, headers=headers, method="POST")
    deadline = time.monotonic() + _timeout(spec)
    opener = urllib.request.build_opener(_NoRedirect, _DeadlineHandler(deadline))
    try:
        with opener.open(request, timeout=_remaining(deadline)) as response:
            data = bytearray()
            while len(data) <= LIMIT:
                chunk = response.read1(min(65536, LIMIT + 1 - len(data)))
                _remaining(deadline)
                if not chunk:
                    # read1 can reach EOF with part of Content-Length still owed.
                    if response.length:
                        raise AmbiguousCall("external response was truncated")
                    break
                data.extend(chunk)
    except urllib.error.HTTPError as exc:
        exc.close()
        if time.monotonic() >= deadline:
            raise AmbiguousCall("external response timed out") from exc
        if exc.code >= 500 or exc.code in (408, 409):
            raise AmbiguousCall(
                f"external participant returned HTTP {exc.code}"
            ) from exc
        raise AdapterError(f"external participant returned HTTP {exc.code}") from exc
    except (OSError, http.client.HTTPException) as exc:
        cause = exc.reason if isinstance(exc, urllib.error.URLError) else exc
        if isinstance(cause, TimeoutError) or time.monotonic() >= deadline:
            raise AmbiguousCall("external response timed out") from exc
        raise AmbiguousCall("external participant outcome is unknown") from exc
    if len(data) > LIMIT:
        raise AmbiguousCall("external response exceeded 1 MiB")
    result = _outputs(data)
    if kind == "http":
        return result
    try:
        message = (
            result["choices"][0]["message"] if kind == "openai" else result["message"]
        )
        content = message["content"]
    except (KeyError, IndexError, TypeError) as exc:
        raise AmbiguousCall("incomplete LLM response") from exc
    if not isinstance(content, str):
        raise AmbiguousCall("LLM response must contain text")
    return {spec.get("output_port", "text"): content}


def invoke(spec: dict, inputs: dict, *, call_id: str) -> dict:
    """Perform one call and return a mapping from output port to JSON payload."""
    kind = spec.get("kind")
    if not isinstance(inputs, dict) or not isinstance(call_id, str) or not call_id:
        raise AdapterError("call requires an ID and named input ports")
    if not call_id.isascii() or any(ord(ch) < 33 or ord(ch) > 126 for ch in call_id):
        raise AdapterError("call ID must contain visible ASCII characters")
    try:
        check_keys(inputs)
        check_keys(spec)
    except ValueError as exc:
        raise AdapterError(str(exc)) from exc
    if kind == "gnn":
        return _inference(spec, inputs)
    if kind == "exec":
        return _exec(spec, inputs, call_id)
    if kind in ("http", "ollama", "openai"):
        return _external(spec, inputs, call_id)
    raise AdapterError(f"unsupported synchronous participant: {kind}")
