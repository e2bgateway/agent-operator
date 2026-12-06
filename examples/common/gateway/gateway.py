#!/usr/bin/env python3
"""Example-level agent gateway: a synchronous HTTP front door to agent pods.

POST /v1/agents/{agent}/sessions/{session}/query resolves the ManagedAgent's
in-cluster Service (http://{agent}.default.svc:8080), submits a runtime
contract task with a fresh uuid taskId, polls until it finishes, and returns
the runtime output JSON. This bypasses operator AgentTask dispatch (no quota
admission, policy, retry, or audit objects) -- see examples/README.md for the
trade-offs. Python stdlib only; example code, NOT a platform feature.
"""

import json
import re
import time
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LISTEN_PORT = 8080
AGENT_NAMESPACE = "default"  # every example deploys its agents into default
SESSION_DIR = "/data/sessions"  # operator convention for per-session history
POLL_SECONDS = 0.5
DEADLINE_SECONDS = 170.0  # stay under the operator's 180s task timeout
HTTP_TIMEOUT_SECONDS = 10.0

# DNS-1123-ish names only, so a path cannot smuggle extra URL segments into
# the upstream request.
QUERY_PATH = re.compile(
    r"^/v1/agents/([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)"
    r"/sessions/([a-z0-9](?:[a-z0-9-]*[a-z0-9])?)/query$"
)


def http_json(url, payload=None):
    """GET (payload None) or POST JSON; return the parsed JSON response."""
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_SECONDS) as resp:
        body = resp.read()
    return json.loads(body) if body else {}


def run_query(agent, session, prompt):
    """Submit one session task to the agent runtime and wait for its output."""
    base = f"http://{agent}.{AGENT_NAMESPACE}.svc:8080"
    task_id = str(uuid.uuid4())
    http_json(
        base + "/tasks",
        {
            "taskId": task_id,
            "input": {"prompt": prompt},
            "session": {"id": session, "dir": SESSION_DIR},
        },
    )
    deadline = time.monotonic() + DEADLINE_SECONDS
    while time.monotonic() < deadline:
        state = http_json(f"{base}/tasks/{task_id}")
        phase = state.get("phase")
        if phase == "succeeded":
            return state.get("output") or {}
        if phase == "failed":
            raise RuntimeError(state.get("error") or "task failed")
        time.sleep(POLL_SECONDS)
    raise TimeoutError(f"task {task_id} not finished within {DEADLINE_SECONDS:.0f}s")


class GatewayHandler(BaseHTTPRequestHandler):
    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/healthz":
            self._send(200, {"status": "ok"})
        else:
            self._send(404, {"error": "not found"})

    def do_POST(self):
        match = QUERY_PATH.match(self.path)
        if not match:
            self._send(
                404,
                {"error": "use POST /v1/agents/{agent}/sessions/{session}/query"},
            )
            return
        try:
            length = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(length) or b"{}")
            prompt = body["prompt"]
            if not isinstance(prompt, str) or not prompt:
                raise ValueError("empty prompt")
        except (ValueError, KeyError, TypeError):
            self._send(400, {"error": "body must be JSON with a non-empty string 'prompt'"})
            return
        try:
            output = run_query(match.group(1), match.group(2), prompt)
        except Exception as exc:  # any upstream failure/timeout -> 502
            self._send(502, {"error": str(exc)})
            return
        self._send(200, output)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), GatewayHandler)
    print(f"agent-gateway listening on :{LISTEN_PORT}", flush=True)
    server.serve_forever()
