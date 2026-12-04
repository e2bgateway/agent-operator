"""Legacy HTTP runtime contract shim.

Wraps any agent_fn(input: dict, session: dict | None) -> dict into the
five-endpoint contract the agent-operator task controller speaks:
GET /healthz, POST /tasks (idempotent), GET /tasks/{id}, GET /tasks,
DELETE /tasks/{id}. Stdlib only.
"""
import json
import re
import threading
from http.server import BaseHTTPRequestHandler


class ContractServer:
    def __init__(self, agent_fn, session_dir=None):
        self.agent_fn = agent_fn
        self.session_dir = session_dir
        self.tasks = {}
        self.lock = threading.Lock()

    def handler(server_self):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _send(self, code, body=None):
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                if body is not None:
                    self.wfile.write(json.dumps(body).encode())

            def do_GET(self):
                if self.path == "/healthz":
                    self._send(200)
                elif self.path == "/tasks":
                    # Plain JSON array of running-only ids: the shape
                    # pkg/runtime/client.go ListTasks decodes, mirroring
                    # pkg/mockruntime/server.go's in-flight list.
                    with server_self.lock:
                        ids = [tid for tid, st in server_self.tasks.items()
                               if st.get("phase") == "running"]
                    self._send(200, ids)
                elif re.fullmatch(r"/tasks/[^/]+", self.path):
                    tid = self.path.split("/")[2]
                    with server_self.lock:
                        st = server_self.tasks.get(tid)
                    if st is None:
                        self._send(404, {"error": "not found"})
                    else:
                        self._send(200, st)
                else:
                    self._send(404, {"error": "not found"})

            def do_DELETE(self):
                tid = self.path.split("/")[2] if self.path.startswith("/tasks/") else ""
                with server_self.lock:
                    server_self.tasks.pop(tid, None)
                self._send(204)

            def do_POST(self):
                if self.path != "/tasks":
                    self._send(404, {"error": "not found"})
                    return
                length = int(self.headers.get("Content-Length", 0))
                try:
                    req = json.loads(self.rfile.read(length) or b"{}")
                except json.JSONDecodeError:
                    self._send(400, {"error": "bad json"})
                    return
                tid = req.get("taskId")
                if not tid:
                    self._send(400, {"error": "taskId required"})
                    return
                with server_self.lock:
                    if tid in server_self.tasks:
                        self._send(202, {"taskId": tid})
                        return
                    server_self.tasks[tid] = {"phase": "running"}
                threading.Thread(target=server_self._run, args=(req,), daemon=True).start()
                self._send(202, {"taskId": tid})

        return Handler

    def _run(self, req):
        tid = req["taskId"]
        session = req.get("session")
        try:
            out = self.agent_fn(req.get("input") or {}, session)
            st = {"phase": "succeeded", "output": out}
        except Exception as e:  # noqa: BLE001 - contract: surface any failure
            st = {"phase": "failed", "error": str(e)}
        with self.lock:
            self.tasks[tid] = st

    def serve(self, port=8080):
        from http.server import ThreadingHTTPServer
        httpd = ThreadingHTTPServer(("0.0.0.0", port), self.handler())
        httpd.serve_forever()
