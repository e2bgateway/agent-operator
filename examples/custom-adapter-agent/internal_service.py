"""A pre-existing 'internal agent' service: deterministic, no LLM.
Serves the operator's native custom contract on :9000 —
POST /tasks {"taskId","input","session"?} -> {"output": ...} — plus its
original private API POST /internal/chat {"text": ...} ->
{"reply": "internal: " + text}. A minimal /healthz listener on :8080
satisfies the operator's pod probes when run as a ManagedAgent."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HEALTH_PORT = 8080


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path == "/tasks":
            body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
            if not body.get("taskId"):
                self.send_response(400)
                self.end_headers()
                return
            text = str(body.get("input", {}).get("prompt", ""))
            out = {"output": {"reply": "internal: " + text}}
            data = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if self.path != "/internal/chat":
            self.send_response(404)
            self.end_headers()
            return
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        reply = {"reply": "internal: " + str(body.get("text", ""))}
        data = json.dumps(reply).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def serve_healthz():
    """GET /healthz on the operator's probe port; nothing else."""
    class Health(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200 if self.path == "/healthz" else 404)
            self.end_headers()

    ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), Health).serve_forever()


if __name__ == "__main__":
    threading.Thread(target=serve_healthz, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 9000), Handler).serve_forever()
