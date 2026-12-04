import json
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from contract_shim import ContractServer


def echo_agent(inp, session):
    out = {"response": inp.get("prompt", ""), "session": session}
    return out


class ShimTest(unittest.TestCase):
    def setUp(self):
        self.srv = ThreadingHTTPServer(("127.0.0.1", 0), ContractServer(echo_agent).handler())
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def tearDown(self):
        self.srv.shutdown()
        self.srv.server_close()

    def _post(self, body):
        req = urllib.request.Request(
            self.base + "/tasks", data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"}, method="POST")
        return urllib.request.urlopen(req)

    def _get(self, task_id):
        with urllib.request.urlopen(self.base + f"/tasks/{task_id}") as r:
            return json.load(r)

    def test_healthz(self):
        with urllib.request.urlopen(self.base + "/healthz") as r:
            self.assertEqual(r.status, 200)

    def test_submit_and_succeed(self):
        with self._post({"taskId": "t1", "input": {"prompt": "hi"}}) as r:
            self.assertEqual(r.status, 202)
        deadline = time.time() + 5
        while time.time() < deadline:
            st = self._get("t1")
            if st["phase"] in ("succeeded", "failed"):
                break
            time.sleep(0.02)
        self.assertEqual(st["phase"], "succeeded")
        self.assertEqual(st["output"]["response"], "hi")

    def test_idempotent_submit(self):
        self._post({"taskId": "t2", "input": {"prompt": "x"}}).close()
        with self._post({"taskId": "t2", "input": {"prompt": "x"}}) as r:
            self.assertEqual(r.status, 202)

    def test_failure_captured(self):
        def boom(inp, session):
            raise RuntimeError("boom")
        srv = ThreadingHTTPServer(("127.0.0.1", 0), ContractServer(boom).handler())
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            req = urllib.request.Request(
                base + "/tasks", data=json.dumps({"taskId": "f", "input": {}}).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            urllib.request.urlopen(req).close()
            deadline = time.time() + 5
            while time.time() < deadline:
                with urllib.request.urlopen(base + "/tasks/f") as r:
                    st = json.load(r)
                if st["phase"] in ("succeeded", "failed"):
                    break
                time.sleep(0.02)
            self.assertEqual(st["phase"], "failed")
            self.assertIn("boom", st["error"])
        finally:
            srv.shutdown()
            srv.server_close()

    def test_unknown_task_404(self):
        try:
            self._get("nope")
            self.fail("expected 404")
        except urllib.error.HTTPError as e:
            self.assertEqual(e.code, 404)
            e.close()

    def test_list_running_only_plain_array(self):
        # GET /tasks must be a plain JSON array of running-only task ids,
        # matching pkg/runtime/client.go ListTasks and pkg/mockruntime.
        gate = threading.Event()

        def gated_agent(inp, session):
            if inp.get("prompt") == "slow":
                gate.wait(timeout=5)
            return {"response": inp.get("prompt", "")}

        srv = ThreadingHTTPServer(("127.0.0.1", 0), ContractServer(gated_agent).handler())
        base = f"http://127.0.0.1:{srv.server_address[1]}"
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            def post(tid, prompt):
                req = urllib.request.Request(
                    base + "/tasks",
                    data=json.dumps({"taskId": tid, "input": {"prompt": prompt}}).encode(),
                    headers={"Content-Type": "application/json"}, method="POST")
                urllib.request.urlopen(req).close()

            def list_tasks():
                with urllib.request.urlopen(base + "/tasks") as r:
                    return json.load(r)

            def wait_phase(tid, phase):
                deadline = time.time() + 5
                while time.time() < deadline:
                    with urllib.request.urlopen(base + f"/tasks/{tid}") as r:
                        st = json.load(r)
                    if st["phase"] == phase:
                        return
                    time.sleep(0.02)
                self.fail(f"task {tid} never reached {phase}")

            post("fast", "fast")
            post("slow", "slow")
            wait_phase("fast", "succeeded")
            ids = list_tasks()
            self.assertIsInstance(ids, list)
            self.assertEqual(ids, ["slow"])
            gate.set()
            wait_phase("slow", "succeeded")
            self.assertEqual(list_tasks(), [])
        finally:
            gate.set()
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
