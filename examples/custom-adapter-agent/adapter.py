"""Adapter: translates the operator's runtime contract into the internal
service's private API. This is the 'custom adapter' integration pattern."""
import json
import os
import urllib.request

from contract_shim import ContractServer

INTERNAL_URL = os.environ.get("INTERNAL_AGENT_URL", "http://internal-agent.default.svc:9000")


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    req = urllib.request.Request(
        INTERNAL_URL + "/internal/chat",
        data=json.dumps({"text": prompt}).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=30) as r:
        resp = json.load(r)
    return {"response": resp["reply"], "via": "custom-adapter"}


if __name__ == "__main__":
    ContractServer(run).serve()
