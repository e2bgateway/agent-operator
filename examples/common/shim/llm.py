"""Minimal Anthropic-compatible /v1/messages client (stdlib only).

Env: AGENT_MODEL_ENDPOINT (base URL), AGENT_MODEL_NAME, AGENT_MODEL_API_KEY.
Auth: Authorization: Bearer (the gateway style used by Claude Code).
"""
import json
import os
import urllib.request


def chat(messages, system=None, max_tokens=1024):
    endpoint = os.environ["AGENT_MODEL_ENDPOINT"].rstrip("/")
    body = {
        "model": os.environ["AGENT_MODEL_NAME"],
        "max_tokens": max_tokens,
        "messages": messages,
    }
    if system:
        body["system"] = system
    req = urllib.request.Request(
        endpoint + "/v1/messages",
        data=json.dumps(body).encode(),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + os.environ["AGENT_MODEL_API_KEY"],
            "anthropic-version": "2023-06-01",
        },
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as r:
        resp = json.load(r)
    return "".join(b.get("text", "") for b in resp.get("content", []) if b.get("type") == "text")
