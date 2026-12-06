"""A2A agent: the a2a-sdk exposes a real A2A endpoint inside the pod; the
contract shim translates operator tasks into A2A message/send calls."""
import asyncio
import json
import threading
import urllib.request
import uuid

import uvicorn
from a2a.server.apps import A2AStarletteApplication
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import InMemoryTaskStore
from a2a.types import AgentCapabilities, AgentCard, AgentSkill
from a2a.utils import new_agent_text_message

from contract_shim import ContractServer
from llm import chat

A2A_PORT = 9000

# Per-context conversation transcripts. The shim maps the operator's
# session id to the A2A contextId; the SDK propagates contextId but does
# NOT replay history for message-only exchanges, so the executor keeps the
# transcript itself, keyed by context_id. In-process only: a pod restart
# forgets it (unlike the harness example's PVC-backed history). Each entry
# is (transcript, whole-turn asyncio.Lock); the threading lock only guards
# entry creation.
_histories = {}
_history_lock = threading.Lock()


def _context_state(context_id):
    with _history_lock:
        if context_id not in _histories:
            _histories[context_id] = ([], asyncio.Lock())
        return _histories[context_id]


class LLMAgentExecutor(AgentExecutor):
    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        text = context.get_user_input()
        history, lock = _context_state(context.context_id)
        # Hold the lock across the WHOLE turn (append user -> chat -> append
        # assistant) so concurrent AgentTask + gateway turns in one session
        # cannot interleave into user,user,assistant,assistant (Anthropic
        # rejects non-alternating roles). chat() is blocking stdlib HTTP:
        # run it in a worker thread so the lock — not a stalled event loop —
        # is what serializes turns.
        async with lock:
            history.append({"role": "user", "content": text})
            try:
                reply = await asyncio.to_thread(
                    chat, list(history),
                    system="You are a concise assistant. Answer in one short sentence.")
            except Exception:
                # Drop the dangling user turn so a failed chat does not
                # poison the next turn's history (mirrors agentscope/autogen).
                history.pop()
                raise
            history.append({"role": "assistant", "content": reply})
        # Enqueuing a final agent Message is enough: with no task lifecycle
        # events, message/send returns the Message directly (verified against
        # a2a-sdk 0.3.26). A TaskStatusUpdateEvent(completed, final=True) is
        # only needed if the executor creates a Task.
        await event_queue.enqueue_event(new_agent_text_message(reply))

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        raise NotImplementedError("cancel not supported")


def start_a2a_server():
    card = AgentCard(
        name="example-a2a-agent",
        description="An LLM agent exposed over the A2A protocol",
        url=f"http://127.0.0.1:{A2A_PORT}/",
        version="1.0.0",
        defaultInputModes=["text"],
        defaultOutputModes=["text"],
        capabilities=AgentCapabilities(streaming=False),
        skills=[AgentSkill(id="chat", name="chat", description="General chat", tags=["chat"])],
    )
    handler = DefaultRequestHandler(agent_executor=LLMAgentExecutor(), task_store=InMemoryTaskStore())
    app = A2AStarletteApplication(agent_card=card, http_handler=handler).build()
    config = uvicorn.Config(app, host="127.0.0.1", port=A2A_PORT, log_level="warning")
    threading.Thread(target=uvicorn.Server(config).run, daemon=True).start()


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    message = {"role": "user", "parts": [{"kind": "text", "text": prompt}],
               "messageId": "m-" + uuid.uuid4().hex}
    # Session continuity: the operator's session id becomes the A2A
    # contextId, so both turns land in the same executor transcript.
    if session and session.get("id"):
        message["contextId"] = session["id"]
    # JSON-RPC message/send to the local A2A endpoint (protocol-level call).
    rpc = {
        "jsonrpc": "2.0", "id": "1", "method": "message/send",
        "params": {"message": message},
    }
    req = urllib.request.Request(
        f"http://127.0.0.1:{A2A_PORT}/", data=json.dumps(rpc).encode(),
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=120) as r:
        resp = json.load(r)
    if "error" in resp:
        raise RuntimeError("A2A JSON-RPC error: " + json.dumps(resp["error"])[:500])
    result = resp.get("result", {})
    # message/send returns a Task or Message; extract text from either shape.
    texts = []
    for part in result.get("parts", []):
        if part.get("kind") == "text":
            texts.append(part["text"])
    for art in result.get("artifacts", []):
        for part in art.get("parts", []):
            if part.get("kind") == "text":
                texts.append(part["text"])
    if result.get("status", {}).get("message"):
        for part in result["status"]["message"].get("parts", []):
            if part.get("kind") == "text":
                texts.append(part["text"])
    if not texts:
        raise RuntimeError("no text in A2A response: " + json.dumps(resp)[:500])
    return {"response": "\n".join(texts), "protocol": "a2a"}


if __name__ == "__main__":
    start_a2a_server()
    ContractServer(run).serve()
