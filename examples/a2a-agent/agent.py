"""A2A agent: a real a2a-sdk endpoint served natively on :9000. The
operator's A2A adapter (AgentRuntime protocol a2a) calls message/send
(non-blocking) and polls tasks/get; the executor runs the LLM turn as an
A2A Task lifecycle (working -> artifact -> completed). A minimal /healthz
listener on :8080 satisfies the operator's pod probes."""
import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import uvicorn
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse
from a2a.server.apps import A2AStarletteApplication
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentSkill, Part, TextPart
from a2a.utils import new_agent_text_message, new_task

from llm import chat

A2A_PORT = 9000
HEALTH_PORT = 8080

# Per-context conversation transcripts. The operator's A2A adapter maps the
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
        # Task lifecycle: the native adapter submits with blocking=false and
        # polls tasks/get, so the executor must create a Task and drive it to
        # a terminal state (a bare final Message would never be pollable).
        task = context.current_task or new_task(context.message)
        if context.current_task is None:
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)
        await updater.start_work()
        history, lock = _context_state(task.context_id)
        # Hold the lock across the WHOLE turn (append user -> chat -> append
        # assistant) so concurrent turns in one session cannot interleave
        # into user,user,assistant,assistant (Anthropic rejects
        # non-alternating roles). chat() is blocking stdlib HTTP: run it in
        # a worker thread so the lock — not a stalled event loop — is what
        # serializes turns.
        async with lock:
            history.append({"role": "user", "content": text})
            try:
                reply = await asyncio.to_thread(
                    chat, list(history),
                    system="You are a concise assistant. Answer in one short sentence.")
            except Exception as e:
                # Drop the dangling user turn so a failed chat does not
                # poison the next turn's history (mirrors agentscope/autogen).
                history.pop()
                await updater.failed(new_agent_text_message(str(e), task.context_id, task.id))
                return
            history.append({"role": "assistant", "content": reply})
        # The adapter extracts the reply from task artifacts on completion.
        await updater.add_artifact([Part(root=TextPart(text=reply))])
        await updater.complete()

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        task = context.current_task
        if task is None:
            raise NotImplementedError("no task to cancel")
        updater = TaskUpdater(event_queue, task.id, task.context_id)
        await updater.cancel()


class _HostCardURL(BaseHTTPMiddleware):
    """Rewrite card.url to the request Host (as mocka2a does): a static
    loopback URL is unreachable for Service/port-forward clients."""

    async def dispatch(self, request, call_next):
        response = await call_next(request)
        if request.url.path != "/.well-known/agent-card.json":
            return response
        body = b"".join([chunk async for chunk in response.body_iterator])
        card = json.loads(body)
        host = request.headers.get("host")
        if host:
            card["url"] = f"http://{host}/"
        return JSONResponse(card, status_code=response.status_code)


def build_app():
    card = AgentCard(
        name="example-a2a-agent",
        description="An LLM agent exposed over the A2A protocol",
        # Fallback url; _HostCardURL rewrites it to the request Host. The
        # operator ignores card.url (it dials the pod IP).
        url=f"http://127.0.0.1:{A2A_PORT}/",
        version="1.0.0",
        defaultInputModes=["text"],
        defaultOutputModes=["text"],
        capabilities=AgentCapabilities(streaming=False),
        skills=[AgentSkill(id="chat", name="chat", description="General chat", tags=["chat"])],
    )
    handler = DefaultRequestHandler(agent_executor=LLMAgentExecutor(), task_store=InMemoryTaskStore())
    app = A2AStarletteApplication(agent_card=card, http_handler=handler).build()
    app.add_middleware(_HostCardURL)
    return app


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
    uvicorn.run(build_app(), host="0.0.0.0", port=A2A_PORT, log_level="warning")
