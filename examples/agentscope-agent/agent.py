"""AgentScope agent: a ReActAgent with an Anthropic-compatible model,
served natively by agentscope-runtime's AgentApp on :8090 (POST /process,
SSE AgentResponse frames). The operator's AgentScope adapter (AgentRuntime
protocol agentscope) consumes that stream. One ReActAgent (with its native
InMemoryMemory) per session_id carries multi-turn history; the model call
is a real AnthropicChatModel round-trip. A minimal /healthz listener on
:8080 satisfies the operator's pod probes."""
import asyncio
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import uvicorn
from agentscope.agent import ReActAgent
from agentscope.formatter import AnthropicChatFormatter
from agentscope.memory import InMemoryMemory
from agentscope.message import Msg
from agentscope.model import AnthropicChatModel
from agentscope_runtime.engine.app import AgentApp

SYSTEM_PROMPT = "You are a concise assistant. Answer in one short sentence."
PROCESS_PORT = 8090
HEALTH_PORT = 8080

# Per-session agents: the Agent API session_id (the operator's session id)
# keys a ReActAgent whose InMemoryMemory is the genuine AgentScope
# conversation history. In-process only — a pod restart forgets it. All
# requests run on uvicorn's single event loop, so plain dict access and
# per-session asyncio.Lock suffice.
_agents = {}


def build_agent():
    return ReActAgent(
        name="assistant",
        sys_prompt=SYSTEM_PROMPT,
        model=AnthropicChatModel(
            model_name=os.environ["AGENT_MODEL_NAME"],
            api_key=os.environ["AGENT_MODEL_API_KEY"],
            # 1.x renamed client_args -> client_kwargs; passed straight to
            # anthropic.AsyncAnthropic. The SDK sends x-api-key, which the
            # gateway accepts alongside Bearer.
            client_kwargs={"base_url": os.environ["AGENT_MODEL_ENDPOINT"]},
            stream=False,
        ),
        formatter=AnthropicChatFormatter(),
        memory=InMemoryMemory(),
    )


def agent_for(session_id):
    if not session_id:
        # No session: a fresh stateless agent per request.
        return build_agent(), asyncio.Lock()
    if session_id not in _agents:
        _agents[session_id] = (build_agent(), asyncio.Lock())
    return _agents[session_id]


async def ask(agent, lock, prompt):
    # Serialize turns within a session so concurrent requests cannot
    # interleave their memory writes.
    async with lock:
        memory = agent.memory
        known = {m.id for m in await memory.get_memory()}
        try:
            reply = await agent(Msg("user", prompt, "user"))
        except Exception:
            # ReActAgent.reply() records the user turn in memory BEFORE the
            # model call. On failure, drop everything this turn added so no
            # dangling user message poisons the next turn's history.
            added = [m.id for m in await memory.get_memory()
                     if m.id not in known]
            if added:
                await memory.delete(added)
            raise
        text = reply.get_text_content()
        if not text:
            raise RuntimeError("no text in AgentScope reply")
        return text


app = AgentApp(app_name="example-agentscope-agent")


@app.query(framework="agentscope")
async def handle(runner, request, response, msgs, **kwargs):
    # The runtime converts the Agent API input messages to agentscope Msgs
    # (msgs); the reply goes back as a TextBlock list so the runtime's
    # stream adapter emits the completed content frame the operator's
    # AgentScope adapter aggregates (string content skips that frame).
    prompt = msgs[-1].get_text_content() or ""
    agent, lock = agent_for(request.session_id)
    text = await ask(agent, lock, prompt)
    yield Msg("assistant", [{"type": "text", "text": text}], "assistant"), True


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
    uvicorn.run(app, host="0.0.0.0", port=PROCESS_PORT, log_level="warning")
