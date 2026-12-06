"""AgentScope agent: a ReActAgent with an Anthropic-compatible model,
bridged to the operator through the contract shim. One ReActAgent (with
its native InMemoryMemory) per operator session id carries multi-turn
history; the model call is a real AnthropicChatModel round-trip."""
import asyncio
import json
import os
import threading

from agentscope.agent import ReActAgent
from agentscope.formatter import AnthropicChatFormatter
from agentscope.memory import InMemoryMemory
from agentscope.message import Msg
from agentscope.model import AnthropicChatModel

from contract_shim import ContractServer

SYSTEM_PROMPT = "You are a concise assistant. Answer in one short sentence."

# The shim runs each task in its own thread. asyncio.run() per call would
# give every turn a fresh event loop while the AsyncAnthropic/httpx client
# keeps pooled connections bound to the old (closed) loop. One persistent
# loop in a background thread serves all turns instead.
_loop = asyncio.new_event_loop()
threading.Thread(target=_loop.run_forever, daemon=True).start()

# Per-session agents: the operator's session id keys a ReActAgent whose
# InMemoryMemory is the genuine AgentScope conversation history. In-process
# only — a pod restart forgets it (the shim's session_dir is not used).
_agents = {}
_agents_lock = threading.Lock()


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


def agent_for(session):
    sid = (session or {}).get("id")
    if not sid:
        # No session: a fresh stateless agent per task.
        return build_agent(), asyncio.Lock()
    with _agents_lock:
        if sid not in _agents:
            _agents[sid] = (build_agent(), asyncio.Lock())
        return _agents[sid]


async def ask(agent, lock, prompt):
    # Serialize turns within a session so concurrent tasks cannot interleave
    # their memory writes.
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


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    agent, lock = agent_for(session)
    fut = asyncio.run_coroutine_threadsafe(ask(agent, lock, prompt), _loop)
    return {"response": fut.result(), "framework": "agentscope"}


if __name__ == "__main__":
    ContractServer(run).serve()
