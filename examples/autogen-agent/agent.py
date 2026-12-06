"""AutoGen agent: an AssistantAgent over AnthropicChatCompletionClient,
bridged to the operator through the contract shim. One AssistantAgent per
operator session id carries multi-turn history in its native model context;
the model call is a real AnthropicChatCompletionClient round-trip."""
import asyncio
import json
import os
import threading

from autogen_agentchat.agents import AssistantAgent
from autogen_core.models import ModelFamily
from autogen_ext.models.anthropic import AnthropicChatCompletionClient

from contract_shim import ContractServer

SYSTEM_PROMPT = "You are a concise assistant. Answer in one short sentence."

# The shim runs each task in its own thread. asyncio.run() per call would
# give every turn a fresh event loop while the AsyncAnthropic/httpx client
# keeps pooled connections bound to the old (closed) loop. One persistent
# loop in a background thread serves all turns instead.
_loop = asyncio.new_event_loop()
threading.Thread(target=_loop.run_forever, daemon=True).start()

key = os.environ["AGENT_MODEL_API_KEY"]
# One shared model client: every per-session agent runs on the same
# persistent loop, so the underlying AsyncAnthropic connection pool is
# safe to share.
client = AnthropicChatCompletionClient(
    model=os.environ["AGENT_MODEL_NAME"],
    api_key=key,
    base_url=os.environ["AGENT_MODEL_ENDPOINT"],
    # The anthropic SDK sends x-api-key, which the gateway accepts alongside
    # Bearer; the extra header also covers Bearer-only gateways.
    default_headers={"Authorization": "Bearer " + key},
    max_tokens=1024,
    # The gateway's model name is not in AutoGen's built-in registry, so
    # capabilities must be declared explicitly.
    model_info={
        "vision": False,
        "function_calling": True,
        "json_output": True,
        "family": ModelFamily.ANY,
        "structured_output": False,
    },
)

# Per-session agents: the operator's session id keys an AssistantAgent whose
# model_context is the genuine AutoGen conversation history (each .run()
# appends the user turn and the reply). In-process only — a pod restart
# forgets it (the shim's session_dir is not used).
_agents = {}
_agents_lock = threading.Lock()


def build_agent():
    return AssistantAgent(
        name="assistant",
        model_client=client,
        system_message=SYSTEM_PROMPT,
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
    # their context writes.
    async with lock:
        # AssistantAgent.run() appends the user turn to model_context BEFORE
        # the model call, so a failed run leaves a dangling user message.
        # Snapshot the context and restore it on failure — earlier turns
        # survive, the failed one leaves no trace.
        state = await agent.save_state()
        try:
            result = await agent.run(task=prompt)
        except Exception:
            await agent.load_state(state)
            raise
        content = result.messages[-1].content
        if not isinstance(content, str) or not content:
            raise RuntimeError("no text in AutoGen reply")
        return content


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    agent, lock = agent_for(session)
    fut = asyncio.run_coroutine_threadsafe(ask(agent, lock, prompt), _loop)
    return {"response": fut.result(), "framework": "autogen"}


if __name__ == "__main__":
    ContractServer(run).serve()
