"""LangGraph agent: a one-node StateGraph calling ChatAnthropic against the
Anthropic-compatible gateway, bridged to the operator through the contract
shim. A MemorySaver checkpointer keyed by thread_id = operator session id
carries multi-turn history natively; the model call is a real ChatAnthropic
round-trip."""
import json
import os
import threading
import uuid

from langchain_anthropic import ChatAnthropic
from langchain_core.messages import SystemMessage
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, START, MessagesState, StateGraph

from contract_shim import ContractServer

SYSTEM_PROMPT = "You are a concise assistant. Answer in one short sentence."

key = os.environ["AGENT_MODEL_API_KEY"]
model = ChatAnthropic(
    model=os.environ["AGENT_MODEL_NAME"],
    base_url=os.environ["AGENT_MODEL_ENDPOINT"],
    api_key=key,
    # The anthropic SDK sends x-api-key, which the gateway accepts alongside
    # Bearer; the extra header also covers Bearer-only gateways.
    default_headers={"Authorization": "Bearer " + key},
    max_tokens=1024,
)


def call_model(state: MessagesState):
    messages = state["messages"]
    # Prepend the system prompt per call instead of storing it in state, so
    # the checkpointed history stays a clean user/assistant transcript.
    if not messages or messages[0].type != "system":
        messages = [SystemMessage(SYSTEM_PROMPT)] + messages
    return {"messages": [model.invoke(messages)]}


graph = StateGraph(MessagesState)
graph.add_node("agent", call_model)
graph.add_edge(START, "agent")
graph.add_edge("agent", END)
CHECKPOINTER = MemorySaver()
APP = graph.compile(checkpointer=CHECKPOINTER)

# The shim runs each task in its own thread. Serialize turns per thread_id
# so concurrent tasks in one session cannot interleave checkpoint writes.
_locks = {}
_locks_lock = threading.Lock()


def lock_for(thread_id):
    with _locks_lock:
        if thread_id not in _locks:
            _locks[thread_id] = threading.Lock()
        return _locks[thread_id]


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    sid = (session or {}).get("id")
    # No session: a fresh throwaway thread per task (stateless).
    thread_id = sid or uuid.uuid4().hex
    config = {"configurable": {"thread_id": thread_id}}
    with lock_for(thread_id):
        try:
            result = APP.invoke(
                {"messages": [{"role": "user", "content": prompt}]}, config
            )
        except Exception:
            # A failed node still checkpoints the input, leaving a dangling
            # user message in the thread. Drop the thread so the failed turn
            # cannot poison the next one (this resets the session history).
            CHECKPOINTER.delete_thread(thread_id)
            raise
    content = result["messages"][-1].content
    if isinstance(content, list):
        # Content-block form (e.g. thinking enabled): keep the text blocks.
        content = "".join(
            b.get("text", "") for b in content
            if isinstance(b, dict) and b.get("type") == "text"
        )
    if not content:
        raise RuntimeError("no text in LangGraph reply")
    return {"response": content, "framework": "langgraph"}


if __name__ == "__main__":
    ContractServer(run).serve()
