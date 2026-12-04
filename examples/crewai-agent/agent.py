"""CrewAI agent: a one-agent crew whose LLM points at the Anthropic-compatible
gateway via litellm, bridged to the operator through the contract shim.
CrewAI crews are one-shot, so multi-turn history is carried by a per-session
transcript (keyed by the operator's session id) replayed into each new Task's
description — not CrewAI's native memory, which requires an embedder provider
this example does not have."""
import json
import os
import threading

from crewai import Agent, Crew, LLM, Task

from contract_shim import ContractServer

SYSTEM_PROMPT = "You are a concise assistant. Answer in one short sentence."

key = os.environ["AGENT_MODEL_API_KEY"]
llm = LLM(
    model="anthropic/" + os.environ["AGENT_MODEL_NAME"],
    base_url=os.environ["AGENT_MODEL_ENDPOINT"],
    api_key=key,
    # litellm's anthropic provider sends x-api-key, which the gateway
    # accepts alongside Bearer; the extra header also covers Bearer-only
    # gateways.
    extra_headers={"Authorization": "Bearer " + key},
    max_tokens=1024,
)

# Per-session transcripts: the operator's session id keys a list of
# (user, assistant) turns plus a lock. In-process only — a pod restart
# forgets them (the shim's session_dir is not used).
_histories = {}
_histories_lock = threading.Lock()


def history_for(session):
    sid = (session or {}).get("id")
    if not sid:
        # No session: a fresh stateless transcript per task.
        return [], threading.Lock()
    with _histories_lock:
        if sid not in _histories:
            _histories[sid] = ([], threading.Lock())
        return _histories[sid]


def run(inp, session):
    prompt = inp.get("prompt") or inp.get("msg") or json.dumps(inp)
    history, lock = history_for(session)
    # The shim runs each task in its own thread. Serialize turns within a
    # session so concurrent tasks cannot interleave transcript writes.
    with lock:
        description = prompt
        if history:
            prior = "\n".join(
                "User: " + u + "\nAssistant: " + a for u, a in history
            )
            description = (
                "Conversation so far (context only; do not re-answer it):\n"
                + prior
                + "\n\nNew user message:\n"
                + prompt
            )
        assistant = Agent(
            role="assistant",
            goal="Answer the user's request concisely.",
            backstory=SYSTEM_PROMPT,
            llm=llm,
            verbose=False,
            allow_delegation=False,
        )
        task = Task(
            description=description,
            expected_output=(
                "The answer to the new user message, in exactly the format "
                "it requests."
            ),
            agent=assistant,
        )
        crew = Crew(agents=[assistant], tasks=[task], verbose=False)
        result = crew.kickoff()
        text = str(result.raw or "")
        if not text:
            raise RuntimeError("no text in CrewAI reply")
        # Record only successful turns: a failed kickoff appends nothing,
        # so no dangling user message can poison the next turn's history.
        history.append((prompt, text))
    return {"response": text, "framework": "crewai"}


if __name__ == "__main__":
    ContractServer(run).serve()
