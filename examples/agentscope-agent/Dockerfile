FROM python:3.12-slim
# AgentScope prints each reasoning/text step to stdout; without this the
# block-buffered pipe would hide them from `kubectl logs` indefinitely.
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY agentscope-agent/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY common/shim/contract_shim.py common/shim/llm.py ./
COPY agentscope-agent/agent.py ./
EXPOSE 8080
CMD ["python", "agent.py"]
