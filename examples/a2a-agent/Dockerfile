FROM python:3.12-slim
WORKDIR /app
COPY a2a-agent/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY common/shim/contract_shim.py common/shim/llm.py ./
COPY a2a-agent/agent.py ./
EXPOSE 8080
CMD ["python", "agent.py"]
