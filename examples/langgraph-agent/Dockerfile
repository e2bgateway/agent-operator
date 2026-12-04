FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
WORKDIR /app
COPY langgraph-agent/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY common/shim/contract_shim.py common/shim/llm.py ./
COPY langgraph-agent/agent.py ./
EXPOSE 8080
CMD ["python", "agent.py"]
