FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1
# CrewAI's OpenTelemetry traces and chromadb's product telemetry phone home
# by default; this example needs neither (and has no keys for them).
ENV CREWAI_DISABLE_TELEMETRY=true \
    OTEL_SDK_DISABLED=true \
    ANONYMIZED_TELEMETRY=False
WORKDIR /app
COPY crewai-agent/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY common/shim/contract_shim.py common/shim/llm.py ./
COPY crewai-agent/agent.py ./
EXPOSE 8080
CMD ["python", "agent.py"]
