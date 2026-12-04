# Build context is examples/ (run.sh passes $EXAMPLES_ROOT); only the
# gateway source is needed. Stdlib-only Python, no dependency install.
FROM python:3.12-slim
WORKDIR /app
COPY harness-agent/gateway/gateway.py .
EXPOSE 8080
CMD ["python", "gateway.py"]
