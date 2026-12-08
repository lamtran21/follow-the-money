# Image for the live listener and the replay producer on the ftm-kafka VM.
# Build context = /opt/ftm on the VM (src/streaming copied there by the startup script).
FROM python:3.11-slim
RUN pip install --no-cache-dir "confluent-kafka==2.6.1" "websockets==13.1" "requests==2.32.3" \
        "pandas==2.2.3" "pyarrow==18.1.0"
WORKDIR /app
COPY src/streaming /app/src/streaming
ENV PYTHONUNBUFFERED=1
