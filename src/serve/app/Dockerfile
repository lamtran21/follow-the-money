# Streamlit dashboard for Cloud Run (service ftm-dashboard).
# Build from the project root:  docker build -f src/serve/app/Dockerfile -t ftm-dashboard .
# Run locally:                  docker run --rm -p 8501:8080 --env-file .env \
#                                 -e MONGODB_URI_READER=mongodb://host.docker.internal:27017/?directConnection=true ftm-dashboard
# Cloud Run sets $PORT; set MONGODB_URI_READER (Atlas M0) and NEO4J_* as service env vars or secrets.
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8080
WORKDIR /app
COPY src/serve/app/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY src/ /app/src/
COPY data/eda/ /app/data/eda/
COPY data/parquet/seeds.parquet data/parquet/watchlist.parquet data/parquet/subgraph_edges.parquet /app/data/parquet/
COPY queries/ /app/queries/
COPY docs/ /app/docs/
COPY src/serve/app/.streamlit /app/.streamlit
EXPOSE 8080
CMD ["sh", "-c", "streamlit run src/serve/app/app.py --server.port=${PORT} --server.address=0.0.0.0 --server.headless=true"]
