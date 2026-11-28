# Tool registry bridge for the KTO private HTTP provider contracts.
# BACKEND selects the cloud SDKs: aws (DynamoDB, Lambda) or azure (Cosmos DB, Azure Functions).
# Pin the base image by digest before using this in a cluster, for example:
#   FROM python:3.12-slim@sha256:<digest>
# (`docker buildx imagetools inspect python:3.12-slim` prints the current digest.)
FROM python:3.12-slim

ARG BACKEND=aws

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    BRIDGE_LISTEN=0.0.0.0:8080

WORKDIR /app
COPY requirements-${BACKEND}.txt /app/requirements.txt
RUN pip install --no-compile -r /app/requirements.txt
COPY bridge.py /app/bridge.py
COPY backends/ /app/backends/

# Non-root, no writable paths needed: works with readOnlyRootFilesystem: true.
# Mount the configuration and the service token read-only, for example at
# /etc/bridge/config.json and /var/run/bridge/token.
USER 65532:65532
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s CMD ["python3", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"]

ENTRYPOINT ["python3", "-I", "/app/bridge.py"]
