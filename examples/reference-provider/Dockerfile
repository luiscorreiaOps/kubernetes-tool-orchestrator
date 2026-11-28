# Reference provider for the KTO private HTTP contracts.
# Pin the base image by digest before using this in a cluster, for example:
#   FROM python:3.12-slim@sha256:<digest>
# (`docker buildx imagetools inspect python:3.12-slim` prints the current digest.)
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PROVIDER_LISTEN=0.0.0.0:8080

WORKDIR /app
COPY provider.py /app/provider.py

# Non-root, no writable paths needed: works with readOnlyRootFilesystem: true.
# Mount the catalog and the service token file read-only, for example at
# /etc/provider/catalog.json and /var/run/provider/token.
USER 65532:65532
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s CMD ["python3", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"]

ENTRYPOINT ["python3", "-I", "/app/provider.py"]
