# Scheduler example for KTO.
# Pin the base image by digest before using this in a cluster, for example:
#   FROM python:3.12-slim@sha256:<digest>
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SCHEDULER_LISTEN=0.0.0.0:8080 \
    SCHEDULER_DB=/var/lib/scheduler/schedules.db

# zoneinfo reads the IANA database from the tzdata package when the image has none.
RUN python3 -m pip install --no-cache-dir tzdata==2025.2

WORKDIR /app
COPY scheduler.py /app/scheduler.py

# Non-root. The only writable path is the store volume mounted at
# /var/lib/scheduler; the root filesystem can be read-only.
USER 65532:65532
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s CMD ["python3", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"]

ENTRYPOINT ["python3", "-I", "/app/scheduler.py"]
