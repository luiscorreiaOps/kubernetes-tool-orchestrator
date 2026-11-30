# GetStandard validator: ESLint, Prettier, html-validate, stylelint and Semgrep
# behind a small HTTP service. Pin the base image by digest before using this
# in a cluster, for example FROM node:22-bookworm-slim@sha256:<digest>.
FROM node:22-bookworm-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    NODE_ENV=production \
    STANDARDS_LISTEN=0.0.0.0:8080 \
    STANDARDS_RULES_DIR=/etc/kto-standards \
    PATH=/opt/checks/node_modules/.bin:/opt/semgrep/bin:$PATH

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/semgrep \
 && /opt/semgrep/bin/pip install semgrep==1.100.0

# The checks are resolved from /opt/checks: rule files in the profile folders
# may import the plugins installed here (see rules/frontend-react).
WORKDIR /opt/checks
COPY package.json /opt/checks/package.json
# Rule files import their plugins by name: Node resolves them by walking up
# from the rules folder, so /node_modules points at the pinned checks.
RUN npm install --omit=dev --ignore-scripts --no-audit --no-fund \
 && npm cache clean --force \
 && ln -s /opt/checks/node_modules /node_modules

WORKDIR /app
COPY validator.py /app/validator.py
# Example profile; mount your own profiles at /etc/kto-standards instead.
COPY rules/ /etc/kto-standards/

# Non-root. The only writable path the service needs is /tmp (mount an
# emptyDir); the root filesystem can be read-only. Give the pod no egress.
USER 65532:65532
EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=3s CMD ["python3", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2).status == 200 else 1)"]

ENTRYPOINT ["python3", "-I", "/app/validator.py"]
