#!/usr/bin/env python3
"""GetStandard validator: runs a profile's deterministic checks on files.

KTO calls `POST /v1/validate` with `X-KTO-Standard-Token` and
`{"profile", "checks", "files": [{"path", "content"}]}`. The service writes the
files to a private temporary directory, runs each requested check with the
profile's rules from `STANDARDS_RULES_DIR/<profile>/`, and answers
`{"checks": [...], "violations": [{"file", "line", "column", "check", "rule",
"severity", "message"}]}`. It never runs the files, never reaches the network
on their behalf, and never returns their content.

| Check         | Files                                     | Rules file in the profile folder |
| ------------- | ----------------------------------------- | -------------------------------- |
| eslint        | .js .jsx .mjs .cjs .ts .tsx               | eslint.config.mjs                |
| prettier      | .js .jsx .ts .tsx .css .scss .less .html  | .prettierrc.json                 |
|               | .json .md .yaml .yml                      |                                  |
| html-validate | .html .htm                                | .htmlvalidate.json               |
| stylelint     | .css .scss .less                          | .stylelintrc.json                |
| semgrep       | every file                                | semgrep.yml                      |

A requested check whose rules file is missing is a configuration error
(HTTP 500): KTO then refuses the guarded call instead of letting unchecked
content through.

Python 3.12+ standard library only. Configuration (environment):

    STANDARDS_TOKEN_FILE      service token (32+ bytes), re-read on each request
    STANDARDS_RULES_DIR       profile folders (default /etc/kto-standards)
    STANDARDS_LISTEN          host:port (default 0.0.0.0:8080)
    STANDARDS_CHECK_SECONDS   timeout per check (default 30, 1..120)
    STANDARDS_MAX_INFLIGHT    concurrent validations (default 4, 1..32)
    STANDARDS_TLS_CERT_FILE   optional certificate (PEM) to serve HTTPS
    STANDARDS_TLS_KEY_FILE    its private key (PEM); set both or neither
"""

from __future__ import annotations

import hmac
import json
import os
import re
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

MAX_BODY_BYTES = 256 * 1024
MAX_FILES = 50
MAX_OUTPUT_BYTES = 4 * 1024 * 1024
MAX_MESSAGE_BYTES = 512
TOKEN_HEADER = "X-KTO-Standard-Token"
PROFILE_NAME = re.compile(r"^[a-z][a-z0-9-]{0,63}$")
FILE_PATH = re.compile(r"^[A-Za-z0-9._@+~-]+(/[A-Za-z0-9._@+~-]+)*$")

JS = {".js", ".jsx", ".mjs", ".cjs", ".ts", ".tsx"}
CSS = {".css", ".scss", ".less"}
HTML = {".html", ".htm"}
CHECKS = {
    "eslint": (JS, "eslint.config.mjs"),
    "prettier": (JS | CSS | HTML | {".json", ".md", ".yaml", ".yml"}, ".prettierrc.json"),
    "html-validate": (HTML, ".htmlvalidate.json"),
    "stylelint": (CSS, ".stylelintrc.json"),
    "semgrep": (None, "semgrep.yml"),
}


class Refused(Exception):
    """A request the service refuses; only the status and code leave."""

    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


@dataclass(frozen=True)
class Settings:
    token_file: str
    rules_dir: Path
    host: str
    port: int
    check_seconds: int
    max_inflight: int
    tls_cert: str = ""
    tls_key: str = ""

    @classmethod
    def from_env(cls, environ) -> Settings:
        token_file = environ.get("STANDARDS_TOKEN_FILE", "")
        if not token_file:
            raise ValueError("STANDARDS_TOKEN_FILE is required")
        tls_cert, tls_key = environ.get("STANDARDS_TLS_CERT_FILE", ""), environ.get("STANDARDS_TLS_KEY_FILE", "")
        if bool(tls_cert) != bool(tls_key):
            raise ValueError("set both STANDARDS_TLS_CERT_FILE and STANDARDS_TLS_KEY_FILE, or neither")
        host, _, port = environ.get("STANDARDS_LISTEN", "0.0.0.0:8080").rpartition(":")
        return cls(
            token_file=token_file,
            rules_dir=Path(environ.get("STANDARDS_RULES_DIR", "/etc/kto-standards")),
            host=host,
            port=bounded(port, 8080, 0, 65535, "STANDARDS_LISTEN port"),
            check_seconds=bounded(environ.get("STANDARDS_CHECK_SECONDS", ""), 30, 1, 120, "STANDARDS_CHECK_SECONDS"),
            max_inflight=bounded(environ.get("STANDARDS_MAX_INFLIGHT", ""), 4, 1, 32, "STANDARDS_MAX_INFLIGHT"),
            tls_cert=tls_cert,
            tls_key=tls_key,
        )


def bounded(raw: str, default: int, low: int, high: int, name: str) -> int:
    if raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be an integer") from None
    if not low <= value <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return value


def log(**fields) -> None:
    print(json.dumps(fields, sort_keys=True), file=sys.stderr, flush=True)


def clip(text) -> str:
    text = str(text or "")
    return text.encode()[:MAX_MESSAGE_BYTES].decode(errors="ignore")


def violation(path: str, check: str, rule, severity: str, message, line=0, column=0) -> dict:
    return {"file": path, "line": max(int(line or 0), 0), "column": max(int(column or 0), 0), "check": check,
            "rule": clip(rule)[:128], "severity": severity, "message": clip(message)}


# --------------------------------------------------------------------------
# Output parsers: tool output -> violations, with paths mapped back to the
# relative paths KTO sent. Unknown files in an output are ignored.
# --------------------------------------------------------------------------


def eslint_like(output: str, check: str, names: dict) -> list[dict]:
    """ESLint and html-validate JSON: [{filePath, messages: [...]}]; severity 2 is an error."""
    found = []
    for item in json.loads(output or "[]"):
        path = names.get(item.get("filePath"))
        for m in item.get("messages", []) if path else []:
            severity = "error" if m.get("severity") == 2 else "warning"
            found.append(violation(path, check, m.get("ruleId"), severity, m.get("message"), m.get("line"), m.get("column")))
    return found


def stylelint(output: str, names: dict) -> list[dict]:
    found = []
    for item in json.loads(output or "[]"):
        path = names.get(item.get("source"))
        for w in item.get("warnings", []) if path else []:
            severity = "error" if w.get("severity") == "error" else "warning"
            found.append(violation(path, "stylelint", w.get("rule"), severity, w.get("text"), w.get("line"), w.get("column")))
    return found


def semgrep(output: str, names: dict) -> list[dict]:
    found = []
    for r in json.loads(output or "{}").get("results", []):
        path = names.get(r.get("path"))
        if path:
            level = str(r.get("extra", {}).get("severity", "")).upper()
            severity = {"ERROR": "error", "WARNING": "warning"}.get(level, "info")
            start = r.get("start", {})
            # Semgrep prefixes the rule id with the rules file's folder.
            rule = str(r.get("check_id") or "").rsplit(".", 1)[-1]
            found.append(violation(path, "semgrep", rule, severity, r.get("extra", {}).get("message"), start.get("line"), start.get("col")))
    return found


def prettier(output: str, names: dict) -> list[dict]:
    """`prettier --list-different` prints the files that are not formatted."""
    found = []
    for line in output.splitlines():
        path = names.get(line.strip())
        if path:
            found.append(violation(path, "prettier", "format", "error", "not formatted with the profile's Prettier settings; format it"))
    return found


# --------------------------------------------------------------------------
# Running the checks.
# --------------------------------------------------------------------------


# Exit codes that mean "ran, maybe with findings" (stylelint uses 2 for findings).
OK_EXIT = {"stylelint": (0, 2)}
# Tools that write their report to stderr when they find problems (stylelint 16).
REPORT_ON_STDERR = {"stylelint"}


def run_command(argv: list[str], cwd: str, seconds: int) -> str:
    """Run one tool without a shell, with a minimal environment and a timeout."""
    env = {"PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"), "HOME": cwd, "NO_COLOR": "1", "SEMGREP_SEND_METRICS": "off"}
    done = subprocess.run(argv, cwd=cwd, env=env, capture_output=True, timeout=seconds, check=False)  # noqa: S603 (fixed argv)
    report = done.stdout
    if not report.strip() and argv[0] in REPORT_ON_STDERR:
        report = done.stderr
    if len(report) > MAX_OUTPUT_BYTES:
        raise Refused(502, "check_output_too_large")
    if done.returncode not in OK_EXIT.get(argv[0], (0, 1)):
        raise Refused(502, "check_failed")
    return report.decode(errors="replace")


def command(check: str, rules: Path, files: list[str]) -> list[str]:
    if check == "eslint":
        return ["eslint", "--format", "json", "--no-warn-ignored", "--config", str(rules), *files]
    if check == "prettier":
        return ["prettier", "--list-different", "--no-editorconfig", "--config", str(rules), *files]
    if check == "html-validate":
        return ["html-validate", "--formatter", "json", "--config", str(rules), *files]
    if check == "stylelint":
        return ["stylelint", "--formatter", "json", "--config", str(rules), *files]
    return ["semgrep", "scan", "--json", "--metrics=off", "--disable-version-check", "--config", str(rules), *files]


PARSERS = {
    "eslint": lambda out, names: eslint_like(out, "eslint", names),
    "html-validate": lambda out, names: eslint_like(out, "html-validate", names),
    "stylelint": stylelint,
    "semgrep": semgrep,
    "prettier": prettier,
}


class Validator:
    def __init__(self, settings: Settings, runner=run_command):
        self.settings = settings
        self.runner = runner

    def validate(self, request: dict) -> dict:
        profile, checks, files = parse(request)
        folder = self.settings.rules_dir / profile
        workdir = tempfile.mkdtemp(prefix="kto-standard-")
        try:
            names = write_files(workdir, files)
            violations = []
            for check in checks:
                violations += self.run_check(check, folder, workdir, names)
            return {"checks": checks, "violations": violations}
        finally:
            shutil.rmtree(workdir, ignore_errors=True)

    def run_check(self, check: str, folder: Path, workdir: str, names: dict) -> list[dict]:
        extensions, rules_file = CHECKS[check]
        rules = folder / rules_file
        if not rules.is_file():
            raise Refused(500, "rules_missing")
        relative = [n for n in names.values() if extensions is None or Path(n).suffix.lower() in extensions]
        if not relative:
            return []
        # Tools report absolute or relative paths; map both back.
        lookup = {**{str(Path(workdir) / n): n for n in relative}, **{n: n for n in relative}}
        output = self.runner(command(check, rules, relative), workdir, self.settings.check_seconds)
        try:
            return PARSERS[check](output, lookup)
        except (ValueError, AttributeError, TypeError):
            raise Refused(502, "check_output_invalid") from None


def parse(request) -> tuple[str, list[str], list[dict]]:
    if not isinstance(request, dict) or set(request) != {"profile", "checks", "files"}:
        raise Refused(400, "invalid_request")
    profile, checks, files = request["profile"], request["checks"], request["files"]
    if not isinstance(profile, str) or not PROFILE_NAME.match(profile):
        raise Refused(400, "invalid_profile")
    if not isinstance(checks, list) or not checks or any(c not in CHECKS for c in checks) or len(set(checks)) != len(checks):
        raise Refused(400, "invalid_checks")
    if not isinstance(files, list) or not 0 < len(files) <= MAX_FILES:
        raise Refused(400, "invalid_files")
    seen = set()
    for f in files:
        if not isinstance(f, dict) or set(f) != {"path", "content"} or not isinstance(f["content"], str):
            raise Refused(400, "invalid_files")
        path = f["path"]
        if not isinstance(path, str) or len(path) > 256 or not FILE_PATH.match(path) or ".." in path.split("/") or path in seen:
            raise Refused(400, "invalid_files")
        seen.add(path)
    return profile, checks, files


def write_files(workdir: str, files: list[dict]) -> dict:
    """Write the files under workdir (paths already validated) and return relative -> relative."""
    names = {}
    root = Path(workdir).resolve()
    for f in files:
        target = (root / f["path"]).resolve()
        if root not in target.parents:
            raise Refused(400, "invalid_files")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f["content"], encoding="utf-8")
        names[f["path"]] = f["path"]
    return names


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------


def read_token(path: str) -> bytes:
    with open(path, "rb") as f:
        token = f.read(4097).strip()
    if not 32 <= len(token) <= 4096:
        raise ValueError("invalid token file")
    return token


def handler_class(validator: Validator):
    slots = threading.BoundedSemaphore(validator.settings.max_inflight)

    class Handler(BaseHTTPRequestHandler):
        server_version = "kto-standards"
        sys_version = ""

        def log_message(self, *args):
            """Silenced: one JSON line per request is logged instead, without content."""

        def answer(self, status: int, payload: dict) -> None:
            body = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            self.answer(200 if self.path == "/healthz" else 404, {"status": "ok"} if self.path == "/healthz" else {"error": "not_found"})

        def do_POST(self):
            started, status, outcome = time.monotonic(), 200, "ok"
            if not slots.acquire(blocking=False):
                self.answer(429, {"error": "overloaded"})
                return
            try:
                payload = self.handle_validate()
            except Refused as e:
                status, outcome, payload = e.status, e.code, {"error": e.code}
            except subprocess.TimeoutExpired:
                status, outcome, payload = 504, "check_timeout", {"error": "check_timeout"}
            finally:
                slots.release()
            self.answer(status, payload)
            log(action="validate", status=status, outcome=outcome, duration_ms=int((time.monotonic() - started) * 1000))

        def handle_validate(self) -> dict:
            if self.path != "/v1/validate":
                raise Refused(404, "not_found")
            try:
                expected = read_token(validator.settings.token_file)
            except (OSError, ValueError):
                raise Refused(503, "unavailable") from None
            if not hmac.compare_digest(self.headers.get(TOKEN_HEADER, "").encode(), expected):
                raise Refused(401, "unauthorized")
            try:
                length = int(self.headers.get("Content-Length", ""))
            except ValueError:
                raise Refused(411, "length_required") from None
            if not 0 < length <= MAX_BODY_BYTES:
                raise Refused(413, "body_too_large")
            try:
                request = json.loads(self.rfile.read(length))
            except ValueError:  # includes UnicodeDecodeError
                raise Refused(400, "invalid_json") from None
            return validator.validate(request)

    return Handler


def tls_context(settings: Settings) -> ssl.SSLContext | None:
    """HTTPS when a certificate is configured (TLS 1.2 or newer)."""
    if not settings.tls_cert:
        return None
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(settings.tls_cert, settings.tls_key)
    return context


def main(environ=os.environ, serve=True) -> int:
    try:
        settings = Settings.from_env(environ)
        context = tls_context(settings)
    except (ValueError, OSError) as e:
        print(f"standards-validator: {e}", file=sys.stderr)
        return 2
    server = ThreadingHTTPServer((settings.host, settings.port), handler_class(Validator(settings)))
    if context is not None:
        server.socket = context.wrap_socket(server.socket, server_side=True)
    # Without a certificate the service speaks plain HTTP inside the cluster:
    # only the API reaches it (NetworkPolicy) and a mesh may add mTLS.
    log(action="start", port=server.server_address[1], tls=context is not None)
    if serve:  # pragma: no cover - the blocking loop runs only in the container
        # As PID 1 the default SIGTERM action does nothing: stop on it.
        signal.signal(signal.SIGTERM, lambda *_: threading.Thread(target=server.shutdown, daemon=True).start())
        server.serve_forever()  # NOSONAR HTTPS with STANDARDS_TLS_*; plain HTTP only in-cluster without a certificate (README)
    server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
