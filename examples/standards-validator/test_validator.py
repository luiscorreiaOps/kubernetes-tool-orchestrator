"""Tests for the GetStandard validator (no real linters; a scripted runner)."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import subprocess
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

import validator as v

TOKEN = "t" * 40


class Env:
    def __init__(self, test: unittest.TestCase, checks=("eslint", "prettier", "html-validate", "stylelint", "semgrep")):
        directory = tempfile.TemporaryDirectory()
        test.addCleanup(directory.cleanup)
        self.dir = Path(directory.name)
        self.token = self.dir / "token"
        self.token.write_text(TOKEN)
        rules = self.dir / "rules" / "web"
        rules.mkdir(parents=True)
        for check in checks:
            (rules / v.CHECKS[check][1]).write_text("{}")
        self.settings = v.Settings.from_env({"STANDARDS_TOKEN_FILE": str(self.token), "STANDARDS_RULES_DIR": str(self.dir / "rules"), "STANDARDS_LISTEN": "127.0.0.1:0"})


class Runner:
    """Scripted tool outputs, keyed by the tool name (argv[0])."""

    def __init__(self, outputs=None):
        self.outputs = outputs or {}
        self.calls = []

    def __call__(self, argv, cwd, seconds):
        self.calls.append((argv, cwd, seconds, {p.name: p.read_text() for p in Path(cwd).rglob("*") if p.is_file()}))
        result = self.outputs.get(argv[0], "")
        if isinstance(result, Exception):
            raise result
        return result(cwd) if callable(result) else result


FILES = [
    {"path": "src/App.tsx", "content": "var a = 1;"},
    {"path": "src/app.css", "content": "a { color: red !important; }"},
    {"path": "public/index.html", "content": "<div style='x'></div>"},
    {"path": "README.md", "content": "# x"},
]


def request(checks=("eslint", "prettier", "html-validate", "stylelint", "semgrep"), files=None):
    return {"profile": "web", "checks": list(checks), "files": files or FILES}


class ValidatorTest(unittest.TestCase):
    def test_runs_each_check_on_its_files_and_maps_findings(self):
        env = Env(self)
        outputs = {
            "eslint": lambda cwd: json.dumps([{"filePath": f"{cwd}/src/App.tsx", "messages": [
                {"ruleId": "no-var", "severity": 2, "message": "Unexpected var", "line": 1, "column": 1},
                {"ruleId": "prefer-const", "severity": 1, "message": "Use const", "line": 1, "column": 5}]},
                {"filePath": "/elsewhere/x.js", "messages": [{"ruleId": "x", "severity": 2, "message": "ignored"}]}]),
            "prettier": "src/App.tsx\nunknown.js\n",
            "html-validate": lambda cwd: json.dumps([{"filePath": f"{cwd}/public/index.html", "messages": [{"ruleId": "no-inline-style", "severity": 2, "message": "Inline style", "line": 1, "column": 6}]}]),
            "stylelint": lambda cwd: json.dumps([{"source": f"{cwd}/src/app.css", "warnings": [
                {"rule": "declaration-no-important", "severity": "error", "text": "Unexpected !important", "line": 1, "column": 16},
                {"rule": "color-named", "severity": "warning", "text": "named color", "line": 1, "column": 12}]}]),
            "semgrep": json.dumps({"results": [
                {"path": "src/App.tsx", "check_id": "etc.kto-standards.web.use-design-system-button", "start": {"line": 1, "col": 2}, "extra": {"severity": "ERROR", "message": "Use <Button>"}},
                {"path": "src/App.tsx", "check_id": "w", "start": {}, "extra": {"severity": "WARNING", "message": "m" * 900}},
                {"path": "src/App.tsx", "check_id": "i", "extra": {"severity": "INFO"}},
                {"path": "other.js", "check_id": "x", "extra": {}}]}),
        }
        runner = Runner(outputs)
        out = v.Validator(env.settings, runner).validate(request())
        found = [(x["check"], x["file"], x["rule"], x["severity"]) for x in out["violations"]]
        self.assertEqual(found, [
            ("eslint", "src/App.tsx", "no-var", "error"), ("eslint", "src/App.tsx", "prefer-const", "warning"),
            ("prettier", "src/App.tsx", "format", "error"),
            ("html-validate", "public/index.html", "no-inline-style", "error"),
            ("stylelint", "src/app.css", "declaration-no-important", "error"), ("stylelint", "src/app.css", "color-named", "warning"),
            ("semgrep", "src/App.tsx", "use-design-system-button", "error"), ("semgrep", "src/App.tsx", "w", "warning"), ("semgrep", "src/App.tsx", "i", "info"),
        ])
        self.assertEqual(len(out["violations"][7]["message"]), v.MAX_MESSAGE_BYTES)
        self.assertEqual(out["checks"], list(request()["checks"]))
        by_tool = {argv[0]: argv for argv, *_ in runner.calls}
        self.assertEqual(by_tool["eslint"][-1:], ["src/App.tsx"])
        self.assertEqual(by_tool["stylelint"][-1:], ["src/app.css"])
        self.assertEqual(by_tool["html-validate"][-1:], ["public/index.html"])
        self.assertEqual(sorted(by_tool["prettier"][5:]), ["README.md", "public/index.html", "src/App.tsx", "src/app.css"])
        self.assertEqual(len(by_tool["semgrep"]) - 7, 4)
        # The files were written for the tools and removed afterwards.
        argv, cwd, seconds, written = runner.calls[0]
        self.assertEqual((written["App.tsx"], seconds), ("var a = 1;", 30))
        self.assertFalse(os.path.exists(cwd))

    def test_check_without_matching_files_is_skipped(self):
        env = Env(self)
        runner = Runner()
        out = v.Validator(env.settings, runner).validate(request(("stylelint",), [{"path": "a.ts", "content": "x"}]))
        self.assertEqual((out["violations"], runner.calls), ([], []))

    def test_missing_rules_fail_closed(self):
        env = Env(self, checks=("eslint",))
        validator, body = v.Validator(env.settings, Runner()), request(("stylelint",))
        with self.assertRaises(v.Refused) as raised:
            validator.validate(body)
        self.assertEqual((raised.exception.status, raised.exception.code), (500, "rules_missing"))

    def test_invalid_tool_output(self):
        env = Env(self)
        for output in ("{", "[1]", json.dumps({"results": "x"})):
            checks = ("semgrep",) if "results" in output else ("eslint",)
            validator, body = v.Validator(env.settings, Runner({"eslint": output, "semgrep": output})), request(checks)
            with self.subTest(output=output), self.assertRaises(v.Refused) as raised:
                validator.validate(body)
            self.assertEqual(raised.exception.code, "check_output_invalid")

    def test_request_validation(self):
        env = Env(self)
        validator = v.Validator(env.settings, Runner())
        for bad in (
            [], {"profile": "web"}, {**request(), "extra": 1},
            {**request(), "profile": "../web"}, {**request(), "checks": []}, {**request(), "checks": ["tsc"]},
            {**request(), "checks": ["eslint", "eslint"]}, {**request(), "files": []},
            {**request(), "files": [{"path": "a.js"}]}, {**request(), "files": [{"path": "a.js", "content": 1}]},
            {**request(), "files": [{"path": "../a.js", "content": ""}]}, {**request(), "files": [{"path": "/a.js", "content": ""}]},
            {**request(), "files": [{"path": "a.js", "content": ""}, {"path": "a.js", "content": ""}]},
            {**request(), "files": [{"path": "a" * 257, "content": ""}]}, {**request(), "files": ["x"]},
            {**request(), "files": [{"path": "a.js", "content": ""}] * (v.MAX_FILES + 1)},
        ):
            with self.subTest(bad=str(bad)[:60]), self.assertRaises(v.Refused) as raised:
                validator.validate(bad)
            self.assertEqual(raised.exception.status, 400)

    def test_write_files_stays_inside(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(v.Refused):
                v.write_files(directory, [{"path": "..", "content": ""}])

    def test_run_command(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(v.run_command(["sh", "-c", "printf ok"], directory, 5), "ok")
            self.assertEqual(v.run_command(["sh", "-c", "printf found; exit 1"], directory, 5), "found")
            with self.assertRaises(v.Refused) as raised:
                v.run_command(["sh", "-c", "exit 2"], directory, 5)
            self.assertEqual(raised.exception.code, "check_failed")
            with mock.patch.object(v, "OK_EXIT", {"sh": (0, 2)}):
                self.assertEqual(v.run_command(["sh", "-c", "printf lint; exit 2"], directory, 5), "lint")
            # stylelint 16 reports problems on stderr; other tools' stderr is ignored.
            with mock.patch.object(v, "OK_EXIT", {"sh": (0, 2)}), mock.patch.object(v, "REPORT_ON_STDERR", {"sh"}):
                self.assertEqual(v.run_command(["sh", "-c", "printf report >&2; exit 2"], directory, 5), "report")
                self.assertEqual(v.run_command(["sh", "-c", "printf out; printf err >&2"], directory, 5), "out")
            self.assertEqual(v.run_command(["sh", "-c", "printf noise >&2"], directory, 5), "")
            with mock.patch.object(v, "MAX_OUTPUT_BYTES", 2), self.assertRaises(v.Refused) as raised:
                v.run_command(["sh", "-c", "printf abc"], directory, 5)
            self.assertEqual(raised.exception.code, "check_output_too_large")
            with self.assertRaises(subprocess.TimeoutExpired):
                v.run_command(["sleep", "5"], directory, 1)
            # Only a minimal environment reaches the tools.
            with mock.patch.dict(os.environ, {"AWS_SECRET_ACCESS_KEY": "leak"}):
                self.assertNotIn("leak", v.run_command(["sh", "-c", "env"], directory, 5))

    def test_commands(self):
        rules = Path("/r/x")
        for check in v.CHECKS:
            argv = v.command(check, rules, ["a"])
            self.assertIn("/r/x", argv)
            self.assertEqual(argv[-1], "a")

    def test_settings(self):
        self.assertEqual(v.Settings.from_env({"STANDARDS_TOKEN_FILE": "/t"}).port, 8080)
        for bad in ({}, {"STANDARDS_TOKEN_FILE": "/t", "STANDARDS_CHECK_SECONDS": "x"}, {"STANDARDS_TOKEN_FILE": "/t", "STANDARDS_MAX_INFLIGHT": "99"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                v.Settings.from_env(bad)

    def test_main(self):
        env = Env(self)
        base = {"STANDARDS_TOKEN_FILE": str(env.token), "STANDARDS_LISTEN": "127.0.0.1:0"}
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(v.main({}), 2)
            self.assertEqual(v.main(base, serve=False), 0)
            self.assertEqual(v.main({**base, "STANDARDS_TLS_CERT_FILE": "/c"}), 2)
            self.assertEqual(v.main({**base, "STANDARDS_TLS_CERT_FILE": "/missing", "STANDARDS_TLS_KEY_FILE": "/missing"}), 2)

    def test_tls(self):
        env = Env(self)
        cert, key = env.dir / "cert.pem", env.dir / "key.pem"
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=127.0.0.1",
                        "-addext", "subjectAltName=IP:127.0.0.1", "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True)
        settings = v.Settings.from_env({"STANDARDS_TOKEN_FILE": str(env.token), "STANDARDS_TLS_CERT_FILE": str(cert), "STANDARDS_TLS_KEY_FILE": str(key)})
        context = v.tls_context(settings)
        self.assertEqual(context.minimum_version, v.ssl.TLSVersion.TLSv1_2)
        self.assertIsNone(v.tls_context(env.settings))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(v.main({"STANDARDS_TOKEN_FILE": str(env.token), "STANDARDS_LISTEN": "127.0.0.1:0", "STANDARDS_TLS_CERT_FILE": str(cert), "STANDARDS_TLS_KEY_FILE": str(key)}, serve=False), 0)


class HTTPTest(unittest.TestCase):
    def setUp(self):
        self.env = Env(self)
        self.runner = Runner({"eslint": "[]"})
        self.serve(v.Validator(self.env.settings, self.runner))

    def serve(self, validator):
        server = ThreadingHTTPServer(("127.0.0.1", 0), v.handler_class(validator))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.port = server.server_address[1]

    def post(self, body, token=TOKEN, path="/v1/validate", raw=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(connection.close)
        h = {v.TOKEN_HEADER: token, **(headers or {})}
        connection.request("POST", path, body=raw if raw is not None else json.dumps(body).encode(), headers=h)
        response = connection.getresponse()
        return response.status, json.loads(response.read())

    def test_validate(self):
        with contextlib.redirect_stderr(io.StringIO()) as logged:
            status, out = self.post(request(("eslint",)))
        self.assertEqual((status, out), (200, {"checks": ["eslint"], "violations": []}))
        self.assertNotIn("var a", logged.getvalue())

    def test_refusals(self):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self.post(request(), token="wrong"), (401, {"error": "unauthorized"}))
            self.assertEqual(self.post(request(), path="/other"), (404, {"error": "not_found"}))
            self.assertEqual(self.post(None, raw=b"{"), (400, {"error": "invalid_json"}))
            self.assertEqual(self.post(None, raw=b"x" * (v.MAX_BODY_BYTES + 1)), (413, {"error": "body_too_large"}))
            self.assertEqual(self.post({"profile": "web"}), (400, {"error": "invalid_request"}))
            self.env.token.write_text("short")
            self.assertEqual(self.post(request()), (503, {"error": "unavailable"}))
            os.remove(self.env.token)
            self.assertEqual(self.post(request()), (503, {"error": "unavailable"}))

    def test_length_required_and_health(self):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(connection.close)
        connection.putrequest("POST", "/v1/validate")
        connection.putheader(v.TOKEN_HEADER, TOKEN)
        connection.putheader("Content-Length", "x")
        connection.endheaders()
        with contextlib.redirect_stderr(io.StringIO()):
            response = connection.getresponse()
        self.assertEqual((response.status, json.loads(response.read())), (411, {"error": "length_required"}))
        for path, status in (("/healthz", 200), ("/other", 404)):
            c = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            self.addCleanup(c.close)
            c.request("GET", path)
            self.assertEqual(c.getresponse().status, status)

    def test_timeout_and_overload(self):
        self.serve(v.Validator(self.env.settings, Runner({"eslint": subprocess.TimeoutExpired("eslint", 1)})))
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self.post(request(("eslint",))), (504, {"error": "check_timeout"}))
        settings = v.Settings.from_env({"STANDARDS_TOKEN_FILE": str(self.env.token), "STANDARDS_MAX_INFLIGHT": "1"})
        validator = v.Validator(settings, Runner())
        with mock.patch.object(v.threading, "BoundedSemaphore", return_value=mock.Mock(acquire=mock.Mock(return_value=False))):
            self.serve(validator)
        self.assertEqual(self.post(request()), (429, {"error": "overloaded"}))


if __name__ == "__main__":
    unittest.main()
