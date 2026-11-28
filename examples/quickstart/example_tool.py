"""A minimal HTTP tool for the quickstart. Replace it with your own service.

Contract: the orchestrator sends POST {"name": <remote_name>, "arguments": {...}}
with verified context headers (X-Tenant-ID, X-Actor-ID, X-Agent-ID,
X-Session-ID, X-Tool-Invocation-ID). Return any JSON value. Your service still
authorizes its own records; the orchestrator does not replace that check.
"""
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_BODY = 64 << 10


class Tool(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        if self.path != "/execute" or length > MAX_BODY:
            self.send_error(404 if self.path != "/execute" else 413)
            return
        call = json.loads(self.rfile.read(length))
        if call.get("name") != "get_weather":
            self.send_error(404)
            return
        city = call["arguments"]["city"]
        body = json.dumps({"city": city, "condition": "sunny", "temperature_c": 24}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass  # never log tool payloads


# Bound to the loopback interface only, so example traffic never leaves this
# host. Serve production tools over TLS.
LOOPBACK_ADDRESS = ("127.0.0.1", 9090)


if __name__ == "__main__":
    ThreadingHTTPServer(LOOPBACK_ADDRESS, Tool).serve_forever()  # NOSONAR loopback-only quickstart; stdlib has no TLS material
