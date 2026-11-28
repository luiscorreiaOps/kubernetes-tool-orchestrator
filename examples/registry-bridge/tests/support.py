"""Shared helpers for the unit tests: RS256 tokens, a JWKS document and a
small HTTP server whose answers each test sets."""

import base64
import hashlib
import json
import os
import secrets
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import ClassVar

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import bridge


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def probable_prime(bits):
    while True:
        candidate = secrets.randbits(bits) | (1 << (bits - 1)) | 1
        if all(pow(a, candidate - 1, candidate) == 1 for a in (2, 3, 5, 7, 11, 13, 17, 19, 23)):
            return candidate


def rsa_keypair(bits=1024):
    e = 65537
    while True:
        p, q = probable_prime(bits // 2), probable_prime(bits // 2)
        phi = (p - 1) * (q - 1)
        if p != q and phi % e:
            return p * q, e, pow(e, -1, phi)


def jwk(n, e, kid="k1"):
    return {"kty": "RSA", "kid": kid, "n": b64(n.to_bytes((n.bit_length() + 7) // 8, "big")), "e": b64(e.to_bytes(3, "big"))}


def sign(claims, n, d, header=None):
    header = b64(json.dumps(header or {"alg": "RS256", "kid": "k1"}).encode())
    payload = b64(json.dumps(claims).encode())
    size = (n.bit_length() + 7) // 8
    suffix = bridge.SHA256_DIGEST_INFO + hashlib.sha256(f"{header}.{payload}".encode()).digest()
    padded = b"\x00\x01" + b"\xff" * (size - 3 - len(suffix)) + b"\x00" + suffix
    signature = pow(int.from_bytes(padded, "big"), d, n).to_bytes(size, "big")
    return f"{header}.{payload}.{b64(signature)}"


def unsigned(header, claims):
    return f"{b64(json.dumps(header).encode())}.{b64(json.dumps(claims).encode())}.{b64(b'x')}"


class Scripted(BaseHTTPRequestHandler):
    """Answers GET with `routes[path] = (status, headers, body)`; records requests."""

    routes: ClassVar[dict] = {}
    seen: ClassVar[list] = []

    def log_message(self, *_args):
        pass

    def do_GET(self):
        type(self).seen.append((self.path, self.headers.get("Authorization")))
        status, headers, body = type(self).routes.get(self.path, (404, {}, b"{}"))
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def serve(handler):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def stop(server):
    server.shutdown()
    server.server_close()
