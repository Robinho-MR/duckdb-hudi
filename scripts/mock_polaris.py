#!/usr/bin/env python3
"""Minimal mock of the Polaris REST API (config, namespaces, generic tables, OAuth2 token) for testing.

usage: mock_polaris.py <port> <table-root> [namespace]
Every directory below <table-root> that contains .hoodie is exposed as a generic table of format hudi.
"""
import base64, json, os, sys, urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

port, root = int(sys.argv[1]), os.path.abspath(sys.argv[2])
NS = sys.argv[3] if len(sys.argv) > 3 else "ns1"
WAREHOUSE, CLIENT, SECRET, TOKEN = "wh", "client", "secret", "mock-token"
tables = sorted(d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d, ".hoodie")))

class H(BaseHTTPRequestHandler):
    def send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data))); self.end_headers(); self.wfile.write(data)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0)); form = urllib.parse.parse_qs(self.rfile.read(n).decode())
        if self.path.endswith("/oauth/tokens"):
            auth = self.headers.get("Authorization", "")
            if auth != "Basic " + base64.b64encode(f"{CLIENT}:{SECRET}".encode()).decode() or form.get("grant_type") != ["client_credentials"]:
                return self.send(401, {"error": "invalid_client"})
            return self.send(200, {"access_token": TOKEN, "token_type": "bearer", "expires_in": 3600})
        self.send(404, {"error": "not found"})

    def do_GET(self):
        url = urllib.parse.urlparse(self.path); path = urllib.parse.unquote(url.path)
        if self.headers.get("Authorization") != "Bearer " + TOKEN:
            return self.send(401, {"error": {"message": "unauthorized", "code": 401}})
        if path == "/api/catalog/v1/config":
            return self.send(200, {"overrides": {"prefix": WAREHOUSE}, "defaults": {}})
        base = f"/api/catalog/v1/{WAREHOUSE}"
        if path == base + "/namespaces":
            return self.send(200, {"namespaces": [[NS]]})
        gt = f"/api/catalog/polaris/v1/{WAREHOUSE}/namespaces/{NS}/generic-tables"
        if path == gt:
            return self.send(200, {"identifiers": [{"namespace": [NS], "name": t} for t in tables]})
        if path.startswith(gt + "/") and path[len(gt) + 1:] in tables:
            t = path[len(gt) + 1:]
            return self.send(200, {"table": {"name": t, "format": "hudi", "base-location": os.path.join(root, t), "properties": {}}})
        self.send(404, {"error": {"message": "not found: " + path, "code": 404}})

    def log_message(self, *a): pass

HTTPServer(("127.0.0.1", port), H).serve_forever()
