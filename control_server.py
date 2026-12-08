#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""HTTP control server (port 9001) for master-1 <-> master-2 Tailscale handoff."""

from __future__ import annotations

import http.server
import json
import os
import socketserver
import threading
from typing import Callable


class _ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_control_server(
    ready_fn: Callable[[], tuple[bool, dict]],
    activate_fn: Callable[[], dict],
    quiesce_fn: Callable[[], None],
    port: int | None = None,
) -> _ThreadingHTTPServer:
    listen_port = port or int(os.environ.get("CONTROL_PORT", "9001"))

    class Handler(http.server.BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            if self.path == "/ready":
                ok, info = ready_fn()
                self._send_json(200 if ok else 503, info)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            if self.path == "/activate":
                self._send_json(200, activate_fn())
                return
            if self.path == "/quiesce":
                self._send_json(200, {"quiescing": True})
                threading.Thread(target=quiesce_fn, daemon=True).start()
                return
            self._send_json(404, {"error": "not found"})

        def log_message(self, format: str, *args) -> None:
            return

    server = _ThreadingHTTPServer(("0.0.0.0", listen_port), Handler)
    threading.Thread(target=server.serve_forever, name="master-ctrl", daemon=True).start()
    return server
