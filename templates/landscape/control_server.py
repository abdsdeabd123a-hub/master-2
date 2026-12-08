#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Strictly isolated Tailscale HTTP control server (listens on TS_IP:handoff_port with 4-factor verification)."""

from __future__ import annotations

import hmac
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
    vault_client=None,
    my_repo: str = "",
    bind_ip: str = "",
    port: int | None = None,
) -> _ThreadingHTTPServer:
    listen_ip = (bind_ip or os.environ.get("TS_IP", "") or "0.0.0.0").strip()
    listen_port = int(port or os.environ.get("HANDOFF_PORT", "35000"))
    local_repo = (my_repo or os.environ.get("GITHUB_REPOSITORY", "")).strip()

    class Handler(http.server.BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _reject_and_close(self) -> None:
            try:
                self.send_response(403)
                self.end_headers()
            except Exception:
                pass
            try:
                self.connection.close()
            except Exception:
                pass

        def _verify_4_factors(self, allow_self: bool = False) -> bool:
            if vault_client is None:
                return False
            cfg = vault_client.fetch_stream_config(bypass_cache=False) or {}
            expected_sid = str(cfg.get("stream_id") or "")
            expected_secret = str(cfg.get("handoff_secret") or "")
            peer_repo, peer_ip, _, _ = vault_client.get_pair_info(cfg, local_repo)

            hdr_sid = (self.headers.get("X-Stream-Id") or "").strip()
            hdr_peer = (self.headers.get("X-Peer-Repo") or "").strip()
            hdr_secret = (self.headers.get("X-Handoff-Secret") or "").strip()
            src_ip = self.client_address[0]

            if not (expected_sid and expected_secret):
                return False
            if hdr_sid != expected_sid:
                return False
            if not hmac.compare_digest(hdr_secret, expected_secret):
                return False

            # Allow same-node local readiness/quiesce check from listen_ip/127.0.0.1 when repo == local_repo
            if allow_self and src_ip in (listen_ip, "127.0.0.1") and hdr_peer == local_repo:
                return True

            # Strict 4-factor peer check: stream_id + peer_repo + handoff_secret + registered peer_ip
            if hdr_peer != peer_repo:
                return False
            if not peer_ip or src_ip != peer_ip:
                # Refresh once from vault in case peer just registered its IP
                cfg = vault_client.fetch_stream_config(bypass_cache=True) or {}
                peer_repo, peer_ip, _, _ = vault_client.get_pair_info(cfg, local_repo)
                if hdr_peer != peer_repo or not peer_ip or src_ip != peer_ip:
                    return False
            return True

        def do_GET(self) -> None:
            if not self._verify_4_factors(allow_self=True):
                self._reject_and_close()
                return
            if self.path == "/ready":
                ok, info = ready_fn()
                self._send_json(200 if ok else 503, info)
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            is_quiesce = self.path == "/quiesce"
            if not self._verify_4_factors(allow_self=is_quiesce):
                self._reject_and_close()
                return
            if self.path == "/activate":
                self._send_json(200, activate_fn())
                return
            if is_quiesce:
                self._send_json(200, {"quiescing": True})
                threading.Thread(target=quiesce_fn, daemon=True).start()
                return
            self._send_json(404, {"error": "not found"})

        def log_message(self, format: str, *args) -> None:
            return

    server = _ThreadingHTTPServer((listen_ip, listen_port), Handler)
    threading.Thread(
        target=server.serve_forever,
        name="control-http",
        daemon=True,
    ).start()
    return server
