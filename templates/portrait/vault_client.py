#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Strictly isolated GitHub Contents API client for a single stream pair (streams/<STREAM_ID>.json)."""

from __future__ import annotations

import base64
import json
import os
import secrets
import sys
import threading
from typing import Optional

import requests


class VaultStreamClient:
    """Reads and updates ONLY `streams/<STREAM_ID>.json` in `relay-vault`."""

    def __init__(
        self,
        gh_pat: Optional[str] = None,
        vault_repo: Optional[str] = None,
        stream_id: Optional[str] = None,
    ):
        self.gh_pat = (gh_pat or os.environ.get("GH_PAT", "")).strip()
        self.vault_repo = (vault_repo or os.environ.get("VAULT_REPO", "")).strip()
        self.stream_id = (stream_id or os.environ.get("STREAM_ID", "")).strip()
        self._lock = threading.Lock()
        self._etag: Optional[str] = None
        self._cached: Optional[dict] = None
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }
        )
        if self.gh_pat:
            self._session.headers["Authorization"] = f"Bearer {self.gh_pat}"

    def _file_url(self) -> str:
        if not (self.gh_pat and self.vault_repo and self.stream_id):
            raise RuntimeError("Missing GH_PAT, VAULT_REPO, or STREAM_ID")
        return (
            f"https://api.github.com/repos/{self.vault_repo}"
            f"/contents/streams/{self.stream_id}.json"
        )

    def fetch_stream_config(self, timeout: float = 10.0, bypass_cache: bool = False) -> Optional[dict]:
        """Fetch ONLY `streams/<STREAM_ID>.json`; returns cached copy on 304."""
        url = self._file_url()
        with self._lock:
            headers = {}
            if self._etag and not bypass_cache:
                headers["If-None-Match"] = self._etag

            resp = self._session.get(url, headers=headers, timeout=timeout)
            if resp.status_code == 304 and self._cached is not None:
                return dict(self._cached)
            if resp.status_code == 404:
                return None
            resp.raise_for_status()

            payload = resp.json()
            raw = base64.b64decode(payload.get("content", "")).decode("utf-8")
            data = json.loads(raw)
            if resp.headers.get("ETag"):
                self._etag = resp.headers["ETag"]
            self._cached = data
            return dict(data)

    def register_node_network(self, my_repo: str, ts_ip: str, ts_host: str) -> dict:
        """Atomically record this node's Tailscale IP & hostname into streams/<STREAM_ID>.json."""
        url = self._file_url()
        with self._lock:
            for attempt in range(3):
                resp = self._session.get(url, timeout=15)
                resp.raise_for_status()
                payload = resp.json()
                sha = payload["sha"]
                data = json.loads(base64.b64decode(payload["content"]).decode("utf-8"))

                if my_repo == data.get("repo_1"):
                    data["node_1_ip"] = ts_ip
                    data["node_1_host"] = ts_host
                elif my_repo == data.get("repo_2"):
                    data["node_2_ip"] = ts_ip
                    data["node_2_host"] = ts_host
                else:
                    raise RuntimeError(f"Repository {my_repo} does not belong to stream {self.stream_id}")

                encoded = base64.b64encode(
                    (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
                ).decode("ascii")
                put = self._session.put(
                    url,
                    json={
                        "message": f"Register {my_repo} Tailscale IP [skip ci]",
                        "content": encoded,
                        "sha": sha,
                    },
                    timeout=15,
                )
                if put.status_code in (409, 422) and attempt < 2:
                    continue
                put.raise_for_status()
                self._cached = data
                self._etag = None
                return dict(data)
            raise RuntimeError("Failed to register node network after 3 attempts")

    def prepare_handoff(self, my_repo: str) -> dict:
        """Clear peer's stale IP and rotate handoff_nonce before dispatching the peer."""
        url = self._file_url()
        nonce = secrets.token_hex(8)
        with self._lock:
            for attempt in range(3):
                resp = self._session.get(url, timeout=15)
                resp.raise_for_status()
                payload = resp.json()
                sha = payload["sha"]
                data = json.loads(base64.b64decode(payload["content"]).decode("utf-8"))

                if my_repo == data.get("repo_1"):
                    data["node_2_ip"] = ""
                    data["node_2_host"] = ""
                elif my_repo == data.get("repo_2"):
                    data["node_1_ip"] = ""
                    data["node_1_host"] = ""
                else:
                    raise RuntimeError(f"Repository {my_repo} does not belong to stream {self.stream_id}")
                data["handoff_nonce"] = nonce

                encoded = base64.b64encode(
                    (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
                ).decode("ascii")
                put = self._session.put(
                    url,
                    json={
                        "message": f"Prepare handoff from {my_repo} [skip ci]",
                        "content": encoded,
                        "sha": sha,
                    },
                    timeout=15,
                )
                if put.status_code in (409, 422) and attempt < 2:
                    continue
                put.raise_for_status()
                self._cached = data
                self._etag = None
                return dict(data)
            raise RuntimeError("Failed to prepare handoff after 3 attempts")

    @staticmethod
    def get_pair_info(cfg: dict, my_repo: str) -> tuple[str, str, int, str]:
        """Returns (peer_repo, peer_ip, handoff_port, handoff_secret)."""
        if my_repo == cfg.get("repo_1"):
            peer_repo = str(cfg.get("repo_2", ""))
            peer_ip = str(cfg.get("node_2_ip", ""))
        elif my_repo == cfg.get("repo_2"):
            peer_repo = str(cfg.get("repo_1", ""))
            peer_ip = str(cfg.get("node_1_ip", ""))
        else:
            raise RuntimeError(f"Repository {my_repo} is not part of this stream pair")
        handoff_port = int(cfg.get("handoff_port") or 35000)
        handoff_secret = str(cfg.get("handoff_secret") or "")
        return peer_repo, peer_ip, handoff_port, handoff_secret

    def list_pool_streams(self, pool_id: str, timeout: float = 15.0) -> list[dict]:
        """List all stream configs in relay-vault/streams/ assigned to pool_id."""
        url = f"https://api.github.com/repos/{self.vault_repo}/contents/streams"
        resp = self._session.get(url, timeout=timeout)
        if resp.status_code == 404:
            return []
        resp.raise_for_status()
        entries = resp.json()
        if not isinstance(entries, list):
            return []
        result: list[dict] = []
        for item in entries:
            name = item.get("name", "")
            if not name.endswith(".json") or name == f"{pool_id}.json":
                continue
            r = self._session.get(f"{url}/{name}", timeout=timeout)
            if r.status_code != 200:
                continue
            try:
                raw = base64.b64decode(r.json().get("content", "")).decode("utf-8")
                data = json.loads(raw)
                if not data.get("is_pool") and data.get("pool_id") == pool_id:
                    result.append(data)
            except Exception:
                continue
        return result


def _cli() -> None:
    if len(sys.argv) < 2:
        return
    cmd = sys.argv[1]
    client = VaultStreamClient()
    my_repo = os.environ.get("GITHUB_REPOSITORY", "").strip()
    if cmd == "--register":
        ts_ip = os.environ.get("TS_IP", "").strip()
        ts_host = os.environ.get("TS_HOST", "").strip()
        cfg = client.register_node_network(my_repo, ts_ip, ts_host)
        peer_repo, peer_ip, port, secret = client.get_pair_info(cfg, my_repo)
        print(json.dumps({
            "stream_id": client.stream_id,
            "peer_repo": peer_repo,
            "peer_ip": peer_ip,
            "handoff_port": port,
            "handoff_secret": secret,
        }))
    elif cmd == "--prepare-handoff":
        cfg = client.prepare_handoff(my_repo)
        peer_repo, peer_ip, port, _ = client.get_pair_info(cfg, my_repo)
        print(json.dumps({
            "stream_id": client.stream_id,
            "peer_repo": peer_repo,
            "peer_ip": peer_ip,
            "handoff_port": port,
            "handoff_nonce": cfg.get("handoff_nonce", ""),
        }))
    elif cmd == "--peer-info":
        cfg = client.fetch_stream_config(bypass_cache=True) or {}
        peer_repo, peer_ip, port, secret = client.get_pair_info(cfg, my_repo)
        print(json.dumps({
            "stream_id": client.stream_id,
            "peer_repo": peer_repo,
            "peer_ip": peer_ip,
            "handoff_port": port,
            "handoff_secret": secret,
        }))


if __name__ == "__main__":
    _cli()
