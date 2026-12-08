#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GitHub Contents API client for managing relay-vault config, bot_state, and streams."""

from __future__ import annotations

import base64
import json
import threading
from typing import Optional

import requests


class MasterVaultClient:
    def __init__(self, gh_pat: str, vault_repo: str):
        self.gh_pat = gh_pat.strip()
        self.vault_repo = vault_repo.strip()
        self._lock = threading.Lock()
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Bearer {self.gh_pat}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }
        )

    def _contents_url(self, path: str) -> str:
        clean = path.lstrip("/")
        return f"https://api.github.com/repos/{self.vault_repo}/contents/{clean}"

    def read_json(self, path: str) -> tuple[Optional[dict], Optional[str]]:
        """Returns (parsed_json, sha) or (None, None) if 404."""
        with self._lock:
            resp = self._session.get(self._contents_url(path), timeout=15)
            if resp.status_code == 404:
                return None, None
            resp.raise_for_status()
            payload = resp.json()
            raw = base64.b64decode(payload.get("content", "")).decode("utf-8")
            return json.loads(raw), payload.get("sha")

    def write_json(self, path: str, data: dict, message: str, sha: Optional[str] = None) -> str:
        """Creates or updates a JSON file in relay-vault with 409/422 SHA conflict retry."""
        encoded = base64.b64encode(
            (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        ).decode("ascii")
        with self._lock:
            cur_sha = sha
            for attempt in range(3):
                if cur_sha is None:
                    chk = self._session.get(self._contents_url(path), timeout=15)
                    if chk.status_code == 200:
                        cur_sha = chk.json().get("sha")
                body: dict = {"message": message, "content": encoded}
                if cur_sha:
                    body["sha"] = cur_sha
                resp = self._session.put(self._contents_url(path), json=body, timeout=15)
                if resp.status_code in (409, 422) and attempt < 2:
                    cur_sha = None
                    continue
                resp.raise_for_status()
                return resp.json()["content"]["sha"]
            raise RuntimeError(f"Failed to write {path} after 3 attempts")

    def delete_file(self, path: str, message: str) -> bool:
        """Deletes a file in relay-vault with 409/422 SHA conflict retry."""
        with self._lock:
            for attempt in range(3):
                chk = self._session.get(self._contents_url(path), timeout=15)
                if chk.status_code == 404:
                    return False
                chk.raise_for_status()
                sha = chk.json()["sha"]
                resp = self._session.delete(
                    self._contents_url(path),
                    json={"message": message, "sha": sha},
                    timeout=15,
                )
                if resp.status_code in (409, 422) and attempt < 2:
                    continue
                resp.raise_for_status()
                return True
            raise RuntimeError(f"Failed to delete {path} after 3 attempts")

    def get_settings(self) -> dict:
        data, _ = self.read_json("config/settings.json")
        if not data:
            raise RuntimeError("config/settings.json not found in relay-vault")
        return data

    def get_bot_state(self) -> tuple[dict, Optional[str]]:
        data, sha = self.read_json("config/bot_state.json")
        if not data:
            return {"last_update_id": 0, "active_master": "master-1", "started_at": 0, "handoff_at": 0}, sha
        return data, sha

    def save_bot_state(self, state: dict, sha: Optional[str] = None) -> str:
        return self.write_json("config/bot_state.json", state, "Update bot_state.json [skip ci]", sha=sha)

    def list_streams(self) -> list[dict]:
        with self._lock:
            resp = self._session.get(self._contents_url("streams"), timeout=15)
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            entries = resp.json()
        streams: list[dict] = []
        if not isinstance(entries, list):
            return streams
        for item in entries:
            name = item.get("name", "")
            if name.endswith(".json"):
                data, _ = self.read_json(f"streams/{name}")
                if data:
                    streams.append(data)
        streams.sort(key=lambda s: s.get("stream_slug", ""))
        return streams

    def get_stream(self, slug: str) -> Optional[dict]:
        data, _ = self.read_json(f"streams/{slug}.json")
        return data

    def save_stream(self, slug: str, data: dict) -> str:
        return self.write_json(f"streams/{slug}.json", data, f"Update stream {slug} [skip ci]")

    def delete_stream(self, slug: str) -> bool:
        return self.delete_file(f"streams/{slug}.json", f"Delete stream {slug} [skip ci]")
