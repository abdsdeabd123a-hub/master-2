#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GitHub REST API automation: repo creation, PyNaCl secret sealing, template upload, Actions control."""

from __future__ import annotations

import base64
import os
import time
from typing import Optional

from nacl import encoding, public
import requests


def _encrypt_secret(public_key_b64: str, secret_value: str) -> str:
    pk = public.PublicKey(public_key_b64.encode("utf-8"), encoding.Base64Encoder())
    sealed_box = public.SealedBox(pk)
    encrypted = sealed_box.encrypt(secret_value.encode("utf-8"))
    return base64.b64encode(encrypted).decode("utf-8")


class GitHubAutomation:
    RETRY_DELAYS = (2, 4, 8, 15)
    TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}

    def __init__(self, gh_pat: str):
        self.gh_pat = gh_pat.strip()
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Authorization": f"Bearer {self.gh_pat}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            }
        )

    @staticmethod
    def _raise_for_status(resp: requests.Response) -> None:
        if resp.status_code < 400:
            return
        gh_msg = ""
        try:
            payload = resp.json()
            if isinstance(payload, dict):
                gh_msg = str(payload.get("message") or "").strip()
                errs = payload.get("errors")
                if errs:
                    gh_msg = f"{gh_msg} | errors={errs}" if gh_msg else f"errors={errs}"
        except Exception:
            gh_msg = (resp.text or "").strip()[:300]
        try:
            resp.raise_for_status()
        except requests.exceptions.HTTPError as exc:
            detail = f"{exc} — GitHub: {gh_msg}" if gh_msg else str(exc)
            raise requests.exceptions.HTTPError(detail, response=resp) from exc

    def _request(self, method: str, url: str, **kwargs) -> requests.Response:
        """Execute a GitHub API request with exponential backoff on transient errors."""
        last_exc: Optional[Exception] = None
        for attempt in range(len(self.RETRY_DELAYS) + 1):
            try:
                resp = self.session.request(method, url, **kwargs)
            except requests.exceptions.RequestException as exc:
                last_exc = exc
                if attempt < len(self.RETRY_DELAYS):
                    time.sleep(self.RETRY_DELAYS[attempt])
                    continue
                raise

            if resp.status_code in self.TRANSIENT_STATUS_CODES and attempt < len(self.RETRY_DELAYS):
                time.sleep(self.RETRY_DELAYS[attempt])
                continue
            return resp

        if last_exc is not None:
            raise last_exc
        raise RuntimeError(f"GitHub API request failed: {method} {url}")

    def get_owner(self) -> str:
        resp = self._request("GET", "https://api.github.com/user", timeout=15)
        self._raise_for_status(resp)
        return resp.json()["login"]

    def repo_exists(self, full_name: str) -> bool:
        resp = self._request("GET", f"https://api.github.com/repos/{full_name}", timeout=15)
        return resp.status_code == 200

    def create_repo(self, name: str, description: str = "", private: bool = False) -> dict:
        resp = self._request(
            "POST",
            "https://api.github.com/user/repos",
            json={
                "name": name,
                "description": description or f"TikTok -> YouTube 24/7 Relay ({name})",
                "private": bool(private),
                "auto_init": True,
            },
            timeout=20,
        )
        if resp.status_code == 422:
            owner = self.get_owner()
            full_name = f"{owner}/{name}"
            if self.repo_exists(full_name):
                existing = self._request("GET", f"https://api.github.com/repos/{full_name}", timeout=15)
                self._raise_for_status(existing)
                return existing.json()
        self._raise_for_status(resp)
        time.sleep(1.5)
        return resp.json()

    def create_private_repo(self, name: str, description: str = "") -> dict:
        return self.create_repo(name, description=description, private=True)

    def delete_repo(self, full_name: str) -> bool:
        resp = self._request("DELETE", f"https://api.github.com/repos/{full_name}", timeout=20)
        if resp.status_code == 404:
            return False
        self._raise_for_status(resp)
        return True

    def set_repo_secret(self, full_name: str, secret_name: str, secret_value: str) -> None:
        pk_resp = self._request(
            "GET",
            f"https://api.github.com/repos/{full_name}/actions/secrets/public-key",
            timeout=15,
        )
        self._raise_for_status(pk_resp)
        pk_data = pk_resp.json()
        encrypted = _encrypt_secret(pk_data["key"], secret_value)
        put_resp = self._request(
            "PUT",
            f"https://api.github.com/repos/{full_name}/actions/secrets/{secret_name}",
            json={
                "encrypted_value": encrypted,
                "key_id": pk_data["key_id"],
            },
            timeout=15,
        )
        self._raise_for_status(put_resp)

    def enable_actions_permissions(self, full_name: str) -> None:
        resp = self._request(
            "PUT",
            f"https://api.github.com/repos/{full_name}/actions/permissions",
            json={"enabled": True, "allowed_actions": "all"},
            timeout=15,
        )
        if resp.status_code not in (200, 204):
            self._raise_for_status(resp)

    def upload_file(self, full_name: str, repo_path: str, content_bytes: bytes, message: str) -> None:
        url = f"https://api.github.com/repos/{full_name}/contents/{repo_path.lstrip('/')}"
        encoded = base64.b64encode(content_bytes).decode("ascii")
        for attempt in range(3):
            sha = None
            chk = self._request("GET", url, timeout=15)
            if chk.status_code == 200:
                sha = chk.json().get("sha")
            body = {
                "message": message,
                "content": encoded,
            }
            if sha:
                body["sha"] = sha
            resp = self._request("PUT", url, json=body, timeout=20)
            if resp.status_code in (409, 422) and attempt < 2:
                time.sleep(1.5)
                continue
            self._raise_for_status(resp)
            return

    def delete_file(self, full_name: str, repo_path: str, message: str) -> bool:
        url = f"https://api.github.com/repos/{full_name}/contents/{repo_path.lstrip('/')}"
        for attempt in range(3):
            chk = self._request("GET", url, timeout=15)
            if chk.status_code == 404:
                return False
            self._raise_for_status(chk)
            sha = chk.json().get("sha")
            resp = self._request("DELETE", url, json={"message": message, "sha": sha}, timeout=20)
            if resp.status_code in (409, 422) and attempt < 2:
                time.sleep(1.5)
                continue
            if resp.status_code == 404:
                return False
            self._raise_for_status(resp)
            return True
        return False

    def upload_template_directory(
        self,
        full_name: str,
        local_dir: str,
        replacements: Optional[dict[str, str]] = None,
    ) -> None:
        replacements = replacements or {}
        for root, _, files in os.walk(local_dir):
            for fname in sorted(files):
                if fname.endswith(".pyc") or "__pycache__" in root:
                    continue
                abs_path = os.path.join(root, fname)
                rel_path = os.path.relpath(abs_path, local_dir).replace("\\", "/")
                with open(abs_path, "rb") as f:
                    raw = f.read()
                if replacements and (rel_path.endswith(".yml") or rel_path.endswith(".yaml")):
                    text = raw.decode("utf-8")
                    for k, v in replacements.items():
                        text = text.replace(k, v)
                    raw = text.encode("utf-8")
                self.upload_file(full_name, rel_path, raw, f"Deploy {rel_path}")

    def trigger_workflow_dispatch(
        self,
        full_name: str,
        workflow_file: str = "relay.yml",
        ref: str = "main",
        inputs: Optional[dict] = None,
    ) -> None:
        url = f"https://api.github.com/repos/{full_name}/actions/workflows/{workflow_file}/dispatches"
        body: dict = {"ref": ref}
        if inputs:
            body["inputs"] = inputs
        resp = self._request("POST", url, json=body, timeout=15)
        self._raise_for_status(resp)

    def cancel_active_runs(self, full_name: str, workflow_file: Optional[str] = None) -> int:
        cancelled = 0
        base = (
            f"https://api.github.com/repos/{full_name}/actions/workflows/{workflow_file}/runs"
            if workflow_file
            else f"https://api.github.com/repos/{full_name}/actions/runs"
        )
        for status in ("in_progress", "queued"):
            resp = self._request(
                "GET",
                base,
                params={"status": status, "per_page": 20},
                timeout=15,
            )
            if resp.status_code != 200:
                continue
            for run in resp.json().get("workflow_runs", []):
                run_id = run["id"]
                c = self._request(
                    "POST",
                    f"https://api.github.com/repos/{full_name}/actions/runs/{run_id}/cancel",
                    timeout=15,
                )
                if c.status_code in (202, 204):
                    cancelled += 1
        return cancelled

    def get_active_run(self, full_name: str, workflow_file: Optional[str] = None) -> Optional[dict]:
        base = (
            f"https://api.github.com/repos/{full_name}/actions/workflows/{workflow_file}/runs"
            if workflow_file
            else f"https://api.github.com/repos/{full_name}/actions/runs"
        )
        for status in ("in_progress", "queued"):
            resp = self._request(
                "GET",
                base,
                params={"status": status, "per_page": 1},
                timeout=15,
            )
            if resp.status_code == 200:
                runs = resp.json().get("workflow_runs", [])
                if runs:
                    return runs[0]
        return None
