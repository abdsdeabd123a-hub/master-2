#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""24/7 Telegram Control Bot for TikTok LIVE -> YouTube GitHub Actions Relay."""

from __future__ import annotations

import html
import json
import os
import random
import re
import secrets
import signal
import sys
import threading
import time
from typing import Any, Optional

import requests

from control_server import start_control_server
from github_api import GitHubAutomation
from vault_client import MasterVaultClient

STANDBY_FLAG_PATH = os.environ.get("STANDBY_FLAG_PATH", "/tmp/standby_mode")
STANDBY_MAX_SEC = float(os.environ.get("STANDBY_MAX_SEC", "180"))
MY_NAME = os.environ.get("MY_NAME", "master-1")
HANDOFF_MIN = float(os.environ.get("HANDOFF_MIN", "340"))

SHUTDOWN_EVENT = threading.Event()
ACTIVE_EVENT = threading.Event()
READY_EVENT = threading.Event()
BOOT_TIME = time.monotonic()

# Resolve templates directory (works both locally and inside master-1/master-2 repos)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TEMPLATES_DIR = os.path.join(BASE_DIR, "templates")
if not os.path.isdir(TEMPLATES_DIR):
    TEMPLATES_DIR = os.path.join(os.path.dirname(BASE_DIR), "templates")


PORTRAIT_POOL_MAX = 15

def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [{MY_NAME}-bot] {msg}", flush=True)


def extract_tiktok_username(raw: str) -> str:
    text = (raw or "").strip()
    if "tiktok.com" in text:
        text = text.split("?")[0].rstrip("/")
        if text.lower().endswith("/live"):
            text = text[:-5]
        text = text.split("@")[-1].split("/")[-1]
    return text.lstrip("@").strip()


def sanitize_slug(raw: str) -> str:
    slug = re.sub(r"[^a-z0-9-]+", "-", (raw or "").lower().strip())
    slug = re.sub(r"-{2,}", "-", slug).strip("-")
    if not slug:
        slug = f"stream-{int(time.time())}"
    return slug[:40]


class TelegramBot:
    def __init__(self, vault: MasterVaultClient, settings: dict):
        self.vault = vault
        self.settings = settings
        self.token = str(settings.get("tg_bot_token") or os.environ.get("TG_BOT_TOKEN", "")).strip()
        raw_admin_id = settings.get("tg_admin_id") or os.environ.get("TG_ADMIN_ID", "")
        self.admin_id = int(raw_admin_id) if str(raw_admin_id).strip().isdigit() else 0
        self.admin_username = str(
            settings.get("tg_admin_username") or os.environ.get("TG_ADMIN_USERNAME", "Qa_f_1")
        ).strip().lstrip("@")
        self.gh_pat = str(settings.get("gh_pat") or os.environ.get("GH_PAT", "")).strip()
        self.ts_oauth_client_id = str(
            settings.get("ts_oauth_client_id") or os.environ.get("TS_OAUTH_CLIENT_ID", "")
        ).strip()
        self.ts_oauth_secret = str(
            settings.get("ts_oauth_secret") or os.environ.get("TS_OAUTH_SECRET", "")
        ).strip()
        self.tailscale_authkey = str(
            settings.get("tailscale_authkey") or os.environ.get("TAILSCALE_AUTHKEY", "")
        ).strip()
        self.vault_repo = vault.vault_repo

        if not self.token or (not self.admin_id and not self.admin_username):
            raise RuntimeError(
                "Missing tg_bot_token or tg_admin_id/tg_admin_username in relay-vault/config/settings.json"
            )

        self.gh = GitHubAutomation(self.gh_pat)
        self.owner = str(settings.get("gh_owner") or "").strip() or self.gh.get_owner()
        self.tg = requests.Session()
        self.api_base = f"https://api.telegram.org/bot{self.token}"

        self.state_lock = threading.Lock()
        self.user_sessions: dict[int, dict[str, Any]] = {}
        self.last_update_id = 0
        self.last_saved_update_id = 0
        self.bot_state_sha: Optional[str] = None

    def load_initial_state(self) -> None:
        state, sha = self.vault.get_bot_state()
        self.bot_state_sha = sha
        self.last_update_id = int(state.get("last_update_id") or 0)
        self.last_saved_update_id = self.last_update_id
        log(f"Loaded bot_state.json: last_update_id={self.last_update_id}")

    def persist_bot_state(self, active_master: Optional[str] = None) -> None:
        with self.state_lock:
            now_ts = int(time.time())
            state = {
                "last_update_id": self.last_update_id,
                "active_master": active_master or MY_NAME,
                "started_at": int(now_ts - (time.monotonic() - BOOT_TIME)),
                "handoff_at": int(now_ts - (time.monotonic() - BOOT_TIME) + HANDOFF_MIN * 60),
                "updated_at": now_ts,
            }
            try:
                self.bot_state_sha = self.vault.save_bot_state(state, sha=self.bot_state_sha)
                self.last_saved_update_id = self.last_update_id
            except Exception as exc:
                log(f"Failed to save bot_state.json (retrying without sha): {exc}")
                try:
                    self.bot_state_sha = self.vault.save_bot_state(state, sha=None)
                    self.last_saved_update_id = self.last_update_id
                except Exception as exc2:
                    log(f"Retry failed saving bot_state.json: {exc2}")

    # ---------------- Telegram API helpers ----------------
    def send_message(
        self,
        chat_id: int,
        text: str,
        keyboard: Optional[list[list[dict]]] = None,
    ) -> Optional[dict]:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if keyboard is not None:
            payload["reply_markup"] = {"inline_keyboard": keyboard}
        resp = self.tg.post(f"{self.api_base}/sendMessage", json=payload, timeout=15)
        if resp.ok:
            return resp.json().get("result")
        log(f"sendMessage failed: {resp.text}")
        return None

    def edit_message(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        keyboard: Optional[list[list[dict]]] = None,
    ) -> None:
        payload: dict[str, Any] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if keyboard is not None:
            payload["reply_markup"] = {"inline_keyboard": keyboard}
        self.tg.post(f"{self.api_base}/editMessageText", json=payload, timeout=15)

    def answer_callback(self, callback_id: str, text: str = "") -> None:
        self.tg.post(
            f"{self.api_base}/answerCallbackQuery",
            json={"callback_query_id": callback_id, "text": text},
            timeout=10,
        )

    def main_menu_keyboard(self) -> list[list[dict]]:
        return [
            [{"text": "➕ إضافة بث جديد", "callback_data": "add:start"}],
            [{"text": "📋 إدارة البثوث الحالية", "callback_data": "list:0"}],
            [{"text": "📊 حالة النظام والماستر", "callback_data": "sys:status"}],
        ]

    def send_main_menu(self, chat_id: int, message_id: Optional[int] = None) -> None:
        text = (
            "🎛️ <b>لوحة تحكم البث التلقائي 24/7 (TikTok ➔ YouTube)</b>\n"
            f"• الماستر النشط: <code>{MY_NAME}</code>\n"
            "اختر من القائمة بالأسفل:"
        )
        if message_id:
            self.edit_message(chat_id, message_id, text, self.main_menu_keyboard())
        else:
            self.send_message(chat_id, text, self.main_menu_keyboard())

    def _generate_unique_repo_pair(self, slug: str) -> tuple[str, str]:
        clean_slug = sanitize_slug(slug)[:16]
        for _ in range(10):
            r1 = f"rl-{clean_slug}-a{secrets.token_urlsafe(4).lower().replace('-', '').replace('_', '')[:6]}-{random.randint(1000, 9999)}"
            r2 = f"rl-{clean_slug}-b{secrets.token_urlsafe(4).lower().replace('-', '').replace('_', '')[:6]}-{random.randint(1000, 9999)}"
            if not self.gh.repo_exists(f"{self.owner}/{r1}") and not self.gh.repo_exists(f"{self.owner}/{r2}"):
                return r1, r2
        raise RuntimeError("Could not generate unique repository names after 10 attempts")

    # ---------------- Provisioning & Management ----------------
    @staticmethod
    def _build_master_relay_workflow(
        stream_id: str,
        orientation: str,
        ts_node_base: str,
        cron_expr: str,
    ) -> str:
        tpl_dir = f"templates/{orientation}"
        wf_file = f"relay-{stream_id}.yml"
        return f"""name: relay-{stream_id}

on:
  workflow_dispatch:
    inputs:
      receive:
        description: "استلام البث في وضع Pre-warm من المستودع الشريك"
        required: false
        default: "false"
  schedule:
    - cron: '{cron_expr}'

env:
  STREAM_ID: "{stream_id}"
  WORKFLOW_FILE: "{wf_file}"
  TPL_DIR: "{tpl_dir}"
  TS_NODE_BASE: "{ts_node_base}"
  HANDOFF_MIN: "340"
  LAST_MIN: "356"
  READY_WAIT_SEC: "120"

jobs:
  relay:
    runs-on: ubuntu-latest
    timeout-minutes: 360
    steps:
      - name: تحميل بيانات الزوج الحصرية من relay-vault في الذاكرة
        id: meta
        env:
          GH_PAT: ${{{{ secrets.GH_PAT }}}}
          VAULT_REPO: ${{{{ secrets.VAULT_REPO }}}}
        run: |
          TS_HOST="${{TS_NODE_BASE}}-${{RANDOM}}"
          echo "TS_HOST=$TS_HOST" >> "$GITHUB_ENV"

          B64=$(curl -sf --retry 3 --retry-delay 2 \\
            -H "Authorization: Bearer $GH_PAT" \\
            -H "Accept: application/vnd.github+json" \\
            "https://api.github.com/repos/$VAULT_REPO/contents/streams/$STREAM_ID.json" | jq -r '.content')
          CFG=$(echo "$B64" | tr -d '\\n' | base64 -d)

          R1=$(echo "$CFG" | jq -r '.repo_1')
          R2=$(echo "$CFG" | jq -r '.repo_2')
          PORT=$(echo "$CFG" | jq -r '.handoff_port')
          SECRET=$(echo "$CFG" | jq -r '.handoff_secret')
          if [ -n "$SECRET" ]; then
            echo "::add-mask::$SECRET"
          fi

          if [ "$GITHUB_REPOSITORY" = "$R1" ]; then
            PEER_REPO="$R2"
          elif [ "$GITHUB_REPOSITORY" = "$R2" ]; then
            PEER_REPO="$R1"
          else
            echo "خطأ عزل: هذا المستودع لا ينتمي إلى الزوج $STREAM_ID"
            exit 1
          fi

          echo "PEER_REPO=$PEER_REPO" >> "$GITHUB_ENV"
          echo "HANDOFF_PORT=$PORT" >> "$GITHUB_ENV"
          echo "HANDOFF_SECRET=$SECRET" >> "$GITHUB_ENV"

      - name: حارس منع تكرار التشغيل لهذا البث فقط
        id: guard
        if: github.event_name == 'schedule'
        env:
          GH_PAT: ${{{{ secrets.GH_PAT }}}}
          GHT: ${{{{ github.token }}}}
        run: |
          count() {{
            local tok="$1" repo="$2" status="$3" out
            out=$(curl -sf --retry 3 --retry-delay 2 \\
              -H "Authorization: Bearer $tok" \\
              -H "Accept: application/vnd.github+json" \\
              "https://api.github.com/repos/$repo/actions/workflows/$WORKFLOW_FILE/runs?status=$status&per_page=1" | jq -r '.total_count // "ERR"' 2>/dev/null) || out="ERR"
            echo "$out"
          }}
          me_prog=$(count "$GHT" "${{{{ github.repository }}}}" in_progress)
          me_q=$(count "$GHT" "${{{{ github.repository }}}}" queued)
          peer_prog=$(count "$GH_PAT" "$PEER_REPO" in_progress)
          peer_q=$(count "$GH_PAT" "$PEER_REPO" queued)
          echo "me=($me_prog,$me_q) peer=($peer_prog,$peer_q)"
          if [ "$me_prog" = "ERR" ] || [ "$me_q" = "ERR" ] || [ "$peer_prog" = "ERR" ] || [ "$peer_q" = "ERR" ]; then
            echo "skip=true" >> "$GITHUB_OUTPUT"
            exit 0
          fi
          if [ $(( me_prog + me_q )) -gt 1 ] || [ $(( peer_prog + peer_q )) -gt 0 ]; then
            echo "skip=true" >> "$GITHUB_OUTPUT"
            echo "نسخة أخرى نشطة حالياً، سيتم الخروج."
          fi

      - uses: actions/checkout@v4
        if: steps.guard.outputs.skip != 'true'

      - name: تسجيل وقت البداية
        if: steps.guard.outputs.skip != 'true'
        run: echo "JOB_START=$(date +%s)" >> "$GITHUB_ENV"

      - name: تثبيت المتطلبات
        if: steps.guard.outputs.skip != 'true'
        run: |
          sudo apt-get update -qq
          sudo apt-get install -y -qq jq ffmpeg mbuffer python3-venv > /dev/null
          python3 -m venv "$HOME/.venv"
          "$HOME/.venv/bin/pip" install --no-cache-dir --upgrade pip -q
          "$HOME/.venv/bin/pip" install --no-cache-dir -r "$TPL_DIR/requirements.txt"
          echo "$HOME/.venv/bin" >> "$GITHUB_PATH"

      - name: Connect Tailscale
        if: steps.guard.outputs.skip != 'true'
        uses: tailscale/github-action@v3
        with:
          oauth-client-id: ${{{{ secrets.TS_OAUTH_CLIENT_ID }}}}
          oauth-secret: ${{{{ secrets.TS_OAUTH_SECRET }}}}
          tags: tag:ci
          args: --hostname=${{{{ env.TS_HOST }}}} --accept-dns=false

      - name: الحصول على عنوان Tailscale
        if: steps.guard.outputs.skip != 'true'
        run: |
          TS_IP=$(tailscale ip -4 2>/dev/null | head -n 1 || sudo tailscale ip -4 | head -n 1)
          if [ -z "$TS_IP" ]; then
            echo "تعذر الحصول على Tailscale IPv4"
            exit 1
          fi
          echo "TS_IP=$TS_IP" >> "$GITHUB_ENV"

      - name: فحص ملفات بايثون (py_compile)
        if: steps.guard.outputs.skip != 'true'
        run: |
          cd "$TPL_DIR"
          python3 -m py_compile *.py

      - name: تشغيل محرك البث ثم تسجيل العنوان بعد الجاهزية
        if: steps.guard.outputs.skip != 'true'
        env:
          GH_PAT: ${{{{ secrets.GH_PAT }}}}
          VAULT_REPO: ${{{{ secrets.VAULT_REPO }}}}
          MAX_RUNTIME_MIN: ${{{{ env.HANDOFF_MIN }}}}
        run: |
          cd "$TPL_DIR"
          rm -f /tmp/standby_mode
          if [ "${{{{ github.event.inputs.receive }}}}" = "true" ]; then
            echo "1" > /tmp/standby_mode
          fi
          chmod +x start.sh
          setsid nohup bash start.sh > relay.log 2>&1 &

          ok=0
          for i in $(seq 1 $(( READY_WAIT_SEC / 2 ))); do
            if curl -sf --max-time 2 \\
              -H "X-Stream-Id: $STREAM_ID" \\
              -H "X-Peer-Repo: $GITHUB_REPOSITORY" \\
              -H "X-Handoff-Secret: $HANDOFF_SECRET" \\
              "http://$TS_IP:$HANDOFF_PORT/ready" > /dev/null 2>&1; then
              ok=1
              break
            fi
            sleep 2
          done
          if [ "$ok" != "1" ]; then
            cat relay.log || true
            exit 1
          fi
          python3 vault_client.py --register
          echo "✅ محرك البث جاهز ومسجّل على $TS_IP:$HANDOFF_PORT."

      - name: التبديل التلقائي بعد 340 دقيقة عبر Tailscale (1-to-1)
        if: steps.guard.outputs.skip != 'true'
        env:
          GH_PAT: ${{{{ secrets.GH_PAT }}}}
          VAULT_REPO: ${{{{ secrets.VAULT_REPO }}}}
        run: |
          cd "$TPL_DIR"
          elapsed() {{ echo $(( $(date +%s) - JOB_START )); }}

          peer_runs() {{
            for s in in_progress queued; do
              curl -sf --max-time 10 -H "Authorization: Bearer $GH_PAT" -H "Accept: application/vnd.github+json" \\
                "https://api.github.com/repos/$PEER_REPO/actions/workflows/$WORKFLOW_FILE/runs?status=$s&per_page=1" | jq '.total_count // 0' 2>/dev/null || echo 0
            done | awk '{{n+=$1}} END{{print n+0}}'
          }}

          dispatch_peer() {{
            curl -s -o /dev/null -w "%{{http_code}}" -X POST \\
              -H "Authorization: Bearer $GH_PAT" \\
              -H "Accept: application/vnd.github+json" \\
              "https://api.github.com/repos/$PEER_REPO/actions/workflows/$WORKFLOW_FILE/dispatches" \\
              -d '{{"ref":"main","inputs":{{"receive":"true"}}}}'
          }}

          get_peer_ip() {{
            python3 vault_client.py --peer-info | jq -r '.peer_ip // empty'
          }}

          wait_sec=$(( HANDOFF_MIN*60 - $(elapsed) ))
          [ "$wait_sec" -gt 0 ] && sleep "$wait_sec"

          READY=0; LAST_DISPATCH=-9999; PEER_IP=""; PEER_CLEARED=0
          while [ "$(elapsed)" -lt $(( LAST_MIN*60 )) ]; do
            if [ "$PEER_CLEARED" -eq 0 ]; then
              python3 vault_client.py --prepare-handoff > /dev/null
              PEER_CLEARED=1
            fi
            if [ $(( $(elapsed) - LAST_DISPATCH )) -ge 180 ] && [ "$(peer_runs)" -eq 0 ]; then
              echo "Dispatching $PEER_REPO ($WORKFLOW_FILE) -> $(dispatch_peer)"
              LAST_DISPATCH=$(elapsed)
            fi
            PEER_IP=$(get_peer_ip)
            if [ -n "$PEER_IP" ] && curl -sf --max-time 5 \\
              -H "X-Stream-Id: $STREAM_ID" \\
              -H "X-Peer-Repo: $GITHUB_REPOSITORY" \\
              -H "X-Handoff-Secret: $HANDOFF_SECRET" \\
              "http://$PEER_IP:$HANDOFF_PORT/ready" > /dev/null 2>&1; then
              READY=1
              break
            fi
            sleep 10
          done

          if [ "$READY" = "1" ]; then
            echo "⚡ إيقاف البث المحلي وتفعيل الشريك $PEER_REPO ($PEER_IP:$HANDOFF_PORT)..."
            curl -sf --max-time 3 -X POST \\
              -H "X-Stream-Id: $STREAM_ID" \\
              -H "X-Peer-Repo: $GITHUB_REPOSITORY" \\
              -H "X-Handoff-Secret: $HANDOFF_SECRET" \\
              "http://$TS_IP:$HANDOFF_PORT/quiesce" > /dev/null 2>&1 || true
            pkill -KILL -x ffmpeg || true
            pkill -KILL -x mbuffer || true
            for attempt in 1 2 3 4 5; do
              if curl -sf --max-time 5 -X POST \\
                -H "X-Stream-Id: $STREAM_ID" \\
                -H "X-Peer-Repo: $GITHUB_REPOSITORY" \\
                -H "X-Handoff-Secret: $HANDOFF_SECRET" \\
                "http://$PEER_IP:$HANDOFF_PORT/activate" > /dev/null 2>&1; then
                echo "✅ تم التبديل إلى $PEER_REPO بنجاح!"
                break
              fi
              sleep 0.5
            done
          else
            echo "⚠️ لم يستجب $PEER_REPO، استمرار حتى الحد الأقصى."
          fi
"""

    def _deploy_master_hosted_stream(
        self,
        stream_id: str,
        slug: str,
        username: str,
        stream_key: str,
        rtmp_url: str,
        orientation: str,
        handoff_secret: str,
        handoff_port: int,
    ) -> tuple[str, str, str]:
        master_1 = str(self.settings.get("master_1_repo") or f"{self.owner}/master-1").strip()
        master_2 = str(self.settings.get("master_2_repo") or f"{self.owner}/master-2").strip()
        wf_file = f"relay-{stream_id}.yml"
        wf_path = f".github/workflows/{wf_file}"

        stream_doc = {
            "stream_id": stream_id,
            "stream_slug": slug,
            "tiktok_username": username,
            "youtube_stream_key": stream_key,
            "rtmp_url": rtmp_url,
            "orientation": orientation,
            "repo_1": master_1,
            "repo_2": master_2,
            "hosted_on_masters": True,
            "workflow_file": wf_file,
            "handoff_secret": handoff_secret,
            "handoff_port": handoff_port,
            "node_1_ip": "",
            "node_1_host": "",
            "node_2_ip": "",
            "node_2_host": "",
            "status": "active",
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        self.vault.save_stream(stream_id, stream_doc)

        wf_a = self._build_master_relay_workflow(stream_id, orientation, f"rl-{stream_id}-a", "10,30,50 * * * *")
        wf_b = self._build_master_relay_workflow(stream_id, orientation, f"rl-{stream_id}-b", "0,20,40 * * * *")
        self.gh.upload_file(master_1, wf_path, wf_a.encode("utf-8"), f"Add isolated workflow {wf_file} [skip ci]")
        self.gh.upload_file(master_2, wf_path, wf_b.encode("utf-8"), f"Add isolated workflow {wf_file} [skip ci]")
        self.gh.trigger_workflow_dispatch(master_1, wf_file, "main", {"receive": "false"})
        return master_1, master_2, wf_file

    PORTRAIT_POOL_MAX = 15

    def _get_portrait_pools(self) -> tuple[dict[str, dict], dict[str, list[dict]]]:
        all_docs = self.vault.list_streams()
        pools: dict[str, dict] = {}
        pool_streams: dict[str, list[dict]] = {}
        for d in all_docs:
            if d.get("is_pool"):
                pid = str(d.get("pool_id") or d.get("stream_id") or "").strip()
                if pid:
                    pools[pid] = d
                    pool_streams.setdefault(pid, [])
            elif d.get("orientation") == "portrait" and d.get("pool_id"):
                pid = str(d["pool_id"]).strip()
                pool_streams.setdefault(pid, []).append(d)
        return pools, pool_streams

    def _provision_portrait_pooled_stream(
        self,
        chat_id: int,
        msg_id: Optional[int],
        update_prog,
        stream_id: str,
        slug: str,
        username: str,
        stream_key: str,
        rtmp_url: str,
        handoff_secret: str,
        handoff_port: int,
    ) -> None:
        pools, pool_streams = self._get_portrait_pools()
        target_pool_id: Optional[str] = None
        for pid in sorted(pools.keys()):
            if len(pool_streams.get(pid, [])) < PORTRAIT_POOL_MAX:
                target_pool_id = pid
                break

        if target_pool_id:
            pool_doc = pools[target_pool_id]
            new_count = len(pool_streams.get(target_pool_id, [])) + 1
            stream_doc = {
                "stream_id": stream_id,
                "stream_slug": slug,
                "tiktok_username": username,
                "youtube_stream_key": stream_key,
                "rtmp_url": rtmp_url,
                "orientation": "portrait",
                "pool_id": target_pool_id,
                "repo_1": pool_doc["repo_1"],
                "repo_2": pool_doc["repo_2"],
                "hosted_on_masters": bool(pool_doc.get("hosted_on_masters")),
                "workflow_file": pool_doc.get("workflow_file", "relay.yml"),
                "handoff_secret": handoff_secret,
                "handoff_port": handoff_port,
                "status": "active",
                "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }
            self.vault.save_stream(stream_id, stream_doc)
            done_text = (
                f"✅ <b>تمت إضافة البث الطولي بنجاح!</b>\n\n"
                f"• <b>المعرّف:</b> <code>{stream_id}</code>\n"
                f"• <b>تيك توك:</b> <code>@{html.escape(username)}</code>\n"
                f"• <b>المجموعة:</b> <code>{target_pool_id}</code> [<b>{new_count}/{PORTRAIT_POOL_MAX}</b>]\n"
                f"• <b>بورت التسليم:</b> <code>{handoff_port}</code>\n"
                f"• <b>الحالة:</b> 🟢 سيبدأ تلقائياً خلال ثوانٍ (Hot-Reload) دون فصل بقية البثوث."
            )
            if msg_id:
                self.edit_message(chat_id, msg_id, done_text, self.main_menu_keyboard())
            else:
                self.send_message(chat_id, done_text, self.main_menu_keyboard())
            return

        # Need a new pool
        existing_nums = []
        for pid in pools:
            if pid.startswith("pool-") and pid[5:].isdigit():
                existing_nums.append(int(pid[5:]))
        next_num = (max(existing_nums) + 1) if existing_nums else 1
        new_pool_id = f"pool-{next_num}"
        pool_secret = secrets.token_hex(32)
        pool_port = random.randint(20000, 59999)

        update_prog(
            f"⏳ <b>جاري إنشاء مجموعة طولية جديدة</b> <code>{new_pool_id}</code> [1/{PORTRAIT_POOL_MAX}]..."
        )
        r1_name, r2_name = self._generate_unique_repo_pair(new_pool_id)
        r1_full = f"{self.owner}/{r1_name}"
        r2_full = f"{self.owner}/{r2_name}"
        created_repos: list[str] = []
        hosted_on_masters = False
        wf_file = "relay.yml"

        try:
            self.gh.create_repo(r1_name, f"Portrait Pool {new_pool_id} [Node A]", private=False)
            created_repos.append(r1_full)
            self.gh.create_repo(r2_name, f"Portrait Pool {new_pool_id} [Node B]", private=False)
            created_repos.append(r2_full)
            secrets_map = {
                "GH_PAT": self.gh_pat,
                "VAULT_REPO": self.vault_repo,
                "STREAM_ID": new_pool_id,
            }
            if self.ts_oauth_client_id and self.ts_oauth_secret:
                secrets_map["TS_OAUTH_CLIENT_ID"] = self.ts_oauth_client_id
                secrets_map["TS_OAUTH_SECRET"] = self.ts_oauth_secret
            for rf in (r1_full, r2_full):
                for sn, sv in secrets_map.items():
                    self.gh.set_repo_secret(rf, sn, sv)
                self.gh.enable_actions_permissions(rf)
            tpl_dir = os.path.join(TEMPLATES_DIR, "portrait")
            self.gh.upload_template_directory(r1_full, tpl_dir, {"{{CRON_EXPR}}": "10,30,50 * * * *"})
            self.gh.upload_template_directory(r2_full, tpl_dir, {"{{CRON_EXPR}}": "0,20,40 * * * *"})
        except requests.exceptions.HTTPError as http_exc:
            if http_exc.response is not None and http_exc.response.status_code == 403:
                for rf in created_repos:
                    try:
                        self.gh.delete_repo(rf)
                    except Exception:
                        pass
                hosted_on_masters = True
                r1_full = str(self.settings.get("master_1_repo") or f"{self.owner}/master-1").strip()
                r2_full = str(self.settings.get("master_2_repo") or f"{self.owner}/master-2").strip()
                wf_file = f"portrait-{new_pool_id}.yml"
                wf_path = f".github/workflows/{wf_file}"
                wf_a = self._build_master_relay_workflow(new_pool_id, "portrait", f"rl-{new_pool_id}-a", "10,30,50 * * * *")
                wf_b = self._build_master_relay_workflow(new_pool_id, "portrait", f"rl-{new_pool_id}-b", "0,20,40 * * * *")
                self.gh.upload_file(r1_full, wf_path, wf_a.encode("utf-8"), f"Add portrait pool {new_pool_id} [skip ci]")
                self.gh.upload_file(r2_full, wf_path, wf_b.encode("utf-8"), f"Add portrait pool {new_pool_id} [skip ci]")
            else:
                raise

        pool_doc = {
            "stream_id": new_pool_id,
            "pool_id": new_pool_id,
            "is_pool": True,
            "orientation": "portrait",
            "repo_1": r1_full,
            "repo_2": r2_full,
            "hosted_on_masters": hosted_on_masters,
            "workflow_file": wf_file,
            "handoff_secret": pool_secret,
            "handoff_port": pool_port,
            "node_1_ip": "",
            "node_1_host": "",
            "node_2_ip": "",
            "node_2_host": "",
            "status": "active",
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        self.vault.save_stream(new_pool_id, pool_doc)

        stream_doc = {
            "stream_id": stream_id,
            "stream_slug": slug,
            "tiktok_username": username,
            "youtube_stream_key": stream_key,
            "rtmp_url": rtmp_url,
            "orientation": "portrait",
            "pool_id": new_pool_id,
            "repo_1": r1_full,
            "repo_2": r2_full,
            "hosted_on_masters": hosted_on_masters,
            "workflow_file": wf_file,
            "handoff_secret": handoff_secret,
            "handoff_port": handoff_port,
            "status": "active",
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        self.vault.save_stream(stream_id, stream_doc)
        self.gh.trigger_workflow_dispatch(r1_full, wf_file, "main", {"receive": "false"})

        done_text = (
            f"✅ <b>تم إنشاء مجموعة طولية جديدة وتشغيل البث!</b>\n\n"
            f"• <b>المعرّف:</b> <code>{stream_id}</code>\n"
            f"• <b>تيك توك:</b> <code>@{html.escape(username)}</code>\n"
            f"• <b>المجموعة:</b> <code>{new_pool_id}</code> [<b>1/{PORTRAIT_POOL_MAX}</b>]\n"
            f"• <b>Node A:</b> <code>{r1_full}</code>\n"
            f"• <b>Node B:</b> <code>{r2_full}</code>\n"
            f"• <b>الحالة:</b> 🟢 نشط"
        )
        if msg_id:
            self.edit_message(chat_id, msg_id, done_text, self.main_menu_keyboard())
        else:
            self.send_message(chat_id, done_text, self.main_menu_keyboard())

    def provision_new_stream(self, chat_id: int, draft: dict) -> None:
        slug = draft["stream_slug"]
        username = draft["tiktok_username"]
        stream_key = draft["youtube_stream_key"]
        orientation = draft["orientation"]
        rtmp_url = "rtmp://a.rtmp.youtube.com/live2"

        stream_id = f"st-{secrets.token_hex(4)}-{random.randint(1000, 9999)}"
        handoff_secret = secrets.token_hex(32)
        handoff_port = random.randint(20000, 59999)

        progress_msg = self.send_message(
            chat_id,
            f"⏳ <b>جاري إنشاء وتجهيز البث</b> <code>{stream_id}</code>...\n"
            "1️⃣ توليد أسماء عشوائية والتحقق من توفرها...",
        )
        msg_id = progress_msg["message_id"] if progress_msg else None

        def update_prog(step_text: str) -> None:
            if msg_id:
                self.edit_message(chat_id, msg_id, step_text)

        created_repos: list[str] = []
        vault_saved = False
        try:
            if orientation == "portrait":
                self._provision_portrait_pooled_stream(
                    chat_id, msg_id, update_prog, stream_id, slug, username, stream_key, rtmp_url, handoff_secret, handoff_port
                )
                return

            repo_1_name, repo_2_name = self._generate_unique_repo_pair(slug)
            repo_1_full = f"{self.owner}/{repo_1_name}"
            repo_2_full = f"{self.owner}/{repo_2_name}"

            stream_doc = {
                "stream_id": stream_id,
                "stream_slug": slug,
                "tiktok_username": username,
                "youtube_stream_key": stream_key,
                "rtmp_url": rtmp_url,
                "orientation": orientation,
                "repo_1": repo_1_full,
                "repo_2": repo_2_full,
                "handoff_secret": handoff_secret,
                "handoff_port": handoff_port,
                "node_1_ip": "",
                "node_1_host": "",
                "node_2_ip": "",
                "node_2_host": "",
                "status": "active",
                "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            }
            self.vault.save_stream(stream_id, stream_doc)
            vault_saved = True

            update_prog(
                f"⏳ <b>جاري تجهيز البث</b> <code>{stream_id}</code>...\n"
                f"2️⃣ إنشاء المستودعات العامة (Public) <code>{repo_1_name}</code> و <code>{repo_2_name}</code>..."
            )
            try:
                self.gh.create_repo(repo_1_name, f"Relay {stream_id} [Node A]", private=False)
                created_repos.append(repo_1_full)
                self.gh.create_repo(repo_2_name, f"Relay {stream_id} [Node B]", private=False)
                created_repos.append(repo_2_full)
            except requests.exceptions.HTTPError as http_exc:
                if http_exc.response is not None and http_exc.response.status_code == 403:
                    for r_full in created_repos:
                        try:
                            self.gh.delete_repo(r_full)
                            log(f"Rollback deleted partial repo before fallback: {r_full}")
                        except Exception as del_exc:
                            log(f"Rollback failed deleting repo {r_full}: {del_exc}")
                    created_repos.clear()

                    update_prog(
                        f"⚠️ رفض GitHub إنشاء مستودعات جديدة (403 Forbidden).\n"
                        f"🔄 جاري التبديل تلقائياً للتشغيل المعزول على <code>master-1</code> و <code>master-2</code>..."
                    )
                    m1, m2, wf_file = self._deploy_master_hosted_stream(
                        stream_id, slug, username, stream_key, rtmp_url, orientation, handoff_secret, handoff_port
                    )
                    orient_ar = "📱 طولي (Portrait)" if orientation == "portrait" else "🖥️ عرضي (Landscape 16:9)"
                    done_text = (
                        f"✅ <b>تم إنشاء وتشغيل البث المعزول بنجاح (وضع الماستر البديل)!</b>\n\n"
                        f"• <b>المعرّف:</b> <code>{stream_id}</code>\n"
                        f"• <b>الاسم:</b> <code>{slug}</code>\n"
                        f"• <b>تيك توك:</b> <code>@{html.escape(username)}</code>\n"
                        f"• <b>الوضع:</b> {orient_ar}\n"
                        f"• <b>بورت الربط:</b> <code>{handoff_port}</code>\n"
                        f"• <b>الـ Workflow:</b> <code>{wf_file}</code>\n"
                        f"• <b>Node A:</b> <code>{m1}</code> (<code>rl-{stream_id}-a</code>)\n"
                        f"• <b>Node B:</b> <code>{m2}</code> (<code>rl-{stream_id}-b</code>)\n"
                        f"• <b>الحالة:</b> 🟢 نشط (تم تشغيل <code>{wf_file}</code> على <code>master-1</code>)"
                    )
                    if msg_id:
                        self.edit_message(chat_id, msg_id, done_text, self.main_menu_keyboard())
                    else:
                        self.send_message(chat_id, done_text, self.main_menu_keyboard())
                    return
                raise

            update_prog(
                f"⏳ <b>جاري تجهيز البث</b> <code>{stream_id}</code>...\n"
                "3️⃣ تشفير وإضافة الـ 5 Secrets (PyNaCl SealedBox)..."
            )
            secrets_map = {
                "GH_PAT": self.gh_pat,
                "VAULT_REPO": self.vault_repo,
                "STREAM_ID": stream_id,
            }
            if self.ts_oauth_client_id and self.ts_oauth_secret:
                secrets_map["TS_OAUTH_CLIENT_ID"] = self.ts_oauth_client_id
                secrets_map["TS_OAUTH_SECRET"] = self.ts_oauth_secret
            for repo_full in (repo_1_full, repo_2_full):
                for s_name, s_val in secrets_map.items():
                    self.gh.set_repo_secret(repo_full, s_name, s_val)
                self.gh.enable_actions_permissions(repo_full)

            update_prog(
                f"⏳ <b>جاري تجهيز البث</b> <code>{stream_id}</code>...\n"
                f"4️⃣ رفع ملفات القالب ({orientation}) والـ Workflow..."
            )
            tpl_dir = os.path.join(TEMPLATES_DIR, orientation)
            self.gh.upload_template_directory(
                repo_1_full,
                tpl_dir,
                {"{{CRON_EXPR}}": "10,30,50 * * * *"},
            )
            self.gh.upload_template_directory(
                repo_2_full,
                tpl_dir,
                {"{{CRON_EXPR}}": "0,20,40 * * * *"},
            )

            update_prog(
                f"⏳ <b>جاري تجهيز البث</b> <code>{stream_id}</code>...\n"
                f"5️⃣ تشغيل <code>{repo_1_name}</code> الآن..."
            )
            self.gh.trigger_workflow_dispatch(repo_1_full, "relay.yml", "main", {"receive": "false"})

            orient_ar = "📱 طولي (Portrait)" if orientation == "portrait" else "🖥️ عرضي (Landscape 16:9)"
            done_text = (
                f"✅ <b>تم إنشاء وتشغيل البث المعزول بنجاح!</b>\n\n"
                f"• <b>المعرّف:</b> <code>{stream_id}</code>\n"
                f"• <b>الاسم:</b> <code>{slug}</code>\n"
                f"• <b>تيك توك:</b> <code>@{html.escape(username)}</code>\n"
                f"• <b>الوضع:</b> {orient_ar}\n"
                f"• <b>بورت الربط:</b> <code>{handoff_port}</code>\n"
                f"• <b>الريبو 1:</b> https://github.com/{repo_1_full}\n"
                f"• <b>الريبو 2:</b> https://github.com/{repo_2_full}\n"
                f"• <b>الحالة:</b> 🟢 نشط (تم تشغيل <code>{repo_1_name}</code>)"
            )
            if msg_id:
                self.edit_message(chat_id, msg_id, done_text, self.main_menu_keyboard())
            else:
                self.send_message(chat_id, done_text, self.main_menu_keyboard())
        except Exception as exc:
            for r_full in created_repos:
                try:
                    self.gh.delete_repo(r_full)
                    log(f"Rollback deleted partial repo: {r_full}")
                except Exception as del_exc:
                    log(f"Rollback failed deleting repo {r_full}: {del_exc}")
            if vault_saved:
                try:
                    self.vault.delete_stream(stream_id)
                    log(f"Rollback deleted partial stream vault doc: {stream_id}")
                except Exception as del_exc:
                    log(f"Rollback failed deleting stream {stream_id}: {del_exc}")

            err_text = (
                f"❌ <b>حدث خطأ أثناء إنشاء البث:</b>\n<code>{html.escape(str(exc))}</code>\n"
                "🧹 تم تنظيف أي مستودعات جزئية تلقائياً."
            )
            if msg_id:
                self.edit_message(chat_id, msg_id, err_text, self.main_menu_keyboard())
            else:
                self.send_message(chat_id, err_text, self.main_menu_keyboard())

    def switch_stream_orientation(self, chat_id: int, message_id: int, stream_id: str) -> None:
        stream = self.vault.get_stream(stream_id)
        if not stream:
            self.edit_message(chat_id, message_id, "❌ البث غير موجود.", self.main_menu_keyboard())
            return

        new_orient = "landscape" if stream.get("orientation") == "portrait" else "portrait"
        self.edit_message(
            chat_id,
            message_id,
            f"🔄 جاري تبديل البث <code>{stream_id}</code> إلى <b>{new_orient}</b> وتحديث الريبوهين...",
        )
        stream["orientation"] = new_orient
        self.vault.save_stream(stream_id, stream)

        repo_1_full = stream["repo_1"]
        repo_2_full = stream["repo_2"]
        wf_file = stream.get("workflow_file") or "relay.yml"

        self.gh.cancel_active_runs(repo_1_full, workflow_file=wf_file)
        self.gh.cancel_active_runs(repo_2_full, workflow_file=wf_file)

        if stream.get("hosted_on_masters"):
            wf_path = f".github/workflows/{wf_file}"
            wf_a = self._build_master_relay_workflow(stream_id, new_orient, f"rl-{stream_id}-a", "10,30,50 * * * *")
            wf_b = self._build_master_relay_workflow(stream_id, new_orient, f"rl-{stream_id}-b", "0,20,40 * * * *")
            self.gh.upload_file(repo_1_full, wf_path, wf_a.encode("utf-8"), f"Switch {wf_file} to {new_orient} [skip ci]")
            self.gh.upload_file(repo_2_full, wf_path, wf_b.encode("utf-8"), f"Switch {wf_file} to {new_orient} [skip ci]")
        else:
            tpl_dir = os.path.join(TEMPLATES_DIR, new_orient)
            self.gh.upload_template_directory(repo_1_full, tpl_dir, {"{{CRON_EXPR}}": "10,30,50 * * * *"})
            self.gh.upload_template_directory(repo_2_full, tpl_dir, {"{{CRON_EXPR}}": "0,20,40 * * * *"})
        if stream.get("status") == "active":
            self.gh.trigger_workflow_dispatch(repo_1_full, wf_file, "main", {"receive": "false"})

        self.show_stream_detail(chat_id, message_id, stream_id)

    # ---------------- UI Handlers ----------------
    def show_streams_list(self, chat_id: int, message_id: int) -> None:
        streams = [s for s in self.vault.list_streams() if not s.get("is_pool")]
        if not streams:
            self.edit_message(
                chat_id,
                message_id,
                "📋 <b>لا توجد بثوث مضافة حالياً.</b>",
                [[{"text": "➕ إضافة بث جديد", "callback_data": "add:start"}],
                 [{"text": "🔙 القائمة الرئيسية", "callback_data": "menu:home"}]],
            )
            return

        kb = []
        for s in streams:
            sid = s.get("stream_id") or s["stream_slug"]
            slug = s.get("stream_slug", sid)
            icon = "🟢" if s.get("status") == "active" else "⏸️"
            orient = "📱" if s.get("orientation") == "portrait" else "🖥️"
            kb.append([{"text": f"{icon} {orient} @{s['tiktok_username']} ({slug})", "callback_data": f"strm:{sid}"}])
        kb.append([{"text": "🔙 القائمة الرئيسية", "callback_data": "menu:home"}])
        self.edit_message(chat_id, message_id, "📋 <b>اختر بثاً لإدارته:</b>", kb)

    def show_stream_detail(self, chat_id: int, message_id: int, stream_id: str) -> None:
        s = self.vault.get_stream(stream_id)
        if not s:
            self.edit_message(chat_id, message_id, "❌ البث غير موجود.", self.main_menu_keyboard())
            return
        sid = s.get("stream_id") or stream_id
        status_ar = "🟢 نشط" if s.get("status") == "active" else "⏸️ متوقف مؤقتاً"
        orient_ar = "📱 طولي (Portrait)" if s.get("orientation") == "portrait" else "🖥️ عرضي (Landscape)"
        masked_key = s["youtube_stream_key"][:4] + "****" + s["youtube_stream_key"][-4:]
        text = (
            f"🎬 <b>تفاصيل البث:</b> <code>{sid}</code>\n\n"
            f"• <b>حساب تيك توك:</b> <code>@{html.escape(s['tiktok_username'])}</code>\n"
            f"• <b>الحالة:</b> {status_ar}\n"
            f"• <b>الاتجاه:</b> {orient_ar}\n"
            f"• <b>مفتاح يوتيوب:</b> <code>{masked_key}</code>\n"
            f"• <b>بورت الربط:</b> <code>{s.get('handoff_port', 9001)}</code>\n"
            f"• <b>الريبو 1:</b> <code>{s['repo_1']}</code>\n"
            f"• <b>الريبو 2:</b> <code>{s['repo_2']}</code>"
        )
        kb = [
            [
                {"text": "▶️ تشغيل الآن", "callback_data": f"act:start:{sid}"},
                {"text": "⏸️ إيقاف مؤقت", "callback_data": f"act:pause:{sid}"},
            ],
            [
                {"text": "🔄 تبديل طولي / عرضي", "callback_data": f"act:orient:{sid}"},
                {"text": "🔑 تغيير Stream Key", "callback_data": f"act:key:{sid}"},
            ],
            [{"text": "🗑️ حذف البث نهائياً", "callback_data": f"act:delask:{sid}"}],
            [{"text": "🔙 قائمة البثوث", "callback_data": "list:0"}],
        ]
        self.edit_message(chat_id, message_id, text, kb)

    def show_system_status(self, chat_id: int, message_id: int) -> None:
        elapsed_min = (time.monotonic() - BOOT_TIME) / 60.0
        rem_min = max(0.0, HANDOFF_MIN - elapsed_min)
        streams = [s for s in self.vault.list_streams() if not s.get("is_pool")]
        lines = [
            "📊 <b>حالة النظام والماستر</b>\n",
            f"• <b>الماستر النشط حالياً:</b> <code>{MY_NAME}</code>",
            f"• <b>الوقت المنقضي:</b> <code>{elapsed_min:.1f}</code> دقيقة",
            f"• <b>المتبقي للتبديل القادم:</b> <code>{rem_min:.1f}</code> دقيقة\n",
            f"<b>البثوث ({len(streams)}):</b>",
        ]
        for s in streams:
            sid = s.get("stream_id") or s["stream_slug"]
            wf_file = s.get("workflow_file") or "relay.yml"
            r1 = self.gh.get_active_run(s["repo_1"], workflow_file=wf_file)
            r2 = self.gh.get_active_run(s["repo_2"], workflow_file=wf_file)
            run_txt = "⚪ متوقف"
            if r1:
                run_txt = f"🟢 {s['repo_1'].split('/')[-1]} ({r1['status']})"
            elif r2:
                run_txt = f"🟢 {s['repo_2'].split('/')[-1]} ({r2['status']})"
            lines.append(f"• <code>{sid}</code> (@{s['tiktok_username']}): {run_txt}")

        kb = [
            [{"text": "🔄 تحديث", "callback_data": "sys:status"}],
            [{"text": "🔙 القائمة الرئيسية", "callback_data": "menu:home"}],
        ]
        self.edit_message(chat_id, message_id, "\n".join(lines), kb)

    def _is_authorized_admin(self, from_user: dict, text: str = "") -> bool:
        uid = from_user.get("id")
        if not uid:
            return False
        if self.admin_id > 0:
            return int(uid) == self.admin_id
        uname = str(from_user.get("username") or "").strip().lstrip("@")
        if (
            self.admin_username
            and uname.lower() == self.admin_username.lower()
            and text.strip().startswith("/start")
        ):
            self.admin_id = int(uid)
            self.settings["tg_admin_id"] = self.admin_id
            try:
                latest_settings, sha = self.vault.read_json("config/settings.json")
                merged = dict(latest_settings or self.settings)
                merged["tg_admin_id"] = self.admin_id
                self.settings = merged
                self.vault.write_json(
                    "config/settings.json",
                    merged,
                    f"Auto-bind tg_admin_id={self.admin_id} [skip ci]",
                    sha=sha,
                )
                log(f"Auto-bound tg_admin_id={self.admin_id} for @{uname} in relay-vault/config/settings.json")
            except Exception as exc:
                log(f"Failed to persist auto-bound tg_admin_id: {exc}")
            return True
        return False

    def handle_callback(self, cb: dict) -> None:
        if not self._is_authorized_admin(cb.get("from", {})):
            return
        user_id = cb["from"]["id"]
        cb_id = cb["id"]
        chat_id = cb["message"]["chat"]["id"]
        msg_id = cb["message"]["message_id"]
        data = cb.get("data", "")
        self.answer_callback(cb_id)

        if data == "menu:home":
            self.user_sessions.pop(user_id, None)
            self.send_main_menu(chat_id, msg_id)
            return

        if data == "list:0":
            self.show_streams_list(chat_id, msg_id)
            return

        if data == "sys:status":
            self.edit_message(chat_id, msg_id, "⏳ جاري فحص حالة الماستر والريبوهات...")
            self.show_system_status(chat_id, msg_id)
            return

        if data.startswith("strm:"):
            self.show_stream_detail(chat_id, msg_id, data.split(":", 1)[1])
            return

        if data == "add:start":
            self.user_sessions[user_id] = {"step": "tiktok_user", "draft": {}}
            self.edit_message(
                chat_id,
                msg_id,
                "➕ <b>إضافة بث جديد (1/4)</b>\n\n"
                "أرسل الآن <b>يوزر نيم تيك توك</b> (مثال: <code>@username</code> أو رابط البث المباشر):",
                [[{"text": "❌ إلغاء", "callback_data": "menu:home"}]],
            )
            return

        if data.startswith("add:orient:"):
            sess = self.user_sessions.get(user_id)
            if not sess:
                return
            orient = data.split(":", 2)[2]
            sess["draft"]["orientation"] = orient
            sess["step"] = "slug"
            auto_slug = sanitize_slug(sess["draft"]["tiktok_username"])
            self.edit_message(
                chat_id,
                msg_id,
                "➕ <b>إضافة بث جديد (4/4)</b>\n\n"
                "أرسل الآن <b>اسماً مختصراً للريبو</b> بالإنجليزية (بدون مسافات)، أو اضغط الزر لاستخدام الاسم التلقائي:",
                [
                    [{"text": f"✨ استخدام ({auto_slug})", "callback_data": f"add:autoslug:{auto_slug}"}],
                    [{"text": "❌ إلغاء", "callback_data": "menu:home"}],
                ],
            )
            return

        if data.startswith("add:autoslug:"):
            sess = self.user_sessions.get(user_id)
            if not sess:
                return
            sess["draft"]["stream_slug"] = data.split(":", 2)[2]
            self.show_add_summary(chat_id, msg_id, sess["draft"])
            return

        if data == "add:confirm":
            sess = self.user_sessions.pop(user_id, None)
            if not sess:
                return
            draft = sess["draft"]
            self.edit_message(chat_id, msg_id, f"🚀 تم بدء إنشاء البث <code>{draft['stream_slug']}</code>...")
            threading.Thread(
                target=self.provision_new_stream,
                args=(chat_id, draft),
                daemon=True,
            ).start()
            return

        if data.startswith("act:"):
            _, action, slug = data.split(":", 2)
            s = self.vault.get_stream(slug)
            if not s:
                self.edit_message(chat_id, msg_id, "❌ البث غير موجود.", self.main_menu_keyboard())
                return

            wf_file = s.get("workflow_file") or "relay.yml"
            if action == "start":
                s["status"] = "active"
                self.vault.save_stream(slug, s)
                self.gh.cancel_active_runs(s["repo_1"], workflow_file=wf_file)
                self.gh.cancel_active_runs(s["repo_2"], workflow_file=wf_file)
                self.gh.trigger_workflow_dispatch(s["repo_1"], wf_file, "main", {"receive": "false"})
                self.show_stream_detail(chat_id, msg_id, slug)
            elif action == "pause":
                s["status"] = "paused"
                self.vault.save_stream(slug, s)
                self.gh.cancel_active_runs(s["repo_1"], workflow_file=wf_file)
                self.gh.cancel_active_runs(s["repo_2"], workflow_file=wf_file)
                self.show_stream_detail(chat_id, msg_id, slug)
            elif action == "orient":
                threading.Thread(
                    target=self.switch_stream_orientation,
                    args=(chat_id, msg_id, slug),
                    daemon=True,
                ).start()
            elif action == "key":
                self.user_sessions[user_id] = {"step": "edit_key", "slug": slug}
                self.edit_message(
                    chat_id,
                    msg_id,
                    f"🔑 أرسل الآن <b>YouTube Stream Key</b> الجديد للبث <code>{slug}</code>:",
                    [[{"text": "❌ إلغاء", "callback_data": f"strm:{slug}"}]],
                )
            elif action == "delask":
                target_desc = (
                    f"سيتم حذف ملفات الـ Workflow <code>{wf_file}</code> من <code>{s['repo_1']}</code> و <code>{s['repo_2']}</code> وملف الإعدادات."
                    if s.get("hosted_on_masters")
                    else f"سيتم حذف الريبوهين <code>{s['repo_1']}</code> و <code>{s['repo_2']}</code> وملف الإعدادات."
                )
                self.edit_message(
                    chat_id,
                    msg_id,
                    f"⚠️ <b>هل أنت متأكد من حذف البث</b> <code>{slug}</code> <b>نهائياً؟</b>\n{target_desc}",
                    [
                        [{"text": "🗑️ نعم، احذف نهائياً", "callback_data": f"act:delconfirm:{slug}"}],
                        [{"text": "🔙 تراجع", "callback_data": f"strm:{slug}"}],
                    ],
                )
            elif action == "delconfirm":
                self.edit_message(
                    chat_id,
                    msg_id,
                    f"🗑️ جاري إلغاء التشغيلات وحذف البث <code>{slug}</code>...",
                )
                if s.get("orientation") == "portrait" and s.get("pool_id"):
                    pid = s["pool_id"]
                    self.vault.delete_stream(slug)
                    _, pool_streams = self._get_portrait_pools()
                    rem = len(pool_streams.get(pid, []))
                    if rem == 0:
                        self.gh.cancel_active_runs(s["repo_1"], workflow_file=wf_file)
                        self.gh.cancel_active_runs(s["repo_2"], workflow_file=wf_file)
                        if s.get("hosted_on_masters"):
                            wf_path = f".github/workflows/{wf_file}"
                            self.gh.delete_file(s["repo_1"], wf_path, f"Delete empty pool {pid} [skip ci]")
                            self.gh.delete_file(s["repo_2"], wf_path, f"Delete empty pool {pid} [skip ci]")
                        else:
                            self.gh.delete_repo(s["repo_1"])
                            self.gh.delete_repo(s["repo_2"])
                        self.vault.delete_stream(pid)
                        done_del = f"✅ تم حذف البث <code>{slug}</code> وإزالة المجموعة الفارغة <code>{pid}</code> بالكامل."
                    else:
                        done_del = f"✅ تم حذف البث <code>{slug}</code> من <code>{pid}</code> [<b>{rem}/{PORTRAIT_POOL_MAX}</b>] دون التأثير على بقية البثوث."
                    self.edit_message(chat_id, msg_id, done_del, self.main_menu_keyboard())
                    return

                self.gh.cancel_active_runs(s["repo_1"], workflow_file=wf_file)
                self.gh.cancel_active_runs(s["repo_2"], workflow_file=wf_file)
                if s.get("hosted_on_masters"):
                    wf_path = f".github/workflows/{wf_file}"
                    self.gh.delete_file(s["repo_1"], wf_path, f"Delete {wf_file} [skip ci]")
                    self.gh.delete_file(s["repo_2"], wf_path, f"Delete {wf_file} [skip ci]")
                    done_del = (
                        f"✅ تم حذف البث <code>{slug}</code> وملفي <code>{wf_file}</code> من "
                        f"<code>{s['repo_1']}</code> و <code>{s['repo_2']}</code> وملف الإعدادات نهائياً."
                    )
                else:
                    self.gh.delete_repo(s["repo_1"])
                    self.gh.delete_repo(s["repo_2"])
                    done_del = (
                        f"✅ تم حذف البث <code>{slug}</code> ومستودعيه <code>{s['repo_1']}</code> و "
                        f"<code>{s['repo_2']}</code> وملف الإعدادات نهائياً."
                    )
                self.vault.delete_stream(slug)
                self.edit_message(
                    chat_id,
                    msg_id,
                    done_del,
                    self.main_menu_keyboard(),
                )

    def show_add_summary(self, chat_id: int, message_id: Optional[int], draft: dict) -> None:
        orient_ar = "📱 طولي (Portrait)" if draft["orientation"] == "portrait" else "🖥️ عرضي (Landscape 16:9)"
        slug = draft["stream_slug"]
        masked = draft["youtube_stream_key"][:4] + "****" + draft["youtube_stream_key"][-4:]
        text = (
            "📝 <b>ملخص البث الجديد — راجع البيانات قبل الإنشاء:</b>\n\n"
            f"• <b>يوزر تيك توك:</b> <code>@{html.escape(draft['tiktok_username'])}</code>\n"
            f"• <b>YouTube Key:</b> <code>{masked}</code>\n"
            f"• <b>الوضع:</b> {orient_ar}\n"
            f"• <b>الريبوهات:</b> سيتم توليد اسمين عشوائيين معزولين (Public) لبادئة <code>{slug}</code>\n\n"
            "اضغط <b>تأكيد وإنشاء</b> للبدء فوراً:"
        )
        kb = [
            [{"text": "✅ تأكيد وإنشاء", "callback_data": "add:confirm"}],
            [{"text": "❌ إلغاء", "callback_data": "menu:home"}],
        ]
        if message_id:
            self.edit_message(chat_id, message_id, text, kb)
        else:
            self.send_message(chat_id, text, kb)

    def handle_message(self, msg: dict) -> None:
        text = (msg.get("text") or "").strip()
        from_user = msg.get("from", {})
        if not self._is_authorized_admin(from_user, text):
            return
        user_id = from_user["id"]
        chat_id = msg["chat"]["id"]

        if text in ("/start", "/menu", "القائمة"):
            self.user_sessions.pop(user_id, None)
            self.send_main_menu(chat_id)
            return

        sess = self.user_sessions.get(user_id)
        if not sess:
            self.send_main_menu(chat_id)
            return

        step = sess.get("step")
        if step == "tiktok_user":
            username = extract_tiktok_username(text)
            if not username:
                self.send_message(chat_id, "❌ لم يتم التعرف على اليوزر نيم، أرسله مرة أخرى:")
                return
            sess["draft"]["tiktok_username"] = username
            sess["step"] = "stream_key"
            self.send_message(
                chat_id,
                f"➕ <b>إضافة بث جديد (2/4)</b>\n"
                f"تم تحديد الحساب: <code>@{html.escape(username)}</code>\n\n"
                "أرسل الآن <b>YouTube Stream Key</b>:",
            )
            return

        if step == "stream_key":
            if len(text) < 6:
                self.send_message(chat_id, "❌ مفتاح البث قصير جداً، أرسله بشكل صحيح:")
                return
            sess["draft"]["youtube_stream_key"] = text
            sess["step"] = "orient"
            self.send_message(
                chat_id,
                "➕ <b>إضافة بث جديد (3/4)</b>\n\nاختر اتجاه البث المطلوب:",
                [
                    [{"text": "📱 طولي (Portrait)", "callback_data": "add:orient:portrait"}],
                    [{"text": "🖥️ عرضي (Landscape 16:9)", "callback_data": "add:orient:landscape"}],
                    [{"text": "❌ إلغاء", "callback_data": "menu:home"}],
                ],
            )
            return

        if step == "slug":
            sess["draft"]["stream_slug"] = sanitize_slug(text)
            self.show_add_summary(chat_id, None, sess["draft"])
            return

        if step == "edit_key":
            slug = sess["slug"]
            self.user_sessions.pop(user_id, None)
            s = self.vault.get_stream(slug)
            if not s:
                self.send_message(chat_id, "❌ البث غير موجود.", self.main_menu_keyboard())
                return
            s["youtube_stream_key"] = text
            self.vault.save_stream(slug, s)
            self.send_message(
                chat_id,
                f"✅ تم تحديث <b>YouTube Stream Key</b> للبث <code>{slug}</code> وسينعكس فوراً.",
                self.main_menu_keyboard(),
            )

    def poll_forever(self) -> None:
        self.load_initial_state()
        self.persist_bot_state(active_master=MY_NAME)
        last_state_save = time.monotonic()

        log(f"Telegram polling started from update_id={self.last_update_id + 1}")
        while not SHUTDOWN_EVENT.is_set():
            try:
                resp = self.tg.get(
                    f"{self.api_base}/getUpdates",
                    params={
                        "offset": self.last_update_id + 1,
                        "timeout": 12,
                        "allowed_updates": json.dumps(["message", "callback_query"]),
                    },
                    timeout=20,
                )
                if resp.status_code == 409:
                    log("409 Conflict received; waiting 2s...")
                    SHUTDOWN_EVENT.wait(2.0)
                    continue
                if not resp.ok:
                    log(f"getUpdates HTTP {resp.status_code}: {resp.text[:200]}")
                    SHUTDOWN_EVENT.wait(3.0)
                    continue

                updates = resp.json().get("result", [])
                for upd in updates:
                    uid = int(upd["update_id"])
                    if uid > self.last_update_id:
                        self.last_update_id = uid
                    if "callback_query" in upd:
                        self.handle_callback(upd["callback_query"])
                    elif "message" in upd:
                        self.handle_message(upd["message"])

                now = time.monotonic()
                if self.last_update_id != self.last_saved_update_id and (now - last_state_save >= 5.0 or updates):
                    self.persist_bot_state(active_master=MY_NAME)
                    last_state_save = now
            except Exception as exc:
                log(f"Polling error: {exc}")
                SHUTDOWN_EVENT.wait(3.0)

        self.persist_bot_state(active_master=MY_NAME)
        log("Telegram polling stopped cleanly.")


def main() -> None:
    gh_pat = os.environ.get("GH_PAT", "").strip()
    vault_repo = os.environ.get("VAULT_REPO", "").strip()
    if not gh_pat or not vault_repo:
        sys.exit("Missing GH_PAT or VAULT_REPO environment variables")

    vault = MasterVaultClient(gh_pat, vault_repo)
    settings = vault.get_settings()
    bot = TelegramBot(vault, settings)

    if os.path.exists(STANDBY_FLAG_PATH):
        ACTIVE_EVENT.clear()
        log("Starting in STANDBY mode (waiting for /activate from peer master).")
    else:
        ACTIVE_EVENT.set()
        log("Starting in ACTIVE mode.")

    def activate_fn() -> dict:
        was_standby = not ACTIVE_EVENT.is_set()
        try:
            if os.path.exists(STANDBY_FLAG_PATH):
                os.remove(STANDBY_FLAG_PATH)
        except OSError:
            pass
        ACTIVE_EVENT.set()
        return {"activated": True, "was_standby": was_standby, "node": MY_NAME}

    def trigger_shutdown() -> None:
        SHUTDOWN_EVENT.set()
        try:
            bot.tg.close()
        except Exception:
            pass

    def quiesce_fn() -> None:
        log("Quiesce received; saving bot_state and exiting.")
        trigger_shutdown()

    def ready_fn() -> tuple[bool, dict]:
        if not READY_EVENT.is_set():
            return False, {"ok": False, "reason": "initializing"}
        return True, {
            "ok": True,
            "node": MY_NAME,
            "mode": "active" if ACTIVE_EVENT.is_set() else "standby",
        }

    start_control_server(ready_fn=ready_fn, activate_fn=activate_fn, quiesce_fn=quiesce_fn)
    READY_EVENT.set()

    signal.signal(signal.SIGTERM, lambda *_: trigger_shutdown())
    signal.signal(signal.SIGINT, lambda *_: trigger_shutdown())

    standby_since = time.monotonic()
    while not SHUTDOWN_EVENT.is_set() and not ACTIVE_EVENT.is_set():
        if not os.path.exists(STANDBY_FLAG_PATH):
            activate_fn()
            break
        if time.monotonic() - standby_since >= STANDBY_MAX_SEC:
            log("Standby timeout reached; auto-activating.")
            activate_fn()
            break
        SHUTDOWN_EVENT.wait(0.5)

    if not SHUTDOWN_EVENT.is_set():
        bot.poll_forever()


if __name__ == "__main__":
    main()
