#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Landscape Relay Orchestrator: Vault sync + Standby/Active handoff + Fast Reopen + tiktok_relay.py."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time

from control_server import start_control_server
from tiktok_relay import fetch_tiktok_direct_streams, make_sl_session
from vault_client import VaultStreamClient

STANDBY_FLAG_PATH = os.environ.get("STANDBY_FLAG_PATH", "/tmp/standby_mode")
STANDBY_MAX_SEC = float(os.environ.get("STANDBY_MAX_SEC", "180"))
VAULT_POLL_SEC = float(os.environ.get("VAULT_POLL_SEC", "15"))
FAST_CHECK_SEC = float(os.environ.get("FAST_CHECK_SEC", "4"))
MAX_RUNTIME_MIN = float(os.environ.get("MAX_RUNTIME_MIN", "340"))

SHUTDOWN_EVENT = threading.Event()
ACTIVE_EVENT = threading.Event()
QUIESCE_EVENT = threading.Event()
READY_EVENT = threading.Event()

_proc_lock = threading.Lock()
_relay_proc: subprocess.Popen | None = None
_current_cfg: dict = {}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [landscape-runner] {msg}", flush=True)


def kill_relay(abrupt: bool = False) -> None:
    with _proc_lock:
        proc = _relay_proc
    if proc is None or proc.poll() is not None:
        return
    try:
        sig = signal.SIGKILL if abrupt else signal.SIGTERM
        os.killpg(proc.pid, sig)
        proc.wait(timeout=2 if abrupt else 6)
    except Exception:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except Exception:
            pass


def activate_node() -> dict:
    was_standby = not ACTIVE_EVENT.is_set()
    try:
        if os.path.exists(STANDBY_FLAG_PATH):
            os.remove(STANDBY_FLAG_PATH)
    except OSError:
        pass
    ACTIVE_EVENT.set()
    if was_standby:
        log("Activated node from STANDBY -> ACTIVE.")
    return {"activated": True, "was_standby": was_standby}


def quiesce_node() -> None:
    log("Quiesce signal received; abruptly stopping local relay without FCUnpublish.")
    QUIESCE_EVENT.set()
    SHUTDOWN_EVENT.set()
    kill_relay(abrupt=True)


def is_ready() -> tuple[bool, dict]:
    if not READY_EVENT.is_set():
        return False, {"ok": False, "reason": "initializing"}
    return True, {
        "ok": True,
        "mode": "active" if ACTIVE_EVENT.is_set() else "standby",
        "stream_id": os.environ.get("STREAM_ID", ""),
        "streaming": _relay_proc is not None and _relay_proc.poll() is None,
    }


def is_tiktok_live(session, username: str) -> bool:
    url = f"https://www.tiktok.com/@{username}/live"
    try:
        streams = session.streams(url)
        if streams:
            return True
    except Exception:
        pass
    try:
        direct = fetch_tiktok_direct_streams(session, url)
        return bool(direct)
    except Exception:
        return False


def launch_tiktok_relay(cfg: dict, remaining_min: float) -> subprocess.Popen:
    cmd = [
        sys.executable,
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "tiktok_relay.py"),
        "--mode", "stream",
        "--tiktok-username", cfg["tiktok_username"],
        "--stream-key", cfg["youtube_stream_key"],
        "--rtmp-url", cfg.get("rtmp_url") or "rtmp://a.rtmp.youtube.com/live2",
        "--profile", "1440p60",
        "--bitrate-k", "9500",
        "--intermediate", "1600x900",
        "--preset", "superfast",
        "--tune", "zerolatency",
        "--scale-flags", "lanczos",
        "--no-adaptive",
        "--offline-exit-min", "0.5",
        "--max-runtime-min", str(max(5.0, remaining_min)),
    ]
    log(f"Starting tiktok_relay.py for @{cfg['tiktok_username']} (2560x1440@60, 9500k/11000k, superfast, zerolatency, lanczos)")
    return subprocess.Popen(cmd, start_new_session=True)


def main() -> None:
    global _relay_proc, _current_cfg

    signal.signal(signal.SIGTERM, lambda *_: (SHUTDOWN_EVENT.set(), kill_relay(False)))
    signal.signal(signal.SIGINT, lambda *_: (SHUTDOWN_EVENT.set(), kill_relay(False)))

    if os.path.exists(STANDBY_FLAG_PATH):
        ACTIVE_EVENT.clear()
        log("Starting in STANDBY mode (waiting for /activate).")
    else:
        ACTIVE_EVENT.set()
        log("Starting in ACTIVE mode.")

    vault = VaultStreamClient()
    init_cfg = vault.fetch_stream_config(bypass_cache=True) or {}
    handoff_port = int(init_cfg.get("handoff_port") or os.environ.get("HANDOFF_PORT", "35000"))

    start_control_server(
        ready_fn=is_ready,
        activate_fn=activate_node,
        quiesce_fn=quiesce_node,
        vault_client=vault,
        my_repo=os.environ.get("GITHUB_REPOSITORY", ""),
        bind_ip=os.environ.get("TS_IP", ""),
        port=handoff_port,
    )
    start_time = time.monotonic()
    deadline = start_time + MAX_RUNTIME_MIN * 60
    sl_session = make_sl_session()
    sl_created = time.monotonic()
    last_vault_poll = 0.0
    standby_since = time.monotonic()

    while not SHUTDOWN_EVENT.is_set() and time.monotonic() < deadline:
        now = time.monotonic()

        if not ACTIVE_EVENT.is_set():
            if not os.path.exists(STANDBY_FLAG_PATH):
                activate_node()
            elif now - standby_since >= STANDBY_MAX_SEC:
                log("Standby timeout reached; auto-activating.")
                activate_node()

        if now - last_vault_poll >= VAULT_POLL_SEC or not _current_cfg:
            last_vault_poll = now
            try:
                latest = vault.fetch_stream_config()
                if latest:
                    if not READY_EVENT.is_set():
                        READY_EVENT.set()
                    changed = (
                        latest.get("tiktok_username") != _current_cfg.get("tiktok_username")
                        or latest.get("youtube_stream_key") != _current_cfg.get("youtube_stream_key")
                        or latest.get("rtmp_url") != _current_cfg.get("rtmp_url")
                        or latest.get("status") != _current_cfg.get("status")
                    )
                    _current_cfg = latest
                    if changed and _relay_proc is not None and _relay_proc.poll() is None:
                        log("Vault config changed; restarting active relay process.")
                        kill_relay(abrupt=False)
            except Exception as exc:
                log(f"Vault poll error: {exc}")

        if not _current_cfg or _current_cfg.get("status") != "active":
            if _relay_proc is not None and _relay_proc.poll() is None:
                log("Stream paused in vault; stopping relay.")
                kill_relay(abrupt=False)
            SHUTDOWN_EVENT.wait(3.0)
            continue

        if not ACTIVE_EVENT.is_set():
            SHUTDOWN_EVENT.wait(0.5)
            continue

        with _proc_lock:
            running = _relay_proc is not None and _relay_proc.poll() is None

        if running:
            SHUTDOWN_EVENT.wait(2.0)
            continue

        if now - sl_created >= 600:
            try:
                sl_session.http.close()
            except Exception:
                pass
            sl_session = make_sl_session()
            sl_created = now

        username = _current_cfg.get("tiktok_username", "").lstrip("@")
        if username and is_tiktok_live(sl_session, username):
            rem_min = (deadline - time.monotonic()) / 60.0
            if rem_min <= 1.0:
                break
            with _proc_lock:
                _relay_proc = launch_tiktok_relay(_current_cfg, rem_min)
        else:
            SHUTDOWN_EVENT.wait(FAST_CHECK_SEC)

    kill_relay(abrupt=QUIESCE_EVENT.is_set())
    log("Landscape runner exited.")


if __name__ == "__main__":
    main()
