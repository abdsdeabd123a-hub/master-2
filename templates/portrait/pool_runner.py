#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dynamic Multi-Pool Orchestrator for Portrait Streams (up to 15 concurrent streams per pool)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time

from control_server import start_control_server
from vault_client import VaultStreamClient

STANDBY_FLAG_PATH = os.environ.get("STANDBY_FLAG_PATH", "/tmp/standby_mode")
STANDBY_MAX_SEC = float(os.environ.get("STANDBY_MAX_SEC", "180"))
VAULT_POLL_SEC = float(os.environ.get("VAULT_POLL_SEC", "10"))
MAX_RUNTIME_MIN = float(os.environ.get("MAX_RUNTIME_MIN", "340"))

SHUTDOWN_EVENT = threading.Event()
ACTIVE_EVENT = threading.Event()
QUIESCE_EVENT = threading.Event()
READY_EVENT = threading.Event()

_workers_lock = threading.Lock()
# stream_id -> {"proc": Popen, "sig": tuple}
_workers: dict[str, dict] = {}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [portrait-pool] {msg}", flush=True)


def _kill_worker(stream_id: str, proc: subprocess.Popen, abrupt: bool = False) -> None:
    if proc.poll() is not None:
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
    log(f"Stopped worker for {stream_id} (abrupt={abrupt}).")


def _kill_all_workers(abrupt: bool = False) -> None:
    with _workers_lock:
        items = list(_workers.items())
        _workers.clear()
    for sid, info in items:
        _kill_worker(sid, info["proc"], abrupt=abrupt)


def activate_node() -> dict:
    was_standby = not ACTIVE_EVENT.is_set()
    try:
        if os.path.exists(STANDBY_FLAG_PATH):
            os.remove(STANDBY_FLAG_PATH)
    except OSError:
        pass
    ACTIVE_EVENT.set()
    if was_standby:
        log("Pool activated: STANDBY -> ACTIVE.")
    return {"activated": True, "was_standby": was_standby}


def quiesce_node() -> None:
    log("Quiesce received; abruptly stopping all pool workers without FCUnpublish.")
    QUIESCE_EVENT.set()
    SHUTDOWN_EVENT.set()
    _kill_all_workers(abrupt=True)


def is_ready() -> tuple[bool, dict]:
    if not READY_EVENT.is_set():
        return False, {"ok": False, "reason": "initializing"}
    with _workers_lock:
        active_count = sum(1 for v in _workers.values() if v["proc"].poll() is None)
    return True, {
        "ok": True,
        "pool_id": os.environ.get("POOL_ID") or os.environ.get("STREAM_ID", ""),
        "mode": "active" if ACTIVE_EVENT.is_set() else "standby",
        "workers": active_count,
    }


def _launch_worker(stream_id: str, remaining_min: float) -> subprocess.Popen:
    env = os.environ.copy()
    env["STREAM_ID"] = stream_id
    env["PORTRAIT_WORKER_MODE"] = "1"
    env["MAX_RUNTIME_MIN"] = str(max(5.0, remaining_min))
    script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "portrait_relay.py")
    log(f"Launching portrait worker for {stream_id}...")
    return subprocess.Popen([sys.executable, script], env=env, start_new_session=True)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: (SHUTDOWN_EVENT.set(), _kill_all_workers(False)))
    signal.signal(signal.SIGINT, lambda *_: (SHUTDOWN_EVENT.set(), _kill_all_workers(False)))

    if os.path.exists(STANDBY_FLAG_PATH):
        ACTIVE_EVENT.clear()
        log("Pool starting in STANDBY mode (waiting for /activate).")
    else:
        ACTIVE_EVENT.set()
        log("Pool starting in ACTIVE mode.")

    pool_id = (os.environ.get("POOL_ID") or os.environ.get("STREAM_ID") or "").strip()
    if not pool_id:
        sys.exit("Missing POOL_ID / STREAM_ID")

    vault = VaultStreamClient(stream_id=pool_id)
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
    READY_EVENT.set()

    start_time = time.monotonic()
    deadline = start_time + MAX_RUNTIME_MIN * 60
    standby_since = time.monotonic()
    last_poll = 0.0

    while not SHUTDOWN_EVENT.is_set() and time.monotonic() < deadline:
        now = time.monotonic()
        if not ACTIVE_EVENT.is_set():
            if not os.path.exists(STANDBY_FLAG_PATH):
                activate_node()
            elif now - standby_since >= STANDBY_MAX_SEC:
                log("Standby timeout reached; auto-activating pool.")
                activate_node()

        if now - last_poll >= VAULT_POLL_SEC:
            last_poll = now
            try:
                streams = vault.list_pool_streams(pool_id)
                desired: dict[str, tuple] = {}
                for s in streams:
                    sid = str(s.get("stream_id") or "").strip()
                    if not sid or s.get("status") != "active":
                        continue
                    desired[sid] = (
                        s.get("tiktok_username", ""),
                        s.get("youtube_stream_key", ""),
                        s.get("rtmp_url", ""),
                    )

                with _workers_lock:
                    current_ids = list(_workers.keys())
                # Stop removed, paused, or changed streams without touching others
                for sid in current_ids:
                    with _workers_lock:
                        info = _workers.get(sid)
                    if not info:
                        continue
                    if sid not in desired or info["sig"] != desired[sid]:
                        with _workers_lock:
                            _workers.pop(sid, None)
                        _kill_worker(sid, info["proc"], abrupt=False)

                # Start new or crashed active streams if pool is active
                if ACTIVE_EVENT.is_set():
                    rem_min = (deadline - time.monotonic()) / 60.0
                    if rem_min > 1.0:
                        for sid, sig in desired.items():
                            with _workers_lock:
                                info = _workers.get(sid)
                                need = info is None or info["proc"].poll() is not None
                            if need:
                                proc = _launch_worker(sid, rem_min)
                                with _workers_lock:
                                    _workers[sid] = {"proc": proc, "sig": sig}
            except Exception as exc:
                log(f"Pool vault poll error: {exc}")

        SHUTDOWN_EVENT.wait(2.0)

    _kill_all_workers(abrupt=QUIESCE_EVENT.is_set())
    log("Portrait pool runner exited.")


if __name__ == "__main__":
    main()
