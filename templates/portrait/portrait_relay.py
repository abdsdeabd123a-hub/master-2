#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Portrait TikTok LIVE -> YouTube RTMP Relay with Fast Reopen, Vault Sync, & Sub-Second Handoff."""

from __future__ import annotations

import asyncio
import gc
import json
import os
if os.environ.get('ALL_PROXY'):
    os.environ.setdefault('HTTPS_PROXY', os.environ['ALL_PROXY'])
    os.environ.setdefault('HTTP_PROXY', os.environ['ALL_PROXY'])
import queue
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Optional

import streamlink

from control_server import start_control_server
from flv_engine import (
    FlvSessionSplicer,
    PACE_BUFFER_SEC,
    PrewarmRingBuffer,
    PrewarmSink,
    QueueStreamReader,
    StreamStalled,
    env_value,
)
from vault_client import VaultStreamClient

try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import ConnectEvent, LiveEndEvent
except Exception:
    TikTokLiveClient = None

QUALITY_PRIORITY = (
    "h264_hd",
    "h264_uhd",
    "1080p60",
    "1080p",
    "720p60",
    "720p",
    "origin",
    "best",
    "h264_sd",
)

COPY_VIDEO = env_value("COPY_VIDEO", 1, int)
FILLER_KBPS = env_value("FILLER_KBPS", 3850, int)
AUDIO_BITRATE = env_value("AUDIO_BITRATE", "128k")
AUDIO_RATE = env_value("AUDIO_RATE", 44100, int)
AUDIO_CHANNELS = 2
BUF_MB = env_value("BUF_MB", 8, int)
FPS = env_value("FPS", 30, int)
VIDEO_BITRATE = env_value("VIDEO_BITRATE", "4500k")
X264_PRESET = env_value("X264_PRESET", "superfast")
CHECK_INTERVAL = env_value("CHECK_INTERVAL", 3.5, float)
LIVE_END_COOLDOWN = env_value("LIVE_END_COOLDOWN", 5, int)
RESTART_DELAY = env_value("RESTART_DELAY", 0.2, float)
CRASH_DELAY = env_value("CRASH_DELAY", 2.0, float)
SESSION_TTL_SEC = env_value("SESSION_TTL_SEC", 600, int)
STREAM_STALL_SECONDS = env_value("STREAM_STALL_SECONDS", 10.0, float)
SOURCE_QUEUE_CHUNKS = env_value("SOURCE_QUEUE_CHUNKS", 16, int)
OFFLINE_CONFIRMATIONS = env_value("OFFLINE_CONFIRMATIONS", 4, int)
OFFLINE_CONFIRM_INTERVAL = env_value("OFFLINE_CONFIRM_INTERVAL", 2.5, float)
WS_OFFLINE_FAILSAFE_SECONDS = env_value("WS_OFFLINE_FAILSAFE_SECONDS", 90.0, float)
VAULT_POLL_SEC = env_value("VAULT_POLL_SEC", 15.0, float)
STANDBY_FLAG_PATH = env_value("STANDBY_FLAG_PATH", "/tmp/standby_mode")
STANDBY_MAX_SEC = env_value("STANDBY_MAX_SEC", 180.0, float)
PREWARM_READY_WAIT_SEC = env_value("PREWARM_READY_WAIT_SEC", 10.0, float)
MAX_RUNTIME_MIN = env_value("MAX_RUNTIME_MIN", 340.0, float)

FLV_ENGINE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flv_engine.py")

SHUTDOWN_EVENT = threading.Event()
HANDOFF_QUIESCE_EVENT = threading.Event()
CLUSTER_ACTIVE_EVENT = threading.Event()
DAEMON_READY_EVENT = threading.Event()
BOOT_TIME = time.monotonic()


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] [portrait-relay] {msg}", flush=True)


def make_session() -> streamlink.Streamlink:
    session = streamlink.Streamlink()
    proxy_url = os.environ.get("TIKTOK_PROXY", "socks5h://127.0.0.1:40000").strip()
    if proxy_url:
        try:
            session.set_option("http-proxy", proxy_url)
        except Exception:
            pass
    try:
        session.set_option("stream-timeout", 15)
        session.set_option("http-timeout", 10)
        session.set_option(
            "http-headers",
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                "Referer": "https://www.tiktok.com/",
            },
        )
    except Exception:
        pass
    return session


def _parse_stream_data_urls(stream_data_raw) -> dict[str, str]:
    if not stream_data_raw:
        return {}
    sd = json.loads(stream_data_raw) if isinstance(stream_data_raw, str) else stream_data_raw
    qualities = sd.get("data") or {}
    out: dict[str, str] = {}
    for q_name, q_obj in qualities.items():
        main = (q_obj or {}).get("main") or {}
        if main.get("flv"):
            out[q_name] = main["flv"]
        elif main.get("hls"):
            out[q_name] = main["hls"]
    return out


def fetch_tiktok_direct_urls(session: streamlink.Streamlink, username: str) -> dict[str, str]:
    try:
        if not session.http.cookies.get("ttwid"):
            session.http.get("https://www.tiktok.com/", timeout=8)
    except Exception:
        pass
    for host in ("https://www.tiktok.com", "https://webcast.tiktok.com"):
        try:
            api_url = f"{host}/api-live/user/room/?aid=1988&uniqueId={username}&sourceType=54"
            r = session.http.get(api_url, timeout=8)
            if r.status_code == 200 and r.text.strip().startswith("{"):
                data = r.json()
                live_room = (data.get("data") or {}).get("liveRoom") or {}
                if live_room.get("status") == 2:
                    raw = ((live_room.get("streamData") or {}).get("pull_data") or {}).get("stream_data")
                    urls = _parse_stream_data_urls(raw)
                    if urls:
                        return urls
        except Exception:
            pass
    try:
        r = session.http.get(f"https://www.tiktok.com/@{username}/live", timeout=10)
        if r.status_code == 200:
            for m in re.finditer(
                r'<script[^>]+id="(?:__UNIVERSAL_DATA_FOR_REHYDRATION__|SIGI_STATE)"[^>]*>(.*?)</script>',
                r.text,
                re.DOTALL,
            ):
                try:
                    stack = [json.loads(m.group(1))]
                    while stack:
                        cur = stack.pop()
                        if isinstance(cur, dict):
                            if cur.get("status") == 4:
                                continue
                            if cur.get("stream_data"):
                                urls = _parse_stream_data_urls(cur["stream_data"])
                                if urls:
                                    return urls
                            stack.extend(cur.values())
                        elif isinstance(cur, list):
                            stack.extend(cur)
                except Exception:
                    pass
    except Exception:
        pass
    return {}


def select_stream(streams: dict):
    for q in QUALITY_PRIORITY:
        if q in streams:
            return q, streams[q]
    for q in streams:
        if q not in ("worst", "h264_ao"):
            return q, streams[q]
    return None, None


def build_persistent_pipeline(target: str, needs_reencode: bool = False) -> str:
    buffer_cmd = ["mbuffer", "-q", "-m", f"{BUF_MB}M"]
    audio_options = [
        "-c:a", "aac",
        "-profile:a", "aac_low",
        "-b:a", AUDIO_BITRATE,
        "-ar", str(AUDIO_RATE),
        "-ac", str(AUDIO_CHANNELS),
        "-af", "aresample=async=1:min_hard_comp=0.100",
    ]

    if not needs_reencode:
        video_options = ["-c:v", "copy"]
        filler_kbps = FILLER_KBPS
    else:
        vf_filter = (
            f"fps={FPS},"
            "scale=w=1080:h=1920:force_original_aspect_ratio=decrease,"
            "pad=1080:1920:(ow-iw)/2:(oh-ih)/2:black,"
            "setsar=1,format=yuv420p"
        )
        video_options = [
            "-vf", vf_filter,
            "-c:v", "libx264",
            "-preset", X264_PRESET,
            "-threads", "2",
            "-profile:v", "high",
            "-level", "4.2",
            "-b:v", VIDEO_BITRATE,
            "-minrate", VIDEO_BITRATE,
            "-maxrate", VIDEO_BITRATE,
            "-bufsize", VIDEO_BITRATE,
            "-x264-params", "nal-hrd=cbr:force-cfr=1:scenecut=0",
            "-r", str(FPS),
            "-fps_mode", "cfr",
            "-g", str(FPS * 2),
            "-keyint_min", str(FPS * 2),
            "-sc_threshold", "0",
        ]
        filler_kbps = 0

    use_pacer = (filler_kbps > 0) or (PACE_BUFFER_SEC > 0)
    ffmpeg_1 = [
        "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning",
        "-stats", "-stats_period", "30",
        "-analyzeduration", "10M", "-probesize", "10M",
        "-fflags", "+genpts+discardcorrupt",
        "-i", "pipe:0",
        "-map", "0:v:0", "-map", "0:a:0?",
        *video_options,
        *audio_options,
        "-max_muxing_queue_size", "4096" if needs_reencode else "2048",
        "-flvflags", "no_duration_filesize",
        "-f", "flv", "pipe:1" if use_pacer else target,
    ]
    commands = [buffer_cmd, ffmpeg_1]
    if use_pacer:
        commands.append([sys.executable, FLV_ENGINE_PATH, "--filler", str(filler_kbps)])
        commands.append([
            "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning",
            "-f", "flv", "-i", "pipe:0",
            "-c", "copy",
            "-flvflags", "no_duration_filesize",
            "-f", "flv", target,
        ])
    return "set -o pipefail; " + " | ".join(shlex.join(cmd) for cmd in commands)


class LiveEndMonitor(threading.Thread):
    def __init__(self, owner: "PortraitRelay"):
        super().__init__(daemon=True, name="ws-live-end")
        self.owner = owner

    def run(self) -> None:
        asyncio.run(self._main())

    async def _main(self) -> None:
        while not self.owner.stop_event.is_set() and not SHUTDOWN_EVENT.is_set():
            if not self.owner.ws_should_connect.is_set():
                self.owner.ws_connected.clear()
                self.owner.stop_event.wait(1.0)
                continue
            try:
                client = TikTokLiveClient(unique_id=f"@{self.owner.user}")

                @client.on(ConnectEvent)
                async def _on_connect(_event):
                    self.owner.ws_connected.set()
                    log(f"@{self.owner.user} [WS] Connected.")

                @client.on(LiveEndEvent)
                async def _on_live_end(_event):
                    log(f"@{self.owner.user} [WS] LiveEndEvent; verifying offline...")
                    off_count = 0
                    for _ in range(5):
                        if self.owner.stop_event.is_set() or SHUTDOWN_EVENT.is_set():
                            return
                        await asyncio.sleep(3)
                        streams, _ = await asyncio.to_thread(self.owner.fetch_sources)
                        if streams:
                            return
                        off_count += 1
                        if off_count >= 3:
                            self.owner.on_live_ended("WebSocket LiveEndEvent + 3 offline checks")
                            return

                if await client.is_live():
                    await client.connect()
                self.owner.ws_connected.clear()
            except Exception:
                self.owner.ws_connected.clear()
            self.owner.stop_event.wait(5)


class PortraitRelay:
    def __init__(self, cfg: dict):
        self.cfg = dict(cfg)
        self.user = cfg["tiktok_username"].lstrip("@")
        self.tiktok_url = f"https://www.tiktok.com/@{self.user}/live"
        rtmp_base = (cfg.get("rtmp_url") or "rtmp://a.rtmp.youtube.com/live2").rstrip("/")
        self.target = f"{rtmp_base}/{cfg['youtube_stream_key']}"
        self.needs_reencode = not bool(COPY_VIDEO)

        self.stop_event = threading.Event()
        self.live_ended_event = threading.Event()
        self.ws_should_connect = threading.Event()
        self.ws_connected = threading.Event()

        self.session_lock = threading.Lock()
        self.session = make_session()
        self.session_created_at = time.monotonic()

        self.proc_lock = threading.Lock()
        self.promote_lock = threading.Lock()
        self.proc: Optional[subprocess.Popen] = None
        self.current_fd = None
        self.current_fd_lock = threading.Lock()

        self.flv_splicer: Optional[FlvSessionSplicer] = None
        self.prewarm_ring: Optional[PrewarmRingBuffer] = None
        self.prewarm_sink: Optional[PrewarmSink] = None
        self.pipeline_live = False
        self.prewarming = False
        self.session_number = 0
        self.total_dup_skipped = 0
        self.last_wait_log = 0.0

    def _rebuild_session(self) -> None:
        try:
            self.session.http.close()
        except Exception:
            pass
        self.session = make_session()
        self.session_created_at = time.monotonic()

    def fetch_sources(self) -> tuple[dict, bool]:
        """Returns (streams_dict, is_direct_url_map)."""
        with self.session_lock:
            if time.monotonic() - self.session_created_at >= SESSION_TTL_SEC:
                self._rebuild_session()
            try:
                streams = self.session.streams(self.tiktok_url)
                if streams:
                    return streams, False
            except Exception:
                pass
            try:
                direct = fetch_tiktok_direct_urls(self.session, self.user)
                if direct:
                    return direct, True
            except Exception:
                pass
            return {}, False

    def start_pipeline(self) -> None:
        with self.proc_lock:
            if self.proc is not None:
                return
            log(f"@{self.user} Starting persistent portrait FFmpeg/RTMP pipeline...")
            ef = open("/tmp/portrait_pipeline_err.log", "w", encoding="utf-8")
            try:
                self.proc = subprocess.Popen(
                    build_persistent_pipeline(self.target, self.needs_reencode),
                    shell=True,
                    executable="/bin/bash",
                    stdin=subprocess.PIPE,
                    stderr=ef,
                    start_new_session=True,
                )
            finally:
                ef.close()

    def write_pipeline_bytes(self, data: bytes) -> None:
        proc = self.proc
        if proc is None or proc.stdin is None or proc.poll() is not None:
            raise BrokenPipeError("Persistent pipeline is not running")
        proc.stdin.write(data)
        proc.stdin.flush()

    def stop_pipeline(self, reason: str = "shutdown", abrupt_handoff: bool = False) -> None:
        with self.proc_lock:
            proc, self.proc = self.proc, None
        if proc is None:
            return
        if abrupt_handoff:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=2)
            except Exception:
                pass
            return
        log(f"@{self.user} Closing pipeline ({reason})...")
        try:
            if proc.stdin:
                proc.stdin.close()
        except Exception:
            pass
        try:
            proc.wait(timeout=8.0)
            return
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            proc.wait(timeout=4)
        except Exception:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except Exception:
                pass

    def promote_from_standby(self) -> bool:
        with self.promote_lock:
            if not self.prewarming or self.prewarm_sink is None or self.pipeline_live:
                return False
            try:
                self.start_pipeline()
                flushed = self.prewarm_sink.activate(self.write_pipeline_bytes)
                self.prewarming = False
                self.pipeline_live = True
                self.ws_should_connect.set()
                log(f"@{self.user} [PREWARM] Promoted to ACTIVE (flushed {flushed}B).")
                return True
            except Exception as exc:
                log(f"@{self.user} [PREWARM] Failed: {exc}")
                self.stop_pipeline("prewarm fail")
                return False

    def is_prewarmed(self) -> bool:
        return bool(self.prewarming and self.prewarm_ring is not None and self.prewarm_ring.is_warm())

    def on_live_ended(self, reason: str = "") -> None:
        if reason:
            log(f"@{self.user} [LIVE_END] {reason}")
        self.live_ended_event.set()
        with self.current_fd_lock:
            fd = self.current_fd
        if fd is not None:
            try:
                fd.close()
            except Exception:
                pass

    def stream_session(self, target_obj, is_direct: bool, sess_num: int) -> None:
        try:
            if is_direct:
                resp = self.session.http.get(target_obj, stream=True, timeout=15)
                resp.raise_for_status()
                resp.raw.decode_content = True
                fd = resp.raw
            else:
                fd = target_obj.open()
        except Exception as exc:
            log(f"@{self.user} Could not open stream session: {exc}")
            return

        with self.current_fd_lock:
            self.current_fd = fd

        chunks: queue.Queue = queue.Queue(maxsize=max(4, SOURCE_QUEUE_CHUNKS))
        done = threading.Event()

        def should_stop() -> bool:
            return (
                self.stop_event.is_set()
                or self.live_ended_event.is_set()
                or SHUTDOWN_EVENT.is_set()
                or done.is_set()
            )

        def reader_thread() -> None:
            try:
                while not should_stop():
                    blk = fd.read(65536)
                    if not blk:
                        chunks.put(("eof", None))
                        return
                    while not should_stop():
                        try:
                            chunks.put(("data", blk), timeout=0.5)
                            break
                        except queue.Full:
                            continue
            except Exception as exc:
                if not should_stop():
                    try:
                        chunks.put(("error", exc), timeout=0.5)
                    except Exception:
                        pass

        threading.Thread(target=reader_thread, daemon=True).start()
        reader = QueueStreamReader(chunks, self.stop_event, self.live_ended_event, STREAM_STALL_SECONDS)

        try:
            if self.flv_splicer is None:
                raise RuntimeError("FLV splicer missing")
            res = self.flv_splicer.process_handle(reader, source_name=f"{self.user}-S{sess_num}")
            if not res.get("empty"):
                self.total_dup_skipped += int(res.get("dropped_dup", 0))
                log(f"@{self.user} [SPLICER] S{sess_num}: offset={res['offset']}ms, dup={res['dropped_dup']}")
        except StreamStalled as exc:
            log(f"@{self.user} [STALL] {exc}")
        except (BrokenPipeError, EOFError, OSError, ValueError, RuntimeError, InterruptedError) as exc:
            if not should_stop():
                log(f"@{self.user} Session {sess_num} ended: {exc}")
        finally:
            done.set()
            with self.current_fd_lock:
                if self.current_fd is fd:
                    self.current_fd = None
            try:
                fd.close()
            except Exception:
                pass

    def run(self) -> None:
        if TikTokLiveClient and self.user:
            LiveEndMonitor(self).start()
        offline_count = 0
        offline_since = None

        try:
            while not self.stop_event.is_set() and not SHUTDOWN_EVENT.is_set():
                if self.prewarming and CLUSTER_ACTIVE_EVENT.is_set():
                    if not self.promote_from_standby():
                        self.prewarming = False
                        self.flv_splicer = None
                        self.stop_event.wait(CRASH_DELAY)
                        continue

                if self.live_ended_event.is_set():
                    self.ws_should_connect.clear()
                    if self.pipeline_live:
                        self.stop_pipeline("TikTok LIVE ended")
                    self.pipeline_live = False
                    self.prewarming = False
                    self.prewarm_ring = None
                    self.prewarm_sink = None
                    self.flv_splicer = None
                    self.session_number = 0
                    offline_count = 0
                    offline_since = None
                    self.live_ended_event.clear()
                    self.stop_event.wait(LIVE_END_COOLDOWN)
                    continue

                is_streaming = self.pipeline_live or self.prewarming
                streams, is_direct = self.fetch_sources()

                if not streams:
                    if not is_streaming:
                        if self.last_wait_log == 0 or time.time() - self.last_wait_log >= 60:
                            log(f"@{self.user} Offline — fast polling every {CHECK_INTERVAL}s...")
                            self.last_wait_log = time.time()
                        self.stop_event.wait(CHECK_INTERVAL)
                        continue
                    if offline_since is None:
                        offline_since = time.monotonic()
                    offline_count += 1
                    if not self.ws_connected.is_set() and offline_count >= OFFLINE_CONFIRMATIONS:
                        self.on_live_ended("Confirmed offline via polling")
                        continue
                    if self.ws_connected.is_set() and (time.monotonic() - offline_since >= WS_OFFLINE_FAILSAFE_SECONDS):
                        self.on_live_ended("WS offline failsafe reached")
                        continue
                    self.stop_event.wait(OFFLINE_CONFIRM_INTERVAL)
                    continue

                offline_count = 0
                offline_since = None
                self.last_wait_log = 0.0
                chosen_q, target_obj = select_stream(streams)
                if target_obj is None:
                    self.stop_event.wait(RESTART_DELAY)
                    continue

                if not self.pipeline_live and not self.prewarming:
                    self.live_ended_event.clear()
                    self.session_number = 0
                    if not CLUSTER_ACTIVE_EVENT.is_set():
                        self.prewarm_ring = PrewarmRingBuffer()
                        self.prewarm_sink = PrewarmSink(self.prewarm_ring)
                        self.flv_splicer = FlvSessionSplicer(self.prewarm_sink.write, allow_hevc=self.needs_reencode)
                        self.prewarming = True
                        self.ws_should_connect.set()
                        log(f"@{self.user} [PREWARM] Buffering GOP in standby ({chosen_q}).")
                    else:
                        self.flv_splicer = FlvSessionSplicer(self.write_pipeline_bytes, allow_hevc=self.needs_reencode)
                        self.start_pipeline()
                        self.pipeline_live = True
                        self.ws_should_connect.set()
                        log(f"@{self.user} [LIVE] Opened portrait RTMP pipeline ({chosen_q}).")

                if self.pipeline_live and self.proc is not None and self.proc.poll() is not None:
                    self.stop_pipeline("downstream exited")
                    self.pipeline_live = False
                    self.flv_splicer = None
                    self.stop_event.wait(CRASH_DELAY)
                    continue

                self.session_number += 1
                self.stream_session(target_obj, is_direct, self.session_number)
                self.stop_event.wait(RESTART_DELAY)
        finally:
            self.ws_should_connect.clear()
            self.stop_pipeline(
                "handoff" if HANDOFF_QUIESCE_EVENT.is_set() else "stopped",
                abrupt_handoff=HANDOFF_QUIESCE_EVENT.is_set(),
            )


def main() -> None:
    if hasattr(signal, "SIGPIPE"):
        signal.signal(signal.SIGPIPE, signal.SIG_IGN)

    if len(sys.argv) >= 3 and sys.argv[1] in ("--filler", "--test-files"):
        from flv_engine import main_cli
        main_cli()
        return

    if os.path.exists(STANDBY_FLAG_PATH):
        CLUSTER_ACTIVE_EVENT.clear()
        log("Starting in STANDBY/PREWARM mode.")
    else:
        CLUSTER_ACTIVE_EVENT.set()
        log("Starting in ACTIVE mode.")

    active_relay: Optional[PortraitRelay] = None
    active_thread: Optional[threading.Thread] = None
    relay_lock = threading.Lock()

    def activate_fn() -> dict:
        was_standby = not CLUSTER_ACTIVE_EVENT.is_set()
        try:
            if os.path.exists(STANDBY_FLAG_PATH):
                os.remove(STANDBY_FLAG_PATH)
        except OSError:
            pass
        CLUSTER_ACTIVE_EVENT.set()
        promoted = False
        with relay_lock:
            if active_relay is not None:
                promoted = active_relay.promote_from_standby()
        return {"activated": True, "was_standby": was_standby, "promoted": promoted}

    def quiesce_fn() -> None:
        HANDOFF_QUIESCE_EVENT.set()
        SHUTDOWN_EVENT.set()
        with relay_lock:
            if active_relay is not None:
                active_relay.stop_event.set()
                active_relay.on_live_ended("handoff quiesce")
                active_relay.stop_pipeline("handoff quiesce", abrupt_handoff=True)

    def ready_fn() -> tuple[bool, dict]:
        if not DAEMON_READY_EVENT.is_set():
            return False, {"ok": False, "reason": "initializing"}
        with relay_lock:
            r = active_relay
        if not CLUSTER_ACTIVE_EVENT.is_set() and r is not None:
            elapsed = time.monotonic() - BOOT_TIME
            if elapsed < PREWARM_READY_WAIT_SEC and r.prewarming and not r.is_prewarmed():
                return False, {"ok": False, "mode": "standby", "reason": "prewarming GOP"}
        return True, {
            "ok": True,
            "mode": "active" if CLUSTER_ACTIVE_EVENT.is_set() else "standby",
            "live": bool(r and r.pipeline_live),
            "prewarmed": bool(r and r.is_prewarmed()),
        }

    vault = VaultStreamClient()
    worker_mode = os.environ.get("PORTRAIT_WORKER_MODE", "0") == "1"
    if not worker_mode:
        init_cfg = vault.fetch_stream_config(bypass_cache=True) or {}
        handoff_port = int(init_cfg.get("handoff_port") or os.environ.get("HANDOFF_PORT", "35000"))

        start_control_server(
            ready_fn=ready_fn,
            activate_fn=activate_fn,
            quiesce_fn=quiesce_fn,
            vault_client=vault,
            my_repo=os.environ.get("GITHUB_REPOSITORY", ""),
            bind_ip=os.environ.get("TS_IP", ""),
            port=handoff_port,
        )
    signal.signal(signal.SIGTERM, lambda *_: SHUTDOWN_EVENT.set())
    signal.signal(signal.SIGINT, lambda *_: SHUTDOWN_EVENT.set())
    deadline = BOOT_TIME + MAX_RUNTIME_MIN * 60
    last_cfg: dict = {}
    last_poll = 0.0
    standby_since = time.monotonic()

    while not SHUTDOWN_EVENT.is_set() and time.monotonic() < deadline:
        now = time.monotonic()
        if not CLUSTER_ACTIVE_EVENT.is_set():
            if not os.path.exists(STANDBY_FLAG_PATH):
                activate_fn()
            elif now - standby_since >= STANDBY_MAX_SEC:
                log("Standby timeout reached; auto-activating.")
                activate_fn()

        if now - last_poll >= VAULT_POLL_SEC or not last_cfg:
            last_poll = now
            try:
                latest = vault.fetch_stream_config()
                if latest:
                    DAEMON_READY_EVENT.set()
                    changed = (
                        latest.get("tiktok_username") != last_cfg.get("tiktok_username")
                        or latest.get("youtube_stream_key") != last_cfg.get("youtube_stream_key")
                        or latest.get("rtmp_url") != last_cfg.get("rtmp_url")
                        or latest.get("status") != last_cfg.get("status")
                    )
                    last_cfg = latest
                    if changed:
                        with relay_lock:
                            if active_relay is not None:
                                active_relay.stop_event.set()
                                active_relay.on_live_ended("vault config updated")
                        if active_thread is not None:
                            active_thread.join(timeout=10)
                        with relay_lock:
                            active_relay = None
                            active_thread = None
            except Exception as exc:
                log(f"Vault poll error: {exc}")

        is_active_cfg = bool(last_cfg and last_cfg.get("status") == "active")
        with relay_lock:
            need_start = is_active_cfg and (active_thread is None or not active_thread.is_alive())
            if need_start:
                active_relay = PortraitRelay(last_cfg)
                active_thread = threading.Thread(target=active_relay.run, daemon=True)
                active_thread.start()

        gc.collect()
        SHUTDOWN_EVENT.wait(2.0)

    with relay_lock:
        if active_relay is not None:
            active_relay.stop_event.set()
            active_relay.on_live_ended("shutdown")
    if active_thread is not None:
        active_thread.join(timeout=8)


if __name__ == "__main__":
    main()
