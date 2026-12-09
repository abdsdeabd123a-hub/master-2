import os, random, subprocess, sys, tempfile, time
from pathlib import Path
import relay_core as rc

SID = (os.environ.get("STREAM_ID") or os.environ.get("POOL_ID") or os.environ.get("RELAY_STREAM_ID") or "").strip()
RUN_ID = os.environ.get("GITHUB_RUN_ID", "0")
PEER = os.environ.get("HANDOVER_FROM", "").strip()
REPO = os.environ.get("GITHUB_REPOSITORY", "")
STATE = Path(os.environ.get("RUNNER_TEMP") or tempfile.gettempdir()) / "relay-state" / ("%s-%s" % (SID or "x", RUN_ID))


def log(*a):
    print(time.strftime("%H:%M:%S"), "[relay]", *a, flush=True)


def set_env(pairs):
    p = os.environ.get("GITHUB_ENV")
    if not p:
        return
    with open(p, "a", encoding="utf-8") as f:
        for k, v in pairs.items():
            f.write("%s=%s\n" % (k, v))


def cmd_bootstrap():
    if not rc.SID_RE.match(SID):
        log("ERROR: invalid stream_id %r" % SID)
        sys.exit(1)
    me = int(RUN_ID)
    jitter = random.randint(330, 345)

    cfg = None
    for _ in range(4):
        cfg, _ = rc.vault_get(SID)
        if cfg or rc.vault_state(SID) is False:
            break
        time.sleep(3)
    if not cfg:
        if rc.vault_state(SID) is False:
            log("streams/%s.json missing from relay-vault -> exiting cleanly." % SID)
            set_env({"RELAY_SKIP": "1"})
            return
        log("ERROR: cannot read relay-vault")
        sys.exit(1)

    try:
        dups = [r for r in rc.active_runs() if r["id"] != me and rc.stream_of(r) == SID and str(r["id"]) != PEER]
    except Exception as e:
        log("WARN guard query failed (%s) -> continuing" % e)
        dups = []
    older = [r for r in dups if r["id"] < me]
    for r in dups:
        log("other active run for %s: %s#%s (%s)" % (SID, r["_repo"], r["id"], r["status"]))
    if older:
        log("Duplicate Run Guard: older active run exists for %s -> exiting cleanly." % SID)
        set_env({"RELAY_SKIP": "1"})
        return

    set_env({
        "RELAY_STREAM_ID": SID,
        "POOL_ID": SID,
        "RELAY_SKIP": "0",
        "RELAY_T0": str(int(time.time())),
        "MAX_RUNTIME_MIN": str(jitter),
        "HANDOFF_MIN": str(jitter),
    })
    log("bootstrap ok: target=%s run=%s handover_from=%s jitter_min=%d" % (SID, RUN_ID, PEER or "-", jitter))


def kill_local_relay():
    for pat in ("pool_runner.py", "runner.py", "tiktok_relay.py", "portrait_relay.py", "streamlink", "ffmpeg"):
        try:
            subprocess.run(["pkill", "-KILL", "-f", pat], check=False)
        except Exception:
            pass


def cmd_vault_watch():
    t0 = float(os.environ.get("RELAY_T0") or time.time())
    misses = 0
    log("vault-watch started for %s" % SID)
    while time.time() < t0 + 7 * 3600:
        time.sleep(random.randint(25, 35))
        if (STATE / "stop.flag").exists():
            return
        st = rc.vault_state(SID)
        misses = misses + 1 if st is False else 0
        if misses >= 2:
            STATE.mkdir(parents=True, exist_ok=True)
            (STATE / "stop.flag").write_text("vault_deleted")
            log("streams/%s.json removed from vault -> killing local relay and cancelling run" % SID)
            kill_local_relay()
            time.sleep(2)
            try:
                rc.cancel(REPO.split("/")[-1], RUN_ID)
            except Exception as e:
                log("cancel failed:", e)
            return


def cmd_start_watch():
    STATE.mkdir(parents=True, exist_ok=True)
    logf = open(STATE / "vault-watch.log", "ab")
    subprocess.Popen(
        [sys.executable, os.path.abspath(__file__), "vault-watch"],
        stdout=logf,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        env=os.environ.copy(),
        start_new_session=True,
    )
    log("vault-watch spawned")


def cmd_should_dispatch():
    try:
        if (STATE / "stop.flag").exists():
            sys.exit(1)
        if rc.vault_state(SID) is False:
            sys.exit(1)
    except Exception:
        pass
    sys.exit(0)


def cmd_peer_active():
    if len(sys.argv) < 4:
        print(0)
        return
    repo_short = sys.argv[2].split("/")[-1]
    sid = sys.argv[3].strip()
    me = int(RUN_ID) if RUN_ID.isdigit() else 0
    try:
        runs = [r for r in rc.active_runs([repo_short]) if r["id"] != me and rc.stream_of(r) == sid]
        print(len(runs))
    except Exception:
        print(0)


def cmd_logs():
    f = STATE / "vault-watch.log"
    if f.exists():
        print(f.read_text(errors="replace")[-4000:])


COMMANDS = {
    "bootstrap": cmd_bootstrap,
    "start-watch": cmd_start_watch,
    "vault-watch": cmd_vault_watch,
    "should-dispatch": cmd_should_dispatch,
    "peer-active": cmd_peer_active,
    "logs": cmd_logs,
}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS:
        sys.exit("usage: relay_ops.py {%s}" % "|".join(COMMANDS))
    COMMANDS[sys.argv[1]]()
