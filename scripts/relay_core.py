import base64, datetime, hashlib, json, os, re, secrets, time, urllib.error, urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
try:
    CFG = json.loads((HERE / "relay_config.json").read_text(encoding="utf-8"))
except Exception:
    CFG = {}

API = "https://api.github.com"
OWNER = CFG.get("owner", "abdsdeabd123a-hub")
VAULT = CFG.get("vault", "relay-vault")
MASTERS = CFG.get("masters", ["master-1", "master-2"])
PRIMARY = CFG.get("primary", MASTERS[0])
MAX_POOL_SIZE = int(CFG.get("max_portrait_per_pool", 15))
ACTIVE = ("queued", "in_progress", "waiting", "pending", "requested")
SID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
_TITLE = re.compile(r"\[([a-z0-9][a-z0-9-]*)\](?:\s*<-\s*\d+)?\s*$")
_branches = {}


def token():
    for k in ("RELAY_TOKEN", "GH_PAT", "GH_TOKEN"):
        v = os.environ.get(k, "").strip()
        if v:
            return v
    if os.name == "nt":
        try:
            import winreg
            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
                v = winreg.QueryValueEx(key, "GH_PAT")[0]
                if v:
                    return v.strip()
        except OSError:
            pass
    raise RuntimeError("GH_PAT not found in Windows User environment")


def gh(method, path, body=None, retries=5):
    url = path if path.startswith("http") else API + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    last = None
    for i in range(retries):
        req = urllib.request.Request(url, data=data, method=method, headers={
            "Authorization": "Bearer " + token(),
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "relay-core",
            "Content-Type": "application/json",
        })
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                payload = json.loads(raw) if raw else {}
            except ValueError:
                payload = {"message": raw.decode("utf-8", "replace")}
            last = (e.code, payload)
            msg = str(payload.get("message", "")).lower() if isinstance(payload, dict) else ""
            retry = e.code in (429, 500, 502, 503, 504) or (e.code == 403 and ("rate limit" in msg or "abuse" in msg))
            if retry and i < retries - 1:
                ra = e.headers.get("Retry-After")
                time.sleep(min(int(ra) if ra and ra.isdigit() else 4 * (i + 1) ** 2, 60))
                continue
            return last
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            last = (0, {"message": str(e)})
            time.sleep(2 * (i + 1))
    return last or (0, {"message": "request failed"})


def default_branch(repo):
    if repo not in _branches:
        s, j = gh("GET", "/repos/%s/%s" % (OWNER, repo))
        _branches[repo] = (j or {}).get("default_branch", "main") if s == 200 else "main"
    return _branches[repo]


def _vpath(sid):
    return "/repos/%s/%s/contents/streams/%s.json" % (OWNER, VAULT, sid)


def vault_get(sid):
    s, j = gh("GET", _vpath(sid))
    if s == 200 and j and j.get("content") is not None:
        return json.loads(base64.b64decode(j["content"]).decode("utf-8")), j["sha"]
    return None, None


def vault_state(sid):
    s, _ = gh("GET", _vpath(sid))
    if s == 200:
        return True
    if s == 404:
        s2, _ = gh("GET", "/repos/%s/%s" % (OWNER, VAULT))
        return False if s2 == 200 else None
    return None


def vault_put(sid, data, sha=None):
    body = {
        "message": "relay: upsert " + sid,
        "content": base64.b64encode(json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8")).decode("ascii"),
    }
    if sha:
        body["sha"] = sha
    return gh("PUT", _vpath(sid), body)


def vault_delete(sid):
    _, sha = vault_get(sid)
    if not sha:
        return 404
    s, _ = gh("DELETE", _vpath(sid), {"message": "relay: remove " + sid, "sha": sha})
    return s


def vault_list():
    s, j = gh("GET", "/repos/%s/%s/contents/streams" % (OWNER, VAULT))
    if s != 200 or not isinstance(j, list):
        return []
    return sorted(x["name"][:-5] for x in j if x.get("type") == "file" and x["name"].endswith(".json"))


def vault_all():
    out = {}
    for sid in vault_list():
        d, _ = vault_get(sid)
        if d:
            out[sid] = d
    return out


def runs_for(repo, status):
    out, page = [], 1
    while page <= 5:
        s, j = gh("GET", "/repos/%s/%s/actions/runs?status=%s&per_page=100&page=%d" % (OWNER, repo, status, page))
        if s != 200:
            raise RuntimeError("list runs %s/%s -> HTTP %s %s" % (repo, status, s, (j or {}).get("message")))
        wr = j.get("workflow_runs", [])
        out += wr
        if len(wr) < 100:
            break
        page += 1
    return out


def active_runs(repos=None):
    seen = {}
    for repo in repos or MASTERS:
        for st in ACTIVE:
            for r in runs_for(repo, st):
                r["_repo"] = repo
                seen[r["id"]] = r
    return list(seen.values())


def stream_of(run):
    m = _TITLE.search(run.get("display_title") or run.get("name") or "")
    return m.group(1) if m else None


def dispatch(repo, workflow, inputs, ref=None):
    return gh("POST", "/repos/%s/%s/actions/workflows/%s/dispatches" % (OWNER, repo, workflow),
              {"ref": ref or default_branch(repo), "inputs": {k: str(v) for k, v in inputs.items()}})


def cancel(repo, run_id, force=False):
    return gh("POST", "/repos/%s/%s/actions/runs/%s/%s" % (OWNER, repo, run_id, "force-cancel" if force else "cancel"))


def sanitize(s):
    s = re.sub(r"[^a-z0-9-]+", "-", str(s).lower().lstrip("@")).strip("-")
    return s[:32].strip("-")


def normalize_mode(mode):
    m = (mode or "landscape").strip().lower()
    if m in ("2", "p", "portrait", "vertical", "v", "طولي"):
        return "portrait"
    return "landscape"


def allocate_pool(all_docs, sid):
    existing = all_docs.get(sid) or {}
    cur_pool = existing.get("pool_id")
    counts = {}
    for k, d in all_docs.items():
        if k == sid or d.get("is_pool"):
            continue
        if normalize_mode(d.get("mode")) == "portrait" and d.get("status") == "active":
            pid = d.get("pool_id") or "portrait-pool-1"
            counts[pid] = counts.get(pid, 0) + 1
    if cur_pool and counts.get(cur_pool, 0) < MAX_POOL_SIZE:
        return cur_pool
    idx = 1
    while True:
        pid = "portrait-pool-%d" % idx
        if counts.get(pid, 0) < MAX_POOL_SIZE:
            return pid
        idx += 1


def ensure_pool_doc(pool_id):
    doc, sha = vault_get(pool_id)
    if doc:
        return doc
    m = re.search(r"(\d+)$", pool_id)
    num = int(m.group(1)) if m else 1
    doc = {
        "stream_id": pool_id,
        "pool_id": pool_id,
        "is_pool": True,
        "type": "pool",
        "mode": "portrait",
        "status": "active",
        "repo_1": "%s/%s" % (OWNER, MASTERS[0]),
        "repo_2": "%s/%s" % (OWNER, MASTERS[1]),
        "handoff_port": 36000 + num,
        "handoff_secret": secrets.token_hex(16),
        "updated_at": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    s, j = vault_put(pool_id, doc, sha)
    if s not in (200, 201):
        raise RuntimeError("pool vault write failed: HTTP %s %s" % (s, (j or {}).get("message")))
    return doc


def make_meta(sid, username, youtube_key, rtmp_url="rtmp://a.rtmp.youtube.com/live2", mode="landscape", profile="", pool_id=None, existing=None):
    ex = existing or {}
    m = normalize_mode(mode)
    port = ex.get("handoff_port") or (35000 + (int(hashlib.sha256(sid.encode()).hexdigest()[:6], 16) % 10000))
    secret = ex.get("handoff_secret") or secrets.token_hex(16)
    meta = {
        "stream_id": sid,
        "tiktok_username": username.lstrip("@").strip(),
        "youtube_stream_key": youtube_key.strip(),
        "stream_key": youtube_key.strip(),
        "rtmp_url": (rtmp_url or "rtmp://a.rtmp.youtube.com/live2").strip(),
        "status": "active",
        "mode": m,
        "profile": profile or ("1080x1920" if m == "portrait" else "1080p60"),
        "repo_1": "%s/%s" % (OWNER, MASTERS[0]),
        "repo_2": "%s/%s" % (OWNER, MASTERS[1]),
        "handoff_port": int(port),
        "handoff_secret": secret,
        "updated_at": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if m == "portrait":
        meta["pool_id"] = pool_id or ex.get("pool_id") or "portrait-pool-1"
    return meta


def start_stream(meta):
    m = normalize_mode(meta.get("mode"))
    if m == "portrait":
        pool_id = meta.get("pool_id") or "portrait-pool-1"
        ensure_pool_doc(pool_id)
        live_pool = [r for r in active_runs() if stream_of(r) == pool_id]
        if live_pool:
            return "relay-portrait.yml (already running on %s#%s)" % (live_pool[0]["_repo"], live_pool[0]["id"])
        wf = "relay-portrait.yml"
        inputs = {
            "stream_id": pool_id,
            "tiktok_username": pool_id,
            "handover_from": "",
            "receive": "false",
        }
        s, j = dispatch(PRIMARY, wf, inputs)
        if s != 204:
            raise RuntimeError("dispatch %s/%s -> HTTP %s: %s" % (PRIMARY, wf, s, (j or {}).get("message")))
        return "%s [%s]" % (wf, pool_id)

    wf = "relay.yml"
    inputs = {
        "stream_id": meta["stream_id"],
        "tiktok_username": meta["tiktok_username"],
        "handover_from": "",
        "receive": "false",
    }
    s, j = dispatch(PRIMARY, wf, inputs)
    if s != 204:
        raise RuntimeError("dispatch %s/%s -> HTTP %s: %s" % (PRIMARY, wf, s, (j or {}).get("message")))
    return wf


def wait_for_run(sid, seconds=75):
    doc, _ = vault_get(sid)
    target = (doc.get("pool_id") if doc and normalize_mode(doc.get("mode")) == "portrait" else sid) or sid
    end = time.time() + seconds
    while time.time() < end:
        time.sleep(5)
        for r in active_runs():
            if stream_of(r) == target:
                return r
    return None


def stop_runs(target_id, wait=90, log=print):
    end = time.time() + wait
    force_after = time.time() + 25
    while True:
        live = [r for r in active_runs() if stream_of(r) == target_id]
        if not live:
            log("no active runs for " + target_id)
            return True
        for r in live:
            s, _ = cancel(r["_repo"], r["id"], force=time.time() > force_after)
            log("cancel %s#%s -> HTTP %s" % (r["_repo"], r["id"], s))
        if time.time() > end:
            log("some runs are still active")
            return False
        time.sleep(6)


def remove_stream(sid, log=print):
    doc, _ = vault_get(sid)
    st = vault_delete(sid)
    log("vault: " + ("deleted " + sid if st in (200, 204) else "not found" if st == 404 else "HTTP %s" % st))

    if doc and not doc.get("is_pool") and normalize_mode(doc.get("mode")) == "portrait":
        pool_id = doc.get("pool_id") or "portrait-pool-1"
        all_docs = vault_all()
        remaining = [
            k for k, d in all_docs.items()
            if not d.get("is_pool") and normalize_mode(d.get("mode")) == "portrait" and d.get("pool_id") == pool_id
        ]
        if remaining:
            log("pool %s still has %d active stream(s); worker stops in ~10s without touching others" % (pool_id, len(remaining)))
            return True
        log("pool %s is now empty -> removing pool & stopping runner" % pool_id)
        vault_delete(pool_id)
        return stop_runs(pool_id, log=log)

    return stop_runs(sid, log=log)


def add_stream(meta, force=False, log=print):
    sid = meta["stream_id"]
    all_docs = vault_all()
    existing = all_docs.get(sid)
    _, sha = vault_get(sid) if existing else (None, None)
    m = normalize_mode(meta.get("mode"))

    if m == "landscape":
        live = [r for r in active_runs() if stream_of(r) == sid]
        if (existing or live) and not force:
            raise RuntimeError("stream %s already exists (use --force to restart it)" % sid)
        if live:
            stop_runs(sid, log=log)
        full_meta = make_meta(
            sid, meta["tiktok_username"],
            meta.get("youtube_stream_key") or meta.get("stream_key") or "",
            meta.get("rtmp_url"), mode="landscape", profile=meta.get("profile", "1080p60"),
            existing=existing,
        )
        s, j = vault_put(sid, full_meta, sha)
        if s not in (200, 201):
            raise RuntimeError("vault write failed: HTTP %s %s" % (s, (j or {}).get("message")))
        log("vault: streams/%s.json written (landscape, dedicated runner)" % sid)
        wf = start_stream(full_meta)
        log("dispatched %s/%s" % (PRIMARY, wf))
        return

    if existing and not force:
        raise RuntimeError("portrait stream %s already exists in %s (use --force to update)" % (sid, existing.get("pool_id")))
    pool_id = allocate_pool(all_docs, sid)
    full_meta = make_meta(
        sid, meta["tiktok_username"],
        meta.get("youtube_stream_key") or meta.get("stream_key") or "",
        meta.get("rtmp_url"), mode="portrait", profile=meta.get("profile", "1080x1920"),
        pool_id=pool_id, existing=existing,
    )
    ensure_pool_doc(pool_id)
    s, j = vault_put(sid, full_meta, sha)
    if s not in (200, 201):
        raise RuntimeError("vault write failed: HTTP %s %s" % (s, (j or {}).get("message")))
    in_pool = sum(
        1 for k, d in vault_all().items()
        if not d.get("is_pool") and normalize_mode(d.get("mode")) == "portrait" and d.get("pool_id") == pool_id
    )
    log("vault: streams/%s.json written -> %s (%d/%d slots)" % (sid, pool_id, in_pool, MAX_POOL_SIZE))
    wf = start_stream(full_meta)
    log("runner: %s" % wf)


def _age(r):
    try:
        t = r.get("run_started_at") or r.get("created_at")
        d = time.time() - datetime.datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp()
        return "%dh%02dm" % (d // 3600, (d % 3600) // 60)
    except Exception:
        return "?"


def snapshot():
    data = vault_all()
    live = {}
    for r in active_runs():
        sid = stream_of(r)
        if sid:
            live.setdefault(sid, []).append(r)

    rows = []
    for sid in sorted(data):
        d = data[sid]
        if d.get("is_pool"):
            continue
        m = normalize_mode(d.get("mode"))
        runner_id = d.get("pool_id") if m == "portrait" else sid
        rs = sorted(live.get(runner_id, []), key=lambda r: r["id"])
        if not rs:
            state = "DOWN"
        elif len(rs) > 1:
            state = "HANDOVER"
        elif rs[0]["status"] == "in_progress":
            state = "RUNNING"
        else:
            state = "QUEUED"
        slot = d.get("pool_id", "-") if m == "portrait" else "dedicated"
        rows.append({
            "id": sid,
            "user": d.get("tiktok_username", "?"),
            "mode": m,
            "pool": slot,
            "state": state,
            "where": ", ".join("%s#%s" % (r["_repo"], r["id"]) for r in rs) or "-",
            "age": _age(rs[0]) if rs else "-",
        })

    known_runners = {
        (d.get("pool_id") if normalize_mode(d.get("mode")) == "portrait" else sid)
        for sid, d in data.items() if not d.get("is_pool")
    }
    for runner_id, rs in sorted(live.items()):
        if runner_id not in known_runners:
            rs = sorted(rs, key=lambda r: r["id"])
            rows.append({
                "id": runner_id,
                "user": "-",
                "mode": "pool",
                "pool": runner_id,
                "state": "RUNNING" if rs[0]["status"] == "in_progress" else "QUEUED",
                "where": ", ".join("%s#%s" % (r["_repo"], r["id"]) for r in rs),
                "age": _age(rs[0]),
            })
    return rows
