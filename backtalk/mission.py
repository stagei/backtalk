# backtalk: talk to your agent out loud.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""Mission runner: hand a long task to a Copilot agent and stream everything
it does (thinking, tool calls, replies, plain-English explanations) to
.voice_mission/<id>/mission.json, which the visualizer draws as a live canvas.
Any number of missions run in parallel; at most one may edit Jarvis itself.
A mission that cannot start yet (another self-edit mission is running, or a
Jarvis restart is pending) is QUEUED: it shows as a dormant pill and starts
by itself, oldest first (higher priority first), when the way is clear.

  python -m backtalk.mission run <id>   runs .voice_mission/<id>/task.json
  python -m backtalk.mission stop [id]  stops/cancels one, or all (+ queue)
  python -m backtalk.mission pump       starts whatever queued can start

From code: mission.launch(task, title, model, max_s, then, queue=True,
priority=0) -> (id, None) started | (id, "queued") | (None, reason) when
queue=False; mission.stop(id=None), mission.cancel(id), mission.queue_list(),
mission.pump(), mission.recover(), mission.mark_solved(id),
mission.resume(id, note). max_s is a hard time cap; `then` ({"model",
"max_s"}) starts a follow-up mission when the cap is hit.
"""
import asyncio
import contextlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time

from copilot import CopilotClient
from copilot._generated.rpc import PermissionDecisionApproveOnce
from copilot.session_events import (AssistantIntentData, AssistantMessageData,
                                    AssistantMessageDeltaData,
                                    AssistantReasoningData,
                                    AssistantReasoningDeltaData,
                                    SessionErrorData, SessionIdleData,
                                    ToolExecutionCompleteData,
                                    ToolExecutionStartData)

from backtalk.brain_copilot import _github_token
from backtalk.config import CFG, popen_window_kwargs

DIR = os.environ.get("BACKTALK_MISSION_DIR") or os.path.join(
    CFG["signals_dir"], ".voice_mission")
HOME = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))
# Restart-Jarvis.ps1 writes this instead of restarting while missions run
# (the restart kills every runner); pump() fires it once none are running.
RESTART = os.path.join(DIR, "restart_pending.json")
RESTART_SCRIPT = os.environ.get("BACKTALK_RESTART_SCRIPT") or os.path.join(
    HOME, "Restart-Jarvis.ps1")
QLOG = os.path.join(DIR, "queue.log")
_Q_LOCK = os.path.join(DIR, "queue.lock")
MAX_EVENTS = 400
EXPLAIN_EVERY_S = int(CFG.get("mission_explain_s", 300))
CLOSE_AFTER_S = 600   # a finished mission leaves the list after this long
# Only one mission at a time may edit Jarvis itself (this repo and the
# vault); research and every other kind can run in unlimited numbers.
SELF_WORDS = re.compile(r"\b(jarvis|backtalk|visualizer|voice line|"
                        r"vault|barehands)\b", re.I)
_SECRET = re.compile(r"(gh[pousr]_[A-Za-z0-9]{20,}|sk-[A-Za-z0-9_-]{20,}|"
                     r"(?i:(?:token|password|secret|api[_-]?key)\s*[=:]\s*)"
                     r"\S+)")


def _clip(s, n):
    s = _SECRET.sub("[redacted]", str(s or "")).strip()
    return s if len(s) <= n else s[:n - 1] + "\u2026"


def mdir(mid):
    return os.path.join(DIR, mid)


def read(mid):
    try:
        with open(os.path.join(mdir(mid), "mission.json"),
                  encoding="utf-8") as f:
            m = json.load(f)
    except (OSError, ValueError):
        return None
    if m.get("status") == "running" and time.time() - m.get(
            "updated", 0) > 45:
        m["status"] = "lost"
    return m


def all_missions(recent_s=24 * 3600):
    out = []
    try:
        names = os.listdir(DIR)
    except OSError:
        return out
    for n in names:
        m = read(n)
        if m and (m["status"] in ("running", "queued")
                  or time.time() - m.get("updated", 0) < recent_s):
            out.append(m)
    out.sort(key=lambda m: m.get("started", 0))
    return out


def running_list():
    return [m for m in all_missions() if m["status"] == "running"]


def queue_list():
    """Queued missions in the order they will start: higher priority
    first, then oldest first."""
    q = [m for m in all_missions() if m["status"] == "queued"]
    q.sort(key=lambda m: (-int(m.get("priority") or 0),
                          m.get("queued_at") or 0, m["id"]))
    return q


def _qlog(msg):
    try:
        os.makedirs(DIR, exist_ok=True)
        with open(QLOG, "a", encoding="utf-8") as f:
            f.write(time.strftime("%Y-%m-%d %H:%M:%S  ") + msg + "\n")
    except OSError:
        pass


def _write_state(mid, m):
    """Atomic mission.json write for states the runner does not own
    (queued, cancelled, recovered)."""
    os.makedirs(mdir(mid), exist_ok=True)
    path = os.path.join(mdir(mid), "mission.json")
    tmp = f"{path}.{os.getpid()}.q.tmp"
    data = json.dumps(m)
    for attempt in range(8):
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
            os.replace(tmp, path)
            return
        except OSError:
            time.sleep(0.05 * (attempt + 1))
    with open(path, "w", encoding="utf-8") as f:
        f.write(data)


def _raw(mid):
    try:
        with open(os.path.join(mdir(mid), "mission.json"),
                  encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _event(m, kind, text):
    evs = m.setdefault("events", [])
    n = max([e.get("n", 0) for e in evs] or [0]) + 1
    evs.append({"n": n, "t": time.time(), "kind": kind,
                "text": _clip(text, 2500)})


# ---- registry: the live list of missions, numbered ----------------------
# registry.json is the first file to read for mission state. A mission is
# added when launched and removed when it finishes ("done"). Stopped, failed
# and lost ones stay until the close button is pressed (the face drops a
# `dismissed` marker in the mission's folder, picked up by the next sync) or
# CLOSE_AFTER_S passes.
REG = os.path.join(DIR, "registry.json")
_REG_LOCK = REG + ".lock"


def _entry(num, mid, title, task, status, started, **extra):
    return {"num": num, "id": mid, "title": title, "task": _clip(task, 300),
            "status": status, "started": started, **extra}


def _seed():
    """First run: number the missions already on disk by start order."""
    found = []
    try:
        names = os.listdir(DIR)
    except OSError:
        names = []
    for n in names:
        try:
            with open(os.path.join(mdir(n), "task.json"),
                      encoding="utf-8") as f:
                t = json.load(f)
        except (OSError, ValueError):
            continue
        m = read(n) or {}
        found.append((m.get("started") or os.path.getmtime(
            os.path.join(mdir(n), "task.json")), n, t, m))
    found.sort()
    reg = {"next": len(found) + 1, "missions": []}
    for i, (st, n, t, m) in enumerate(found, 1):
        status = m.get("status", "lost")
        if status not in ("done", "cancelled"):
            reg["missions"].append(_entry(
                i, n, t.get("title") or _title(t["task"]), t["task"],
                status, st))
    return reg


def _sync(reg):
    keep = []
    for e in reg["missions"]:
        if os.path.exists(os.path.join(mdir(e["id"]), "dismissed")):
            continue
        m = read(e["id"])
        if m is None:
            if time.time() - e.get("started", 0) < 120:
                keep.append(e)   # runner has not written mission.json yet
            continue
        if m["status"] in ("done", "cancelled"):
            continue
        if m["status"] not in ("running", "queued") and time.time() - m.get(
                "updated", 0) > CLOSE_AFTER_S:
            continue   # finished more than ten minutes ago: auto-close
        e["status"] = m["status"]
        e["title"] = m.get("title") or e["title"]
        e.pop("queue_pos", None)
        if m["status"] == "queued":
            e["priority"] = int(m.get("priority") or 0)
            e["queued_at"] = m.get("queued_at") or e.get("started")
        keep.append(e)
    known = {e["id"] for e in keep} | {e["id"] for e in reg["missions"]}
    for m in running_list():
        if m["id"] not in known and not os.path.exists(
                os.path.join(mdir(m["id"]), "dismissed")):
            keep.append(_entry(reg["next"], m["id"], m.get("title", ""),
                               m.get("task", ""), "running",
                               m.get("started", time.time())))
            reg["next"] += 1
    for pos, m in enumerate(queue_list(), 1):
        for e in keep:
            if e["id"] == m["id"]:
                e["queue_pos"] = pos
    reg["missions"] = sorted(keep, key=lambda e: e["num"])
    reg["restart_pending"] = restart_pending()


def _reg_edit(fn):
    os.makedirs(DIR, exist_ok=True)
    t0 = time.time()
    while True:
        try:
            os.close(os.open(_REG_LOCK, os.O_CREAT | os.O_EXCL))
            break
        except (FileExistsError, PermissionError):
            # PermissionError: Windows refuses the create while the last
            # holder's delete of the lock is still pending
            if time.time() - t0 > 60:
                raise TimeoutError("registry lock is busy")
            # Only a lock nobody has held for 10 s was left by a crashed
            # holder. A live holder can need several seconds (the replace
            # below retries while a reader has the file open).
            try:
                if time.time() - os.path.getmtime(_REG_LOCK) > 10:
                    os.remove(_REG_LOCK)
                    continue
            except OSError:
                pass
            time.sleep(0.05)
    try:
        try:
            with open(REG, encoding="utf-8") as f:
                reg = json.load(f)
            if not isinstance(reg.get("missions"), list):
                raise ValueError
        except (OSError, ValueError, AttributeError):
            reg = _seed()
        fn(reg)
        tmp = f"{REG}.{os.getpid()}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(reg, f, indent=2)
        # Windows refuses the replace while a reader holds registry.json
        # open (WinError 5). Readers come and go fast, so retry often for up
        # to 5 s (well under the 10 s after which the lock counts as dead).
        give_up = time.time() + 5
        while True:
            try:
                os.replace(tmp, REG)
                break
            except PermissionError:
                if time.time() > give_up:
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass
                    raise
                time.sleep(0.02)
        return reg["missions"]
    finally:
        try:
            os.remove(_REG_LOCK)
        except OSError:
            pass


def registry():
    """Synced registry entries (also the startup read)."""
    return _reg_edit(_sync)


def _register(mid, title, task, status="running", **extra):
    def add(reg):
        if not any(e["id"] == mid for e in reg["missions"]):
            reg["missions"].append(_entry(reg["next"], mid, title, task,
                                          status, time.time(), **extra))
            reg["next"] += 1
    _reg_edit(add)


def _reg_status(mid, status):
    def upd(reg):
        for e in reg["missions"]:
            if e["id"] == mid:
                e["status"] = status
        _sync(reg)
    _reg_edit(upd)


def resume_brief():
    """Plain-English 'where we left off' for every mission in the registry,
    built from the narrator's last explanation (else the last intent)."""
    parts = []
    for e in registry():
        m = read(e["id"]) or {}
        last = next((ev["text"] for ev in reversed(m.get("events", []))
                     if ev.get("kind") == "explain"), "") or m.get("intent", "")
        last = re.sub(r"\s+", " ", last).strip()
        if len(last) > 260:
            last = last[:260].rsplit(" ", 1)[0] + "..."
        state = {"running": "is still running", "lost": "lost contact when we quit",
                 "stopped": "was stopped", "failed": "failed",
                 "queued": f"is queued, number {e.get('queue_pos', '?')} "
                           "in line"}.get(e["status"], e["status"])
        parts.append(f"Mission {e['num']} {state}."
                     + (f" Last I knew: {last}" if last else ""))
    return " ".join(parts)


def num_to_id(num):
    for e in registry():
        if e["num"] == num:
            return e["id"], e["status"]
    return None, None


def is_self_task(task: str) -> bool:
    return bool(SELF_WORDS.search(task))


def _self_running() -> bool:
    """A self-edit mission is live, including one launched seconds ago whose
    runner has not written mission.json yet."""
    try:
        names = os.listdir(DIR)
    except OSError:
        return False
    for n in names:
        m = read(n)
        if m:
            if m["status"] == "running" and m.get("self"):
                return True
            continue
        try:
            tp = os.path.join(mdir(n), "task.json")
            if time.time() - os.path.getmtime(tp) < 60:
                with open(tp, encoding="utf-8") as f:
                    if json.load(f).get("self"):
                        return True
        except (OSError, ValueError):
            pass
    return False


def _title(task):
    first = re.split(r"[.\n]", task.strip(), 1)[0]
    return _clip(first, 44)


# Runs in a short-lived python that starts the real process and exits at
# once. The real process is then nobody's child: Restart-Jarvis stops the
# voice line with taskkill /T, which follows parent pids and used to take
# every runner the voice line (or a shell under it) had started.
_LAUNCHER = r"""
import json, subprocess, sys
a = json.loads(sys.argv[1])
kw = dict(cwd=a["cwd"], close_fds=True, stdin=subprocess.DEVNULL)
if a["show"] is not None:
    si = subprocess.STARTUPINFO()
    si.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    si.wShowWindow = a["show"]
    kw["startupinfo"] = si
with open(a["log"], "ab") as log:
    kw.update(stdout=log, stderr=log)
    try:
        p = subprocess.Popen(a["argv"], creationflags=a["flags"] | 0x01000000, **kw)
    except OSError:
        p = subprocess.Popen(a["argv"], creationflags=a["flags"], **kw)
print(p.pid)
"""


def _spawn_detached(argv, cwd, log_path):
    """Start argv with no parent left behind (Windows); returns its pid, or
    None when the launcher failed and it was started directly instead."""
    if os.name == "nt":
        wkw = popen_window_kwargs()
        flags = wkw["creationflags"] | subprocess.CREATE_NEW_PROCESS_GROUP
        si = wkw.get("startupinfo")
        spec = json.dumps({"argv": argv, "cwd": cwd, "log": log_path,
                           "flags": flags,
                           "show": si.wShowWindow if si else None})
        run = [sys.executable, "-c", _LAUNCHER, spec]
        try:
            try:
                r = subprocess.run(run, cwd=cwd, stdin=subprocess.DEVNULL,
                                   capture_output=True, timeout=30,
                                   creationflags=subprocess.CREATE_NO_WINDOW
                                   | subprocess.CREATE_BREAKAWAY_FROM_JOB)
            except OSError:
                r = subprocess.run(run, cwd=cwd, stdin=subprocess.DEVNULL,
                                   capture_output=True, timeout=30,
                                   creationflags=subprocess.CREATE_NO_WINDOW)
            if r.returncode == 0:
                return int(r.stdout.strip())
            _qlog(f"launcher failed ({r.returncode}), starting directly: "
                  + r.stderr.decode("utf-8", "replace")[-300:])
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            _qlog(f"launcher failed ({e!r}), starting directly")
    _spawn_direct(argv, cwd, log_path)
    return None


def _spawn_direct(argv, cwd, log_path):
    flags = 0
    errlog = open(log_path, "ab")
    kw = dict(cwd=cwd, close_fds=True, stdin=subprocess.DEVNULL,
              stdout=errlog, stderr=errlog)
    if os.name == "nt":
        # NOT DETACHED_PROCESS: a runner with no console at all makes every
        # console child it spawns without flags open a brand-new visible
        # window. CREATE_NO_WINDOW gives it an invisible console those
        # children inherit; minimized/normal give it a window of its own.
        wkw = popen_window_kwargs()
        flags = wkw.pop("creationflags") | subprocess.CREATE_NEW_PROCESS_GROUP
        kw.update(wkw)
    try:
        # leave the caller's job object, or the runner dies when a tool
        # call that spawned it is interrupted
        subprocess.Popen(argv, creationflags=flags
                         | getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB",
                                   0), **kw)
    except OSError:
        subprocess.Popen(argv, creationflags=flags, **kw)
    finally:
        errlog.close()


def _spawn(mid):
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    # the runner's stderr is kept: a runner that dies silently is how a
    # mission ends up "lost" with no explanation
    _spawn_detached([sys.executable, "-m", "backtalk.mission", "run", mid],
                    root, os.path.join(mdir(mid), "runner.log"))


# ---- the queue ----------------------------------------------------------
# Every launch is written as "queued" first; pump() then starts whatever may
# start, under queue.lock so two pumps (a finishing runner, the voice line's
# 30 s watcher, a launch) never start the same mission twice. A queued
# mission's mission.json is a stub with status "queued" (no heartbeat);
# starting it flips the stub to "running" before the runner is spawned.

@contextlib.contextmanager
def _qlock(wait_s=15):
    os.makedirs(DIR, exist_ok=True)
    t0 = time.time()
    while True:
        try:
            os.close(os.open(_Q_LOCK, os.O_CREAT | os.O_EXCL))
            break
        except (FileExistsError, PermissionError):   # see _reg_edit
            try:   # a crashed holder left it behind
                if time.time() - os.path.getmtime(_Q_LOCK) > 30:
                    os.remove(_Q_LOCK)
                    continue
            except OSError:
                pass
            if time.time() - t0 > wait_s:
                raise TimeoutError("mission queue lock is busy")
            time.sleep(0.05)
    try:
        yield
    finally:
        try:
            os.remove(_Q_LOCK)
        except OSError:
            pass


def restart_pending():
    """The deferred restart Restart-Jarvis.ps1 left, or None."""
    try:
        with open(RESTART, encoding="utf-8-sig") as f:
            r = json.load(f)
        return r if isinstance(r, dict) else {"requested": 0}
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {"requested": 0}


def _fire_restart():
    pend = restart_pending() or {}
    # Claim it atomically: Restart-Jarvis's fallback waiter races for the
    # same file. No claim, no fire; the next pump tries again.
    for attempt in range(10):
        try:
            os.replace(RESTART, RESTART + ".firing")
            break
        except FileNotFoundError:
            return
        except OSError:
            if attempt == 9:
                _qlog("restart: pending restart is held open, retrying "
                      "on the next pump")
                return
            time.sleep(0.1)
    try:
        os.remove(RESTART + ".firing")
    except OSError:
        pass
    args = [str(a) for a in (pend.get("args") or [])
            if re.fullmatch(r"-?[A-Za-z]+", str(a))]
    if RESTART_SCRIPT.lower().endswith(".py"):
        argv = [sys.executable, RESTART_SCRIPT] + args
    else:
        shell = shutil.which("pwsh") or shutil.which("powershell") or "pwsh"
        argv = [shell, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                RESTART_SCRIPT, "-Now"] + args
    _qlog("restart: no mission running any more, firing the deferred "
          "restart " + " ".join(args))
    _spawn_detached(argv, HOME, os.path.join(DIR, "restart.log"))


def _start(mid, from_queue):
    """Flip a queued stub to running and spawn its runner (queue lock held)."""
    with open(os.path.join(mdir(mid), "task.json"), encoding="utf-8") as f:
        meta = json.load(f)
    m = _raw(mid) or {}
    now = time.time()
    m.update({"id": mid, "status": "running", "started": now,
              "updated": now, "from_queue": from_queue,
              "self": bool(meta.get("self")),
              "title": meta.get("title") or _title(meta["task"]),
              "model": meta.get("model") or CFG["deep_model"]})
    if from_queue:
        _event(m, "status", "Started from the queue.")
    _write_state(mid, m)
    _reg_status(mid, "running")
    if from_queue:
        _qlog(f"start {mid} from the queue: {m['title']}")
    _spawn(mid)


def _cancel_locked(mid, why="Cancelled before it started."):
    m = _raw(mid)
    if not m or m.get("status") != "queued":
        return False
    m["status"] = "cancelled"
    m["updated"] = time.time()
    _event(m, "status", why)
    _write_state(mid, m)
    _reg_status(mid, "cancelled")
    _qlog(f"cancel {mid}: {m.get('title', '')}")
    return True


def _pump_locked(fresh=None):
    started = []
    if restart_pending():
        # the restart goes first; whatever is queued resumes after it
        if not running_list():
            _fire_restart()
        return started
    self_busy = _self_running()
    for m in queue_list():
        mid = m["id"]
        if os.path.exists(os.path.join(mdir(mid), "stop")):
            _cancel_locked(mid)
            continue
        if m.get("self"):
            if self_busy:
                continue
            self_busy = True
        _start(mid, from_queue=mid != fresh)
        started.append(mid)
    return started


def pump():
    """Start every queued mission that may start now; returns their ids.
    Also fires a deferred restart once no mission is running."""
    try:
        with _qlock():
            return _pump_locked()
    except TimeoutError:
        return []


def launch(task: str, title: str = "", model: str = "", max_s: int = 0,
           then: dict = None, queue: bool = True, priority: int = 0,
           dummy_s: float = 0):
    """Start a detached runner, or queue it when it may not start yet.

    Returns (id, None) when it started, (id, "queued") when it waits in the
    queue (another self-edit mission is running, or a restart is pending),
    or (None, reason) when queue=False and it could not start ("self" or
    "restart"), the old behaviour.
    model: override the deep model for this mission.
    max_s: hard time cap in seconds; at the cap the mission is aborted (and
      force-exited if it will not die).
    then: {"model": ..., "max_s": ..., "task": optional brief}; if the cap
      is hit and mark_solved(id) was not called, a follow-up mission with
      these settings starts from the same task and PROGRESS notes.
    priority: higher starts first among queued missions; ties go oldest
      first.
    dummy_s: test aid; the runner only pretends to work for that long.
    """
    selfish = is_self_task(task)
    title = title or _title(task)
    with _qlock():
        if not queue:
            if restart_pending():
                return None, "restart"
            if selfish and (_self_running()
                            or any(m.get("self") for m in queue_list())):
                return None, "self"
        mid = f"{int(time.time())}{secrets.randbelow(10**4):04d}"
        now = time.time()
        os.makedirs(mdir(mid), exist_ok=True)
        meta = {"task": task, "title": title, "self": selfish,
                "model": model, "max_s": max_s, "then": then,
                "priority": int(priority or 0), "queued_at": now}
        if dummy_s:
            meta["dummy_s"] = float(dummy_s)
        with open(os.path.join(mdir(mid), "task.json"), "w",
                  encoding="utf-8") as f:
            json.dump(meta, f)
        stub = {"id": mid, "title": title, "task": _clip(task, 600),
                "brief": _clip(task, 4000), "self": selfish,
                "status": "queued", "model": model or CFG["deep_model"],
                "priority": int(priority or 0), "queued_at": now,
                "started": now, "updated": now, "events": [],
                "tools": 0, "explanations": 0, "intent": ""}
        _write_state(mid, stub)
        _register(mid, title, task, "queued",
                  priority=int(priority or 0), queued_at=now)
        started = _pump_locked(fresh=mid)
        if mid in started:
            return mid, None
        why = ("a restart is pending" if restart_pending()
               else "a self-edit mission is running")
        m = _raw(mid) or stub
        _event(m, "status", f"Queued: {why}. It starts by itself when "
               "the way is clear.")
        _write_state(mid, m)
        _qlog(f"queue {mid} ({why}, priority {int(priority or 0)}): "
              f"{title}")
    registry()
    return mid, "queued"


def cancel(mid):
    """Cancel a queued mission (it never starts). False if not queued."""
    m = _raw(mid)
    if not m or m.get("status") != "queued":
        return False
    try:
        with open(os.path.join(mdir(mid), "stop"), "w") as f:
            f.write("stop")
    except OSError:
        return False
    with _qlock():
        return _cancel_locked(mid)


def _alive(pid):
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return None
    if pid <= 0:
        return False
    if os.name == "nt":
        # never os.kill on Windows: signal 0 there TERMINATES the process
        import ctypes
        k32 = ctypes.windll.kernel32
        h = k32.OpenProcess(0x1000, False, pid)  # QUERY_LIMITED_INFORMATION
        if not h:
            return False
        try:
            code = ctypes.c_ulong()
            if not k32.GetExitCodeProcess(h, ctypes.byref(code)):
                return False
            return code.value == 259   # STILL_ACTIVE
        finally:
            k32.CloseHandle(h)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def recover():
    """Boot-time sweep: a mission still marked running whose runner is gone
    (it crashed or was killed; a Jarvis restart leaves runners alone since
    they are nobody's child, see _LAUNCHER) is marked failed, so it
    neither blocks the self lock nor sits there as 'lost'. Returns the
    failed missions; mission.resume(id) continues one."""
    out = []
    try:
        names = os.listdir(DIR)
    except OSError:
        names = []
    for n in names:
        m = _raw(n)
        if not isinstance(m, dict) or m.get("status") != "running":
            continue
        alive = _alive(m.get("pid"))
        stale = time.time() - m.get("updated", 0) > 45
        if alive or (alive is None and not stale):
            continue
        m["status"] = "failed"
        m["live"] = None
        m["updated"] = time.time()
        _event(m, "error", "Runner gone: it crashed or was killed. "
               "mission.resume(id) continues it.")
        _write_state(n, m)
        _qlog(f"recover {n}: runner gone, marked failed")
        out.append(m)
    try:
        registry()
    except Exception:
        pass
    return out


def resume(mid, note="", model="", max_s=0, then=None):
    """Start a new mission that continues a dead/stopped one, seeded with its
    original task, its recent activity and its runner.log tail."""
    old = mdir(mid)
    try:
        with open(os.path.join(old, "task.json"), encoding="utf-8") as f:
            meta = json.load(f)
    except (OSError, ValueError):
        return None, "unknown mission"
    m = read(mid) or {}
    lines = []
    for ev in m.get("events", [])[-60:]:
        k = ev.get("kind")
        if k in ("say", "explain", "you", "error", "status"):
            lines.append(f"[{k}] {_clip(ev.get('text', ''), 500)}")
        elif k == "tool" and ev.get("detail"):
            lines.append(f"[tool {ev.get('tool', '')}] "
                         f"{_clip(ev['detail'], 200)}")
    try:
        with open(os.path.join(old, "runner.log"), encoding="utf-8",
                  errors="replace") as f:
            crash = f.read()[-800:]
    except OSError:
        crash = ""
    brief = (
        f"RESUME of mission {mid} (it ended with status "
        f"'{m.get('status', 'unknown')}'). Continue where it stopped, do not "
        "start over: inspect the project folder and its progress notes "
        "first, keep what works.\n"
        + (f"Extra instructions: {note}\n" if note else "")
        + "\nORIGINAL BRIEF:\n" + meta["task"]
        + "\n\nRECENT ACTIVITY OF THE PREVIOUS RUN (oldest first):\n"
        + "\n".join(lines)
        + ("\n\nPREVIOUS RUNNER LOG TAIL:\n" + crash if crash.strip() else ""))
    return launch(brief, meta.get("title") or "Mission", model or
                  meta.get("model", ""), max_s or meta.get("max_s", 0),
                  then if then is not None else meta.get("then"))


def stop(mid=None):
    """Stop one mission by id (a queued one is cancelled), or every running
    one AND the whole queue when mid is None."""
    if mid:
        ids = [mid]
    else:
        ids = [m["id"] for m in running_list()] + [
            m["id"] for m in queue_list()]
    for i in ids:
        with open(os.path.join(mdir(i), "stop"), "w") as f:
            f.write("stop")
    try:
        with _qlock():
            for i in ids:
                _cancel_locked(i)
    except TimeoutError:
        pass   # the stop files still cancel them at the next pump
    return len(ids)


def mark_solved(mid):
    """Cancel a mission's pending time-cap follow-up (the goal was reached)."""
    with open(os.path.join(mdir(mid), "solved"), "w") as f:
        f.write("solved")


def tell(mid, text):
    """Queue a message for a running mission's agent; the runner steers it
    into the live session within about a second."""
    text = _clip(text, 2000)
    m = read(mid)
    if not text or not m or m["status"] != "running":
        return False
    with open(os.path.join(mdir(mid), "feedback.jsonl"), "a",
              encoding="utf-8") as f:
        f.write(json.dumps({"text": text}) + "\n")
    return True


def _take_feedback(mid):
    src = os.path.join(mdir(mid), "feedback.jsonl")
    taking = src + ".taking"
    try:
        os.replace(src, taking)
    except OSError:
        return []
    out = []
    try:
        with open(taking, encoding="utf-8") as f:
            for line in f:
                try:
                    out.append(json.loads(line)["text"])
                except (ValueError, KeyError, TypeError):
                    pass
        os.remove(taking)
    except OSError:
        pass
    return out


class Mission:
    def __init__(self, mid: str, meta: dict, loop):
        self.loop = loop
        self.idle = asyncio.Event()
        self.lock = threading.Lock()
        self.seq = 0
        self.m = {"id": mid, "task": _clip(meta["task"], 600),
                  "title": meta.get("title") or _title(meta["task"]),
                  "self": bool(meta.get("self")),
                  "status": "running",
                  "model": meta.get("model") or CFG["deep_model"],
                  "started": time.time(), "updated": time.time(),
                  "intent": "", "live": None, "events": [],
                  "tools": 0, "explanations": 0,
                  "pid": os.getpid(),
                  "priority": int(meta.get("priority") or 0),
                  "brief": _clip(meta["task"], 4000)}
        prev = _raw(mid) or {}
        if prev.get("queued_at"):
            # it waited in the queue: keep that history on the card
            self.m["queued_at"] = prev["queued_at"]
            self.m["from_queue"] = bool(prev.get("from_queue"))
            self.m["events"] = list(prev.get("events") or [])[-MAX_EVENTS:]
            self.seq = max([e.get("n", 0) for e in self.m["events"]] or [0])
        self._tool_idx = {}
        self._think = {}
        self._msg = ""
        self._dirty = True
        self._last_write = 0.0

    # ---- state ---------------------------------------------------------

    def add(self, kind, text, **extra):
        with self.lock:
            self.seq += 1
            ev = {"n": self.seq, "t": time.time(), "kind": kind,
                  "text": _clip(text, 2500), **extra}
            self.m["events"].append(ev)
            del self.m["events"][:-MAX_EVENTS]
            self._dirty = True
            return ev

    def flush(self, force=False):
        now = time.time()
        with self.lock:
            since = now - self._last_write
            # write on change (throttled), and as a heartbeat every 3 s
            if not force and not (self._dirty and since >= 0.4) \
                    and since < 3:
                return
            self.m["updated"] = now
            self._last_write = now
            self._dirty = False
            data = json.dumps(self.m)
        os.makedirs(mdir(self.m["id"]), exist_ok=True)
        path = os.path.join(mdir(self.m["id"]), "mission.json")
        tmp = path + ".tmp"
        # Windows refuses os.replace while a reader (face server, antivirus,
        # a shell) holds the file open; that once killed a runner and left
        # its mission "lost". Retry, then fall back to a direct write, and
        # never let a state write take the mission down.
        for attempt in range(8):
            try:
                with open(tmp, "w", encoding="utf-8") as f:
                    f.write(data)
                os.replace(tmp, path)
                return
            except OSError as e:
                err = e
                time.sleep(0.05 * (attempt + 1))
        try:
            with open(path, "w", encoding="utf-8") as f:
                f.write(data)
        except OSError:
            pass
        print(time.strftime("%Y-%m-%d %H:%M:%S"),
              f"flush: replace kept failing, wrote directly: {err}",
              file=sys.stderr, flush=True)

    # ---- SDK events (may arrive on another thread) -----------------------

    def on_event(self, ev):
        d = ev.data
        who = getattr(ev, "agent_id", None)
        extra = {"agent": str(who)[:24]} if who else {}
        if isinstance(d, AssistantReasoningDeltaData):
            rid = d.reasoning_id or "r"
            self._think[rid] = self._think.get(rid, "") + (
                d.delta_content or "")
            self._live("thought", self._think[rid])
        elif isinstance(d, AssistantReasoningData):
            txt = d.content or self._think.pop(d.reasoning_id or "r", "")
            self._think.pop(d.reasoning_id or "r", None)
            self._live(None, "")
            if txt.strip():
                self.add("thought", txt, **extra)
        elif isinstance(d, AssistantMessageDeltaData):
            self._msg += d.delta_content or ""
            self._live("say", self._msg)
        elif isinstance(d, AssistantMessageData):
            self._msg = ""
            self._live(None, "")
            if (d.content or "").strip():
                self.add("say", d.content, **extra)
        elif isinstance(d, AssistantIntentData):
            with self.lock:
                self.m["intent"] = _clip(d.intent, 200)
                self._dirty = True
        elif isinstance(d, ToolExecutionStartData):
            args = d.arguments if isinstance(d.arguments, dict) else {}
            detail = (args.get("command") or args.get("path")
                      or args.get("url") or args.get("query")
                      or args.get("pattern") or args.get("description")
                      or (json.dumps(args)[:300] if args else ""))
            e = self.add("tool", d.tool_title or d.tool_name,
                         tool=d.tool_name, detail=_clip(detail, 400),
                         status="running", id=d.tool_call_id, **extra)
            with self.lock:
                self._tool_idx[d.tool_call_id] = e
                self.m["tools"] += 1
        elif isinstance(d, ToolExecutionCompleteData):
            with self.lock:
                e = self._tool_idx.pop(d.tool_call_id, None)
                if e is not None:
                    e["status"] = "ok" if d.success else "failed"
                    res = getattr(d.result, "content", None) or d.result
                    err = getattr(d.error, "message", None) or d.error
                    snip = _clip(err if not d.success else res, 300)
                    if snip and snip != "None":
                        e["result"] = snip
                    self._dirty = True
        elif isinstance(d, SessionErrorData):
            self.add("error", f"{d.error_type}: {d.message}")
        elif isinstance(d, SessionIdleData):
            self.loop.call_soon_threadsafe(self.idle.set)

    def _live(self, kind, text):
        with self.lock:
            self.m["live"] = ({"kind": kind, "text": _clip(text[-1800:],
                                                           1800)}
                              if kind and text else None)
            self._dirty = True

    def digest(self, since_n):
        with self.lock:
            evs = [e for e in self.m["events"] if e["n"] > since_n]
        lines = []
        for e in evs:
            if e["kind"] == "tool":
                lines.append(f"TOOL {e['text']}: {e.get('detail', '')} "
                             f"-> {e.get('status')}")
            else:
                lines.append(f"{e['kind'].upper()}: {e['text'][:1800]}")
        return "\n".join(lines)[-9000:], (evs[-1]["n"] if evs else since_n)


async def _oneshot(client, prompt, model):
    """A short throwaway session for the explanations."""
    sess = await client.create_session(
        model=model, working_directory=CFG["agent_dir"],
        permissions={"on_request": _approve},
        events={"streaming": False})
    done = asyncio.Event()
    out = []
    loop = asyncio.get_running_loop()

    def on(ev):
        d = ev.data
        if isinstance(d, AssistantMessageData):
            out.append(d.content or "")
        elif isinstance(d, (SessionIdleData, SessionErrorData)):
            loop.call_soon_threadsafe(done.set)
    sess.on(on)
    try:
        await sess.send(prompt)
        await asyncio.wait_for(done.wait(), 120)
    finally:
        try:
            await sess.disconnect()
        except Exception:
            pass
    return "".join(out).strip()


async def _approve(req, invocation):
    return PermissionDecisionApproveOnce()


EXPLAIN_PROMPT = (
    "You are the narrator for a live mission dashboard. Below is what a "
    "coding agent did recently. Explain, in plain English for a smart "
    "non-specialist, in 3 to 5 short sentences: what it tried, what it "
    "learned, what failed, and what it will do next. No markdown, no "
    "lists, no preamble.\n\nMISSION: {task}\n\nACTIVITY:\n{digest}")


def _follow_up(mid, meta, mi):
    """After a time-capped mission ran out: start its `then` mission unless
    the goal was marked solved."""
    then = meta.get("then")
    if not then or os.path.exists(os.path.join(mdir(mid), "solved")):
        return
    brief = then.get("task") or (
        f"FOLLOW-UP RUN: the previous run (mission {mid}) hit its time cap "
        "before the goal was reached. Read the project's progress notes "
        "first, keep what works, and push on. You have a hard time cap and "
        "will be killed at it. Original brief: " + meta["task"])
    nid, why = launch(brief, (meta.get("title") or "Mission") + " (follow-up)",
                      then.get("model", ""), int(then.get("max_s") or 0))
    mi.add("status", f"Follow-up mission {nid} queued." if why == "queued"
           else f"Follow-up mission {nid} launched." if nid
           else f"Follow-up not launched: {why}")
    mi.flush(force=True)


async def run(mid):
    with open(os.path.join(mdir(mid), "task.json"), encoding="utf-8") as f:
        meta = json.load(f)
    task = meta["task"].strip()
    stop_file = os.path.join(mdir(mid), "stop")
    mi = Mission(mid, meta, asyncio.get_running_loop())
    if os.path.exists(stop_file):
        # cancelled in the moment between the queue starting it and now
        with mi.lock:
            mi.m["status"] = "cancelled"
        mi.add("status", "Cancelled before it started.")
        mi.flush(force=True)
        _after(mid)
        return
    if meta.get("dummy_s"):
        await _dummy(mid, meta, mi, stop_file)
        return
    tok = _github_token()
    client = CopilotClient(mode="coding-agent", github=(
        {"token": tok} if tok else {"use_logged_in_user": True}))
    model = meta.get("model") or CFG["deep_model"]
    mi.add("status", f"Mission started on {model}.")
    mi.flush(force=True)
    await client.start()
    opts = dict(model=model, working_directory=CFG["agent_dir"],
                permissions={"on_request": _approve},
                events={"streaming": True})
    if CFG.get("extra_dirs"):
        opts["filesystem"] = {"additional_directories":
                              list(CFG["extra_dirs"])}
    sess = await client.create_session(**opts)

    sess.on(mi.on_event)

    last_n, last_explain, aborted = 0, time.time(), False
    max_s = int(meta.get("max_s") or 0)
    deadline = time.time() + max_s if max_s else None
    timed_out = False

    async def explain(final=False):
        nonlocal last_n, last_explain
        dg, last_n2 = mi.digest(last_n)
        last_explain = time.time()
        if not dg.strip():
            return
        try:
            txt = await _oneshot(client, EXPLAIN_PROMPT.format(
                task=task, digest=dg), CFG["model"])
        except Exception as e:
            txt = ""
            mi.add("status", f"(explainer failed: {_clip(e, 120)})")
        if txt:
            mi.add("explain", txt, final=final)
            with mi.lock:
                mi.m["explanations"] += 1
        last_n = last_n2

    try:
        mi.idle.clear()
        await sess.send(task)
        while not mi.idle.is_set():
            try:
                await asyncio.wait_for(mi.idle.wait(), 1.0)
            except asyncio.TimeoutError:
                pass
            if deadline and time.time() > deadline and not timed_out:
                timed_out = True
            if (os.path.exists(stop_file) or timed_out) and not aborted:
                aborted = True
                mi.add("status", "Time limit reached, aborting." if timed_out
                       else "Stop requested, aborting.")
                try:
                    await sess.abort()
                except Exception:
                    pass
            if timed_out and time.time() > deadline + 30:
                # kill switch: the agent did not die on abort
                mi.add("status", "Did not stop in time, force-exiting.")
                with mi.lock:
                    mi.m["status"] = "stopped"
                    mi.m["live"] = None
                mi.flush(force=True)
                _follow_up(mid, meta, mi)
                _after(mid)
                os._exit(0)
            if time.time() - last_explain >= EXPLAIN_EVERY_S:
                await explain()
            for msg in _take_feedback(mid):
                mi.add("you", msg)
                try:
                    await sess.send(msg, mode="immediate")
                except Exception as e:
                    mi.add("error", f"Feedback not delivered: {_clip(e, 120)}")
            mi.flush()
        await explain(final=True)
        with mi.lock:
            mi.m["status"] = "stopped" if aborted else "done"
            mi.m["live"] = None
        mi.add("status", "Mission stopped." if aborted
               else "Mission complete.")
        if timed_out:
            _follow_up(mid, meta, mi)
    except Exception as e:
        with mi.lock:
            mi.m["status"] = "failed"
            mi.m["live"] = None
        mi.add("error", f"Runner crashed: {e}")
    finally:
        mi.flush(force=True)
        try:
            registry()
        except Exception:
            pass
        try:
            await sess.disconnect()
            await client.stop()
        except Exception:
            pass
        _after(mid)


def _after(mid):
    """A runner is ending: start whatever the queue was holding back (and a
    deferred restart once nothing runs). The voice line's watcher pumps
    every 30 s too, so a runner that dies hard does not stall the queue."""
    try:
        registry()
        pump()
    except Exception as e:
        print(time.strftime("%Y-%m-%d %H:%M:%S"), f"pump failed: {e}",
              file=sys.stderr, flush=True)


async def _dummy(mid, meta, mi, stop_file):
    """Test mode (task.json dummy_s): no agent, just a heartbeat for
    dummy_s seconds that honours stop like a real run."""
    mi.add("status", "Dummy mission started (no real work).")
    mi.flush(force=True)
    end = time.time() + float(meta["dummy_s"])
    stopped = False
    try:
        while time.time() < end:
            if os.path.exists(stop_file):
                stopped = True
                break
            with mi.lock:
                mi.m["intent"] = f"Pretending, {int(end - time.time())} s left"
                mi._dirty = True
            mi.flush()
            await asyncio.sleep(0.5)
        with mi.lock:
            mi.m["status"] = "stopped" if stopped else "done"
            mi.m["live"] = None
        mi.add("status", "Mission stopped." if stopped
               else "Mission complete.")
    finally:
        mi.flush(force=True)
        _after(mid)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "run" and len(sys.argv) > 2:
        import faulthandler
        faulthandler.enable()
        print(f"runner start {time.ctime()} pid {os.getpid()}", flush=True)
        try:
            asyncio.run(run(sys.argv[2]))
        finally:
            print(f"runner exit {time.ctime()}", flush=True)
    elif cmd == "stop":
        stop(sys.argv[2] if len(sys.argv) > 2 else None)
    elif cmd == "pump":
        print(json.dumps({"started": pump()}))
    else:
        print(__doc__)
