"""Voice trace: one JSON line per voice-line event, for chasing races.

Every input gets a correlation id (cid) at intake; the cid rides along to
the brain, each spoken chunk, the PC/phone routing decision and each WAV
published to the phone, so one message can be followed end to end.

backtalk.json:
  voice_trace       true (default) writes metadata only: lengths, hashes,
                    ids, timings, routing inputs. Never message text.
  voice_trace_text  true adds the text itself. Debug only, off by default.
  voice_trace_file  path; default <signals_dir>/../logs/voice-trace.jsonl

Rotation: 5 MB, 3 backups (voice-trace.jsonl.1 .. .3). The phone gateway
(ai-visualizer/lan.py) appends to the same file but never rotates it.
Summarise with tools/voice_trace_report.py. Never raises.
"""
import hashlib
import itertools
import json
import os
import threading
import time

from backtalk.config import CFG

_MAX_BYTES = 5 * 1024 * 1024
_BACKUPS = 3
_lock = threading.Lock()
_seq = itertools.count(1)
_boot = format(int(time.time()) % 0xFFFFF, "05x")
_cur = {"cid": None}


def path() -> str:
    p = CFG.get("voice_trace_file") or ""
    if p:
        return os.path.expandvars(os.path.expanduser(p))
    base = os.path.dirname(os.path.abspath(CFG["signals_dir"]))
    return os.path.join(base, "logs", "voice-trace.jsonl")


def enabled() -> bool:
    return bool(CFG.get("voice_trace", True))


def new_cid() -> str:
    return f"{_boot}-{next(_seq):04d}"


def set_current(cid):
    _cur["cid"] = cid


def current():
    return _cur["cid"]


def text_fields(text: str) -> dict:
    """Length + short hash always; the text only with voice_trace_text."""
    text = text or ""
    out = {"len": len(text),
           "h": hashlib.sha1(text.encode("utf-8", "replace")).hexdigest()[:8]}
    if CFG.get("voice_trace_text"):
        out["text"] = text[:500]
    return out


def _rotate(p: str):
    try:
        if os.path.getsize(p) < _MAX_BYTES:
            return
    except OSError:
        return
    try:
        for i in range(_BACKUPS, 0, -1):
            src = p if i == 1 else f"{p}.{i-1}"
            dst = f"{p}.{i}"
            if os.path.exists(src):
                if os.path.exists(dst):
                    os.remove(dst)
                os.replace(src, dst)
    except OSError:
        pass        # the gateway may hold it open this instant; next time


def trace(event: str, **fields):
    if not enabled():
        return
    try:
        rec = {"t": round(time.time(), 3), "src": "voice", "ev": event}
        if "cid" not in fields:
            rec["cid"] = _cur["cid"]
        rec.update(fields)
        line = json.dumps(rec, default=str, ensure_ascii=False) + "\n"
        p = path()
        with _lock:
            os.makedirs(os.path.dirname(p), exist_ok=True)
            _rotate(p)
            with open(p, "a", encoding="utf-8") as f:
                f.write(line)
    except Exception:
        pass


class Line(str):
    """A typed_q line that remembers where it came from. Still a plain str
    to everything else, so the queue's contract does not change."""
    source = "unknown"
    cid = None
    t_in = 0.0


def tag(text: str, source: str, **extra) -> "Line":
    ln = Line(text)
    ln.source = source
    ln.cid = new_cid()
    ln.t_in = time.time()
    trace("msg_in", cid=ln.cid, source=source, **text_fields(text), **extra)
    return ln
