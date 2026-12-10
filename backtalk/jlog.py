"""Jarvis black box: durable, append-only JSONL logs.

Two daily-rotated files in the Jarvis logs folder (D:\\opt\\src\\Jarvis\\logs,
override with JARVIS_LOG_DIR):

  conversation-YYYY-MM-DD.jsonl   every line Geir says or types and every
                                  line Jarvis replies or shows, full text
  events-YYYY-MM-DD.jsonl         system events: missions, restarts,
                                  errors, mode changes, tool calls,
                                  connection drops

One JSON object per line, written with a single write() under a lock,
then flushed and fsync'ed, so a crash loses at most the line in flight.
Every public function swallows its own errors: logging must never take a
caller down. Secrets (tokens, keys, passwords) are redacted before
anything reaches the disk.

Stdlib only, so the face server and the phone gateway load this same file
by path (they are separate programs outside the backtalk package).

Conversation record fields: ts, epoch, src, dir (in | out), channel,
text, plus optional attachments (file paths), kind, stage, key, mid, cid,
recovered. Stages: submit (captured in the chat panel's send path before
any processing), delivered (the face server accepted it), display (shown
in a chat panel), reply (a complete brain message), recovered (shown in a
panel but missing from the log; logged late by the render check).

tools/recall.py prints the last N messages or events.
"""
import json
import os
import re
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

_DEFAULT_DIR = Path(__file__).resolve().parents[2] / "logs"
LOG_DIR = Path(os.environ.get("JARVIS_LOG_DIR") or _DEFAULT_DIR)
SRC = os.environ.get("JARVIS_LOG_SRC") or Path(sys.argv[0] or "py").stem
_lock = threading.Lock()

_SECRET = re.compile(
    r"(gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}"
    r"|sk-[A-Za-z0-9_\-]{20,}|xox[bpas]-[A-Za-z0-9\-]{10,}"
    r"|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_\-]{30,}"
    r"|eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{5,}"
    r"|-----BEGIN [A-Z ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z ]*PRIVATE KEY-----)")
_BEARER = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{12,}")
_KV = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|client_secret|api[_-]?key|apikey"
    r"|access[_-]?token|refresh[_-]?token|auth[_-]?token|token|chat[_-]?key"
    r"|x-chat-key|connection[_-]?string)(\"?\s*[:=]\s*\"?)([^\s\"',;&]{4,})")
_SECRET_KEYS = re.compile(r"(?i)password|passwd|secret|token|api[_-]?key"
                          r"|chat[_-]?key|cookie|authorization")


def redact(s):
    """Strip secret-looking values from text. Never raises."""
    try:
        s = str(s)
        s = _SECRET.sub("[REDACTED]", s)
        s = _BEARER.sub(lambda m: m.group(1) + " [REDACTED]", s)
        return _KV.sub(lambda m: m.group(1) + m.group(2) + "[REDACTED]", s)
    except Exception:
        return "[unloggable]"


def _clean(v, depth=0):
    if depth > 6:
        return "[deep]"
    if isinstance(v, str):
        return redact(v)
    if isinstance(v, (int, float, bool)) or v is None:
        return v
    if isinstance(v, dict):
        return {str(k): ("[REDACTED]" if _SECRET_KEYS.search(str(k))
                         and isinstance(x, str) and x else
                         _clean(x, depth + 1)) for k, x in v.items()}
    if isinstance(v, (list, tuple, set)):
        return [_clean(x, depth + 1) for x in v]
    return redact(repr(v))


def set_src(name):
    """Name the writing program in every record (voice, face, gateway...)."""
    global SRC
    SRC = str(name)


def _path(stream, day=None):
    return LOG_DIR / f"{stream}-{day or datetime.now():%Y-%m-%d}.jsonl"


def _write(stream, rec):
    try:
        now = time.time()
        line = json.dumps(
            {"ts": datetime.now().astimezone().isoformat(timespec="milliseconds"),
             "epoch": round(now, 3), "src": SRC, **_clean(rec)},
            ensure_ascii=False) + "\n"
        with _lock:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            with _xlock(), open(_path(stream), "a", encoding="utf-8") as f:
                f.write(line)
                f.flush()
                os.fsync(f.fileno())
        return True
    except Exception:
        return False


class _xlock:
    """Cross-process lock (several programs append to the same daily
    file). Best effort: if the lock can't be had in ~2 s, write anyway."""

    def __enter__(self):
        self.fd = None
        try:
            import msvcrt
            self.fd = os.open(str(LOG_DIR / ".jlog.lock"),
                              os.O_RDWR | os.O_CREAT)
            for _ in range(200):
                try:
                    msvcrt.locking(self.fd, msvcrt.LK_NBLCK, 1)
                    return self
                except OSError:
                    time.sleep(0.01)
        except Exception:
            pass
        self._close()
        return self

    def _close(self):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None

    def __exit__(self, *exc):
        if self.fd is not None:
            try:
                import msvcrt
                os.lseek(self.fd, 0, 0)
                msvcrt.locking(self.fd, msvcrt.LK_UNLCK, 1)
            except Exception:
                pass
        self._close()
        return False


def conv(direction, channel, text, attachments=None, **meta):
    """One conversation line. direction: 'in' (Geir) or 'out' (Jarvis).
    Full text, never truncated. Returns True when it reached the disk."""
    rec = {"dir": direction, "channel": channel or "unknown",
           "text": "" if text is None else str(text)}
    if attachments:
        rec["attachments"] = [str(a) for a in attachments]
    rec.update({k: v for k, v in meta.items() if v is not None})
    return _write("conversation", rec)


def event(etype, **fields):
    """One system event (mission, restart, error, mode, tool, drop...)."""
    return _write("events", {"type": etype,
                             **{k: v for k, v in fields.items()
                                if v is not None}})


def read(stream="conversation", days=2):
    """Records of the last `days` daily files, oldest first. Bad lines are
    skipped. Never raises."""
    out = []
    try:
        files = sorted(LOG_DIR.glob(f"{stream}-????-??-??.jsonl"))[-days:]
    except Exception:
        return out
    for p in files:
        try:
            with open(p, encoding="utf-8", errors="replace") as f:
                for raw in f:
                    try:
                        out.append(json.loads(raw))
                    except ValueError:
                        pass
        except OSError:
            pass
    return out


class KeyIndex:
    """The set of conversation `key`s already logged, kept current by
    tailing the daily files from where it last stopped. The chat panel's
    render check asks it what is missing."""

    def __init__(self, days=3):
        self.days = days
        self.keys = set()
        self._pos = {}
        self._lock = threading.Lock()

    def refresh(self):
        try:
            files = sorted(LOG_DIR.glob("conversation-????-??-??.jsonl"))[-self.days:]
        except Exception:
            return
        with self._lock:
            for p in files:
                try:
                    with open(p, "rb") as f:
                        f.seek(self._pos.get(p, 0))
                        data = f.read()
                except OSError:
                    continue
                end = data.rfind(b"\n") + 1   # leave a half-written line
                self._pos[p] = self._pos.get(p, 0) + end
                for raw in data[:end].splitlines():
                    try:
                        k = json.loads(raw).get("key")
                    except (ValueError, AttributeError):
                        continue
                    if k:
                        self.keys.add(k)

    def has(self, key):
        return key in self.keys

    def add(self, key):
        self.keys.add(key)
