# backtalk: talk to your Claude Code agent out loud.
# Copyright (C) 2026 Jared Rhodenizer
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License as published
# by the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""The signal bus — tiny files any other program can watch.

The voice line leaves notes; faces read the notes. That one dumb trick
is the whole integration surface:

  .voice_state        idle | listening | thinking | speaking
  .voice_waveform     JSON {ts, samples: [64 floats]} while audio plays
  .voice_loading_pid  exists while the thinking sound is playing
  .voice_rate_limits  JSON {window: {utilization, resets_at}} — only
                      written when show_usage is on
  .voice_feed         JSON {session, items: [{id, ts, kind, text, key}]},
                      the last FEED_MAX conversation lines (kind: you |
                      agent | ask | perm | sys) so a face can show the
                      chat. Seeded at startup from the conversation log
                      (jlog), so history survives restarts; `key` is the
                      line's black-box log key.
  .voice_ask          JSON {ts, kind, text}, exists ONLY while the agent
                      is waiting on the person (kind: permission |
                      question); a face opens its chat bar on it
  .voice_inbox        READ here, written by a face: one JSON {ts, text}
                      per line, typed in the face's chat bar. Each line
                      becomes a typed turn, exactly like the terminal.
  .voice_prefs        JSON {silent, mute_thinking, mute_missions}: live
                      audio toggles, written by the face/phone buttons,
                      the console phrases and tools/audio_modes.py.

Written to signals_dir (default: the repo root). Visualizers built on
this contract just work.

THE BAREHANDS SEAM: set barehands_state_dir in backtalk.json to a
barehands checkout's state/ folder and the same signals are mirrored in
its format (state/state as a bare word, state/wave.json normalized
0..1) — the on-screen ring becomes your agent's face with zero glue.

Every write is wrapped: the bus must never crash the voice line.
"""
import json
import os
import subprocess
import sys
import threading
import time

import numpy as np

from backtalk import jlog
from backtalk.config import CFG, NO_WINDOW

_DIR = CFG["signals_dir"]
_STATE_FILE = os.path.join(_DIR, ".voice_state")
_WAVEFORM_FILE = os.path.join(_DIR, ".voice_waveform")
_LOADING_PID_FILE = os.path.join(_DIR, ".voice_loading_pid")
_DIRECTION_FILE = os.path.join(_DIR, ".voice_direction")
_REPLY_DONE_FILE = os.path.join(_DIR, ".voice_reply_done")
_RATE_LIMIT_FILE = os.path.join(_DIR, ".voice_rate_limits")
_FEED_FILE = os.path.join(_DIR, ".voice_feed")
_ASK_FILE = os.path.join(_DIR, ".voice_ask")
_INBOX_FILE = os.path.join(_DIR, ".voice_inbox")
_PREFS_FILE = os.path.join(_DIR, ".voice_prefs")   # mute_thinking, silent, mute_missions
PREF_KEYS = ("mute_thinking", "silent", "mute_missions")
_prefs_cache: tuple = (0.0, {})


def _pref_default(key: str) -> bool:
    d = CFG.get("audio_defaults")
    return bool(d.get(key)) if isinstance(d, dict) else False


def pref(key: str) -> bool:
    """A live audio toggle from .voice_prefs (written by the face and phone
    buttons, the console phrases and tools/audio_modes.py), re-read only
    when the file changes. A key the file lacks falls back to
    audio_defaults in backtalk.json."""
    global _prefs_cache
    try:
        st = os.stat(_PREFS_FILE)
        # inode too: two quick atomic writes can share an mtime tick
        m = (st.st_mtime_ns, st.st_ino)
        if m != _prefs_cache[0]:
            with open(_PREFS_FILE, encoding="utf-8") as f:
                data = json.load(f)
            _prefs_cache = (m, data if isinstance(data, dict) else {})
    except (OSError, ValueError):
        _prefs_cache = (0.0, {})
    data = _prefs_cache[1]
    return bool(data[key]) if key in data else _pref_default(key)


def set_prefs(**changes) -> dict:
    """Merge known boolean toggles into .voice_prefs atomically and return
    the full set. Takes effect live: every reader re-reads on mtime."""
    global _prefs_cache
    cur = {k: pref(k) for k in PREF_KEYS}
    try:
        with open(_PREFS_FILE, encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, dict):
            cur.update({k: v for k, v in raw.items() if k not in PREF_KEYS})
    except (OSError, ValueError):
        pass
    for k, v in changes.items():
        if k in PREF_KEYS:
            cur[k] = bool(v)
    tmp = f"{_PREFS_FILE}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cur, f)
    for i in range(20):
        try:
            os.replace(tmp, _PREFS_FILE)
            break
        except PermissionError:          # a reader holds it open (Windows)
            if i == 19:
                raise
            time.sleep(0.05)
    _prefs_cache = (0.0, {})
    return {k: pref(k) for k in PREF_KEYS}

_BH = CFG.get("barehands_state_dir") or ""
_BH_STATE = os.path.join(_BH, "state") if _BH else ""
_BH_WAVE = os.path.join(_BH, "wave.json") if _BH else ""

_THINKING_SOUND = CFG.get("thinking_sound") or ""

_WAVEFORM_MIN_INTERVAL = 1.0 / 15   # ~15 writes/sec is plenty for 60fps reads
_last_waveform_write = 0.0
_static_proc: subprocess.Popen | None = None


def set_state(name: str):
    """Write the state. Never raises — the show must go on."""
    try:
        with open(_STATE_FILE, "w") as f:
            f.write(name)
    except OSError:
        pass
    if _BH_STATE:
        try:
            with open(_BH_STATE, "w") as f:
                f.write(name)
        except OSError:
            pass


def feed_waveform(pcm: np.ndarray):
    """Feed one PCM block (int16) — throttled, downsampled to 64 points.

    Also re-asserts state="speaking" on the same throttle: this only runs
    while the mouth is audibly playing, so the bus self-heals within
    ~70ms if a stray writer stomps the state mid-speech. (That self-heal
    rule once closed a bug that took a whole evening to find.)"""
    global _last_waveform_write
    if pcm.size == 0:
        return
    now = time.time()
    if now - _last_waveform_write < _WAVEFORM_MIN_INTERVAL:
        return
    _last_waveform_write = now
    try:
        idx = np.linspace(0, pcm.size - 1, 64).astype(int)
        raw = pcm[idx].astype(float)
        with open(_WAVEFORM_FILE, "w") as f:
            f.write(json.dumps({"ts": now, "samples": raw.tolist()}))
        if _BH_WAVE:
            norm = np.clip(np.abs(raw) / 32768.0, 0.0, 1.0)
            with open(_BH_WAVE, "w") as f:
                f.write(json.dumps({"ts": now, "samples": norm.tolist()}))
    except (OSError, ValueError):
        pass
    set_state("speaking")


def direction(items):
    """Stage directions the agent wrote into its reply, published at the
    moment the audio carrying them starts playing.

    Your agent can emit `<<anything>>` inline and backtalk will never speak
    it. What the tag MEANS is deliberately not backtalk's business: it
    publishes the raw strings and something else decides. That is the whole
    reason this is a file and not a plugin API.

    The timing is the point, and it is the one part a watcher cannot do for
    itself: these fire when the sentence becomes AUDIBLE, not when the model
    generated it. A screen cue lands on the spoken word instead of seconds
    early. Never raises."""
    if not items:
        return
    try:
        with open(_DIRECTION_FILE, "w") as f:
            f.write(json.dumps({"ts": time.time(), "directions": list(items)}))
    except OSError:
        pass


def reply_done():
    """One reply has finished speaking and its audio has fully drained.

    Distinct from the state going idle, which also happens in the gaps
    BETWEEN sentences of the same reply. Anything waiting for the agent to
    genuinely stop talking wants this rather than a state flicker. Never
    raises."""
    try:
        with open(_REPLY_DONE_FILE, "w") as f:
            f.write(json.dumps({"ts": time.time()}))
    except OSError:
        pass


_rate_limits: dict = {}


def set_rate_limit(window: str, utilization, resets_at):
    """One usage window's reading — how much of the plan is spent.

    Merged rather than replaced, because the reading arrives one window
    at a time and a face wants to draw both at once. `utilization` is a
    0..1 fraction (or None when the window has not reported a number
    yet, which is a real state and not an error); `resets_at` is a unix
    epoch.

    NOTHING CALLS THIS UNLESS show_usage IS ON. That is a privacy
    default, not a performance one: this is the account holder's own
    spend, and it renders on a face that may well be pointed at a
    camera. It never appears without being asked for. (Community fix,
    ai-visualizer issue #1.)

    Never raises."""
    if not window:
        return
    _rate_limits[window] = {"utilization": utilization,
                            "resets_at": resets_at}
    try:
        with open(_RATE_LIMIT_FILE, "w") as f:
            f.write(json.dumps(_rate_limits))
    except OSError:
        pass


FEED_MAX = 200
_feed_lock = threading.Lock()
_feed_items: list = []
_feed_seq = 0
_feed_session = f"{time.time():.3f}"


_held: dict[str, str] = {}       # path -> newest payload a reader blocked
_held_lock = threading.Lock()    # guards _held and every replace


def _replace(path: str, payload: str, tries: int) -> bool:
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(payload)
    for attempt in range(tries):
        try:
            os.replace(tmp, path)
            return True
        except PermissionError:
            if attempt + 1 < tries:
                time.sleep(0.02 * (attempt + 1))
    try:
        os.remove(tmp)
    except OSError:
        pass
    return False


def _write_atomic(path: str, payload: str):
    """Temp file + replace, so a reader never sees half a file. On
    Windows the replace fails while a reader holds the target open. A
    short retry here (the voice loop is waiting); after that a background
    thread lands the newest payload once the reader lets go, so a line is
    never dropped for good."""
    with _held_lock:
        if _replace(path, payload, 6):
            _held.pop(path, None)
            return
        start = path not in _held
        _held[path] = payload
    if start:
        threading.Thread(target=_retry_held, args=(path,), daemon=True).start()


def _retry_held(path: str):
    for _ in range(150):
        time.sleep(0.1)
        with _held_lock:
            payload = _held.get(path)
            if payload is None:
                return
            if _replace(path, payload, 1):
                _held.pop(path, None)
                return
    with _held_lock:
        _held.pop(path, None)


def feed(kind: str, text: str, channel: str | None = None, **meta):
    """One conversation line for a face's chat bar. The whole capped
    list is rewritten each time, so a dropped write self-heals on the
    next one. The full text goes to the black-box conversation log
    (jlog) FIRST, under the item's key, so nothing a chat panel shows
    can exist without a log entry. Never raises."""
    global _feed_seq
    full = str(text)
    text = " ".join(full.split())
    if not text:
        return
    try:
        with _feed_lock:
            _feed_seq += 1
            key = f"feed:{_feed_session}:{_feed_seq}"
            jlog.conv("in" if kind == "you" else "out",
                      channel or ("unknown" if kind == "you" else "jarvis"),
                      full, kind=kind, stage="display", key=key, **meta)
            _feed_items.append({"id": _feed_seq, "ts": time.time(),
                                "kind": kind, "text": text[:4000],
                                "key": key})
            del _feed_items[:-FEED_MAX]
            _write_atomic(_FEED_FILE, json.dumps(
                {"session": _feed_session, "items": _feed_items}))
    except Exception:
        pass


def seed_feed(n: int = 120):
    """Startup: refill the feed with the last n displayed lines from the
    conversation log, so a chat panel keeps its history across voice-line
    restarts (the feed used to live only in memory and started empty).
    Seeded items keep their original key and are not logged again."""
    global _feed_seq
    try:
        recs = [r for r in jlog.read("conversation", days=7)
                if r.get("stage") == "display"
                and str(r.get("key") or "").startswith("feed:")]
        seen, items = set(), []
        for r in recs[-n:]:
            if r["key"] in seen:
                continue
            seen.add(r["key"])
            t = " ".join(str(r.get("text") or "").split())
            if t:
                items.append((r.get("epoch") or 0, r.get("kind") or "sys",
                              t[:4000], r["key"]))
        with _feed_lock:
            if _feed_items:
                return 0
            for ts, kind, t, key in items:
                _feed_seq += 1
                _feed_items.append({"id": _feed_seq, "ts": ts, "kind": kind,
                                    "text": t, "key": key, "hist": True})
            _write_atomic(_FEED_FILE, json.dumps(
                {"session": _feed_session, "items": _feed_items}))
        return len(items)
    except Exception:
        return 0


def set_ask(kind: str, text: str):
    """The agent is waiting on the person (a permission ask or a question
    at the end of a reply). Never raises."""
    try:
        _write_atomic(_ASK_FILE, json.dumps(
            {"ts": time.time(), "kind": kind, "text": str(text)[:1000]}))
    except Exception:
        pass


def clear_ask(kind: str | None = None):
    """Nothing is pending any more. With kind, only clears an ask of that
    kind, so finishing a permission ask can't wipe a newer question."""
    try:
        if kind:
            try:
                with open(_ASK_FILE, encoding="utf-8") as f:
                    if json.load(f).get("kind") != kind:
                        return
            except (OSError, ValueError):
                return
        os.remove(_ASK_FILE)
    except OSError:
        pass


def take_inbox() -> list[str]:
    """Lines a face's chat bar sent, oldest first, consumed exactly once."""
    return [it["text"] for it in take_inbox_items()]


def take_inbox_items() -> list[dict]:
    """take_inbox with each line's message id: [{text, mid}]. The inbox
    is renamed away before reading, so a line the face appends mid-read
    lands in a fresh inbox instead of being lost."""
    taking = _INBOX_FILE + ".taking"
    try:
        os.replace(_INBOX_FILE, taking)
    except OSError:
        return []
    out = []
    try:
        with open(taking, encoding="utf-8") as f:
            for raw in f:
                try:
                    obj = json.loads(raw)
                    text = str(obj.get("text") or "").strip()
                except (ValueError, AttributeError):
                    continue
                if text:
                    out.append({"text": text, "mid": obj.get("mid")})
    except OSError:
        pass
    try:
        os.remove(taking)
    except OSError:
        pass
    return out


def reset_session_files():
    """A fresh voice line starts with no stale ask and no stale inbox
    (a line typed while backtalk was down is NOT replayed later; it is
    already in the conversation log from the moment it was submitted,
    and the drop is recorded as an event)."""
    try:
        with open(_INBOX_FILE, encoding="utf-8") as f:
            stale = [json.loads(r).get("mid") for r in f if r.strip()]
        jlog.event("inbox_dropped", count=len(stale), mids=stale,
                   note="typed while the voice line was down; not replayed")
    except Exception:
        pass
    for p in (_ASK_FILE, _INBOX_FILE):
        try:
            os.remove(p)
        except OSError:
            pass


def _player_cmd(path: str) -> list[str] | None:
    if sys.platform == "darwin":
        return ["afplay", "-v", "0.35", path]
    for cand in ("ffplay", "aplay", "paplay"):
        from shutil import which
        if which(cand):
            if cand == "ffplay":
                return ["ffplay", "-nodisp", "-autoexit", "-loglevel",
                        "quiet", "-volume", "35", path]
            return [cand, path]
    return None


def static_start():
    """Optional thinking sound — plays while the brain works."""
    global _static_proc
    if not _THINKING_SOUND or not os.path.exists(_THINKING_SOUND):
        return
    if pref("mute_thinking") or pref("silent"):
        return
    from backtalk import remote
    if remote.routing():
        return              # the phone has the voice: keep this PC quiet
    static_stop()
    cmd = _player_cmd(_THINKING_SOUND)
    if not cmd:
        return
    try:
        _static_proc = subprocess.Popen(
            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=NO_WINDOW)
        with open(_LOADING_PID_FILE, "w") as f:
            f.write(str(_static_proc.pid))
    except OSError:
        _static_proc = None
        return
    threading.Thread(target=_static_guard, args=(_static_proc,),
                     daemon=True).start()


def _static_guard(proc: subprocess.Popen):
    """A toggle flipped mid-think (button, CLI, phone) cuts the sound now,
    not when the turn ends."""
    while proc.poll() is None and proc is _static_proc:
        if pref("mute_thinking") or pref("silent"):
            static_stop()
            return
        time.sleep(0.4)


def static_stop():
    global _static_proc
    if _static_proc is not None:
        try:
            _static_proc.terminate()
        except OSError:
            pass
        _static_proc = None
    try:
        os.remove(_LOADING_PID_FILE)
    except OSError:
        pass
