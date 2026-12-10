"""Voice side of the Command Deck (ai-visualizer/apps).

    "open the inbox" / "show me the archive"   the face opens that app
    "close the apps"                           the face closes the deck
    "ask the archive what failed this week"    the app's own chat answers
    "replay the <words> deck"                  the Presentations app plays it
    "got it" (only while a plan reminder waits) acknowledges the reminder

Apps and the face server write one-line summaries to .voice_apps/notes.jsonl;
notes_watch moves them into the conversation feed as sys lines, because the
voice line is the only writer of .voice_feed.
"""
import asyncio
import importlib.util
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

from backtalk import jlog
from backtalk.config import CFG, popen_window_kwargs

JARVIS = Path(__file__).resolve().parents[2]
APPS = JARVIS / "ai-visualizer" / "apps"
DATA = Path(CFG["signals_dir"]) / ".voice_apps"
VENV_PY = JARVIS / "backtalk" / ".venv" / "Scripts" / "python.exe"

_apps_cache = (0.0, [])


def apps():
    """[(id, name, [match words])], re-read at most every 30 s."""
    global _apps_cache
    if time.time() - _apps_cache[0] < 30:
        return _apps_cache[1]
    out = []
    for d in sorted(APPS.iterdir()) if APPS.is_dir() else []:
        try:
            m = json.loads((d / "manifest.json").read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if d.name.startswith("_"):
            continue
        names = {d.name.lower(), str(m.get("name", "")).lower()}
        names |= {str(k).lower() for k in m.get("keywords") or []}
        out.append((d.name, m.get("name") or d.name, sorted(n for n in names if n),
                    bool(m.get("chat"))))
    _apps_cache = (time.time(), out)
    return out


def _norm(s):
    s = " ".join(s.lower().replace("-", " ").split()).strip(" .,!?")
    return re.sub(r"^(jarvis[, ]+|please\s+|can you\s+|could you\s+)", "", s)


def find_app(words):
    w = re.sub(r"^(the|my)\s+", "", _norm(words))
    w = re.sub(r"\s+(app|application|page|tile)$", "", w)
    if not w:
        return None
    for app_id, name, names, chat in apps():
        if w in names:
            return app_id, name, chat
    for app_id, name, names, chat in apps():
        if any(n.startswith(w) or w.startswith(n) for n in names if len(n) > 3):
            return app_id, name, chat
    return None


_OPEN = re.compile(r"^(?:open|show(?: me)?|pull up|bring up|launch)\s+(.{2,40})$")
_ASK = re.compile(r"^ask\s+(?:the\s+|my\s+)?(.{2,30}?)(?:\s+app)?\s*[,:]?\s+"
                  r"((?:what|which|who|when|where|why|how|is|are|did|do|does|"
                  r"can|could|should|would|will|has|have|list|show|tell|find|"
                  r"give|summari[sz]e|count)\b.{3,})$")
_DECK = re.compile(r"^(?:replay|play|present|run)\s+(?:the\s+|my\s+)?(.{2,60}?)\s+"
                   r"(?:deck|presentation|slides)(?:\s+again)?(?:\s+on the face)?$")
_ACK = ("got it", "got it jarvis", "acknowledged", "ack", "roger", "noted",
        "okay got it", "ok got it")


def match(text):
    """-> ("open", id, name) | ("close",) | ("ask", id, name, question)
    | ("deck", words) | ("ack",) | None. Exact openers only, and "open X"
    only when X really is an installed app."""
    n = _norm(text)
    if n in ("close the apps", "close apps", "close the app", "hide the apps",
             "close the apps menu", "close the command deck"):
        return ("close",)
    if n in ("open the apps", "open apps", "show the apps", "open the apps menu",
             "open the command deck", "show me the apps"):
        return ("open", "", "the apps")
    m = _DECK.match(n)
    if m:
        return ("deck", m.group(1))
    m = _ASK.match(n)
    if m:
        hit = find_app(m.group(1))
        if hit and hit[2]:
            return ("ask", hit[0], hit[1], m.group(2))
    m = _OPEN.match(n)
    if m:
        hit = find_app(m.group(1))
        if hit:
            return ("open", hit[0], hit[1])
    if n in _ACK and plan_pending():
        return ("ack",)
    return None


def signal_open(app_id, pin=False, close=False):
    DATA.mkdir(parents=True, exist_ok=True)
    tmp = DATA / f"open.{os.getpid()}.tmp"
    tmp.write_text(json.dumps({"app": app_id or "", "t": time.time(),
                               "pin": bool(pin), "close": bool(close)}),
                   encoding="utf-8")
    os.replace(tmp, DATA / "open.json")


def _module(app_id):
    spec = importlib.util.spec_from_file_location(
        f"jarvis_app_{app_id.replace('-', '_')}", APPS / app_id / "api.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def call(app_id, method, action, query=None, body=None):
    """Call an app backend in-process, exactly as the face server does."""
    from backtalk.apps_chat import _ctx
    r = _module(app_id).handle(method, action, query or {}, body, _ctx(app_id))
    if isinstance(r, tuple) and len(r) >= 3:
        return r[0], {}
    return r if isinstance(r, tuple) else (200, r)


PLAN_ACK_WINDOW_S = 3 * 3600


def plan_pending():
    """True for a few hours after today's plan was delivered (morning open
    or SMS) while it is not acknowledged, so a bare "got it" means the plan
    only then and is an ordinary reply the rest of the day."""
    try:
        from backtalk import apps_plan as ap
        day = ap.now().date()
        if ap.ack_state(day).get("acked"):
            return False
        sent = [((ap.plan(day) or {}).get("delivered") or {}).get("at"),
                (ap.read_json(ap.path(day, ".sms")) or {}).get("at")]
        now = ap.now()
        return any(at and (now - ap.parse_iso(at)).total_seconds() < PLAN_ACK_WINDOW_S
                   for at in sent)
    except Exception:
        return False


def plan_ack(via):
    from backtalk import apps_plan
    apps_plan.ack(via=via)
    return "Plan acknowledged, sir. No more reminders today."


async def ask(app_id, name, question, mouth, signals):
    """Run one app-chat turn and speak the answer when it lands."""
    hist = DATA / app_id / "chat.jsonl"
    try:
        before = sum(1 for _ in open(hist, encoding="utf-8"))
    except OSError:
        before = 0
    p = await asyncio.create_subprocess_exec(
        str(VENV_PY), "-m", "backtalk.apps_chat", app_id,
        cwd=str(JARVIS / "backtalk"), stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        **popen_window_kwargs("hidden"))
    await p.communicate(question.encode("utf-8"))
    reply = ""
    try:
        with open(hist, encoding="utf-8") as f:
            for i, ln in enumerate(f):
                if i >= before:
                    j = json.loads(ln)
                    if j.get("role") in ("agent", "error"):
                        reply = j.get("text", "")
    except (OSError, ValueError):
        pass
    jlog.event("app_voice_ask", app=app_id, chars=len(reply))
    mouth.say(reply or f"No answer from {name}, sir.")


async def notes_watch(signals):
    """Move app summary lines into the conversation feed."""
    path = DATA / "notes.jsonl"

    def size():
        try:
            return path.stat().st_size
        except OSError:
            return 0

    def read_from(pos):
        with open(path, "rb") as f:
            f.seek(pos)
            data = f.read()
        return data

    pos = await asyncio.to_thread(size)
    while True:
        await asyncio.sleep(2)
        try:
            end = await asyncio.to_thread(size)
            if end < pos:
                pos = 0
            if end == pos:
                continue
            data = await asyncio.to_thread(read_from, pos)
            cut = data.rfind(b"\n") + 1
            pos += cut
            for ln in data[:cut].decode("utf-8", "replace").splitlines():
                try:
                    j = json.loads(ln)
                except ValueError:
                    continue
                if j.get("text"):
                    signals.feed("sys", str(j["text"])[:500])
        except Exception as e:
            print(f"[apps] notes watcher: {e!r}", file=sys.stderr, flush=True)


async def command(cmd, mouth, signals):
    kind = cmd[0]
    jlog.event("app_voice", kind=kind, app=cmd[1] if len(cmd) > 1 else None)
    if kind == "close":
        await asyncio.to_thread(signal_open, "", close=True)
        mouth.say("Apps closed, sir.")
    elif kind == "open":
        await asyncio.to_thread(signal_open, cmd[1])
        mouth.say(f"Opening {cmd[2]}, sir." if cmd[1] else "Apps are up, sir.")
    elif kind == "ask":
        _, app_id, name, q = cmd
        mouth.say(f"Asking {name}, sir.")
        asyncio.create_task(ask(app_id, name, q, mouth, signals))
    elif kind == "ack":
        try:
            msg = await asyncio.to_thread(plan_ack, "voice")
        except Exception as e:
            msg = f"Could not acknowledge the reminder: {e}"
        mouth.say(msg if isinstance(msg, str) and msg else "Acknowledged, sir.")
    elif kind == "deck":
        words = cmd[1]
        try:
            code, found = await asyncio.to_thread(call, "decks", "GET", "find", {"q": words})
            hit = (found or {}).get("match") if code < 400 else None
            if not hit:
                mouth.say(f"I can't find a {words} deck, sir.")
                return
            title = hit.get("title") or words
            # a deck plays on the face; a plain page can only open in Chrome
            action = "play" if hit.get("kind") == "deck" else "open"
            code, r = await asyncio.to_thread(call, "decks", "POST", action, None,
                                              {"id": hit.get("id")})
            if code >= 400:
                mouth.say(f"{title} would not {action}: {(r or {}).get('error', code)}.")
                return
            line = (f"Playing {title} on the face, sir." if action == "play"
                    else f"{title} is a page, not a deck. Opened it in Chrome, sir.")
            if found.get("ambiguous") and found.get("alternatives"):
                line += f" If you meant {found['alternatives'][0]['title']}, say so."
            mouth.say(line)
        except Exception as e:
            mouth.say(f"The deck app failed, sir: {str(e)[:120]}")
