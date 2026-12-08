# backtalk: talk to your agent out loud.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""The warm brain, Cursor CLI edition.

A drop-in alternative to brain.WarmBrain / brain_copilot.CopilotBrain
that thinks with the Cursor CLI (`cursor-agent`, a.k.a. `agent`) in
headless print mode. Select it with "brain": "cursor" in backtalk.json.
Same public surface (start / ask_stream / command / interrupt /
reset_turn / set_permission_mode / context_usage / stop), so main.py
only picks the class.

The CLI is one-shot per turn: every utterance is one
`cursor-agent -p --output-format stream-json --stream-partial-output
--resume <chatId>` process. Conversation memory lives in the CLI's own
chat store (~/.cursor/chats/<workspace-hash>/<chatId>), so continuity is
just the chat id, which is what SESSION_FILE remembers.

Auth: CURSOR_API_KEY from the environment, otherwise read at runtime
from the secrets file entry named by "cursor_secret_entry" (default
"cursor-systemanalyzer") and handed to the CLI through CURSOR_API_KEY in
the child's environment only. The key is never logged.

Known limits of the CLI (not of this wrapper):
  * No per-tool permission callback in print mode. "bypassPermissions"
    runs with --force; "ask" runs without it, so non-allowlisted shell
    commands and writes are REJECTED by the CLI (never spoken-gated).
  * No headless slash commands, so /compact is emulated: the chat is
    summarised, and a fresh chat is seeded with that summary.
  * No system-prompt flag: the spoken-delivery discipline is prepended
    to the first turn of every fresh chat.
"""
import asyncio
import glob
import json
import os
import re
import shutil
import subprocess
import sys

from backtalk.config import CFG, DISCIPLINE, NO_WINDOW
from backtalk.vlog import log

_SENTENCE_END = re.compile(r"(?<=[.!?])\s")

SESSION_FILE = os.path.join(CFG["signals_dir"], ".backtalk_cursor_session")

_SECRETS_FILE = CFG.get(
    "cursor_secrets_file",
    r"D:\OneDrive - Personal\OneDrive\Jarvis Secrets\secrets.json")
_SECRET_ENTRY = CFG.get("cursor_secret_entry", "cursor-systemanalyzer")

# backtalk's spoken effort levels -> Cursor model-id effort suffixes
_EFFORT = {"low": "low", "medium": "medium", "high": "high", "max": "max"}
_EFFORT_SUFFIX = re.compile(r"^(.*?)-(low|medium|high|xhigh|max)(-fast)?$")
_VERSION_DIR = re.compile(
    r"^(\d{4})\.(\d{1,2})\.(\d{1,2})(-\d{2}-\d{2}-\d{2})?-[a-f0-9]+$")


def _api_key() -> str | None:
    key = os.environ.get("CURSOR_API_KEY")
    if key:
        return key
    try:
        with open(_SECRETS_FILE, encoding="utf-8-sig") as f:
            entry = json.load(f).get(_SECRET_ENTRY) or {}
        return (entry.get("value") or "").strip() or None
    except Exception as e:
        log(f"[brain] cursor key not readable from secrets file "
            f"({type(e).__name__})")
        return None


def _cli_dir() -> str:
    return CFG.get("cursor_cli_dir") or os.path.join(
        os.environ.get("LOCALAPPDATA", ""), "cursor-agent")


def _cli_argv() -> list[str]:
    """The CLI as [node.exe, index.js] (Windows), skipping the .ps1/.cmd
    wrappers so the prompt never passes through cmd.exe quoting."""
    root = _cli_dir()
    if os.path.isfile(os.path.join(root, "node.exe")):
        return [os.path.join(root, "node.exe"),
                os.path.join(root, "index.js")]
    vroot = os.path.join(root, "versions")
    best = None
    if os.path.isdir(vroot):
        for name in os.listdir(vroot):
            m = _VERSION_DIR.match(name)
            if not m or not os.path.isdir(os.path.join(vroot, name)):
                continue
            key = (int(m[1]), int(m[2]), int(m[3]), m[4] or "")
            if best is None or key > best[0]:
                best = (key, name)
    if best:
        d = os.path.join(vroot, best[1])
        return [os.path.join(d, "node.exe"), os.path.join(d, "index.js")]
    exe = shutil.which("cursor-agent") or shutil.which("agent")
    if exe and not exe.lower().endswith((".ps1", ".cmd", ".bat")):
        return [exe]
    raise FileNotFoundError(
        "Cursor CLI not found. Install it with: irm "
        "'https://cursor.com/install?win32=true' | iex")


def _promote_staged():
    """The wrapper script promotes staged auto-updates before each run;
    since we bypass it, do that once per start."""
    cmd = os.path.join(_cli_dir(), "versions", "promote-staged.cmd")
    if os.path.isfile(cmd):
        try:
            subprocess.run([cmd], capture_output=True, timeout=60,
                           creationflags=NO_WINDOW)
        except Exception:
            pass


def _chat_exists(chat_id: str) -> bool:
    pattern = os.path.join(os.path.expanduser("~"), ".cursor", "chats",
                           "*", glob.escape(chat_id), "store.db")
    return bool(glob.glob(pattern))


def _text_of(ev) -> str:
    content = (ev.get("message") or {}).get("content") or []
    return "".join(c.get("text", "") for c in content
                   if isinstance(c, dict) and c.get("type") == "text")


class CursorBrain:
    def __init__(self, model: str | None = None, can_use_tool=None,
                 resume_id: str | None = None):
        self.model = model or CFG.get("cursor_model") or "auto"
        self._current_model = self.model
        # No per-call permission hook exists in the CLI's print mode;
        # kept for interface parity with the other brains.
        self._can_use_tool = can_use_tool
        self.session = {"turns": 0, "out_tokens": 0, "in_tokens": 0,
                        "cost": 0.0}
        self._resume_id = resume_id
        self._chat_id: str | None = None
        self._primed = False
        self._carry = ""
        self._argv: list[str] | None = None
        self._env: dict | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._dirty = False
        self._models: set[str] | None = None

    # ---- plumbing ------------------------------------------------------

    async def _run_cli(self, *args, timeout: float = 120) -> str:
        proc = await asyncio.create_subprocess_exec(
            *self._argv, *args, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env=self._env, cwd=CFG["agent_dir"], creationflags=NO_WINDOW)
        out, err = await asyncio.wait_for(proc.communicate(), timeout)
        if proc.returncode:
            raise RuntimeError(
                f"cursor-agent {args[0]} exited {proc.returncode}: "
                f"{err.decode('utf-8', 'replace').strip()[:200]}")
        return out.decode("utf-8", "replace")

    async def _new_chat(self):
        out = await self._run_cli("create-chat")
        chat = out.strip().splitlines()[-1].strip() if out.strip() else ""
        if not re.fullmatch(r"[0-9a-fA-F-]{16,}", chat):
            raise RuntimeError(f"create-chat returned no chat id: "
                               f"{out.strip()[:80]!r}")
        self._chat_id = chat
        self._primed = False
        self._remember_session()

    def _remember_session(self):
        if not CFG.get("resume_last_session") or not self._chat_id:
            return
        try:
            with open(SESSION_FILE, "w") as f:
                f.write(self._chat_id)
        except OSError:
            pass

    def _turn_argv(self, prompt: str) -> list[str]:
        argv = [*self._argv, "-p", "--output-format", "stream-json",
                "--stream-partial-output", "--trust",
                "--workspace", CFG["agent_dir"],
                "--model", self._current_model,
                "--resume", self._chat_id]
        for d in CFG.get("extra_dirs") or []:
            argv += ["--add-dir", d]
        if CFG.get("permission_mode") == "bypassPermissions":
            argv += ["--force", "--approve-mcps"]
        return argv + ["--", prompt]

    def _kill(self):
        p = self._proc
        if not p or p.returncode is not None:
            return
        try:
            if sys.platform == "win32":
                subprocess.run(["taskkill", "/T", "/F", "/PID", str(p.pid)],
                               capture_output=True, timeout=15,
                               creationflags=NO_WINDOW)
            else:
                p.kill()
        except Exception:
            pass

    async def _list_models(self) -> set[str]:
        if self._models is None:
            try:
                out = await self._run_cli("--list-models", timeout=60)
                self._models = {ln.split(" - ", 1)[0].strip()
                                for ln in out.splitlines() if " - " in ln}
            except Exception as e:
                log(f"[brain] cursor --list-models failed: {e}")
                self._models = set()
        return self._models

    # ---- public surface (mirrors brain.WarmBrain) ------------------------

    async def start(self):
        self._argv = _cli_argv()
        key = _api_key()
        if not key:
            raise RuntimeError(
                f"no Cursor API key: set CURSOR_API_KEY or add the "
                f"{_SECRET_ENTRY!r} entry to the secrets file")
        _promote_staged()
        self._env = dict(os.environ, CURSOR_API_KEY=key,
                         CURSOR_INVOKED_AS="cursor-agent",
                         NO_OPEN_BROWSER="1")
        self._env.setdefault("NODE_COMPILE_CACHE", os.path.join(
            os.environ.get("LOCALAPPDATA", ""), "cursor-compile-cache"))
        resume, self._resume_id = self._resume_id, None
        if resume and _chat_exists(resume):
            self._chat_id = resume
            self._primed = True
            log(f"[brain] resumed cursor chat {resume[:8]}")
            return
        if resume:
            log(f"[brain] cursor chat {resume[:8]} not found, "
                f"starting fresh")
        await self._new_chat()
        log(f"[brain] cursor chat up, model={self._current_model}")

    async def set_permission_mode(self, backtalk_mode: str):
        # Each turn reads CFG["permission_mode"] (main updates it live)
        # to decide on --force; keep it in step for direct callers too.
        CFG["permission_mode"] = ("bypassPermissions"
                                  if backtalk_mode == "bypassPermissions"
                                  else "ask")

    async def context_usage(self):
        # The CLI reports per-turn usage summed over every model call in
        # the turn, not the live context size, so there's no honest
        # number to give here.
        return None

    async def command(self, cmd: str) -> str:
        """The voice console's slash commands, mapped onto the CLI."""
        parts = cmd.strip().split(None, 1)
        verb = parts[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else ""
        try:
            if verb == "/clear":
                await self._new_chat()
                self._carry = ""
                return "cleared"
            if verb == "/compact":
                return await self._compact()
            if verb == "/model" and arg:
                # main passes the shared config ids; map them to the
                # Cursor-specific ones so the console verbs just work.
                if arg == CFG.get("deep_model"):
                    arg = CFG.get("cursor_deep_model") or arg
                elif arg == CFG.get("model"):
                    arg = CFG.get("cursor_model") or arg
                models = await self._list_models()
                if models and arg not in models:
                    return f"error: invalid cursor model {arg}"
                self._current_model = arg
                return f"model set to {arg}"
            if verb == "/effort" and arg:
                lvl = _EFFORT.get(arg.lower())
                if not lvl:
                    return f"error: unknown effort {arg}"
                m = _EFFORT_SUFFIX.match(self._current_model)
                if not m:
                    return (f"error: model {self._current_model} has no "
                            f"effort levels")
                models = await self._list_models()
                for cand_lvl in ([lvl, "xhigh"] if lvl == "max" else [lvl]):
                    cand = f"{m[1]}-{cand_lvl}{m[3] or ''}"
                    if not models or cand in models:
                        self._current_model = cand
                        return f"effort set to {arg}"
                return (f"error: no {arg} effort variant of "
                        f"{self._current_model}")
        except Exception as e:
            log(f"[brain] console command {cmd!r} failed: {e!r}")
            return f"error: {e}"
        return f"error: unsupported command {cmd}"

    async def _compact(self) -> str:
        summary = []
        async for s in self.ask_stream(
                "Summarise this whole conversation as a compact briefing "
                "for a fresh session of yourself: decisions, open tasks, "
                "facts and names that matter. Plain text, no preamble, "
                "no tools.", count_turn=False):
            summary.append(s)
        text = " ".join(summary).strip()
        if not text:
            return "error: compaction produced no summary"
        await self._new_chat()
        self._carry = text
        return "compacted"

    async def interrupt(self):
        self._kill()

    async def reset_turn(self, timeout: float = 8.0):
        """Make sure an interrupted turn's process is dead before the next
        one goes out, so its leftovers can never answer the new question."""
        if not self._dirty:
            return
        self._kill()
        p = self._proc
        if p and p.returncode is None:
            try:
                await asyncio.wait_for(p.wait(), timeout)
                log("[brain] interrupted turn settled")
            except asyncio.TimeoutError:
                log("[brain] cursor turn process would not exit")
        self._proc = None
        self._dirty = False

    async def stop(self):
        self._kill()
        self._proc = None

    async def ask_stream(self, utterance: str, count_turn: bool = True):
        """Yield complete sentences as they stream out of the model."""
        prompt = utterance
        if not self._primed:
            head = ("(Voice-session setup for this whole conversation: "
                    + DISCIPLINE + ")")
            if self._carry:
                head += ("\n\n(Summary of the earlier conversation, "
                         "carried over after compaction: "
                         + self._carry + ")")
            prompt = head + "\n\n" + utterance
        self._dirty = True
        proc = await asyncio.create_subprocess_exec(
            *self._turn_argv(prompt), stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            env=self._env, cwd=CFG["agent_dir"], limit=64 * 1024 * 1024,
            creationflags=NO_WINDOW)
        self._proc = proc
        err_tail = bytearray()

        async def _drain_err():
            async for chunk in proc.stderr:
                err_tail.extend(chunk)
                del err_tail[:-4000]
        err_task = asyncio.create_task(_drain_err())

        buf = ""
        seg = ""         # delta text of the current assistant message
        last_seg = ""    # text of the message last flushed
        yielded = False
        result = None
        try:
            async for raw in proc.stdout:
                try:
                    ev = json.loads(raw)
                except ValueError:
                    continue
                kind = ev.get("type")
                if kind == "system" and ev.get("subtype") == "init":
                    self._chat_id = ev.get("session_id") or self._chat_id
                elif kind == "assistant":
                    text = _text_of(ev)
                    whole = ("model_call_id" in ev
                             or "timestamp_ms" not in ev)
                    if whole:
                        # One assistant message is complete (often right
                        # before a tool call): flush, and speak it whole
                        # only if no deltas carried it already.
                        if not seg and text.strip() != last_seg.strip():
                            buf += text
                        last_seg, seg = (seg or text), ""
                        tail = buf.strip()
                        buf = ""
                        if tail:
                            yielded = True
                            yield tail
                        continue
                    seg += text
                    buf += text
                    while True:
                        m = _SENTENCE_END.search(buf)
                        if not m:
                            break
                        sentence, buf = buf[:m.end()].strip(), buf[m.end():]
                        if sentence:
                            yielded = True
                            yield sentence
                elif kind == "tool_call" and ev.get("subtype") == "started":
                    tail = buf.strip()
                    buf = ""
                    if tail:
                        yielded = True
                        yield tail
                elif kind == "result":
                    result = ev
            await proc.wait()
            await err_task
            if result:
                u = result.get("usage") or {}
                s = self.session
                s["out_tokens"] += int(u.get("outputTokens") or 0)
                s["in_tokens"] += (int(u.get("inputTokens") or 0)
                                   + int(u.get("cacheReadTokens") or 0))
                if result.get("is_error"):
                    log(f"[brain] cursor error: "
                        f"{str(result.get('result'))[:200]}")
                elif count_turn:
                    s["turns"] += 1
                self._primed = True
                self._carry = ""
                self._remember_session()
                if not yielded and not result.get("is_error"):
                    buf += str(result.get("result") or "")
            elif proc.returncode:
                log(f"[brain] cursor-agent exited {proc.returncode}: "
                    f"{bytes(err_tail).decode('utf-8', 'replace')[-300:]}")
            self._dirty = False
        finally:
            if not err_task.done():
                err_task.cancel()
        tail = buf.strip()
        if tail:
            yield tail


if __name__ == "__main__":
    import time

    async def demo():
        b = CursorBrain()
        await b.start()
        print(f"chat={b._chat_id} model={b.model}", flush=True)
        for prompt in ("Voice check: greet me in two sentences, and tell "
                       "me your name.",
                       "What exactly did I ask you in my previous "
                       "message? Answer in one or two sentences."):
            t0 = time.time()
            async for s in b.ask_stream(prompt):
                print(f"  ({time.time()-t0:4.1f}s) {s}", flush=True)
            print(f"  chat={b._chat_id} session={b.session}", flush=True)
        await b.stop()

    asyncio.run(demo())
