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
"""The mouth — streaming sentence-chunked TTS, played through one
long-lived output stream.

Default engine: Kokoro, in-process. Local, free, no server, no API key,
~0.2s to first audio once warm. Optional premium engine: ElevenLabs on
YOUR key — read from the system keychain, never from a file (see
_get_elevenlabs_key) — with Kokoro as the automatic fallback: the voice
degrades instead of going mute if the cloud fails.

Sentences are synthesized one at a time and queued for playback, so the
first sentence is audible while later ones are still rendering. Playback
is cancellable mid-word: set the stop event and the speaker goes silent
within one audio block plus the device buffer (~0.15s).

HARD-WON AUDIO LAW #1 — ONE long-lived OutputStream, reused for every
sentence for the life of the process. A fresh stream per sentence gives
an audible onset blip or a beat of dead air on plenty of audio setups
(USB interfaces, Bluetooth, streaming mixers that latch onto each new
stream late). Proven by A/B test; do not "simplify" this away.

HARD-WON AUDIO LAW #2 — buffer ~0.75s of synthesized audio before a
sentence starts playing, so a slower machine never underruns into
slow-motion garble.
"""
import os
import queue
import re
import shutil
import sys
import tempfile
import threading

import numpy as np
import sounddevice as sd

from backtalk.config import CFG, NO_WINDOW
from backtalk.vlog import log

KOKORO_RATE = 24000
EL_RATE = 44100
_SENTENCE_RE = re.compile(r"(?<=[.!?])\s+")

_pipe = None
_pipe_lock = threading.Lock()


def _ensure_espeak():
    """kokoro phonemizes through system espeak-ng (its bundled loader
    ships a broken build path — found the hard way; upstream's own docs
    say install the system package). Help phonemizer find it in the
    usual homes when the env isn't already set."""
    if os.environ.get("PHONEMIZER_ESPEAK_LIBRARY"):
        return
    candidates = (
        "/opt/homebrew/lib/libespeak-ng.dylib",       # macOS arm64 (brew)
        "/usr/local/lib/libespeak-ng.dylib",          # macOS intel (brew)
        "/usr/lib/x86_64-linux-gnu/libespeak-ng.so.1",  # debian/ubuntu
        "/usr/lib/libespeak-ng.so.1",                 # other linux
        "C:\\Program Files\\eSpeak NG\\libespeak-ng.dll",       # windows
        "C:\\Program Files (x86)\\eSpeak NG\\libespeak-ng.dll",
    )
    for lib in candidates:
        if os.path.exists(lib):
            os.environ["PHONEMIZER_ESPEAK_LIBRARY"] = lib
            break


# Every espeak library filename phonemizer might copy, on any platform. A
# directory holding exactly one of these and nothing else is a phonemizer
# scratch dir and is not plausibly anything else.
_ESPEAK_LIB_NAMES = (
    "espeak-ng.dll",
    "libespeak-ng.dll",
    "libespeak-ng.so",
    "libespeak-ng.so.1",
    "libespeak-ng.dylib",
)


def _is_orphan_espeak_tempdir(path: str) -> bool:
    """True only for a directory whose ENTIRE contents are one espeak
    library. That signature is what makes it safe to point a delete at a
    shared temp folder: one file, and its name is one of five."""
    try:
        entries = os.listdir(path)
    except OSError:
        return False
    return len(entries) == 1 and entries[0] in _ESPEAK_LIB_NAMES


def _sweep_orphan_espeak_tempdirs():
    """Delete espeak scratch dirs left behind by previous runs.

    phonemizer copies the espeak shared library into a fresh temp dir for
    every backend it builds, because espeak-ng keeps its state in globals
    and the loader refuses the same file twice. Kokoro builds several
    backends, so ONE start leaves several behind.

    On POSIX that cleanup rides a finalizer and usually happens. On
    Windows phonemizer can only register it with atexit, and atexit does
    not run when a process is KILLED rather than exited -- so anything
    stopping the voice line by terminating it, which is most launchers and
    every supervisor, leaks every directory it ever made. Sixty had piled
    up on the machine where this was found, and fifteen were sitting on
    the author's own Mac when it was reviewed: the POSIX path is not as
    reliable as it looks either. The count only ever grows.

    Patching phonemizer where it is installed is not a fix, because the
    launcher runs a dependency sync that would overwrite it. Sweeping at
    our own startup bounds the total at one run's worth instead.

    Two things make deleting from a shared temp folder safe, and only the
    first is ours: the signature above is narrow enough that nothing else
    matches it, and anything we are not permitted to remove raises and is
    skipped. On Windows a loaded library cannot be deleted at all, so a
    live instance is protected by the OS rather than by us noticing it.
    POSIX does not work that way, but a process that has already mapped
    the library keeps it after the unlink, so a running instance is
    unharmed either way.
    """
    root = tempfile.gettempdir()
    swept = 0
    try:
        names = os.listdir(root)
    except OSError:
        return
    for name in names:
        path = os.path.join(root, name)
        if not os.path.isdir(path) or not _is_orphan_espeak_tempdir(path):
            continue
        try:
            shutil.rmtree(path)
            swept += 1
        except OSError:
            pass          # in use, or not ours. Leaving it is correct.
    if swept:
        log(f"[mouth] swept {swept} orphaned espeak temp dir(s)")


def warm():
    """Load the Kokoro pipeline (first call downloads the model to the
    HF cache). Called at startup while the greeting text is composed."""
    global _pipe, _no_tried
    with _pipe_lock:
        if _pipe is None:
            _ensure_espeak()
            # Before kokoro makes this run's scratch dirs, clear the ones
            # earlier runs could not clean up on their way out.
            _sweep_orphan_espeak_tempdirs()
            from kokoro import KPipeline
            # The voice name's first letter IS the language pipeline:
            # a=American English, b=British English, e/f/h/i/j/p/z = the
            # other shipped languages. bm_lewis -> 'b'.
            lang = (CFG["voice"] or "bm_lewis")[0]
            log(f"[mouth] loading kokoro (lang '{lang}', "
                f"voice {CFG['voice']})...")
            _pipe = KPipeline(lang_code=lang)
            log("[mouth] voice ready")
    if str(CFG.get("voice_language") or "en") in ("no", "auto") \
            and _no is None and not _no_tried:
        _no_tried = True
        # in the background, so the (English) greeting is not held up
        threading.Thread(target=_warm_no_quiet, daemon=True).start()
    return _pipe


def _warm_no_quiet():
    try:
        warm_no()
    except Exception as e:
        log(f"[mouth] Norwegian voice unavailable ({str(e)[:120]}); "
            f"replies stay in the English voice")


# ---------------------------------------------------------------------------
# Live tuning (voice_tuning.py). The worker thread sets these right before
# each chunk is synthesized; every model call happens on that same thread.
_F0 = {"expr": 1.0, "shift_st": 0.0}


def _hook_f0(model):
    """Wrap Kokoro's pitch predictor so the voice panel can widen the pitch
    contour around its median (expressiveness) and shift it (semitones).
    The decoder then renders the new pitch with the same timbre. At expr 1
    and shift 0 the predictor's own output is returned untouched, so a
    hooked model at the defaults is the unhooked model."""
    pred = model.predictor
    if getattr(pred, "_bt_f0_hooked", False):
        return
    import torch
    orig = pred.F0Ntrain

    def f0ntrain(x, s):
        f0, n = orig(x, s)
        expr, shift = _F0["expr"], _F0["shift_st"]
        if expr == 1.0 and shift == 0.0:
            return f0, n
        voiced = f0 > 40
        if voiced.any():
            med = f0[voiced].median()
            g = med * (f0.clamp(min=1e-3) / med) ** expr * 2 ** (shift / 12)
            f0 = torch.where(voiced, g, f0)
        return f0, n

    pred.F0Ntrain = f0ntrain
    pred._bt_f0_hooked = True


def _tuning(lang: str, override=None) -> dict:
    from backtalk import voice_tuning
    try:
        return voice_tuning.get(lang, override)
    except Exception as e:
        log(f"[mouth] tuning unreadable ({e}), using defaults")
        return voice_tuning.defaults(lang)


def _apply_f0(t: dict, model):
    expr, shift = float(t["expr"]), float(t["pitch_st"])
    if expr != 1.0 or shift != 0.0:
        _hook_f0(model)
    _F0["expr"], _F0["shift_st"] = expr, shift


def _silence(ms: float) -> np.ndarray:
    return np.zeros(int(KOKORO_RATE * ms / 1000), dtype=np.int16)


# The Norwegian engine: a Kokoro-82M fine-tune driven directly (KModel), with
# its own Norwegian phonemizer. Loaded only when the language asks for it.
_no = None
_no_tried = False
_no_lock = threading.Lock()
_ESPEAK_BINS = (r"C:\Program Files\eSpeak NG\espeak-ng.exe",
                r"C:\Program Files (x86)\eSpeak NG\espeak-ng.exe")
# The Norwegian phonemizer reads "sir" as "sier"; spelled the Norwegian way
# it comes out as the English word.
_NO_RESPELL = ((re.compile(r"\bsir\b"), "sør"), (re.compile(r"\bSir\b"), "Sør"))
_NO_MAX_PH = 500     # Kokoro's hard limit is 510 phonemes per call


def warm_no():
    """Load the Norwegian model (CPU, ~330 MB, a few seconds)."""
    global _no
    from backtalk import voice_tuning
    with _no_lock:
        if _no is not None:
            return _no
        d = voice_tuning.no_model_dir()
        if d is None:
            raise RuntimeError("no_model_dir is not set or incomplete")
        if not os.environ.get("ESPEAK_NG_BIN"):
            for b in _ESPEAK_BINS:
                if os.path.exists(b):
                    os.environ["ESPEAK_NG_BIN"] = b
                    break
        if str(d) not in sys.path:
            sys.path.insert(0, str(d))
        from kokoro import KModel
        from g2p_no import NorwegianG2P
        pth = sorted(d.glob("*.pth"))[0]
        log(f"[mouth] loading Norwegian voice ({pth.name})...")
        # config + model given: KModel reads both from disk, no download
        model = KModel(repo_id="empiriolabsai/canora-norwegian",
                       config=str(d / "config.json"), model=str(pth)).eval()
        _no = {"model": model, "g2p": NorwegianG2P(), "packs": {}, "dir": d}
        log("[mouth] Norwegian voice ready")
        return _no


def _no_pack(name: str):
    import torch
    packs = _no["packs"]
    if name not in packs:
        packs[name] = torch.load(_no["dir"] / f"voices_{name}.pt",
                                 weights_only=True)
    return packs[name]


def _no_phonemes(text: str) -> list[str]:
    """One sentence -> phoneme strings, each within Kokoro's limit. An
    over-long sentence is cut at a comma, else between words."""
    ph = _no["g2p"](text)[0]
    if len(ph) <= _NO_MAX_PH:
        return [ph] if ph.strip() else []
    cut = text.rfind(", ", 0, len(text) // 2 + len(text) // 4)
    if cut <= 0:
        cut = text.rfind(" ", 0, len(text) // 2 + 1)
    if cut <= 0:
        return [ph[:_NO_MAX_PH]]
    return _no_phonemes(text[:cut + 1]) + _no_phonemes(text[cut + 1:])


def _stream_norwegian(text: str, t: dict):
    """Norwegian text -> int16 PCM at 24kHz, a sentence at a time."""
    import torch
    warm_no()
    model = _no["model"]
    _apply_f0(t, model)
    for rx, rep in _NO_RESPELL:
        text = rx.sub(rep, text)
    pack = _no_pack(t["voice"])
    b = float(t["blend"])
    if b > 0 and t.get("blend_voice") and t["blend_voice"] != t["voice"]:
        pack = (1 - b) * pack + b * _no_pack(t["blend_voice"])
    gap = _silence(t["pause_ms"])
    first = True
    for sentence in split_sentences(text):
        for ph in _no_phonemes(sentence):
            if not first and gap.size:
                yield gap
            first = False
            with torch.inference_mode():
                a = model(ph, pack[len(ph) - 1], float(t["speed"]))
            a = np.asarray(a.float().cpu().numpy(), dtype=np.float32)
            if a.size:
                yield (np.clip(a, -1.0, 1.0) * 32767).astype(np.int16)
    if not first and gap.size:
        yield gap


_en_blends: dict = {}


def _en_voice(pipe, t: dict):
    b = float(t["blend"])
    if b <= 0 or not t.get("blend_voice") or t["blend_voice"] == t["voice"]:
        return t["voice"]
    key = (t["voice"], t["blend_voice"], round(b, 3))
    if key not in _en_blends:
        _en_blends.clear()
        _en_blends[key] = ((1 - b) * pipe.load_voice(t["voice"])
                           + b * pipe.load_voice(t["blend_voice"]))
    return _en_blends[key]


def split_sentences(text: str) -> list[str]:
    parts = [p.strip() for p in _SENTENCE_RE.split(text.strip()) if p.strip()]
    return parts or ([text.strip()] if text.strip() else [])


def _stream_kokoro(text: str, t: dict | None = None):
    """One sentence -> int16 PCM chunks at 24kHz, in-process. With the
    default tuning this is exactly the old call: the configured voice and
    speed, one pipeline call, no pauses, no pitch work."""
    pipe = warm()
    t = t or _tuning("en")
    if pipe.model is not None:
        _apply_f0(t, pipe.model)
    voice = _en_voice(pipe, t)
    speed = float(t["speed"]) or 1.0
    gap = _silence(t["pause_ms"])
    parts = split_sentences(text) if gap.size else [text]
    for i, part in enumerate(parts):
        if i and gap.size:
            yield gap
        for _, _, audio in pipe(part, voice=voice, speed=speed):
            a = np.asarray(audio, dtype=np.float32)
            if a.size:
                yield (np.clip(a, -1.0, 1.0) * 32767).astype(np.int16)
    if gap.size:
        yield gap


def _stream_elevenlabs(text: str, timeout: float):
    """ElevenLabs -> ffmpeg streaming decode -> int16 PCM at 44.1kHz.

    THE ELEVENLABS DOCTRINE, learned the expensive way:
    - fetch mp3_44100_128 and decode locally (raw 44.1k PCM needs their
      Pro tier; the mp3 decode hides inside network wait anyway)
    - turbo model, stability 0.5, similarity 0.75
    - never the multilingual model for English, never style above 0 —
      both make delivery slow and dull
    - their site previews are MASTERED demo clips; raw API output never
      matches them, so master locally (the ffmpeg chain in config)
    ffmpeg reads stdin as we feed it, so playback still starts before
    synthesis finishes."""
    import subprocess

    import httpx

    el = CFG["elevenlabs"]
    key = _get_elevenlabs_key()
    url = (f"https://api.elevenlabs.io/v1/text-to-speech/"
           f"{el['voice_id']}/stream?output_format=mp3_44100_128")
    proc = subprocess.Popen(
        ["ffmpeg", "-loglevel", "quiet", "-i", "pipe:0",
         "-af", el["master"],
         "-f", "s16le", "-ar", str(EL_RATE), "-ac", "1", "pipe:1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        creationflags=NO_WINDOW)

    feed_error: list = []

    def _feed():
        try:
            with httpx.stream("POST", url, headers={"xi-api-key": key},
                              json={"text": text, "model_id": el["model"],
                                    "voice_settings": {
                                        "stability": 0.5,
                                        "similarity_boost": 0.75}},
                              timeout=timeout) as r:
                r.raise_for_status()
                for chunk in r.iter_bytes(chunk_size=4096):
                    proc.stdin.write(chunk)
        except Exception as e:
            feed_error.append(e)
        finally:
            try:
                proc.stdin.close()
            except Exception:
                pass

    t = threading.Thread(target=_feed, daemon=True)
    t.start()
    carry = b""
    got_audio = False
    while True:
        data = proc.stdout.read(8820)
        if not data:
            break
        data = carry + data
        usable = len(data) - (len(data) % 2)
        carry = data[usable:]
        if usable:
            got_audio = True
            yield np.frombuffer(data[:usable], dtype=np.int16)
    proc.wait(timeout=10)
    if feed_error and not got_audio:
        raise feed_error[0]


_el_key_cache: str | None = None


def _key_slot() -> str:
    """The credential-store entry name, so someone who already keeps a key
    under their own name points at it instead of storing a second copy."""
    return str(CFG["elevenlabs"].get("key_slot") or "backtalk-elevenlabs")


def _get_elevenlabs_key() -> str:
    """The API key, from the most secure store available — NEVER from a
    file in this repo. Lookup order:
      1. macOS Keychain, item `backtalk-elevenlabs` by default (change it
         with elevenlabs.key_slot) — seed it once with:
         security add-generic-password -a "$USER" -s backtalk-elevenlabs -T /usr/bin/security -w
         (it prompts for the secret; -T lets this code read it without a
         GUI prompt every launch)
      2. Linux secret-tool (libsecret):
         secret-tool store --label backtalk service backtalk-elevenlabs
      3. the ELEVENLABS_API_KEY environment variable — the last-resort
         fallback, and the only option on Windows for now. Know the
         tradeoff: an export line in a shell profile is a plaintext key
         on disk, which is exactly what the keychain path avoids."""
    global _el_key_cache
    if _el_key_cache is not None:
        return _el_key_cache
    import subprocess
    key = ""
    try:
        if sys.platform == "darwin":
            r = subprocess.run(["security", "find-generic-password",
                                "-s", _key_slot(), "-w"],
                               capture_output=True, text=True, timeout=5)
            if r.returncode == 0:
                key = r.stdout.strip()
        elif sys.platform.startswith("linux"):
            from shutil import which
            if which("secret-tool"):
                r = subprocess.run(["secret-tool", "lookup", "service",
                                    _key_slot()],
                                   capture_output=True, text=True, timeout=5)
                if r.returncode == 0:
                    key = r.stdout.strip()
    except Exception:
        pass
    _el_key_cache = key or os.environ.get("ELEVENLABS_API_KEY", "")
    return _el_key_cache


def _elevenlabs_ready() -> bool:
    el = CFG["elevenlabs"]
    return bool(el.get("enabled") and el.get("voice_id")
                and _get_elevenlabs_key())


def synth_stream(text: str, timeout: float = 30.0, lang: str = "en",
                 tune: dict | None = None):
    """One sentence -> yields (sample_rate, pcm_chunk) as the TTS
    renders. ElevenLabs when configured, Kokoro otherwise — and Kokoro
    as the fallback on ANY ElevenLabs failure. Degrade, never mute.

    lang "no" speaks with the local Norwegian voice (never ElevenLabs);
    if that voice cannot load, the English voice reads the text rather
    than nothing. `tune` is a one-off override of the saved tuning (the
    face's Test voice button)."""
    if lang == "no":
        got = False
        try:
            for pcm in _stream_norwegian(text, _tuning("no", tune)):
                got = True
                yield KOKORO_RATE, pcm
            return
        except Exception as e:
            if got:
                raise
            log(f"[mouth] Norwegian voice failed ({str(e)[:80]}) — "
                f"falling back to {CFG['voice']}")
    if tune is None and _elevenlabs_ready():
        try:
            for pcm in _stream_elevenlabs(text, timeout):
                yield EL_RATE, pcm
            return
        except Exception as e:
            log(f"[mouth] elevenlabs failed ({str(e)[:60]}) — "
                f"falling back to {CFG['voice']}")
    for pcm in _stream_kokoro(text, _tuning("en", tune if lang == "en" else None)):
        yield KOKORO_RATE, pcm


class Mouth:
    def __init__(self):
        from backtalk.ducking import Ducker
        self._q: queue.Queue = queue.Queue()
        self._stop = threading.Event()
        self._speaking = threading.Event()
        # The one persistent output stream (audio law #1).
        # Worker-thread-only — never touch from other threads.
        self._out: sd.OutputStream | None = None
        self._out_rate: int | None = None
        self.ducker = Ducker()  # public: PTT ducks for the USER's voice too
        self._worker = threading.Thread(target=self._run, daemon=True)
        self._worker.start()

    @property
    def speaking(self) -> bool:
        return self._speaking.is_set()

    def say(self, text: str, feed_kind: str | None = "agent",
            lang: str = "en", tune: dict | None = None):
        """Queue text (split to sentences) for speech. feed_kind tags the
        line for a face's chat bar (None keeps it off the feed). lang picks
        the voice ("en" or "no"); tune overrides the saved tuning once."""
        if feed_kind:
            from backtalk import signals
            signals.feed(feed_kind, text)
        if self._silent():
            return
        for s in split_sentences(text):
            self._q.put((s, None, lang, tune))

    def _silent(self) -> bool:
        """Silent mode (a UI toggle): replies stay in the chat panel and are
        never spoken. The bus is parked as if a reply just finished."""
        from backtalk import signals
        if not signals.pref("silent"):
            return False
        signals.static_stop()
        signals.set_state("idle")
        signals.reply_done()
        return True

    def say_chunk(self, text: str, directions=None, lang: str = "en"):
        """Queue text as ONE TTS request, no sentence splitting — fuller
        chunks get livelier prosody (single short sentences come out
        dull).

        `directions` are the stage directions this chunk carried. They are
        published on the signal bus when this chunk's audio STARTS, which
        is why they travel with it instead of firing at parse time."""
        text = text.strip()
        if text and not self._silent():
            self._q.put((text, directions or None, lang, None))

    def test(self, text: str, lang: str = "en", tune: dict | None = None):
        """The voice panel's Test button: speak once with unsaved tuning.
        Not on the chat feed, and heard even in silent mode (it was asked
        for)."""
        text = text.strip()
        if text:
            self._q.put((text, None, lang, tune or {}))

    def shut_up(self):
        """Barge-in: stop current playback and flush everything queued."""
        self._stop.set()
        try:
            while True:
                self._q.get_nowait()
        except queue.Empty:
            pass

    def shutdown(self):
        """Exit path: stop playback and restore the music SYNCHRONOUSLY
        (the debounced restore timer dies with the process otherwise)."""
        self.shut_up()
        self.ducker.restore_now()

    def wait_done(self, timeout: float | None = None):
        """Block until the queue is drained and playback finished."""
        import time
        deadline = None if timeout is None else time.time() + timeout
        while (not self._q.empty()) or self._speaking.is_set():
            time.sleep(0.05)
            if deadline and time.time() > deadline:
                return

    def _run(self):
        from backtalk import signals
        while True:
            item = self._q.get()
            if not isinstance(item, tuple):
                item = (item,)
            sentence, directions, lang, tune = (item + (None, "en", None))[:4]
            if not sentence:
                continue
            self._stop.clear()
            self._speaking.set()
            self.ducker.speech_start()
            signals.static_stop()     # thinking sound dies when speech starts
            signals.set_state("speaking")
            try:
                self._play_stream(sentence, directions, lang=lang, tune=tune)
            except Exception as e:
                log(f"[mouth] synth/play error: {e}")
            finally:
                if self._q.empty():
                    self._speaking.clear()
                    # The reply has genuinely stopped talking, as opposed to
                    # the gap between two sentences of the same reply.
                    signals.reply_done()
                    self.ducker.speech_end()
                    signals.set_state("idle")

    def _get_out(self, rate: int) -> sd.OutputStream:
        """The long-lived stream (audio law #1). Reopened only when the
        sample rate changes (ElevenLabs 44.1k <-> Kokoro 24k fallback:
        rare, costs at most one blip on the switch)."""
        if self._out is not None and self._out_rate == rate:
            # Guarded, because the stream can die UNDER us: the ears
            # rebuild the whole audio system to recover from a device
            # change (see ears._reopen_after_device_change), and that
            # closes every open stream including this one. Touching a
            # dead stream raises rather than returning False, so the
            # check has to be the try, not an `if`. Falling through
            # rebuilds it, which is what the rest of this method does.
            try:
                if not self._out.active:
                    self._out.start()
                return self._out
            except Exception:
                log("[mouth] the output stream went away, reopening")
        self._drop_out()
        self._out = sd.OutputStream(samplerate=rate, channels=1, dtype="int16")
        self._out_rate = rate
        self._out.start()
        return self._out

    def _cut(self):
        """Barge-in cut: stop feeding audio and pad the line with a beat
        of silence — the stream itself NEVER stops (an abort+restart here
        re-triggers the onset blip on latch-happy audio setups). Cost:
        the device buffer (~0.1s) plays out after the kill order — half a
        syllable of tail."""
        try:
            zeros = np.zeros(2205, dtype=np.int16)
            for _ in range(3):
                self._out.write(zeros)
        except Exception:
            self._drop_out()

    def _drop_out(self):
        """Close and forget the stream — the next sentence reopens
        fresh. The self-heal path for device errors (interface
        unplugged, audio mixer restarted)."""
        if self._out is not None:
            try:
                self._out.close(ignore_errors=True)
            except Exception:
                pass
        self._out = None
        self._out_rate = None

    def _play_stream(self, sentence: str, directions=None, block: int = 2205,
                     prebuffer_s: float = 0.75, lang: str = "en",
                     tune: dict | None = None):
        """Stream-synthesize and play with the head-start buffer (audio
        law #2). stop() reacts ~50ms. The sample rate comes from
        whichever engine actually answered."""
        from backtalk import signals
        gen = synth_stream(sentence, lang=lang or "en", tune=tune)
        head: list = []
        banked = 0
        rate = None
        for rate_, pcm in gen:
            rate = rate_
            head.append(pcm)
            banked += len(pcm)
            if banked >= int(rate * prebuffer_s):
                break
        if rate is None:
            return
        from backtalk import remote
        if remote.routing():
            # A remote page (phone, another computer) has the voice: collect
            # the whole chunk and hand it over instead of the speakers.
            if directions:
                signals.direction(directions)
            rest = [p for _, p in gen]
            remote.publish(rate, np.concatenate(head + rest))
            return
        try:
            out = self._get_out(rate)
            # AUDIO STARTS HERE: the head buffer is full and the first write
            # is next. Publishing now is what puts a screen cue on the spoken
            # word rather than seconds ahead of it.
            if directions:
                from backtalk import signals as _sig
                _sig.direction(directions)

            def _write(pcm):
                for i in range(0, len(pcm), block):
                    if self._stop.is_set():
                        return False
                    out.write(pcm[i:i + block])
                    # Re-check after the blocking write: a barge-in
                    # landing mid-block must not let feed_waveform
                    # re-assert "speaking" over a fresh "listening".
                    if self._stop.is_set():
                        return False
                    signals.feed_waveform(pcm[i:i + block])
                return True
            for pcm in head:
                if not _write(pcm):
                    self._cut()
                    return
            for _, pcm in gen:
                if not _write(pcm):
                    self._cut()
                    return
        except Exception:
            self._drop_out()
            raise


if __name__ == "__main__":
    m = Mouth()
    m.say(sys.argv[1] if len(sys.argv) > 1 else
          "Voice check. The mouth is alive, and it is very good to be heard.")
    m.wait_done(timeout=60)
