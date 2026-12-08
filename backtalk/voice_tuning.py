# SPDX-License-Identifier: AGPL-3.0-or-later
"""Live voice tuning: speed, pause, pitch, expressiveness, voice and blend,
per language, re-read on every chunk with no restart.

Two files on the signal bus (signals_dir):

  .voice_tuning         what the face's voice panel saved, per language:
                        {"en": {...}, "no": {...}}. Missing keys, a missing
                        section or a missing file mean "the default".
  .voice_tuning_schema  written by the voice line at startup: the defaults,
                        the allowed ranges and the voices on this machine,
                        so the face can draw its sliders without importing
                        any of this.

The English defaults ARE the old behaviour (the configured voice and speed,
no pauses, no pitch work), so a machine with no .voice_tuning sounds exactly
as it did before this file existed.
"""
import json
import os
import threading
from pathlib import Path

from backtalk.config import CFG
from backtalk.vlog import log

KEYS = ("voice", "blend_voice", "blend", "speed", "pause_ms", "pitch_st", "expr")
RANGES = {
    "speed": (0.6, 1.5, 0.01),
    "pause_ms": (0, 1000, 10),
    "pitch_st": (-6.0, 6.0, 0.5),
    "expr": (0.5, 2.5, 0.05),
    "blend": (0.0, 1.0, 0.05),
}
# Kokoro's English voices only blend cleanly inside one accent pipeline:
# the voice's first letter picks it, and the line loads exactly one.
EN_VOICES = {
    "a": ["af_heart", "af_bella", "af_nicole", "af_sarah", "af_sky",
          "am_adam", "am_echo", "am_eric", "am_liam", "am_michael",
          "am_onyx", "am_puck"],
    "b": ["bm_lewis", "bm_george", "bm_fable", "bm_daniel",
          "bf_emma", "bf_isabella", "bf_alice", "bf_lily"],
}

_lock = threading.Lock()
_cache: dict = {"mtime": None, "data": {}}


def _bus() -> Path:
    return Path(CFG["signals_dir"])


def _path() -> Path:
    return _bus() / ".voice_tuning"


def _float(v, default):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def no_model_dir() -> Path | None:
    """The Norwegian model folder, or None when it is not usable."""
    d = str(CFG.get("no_model_dir") or "").strip()
    if not d:
        return None
    p = Path(os.path.expanduser(d))
    if not (p / "config.json").is_file() or not (p / "g2p_no.py").is_file() \
            or not any(p.glob("*.pth")):
        return None
    return p


def voices(lang: str) -> list[str]:
    if lang == "no":
        d = no_model_dir()
        if d is None:
            return []
        return sorted(f.stem[len("voices_"):] for f in d.glob("voices_*.pt"))
    base = str(CFG.get("voice") or "bm_lewis")
    out = list(EN_VOICES.get(base[0], []))
    if base not in out:
        out.insert(0, base)
    return out


def defaults(lang: str) -> dict:
    if lang == "no":
        vs = voices("no")
        main = str(CFG.get("voice_no") or "lars")
        other = next((v for v in vs if v != main), "")
        # The tuned Norwegian default from the voice tests: slightly slow,
        # a breath between sentences, and the pitch contour widened 1.7x,
        # which is what takes the flat, robotic edge off the fine-tune.
        return {"voice": main, "blend_voice": other, "blend": 0.0,
                "speed": 0.95, "pause_ms": 250, "pitch_st": 0.0, "expr": 1.7}
    return {"voice": str(CFG.get("voice") or "bm_lewis"), "blend_voice": "",
            "blend": 0.0, "speed": _float(CFG.get("speed"), 1.0) or 1.0,
            "pause_ms": 0, "pitch_st": 0.0, "expr": 1.0}


def clean(lang: str, values: dict) -> dict:
    """Keep only known keys, clamp numbers, drop voices this machine lacks."""
    out = {}
    if not isinstance(values, dict):
        return out
    allowed = set(voices(lang))
    for k in KEYS:
        if k not in values:
            continue
        v = values[k]
        if k in RANGES:
            lo, hi, _ = RANGES[k]
            f = _float(v, None)
            if f is None:
                continue
            out[k] = min(hi, max(lo, f))
        elif k == "blend_voice" and v in ("", None):
            out[k] = ""
        elif isinstance(v, str) and v in allowed:
            out[k] = v
    return out


def _saved() -> dict:
    p = _path()
    try:
        mt = p.stat().st_mtime
    except OSError:
        return {}
    with _lock:
        if _cache["mtime"] != mt:
            try:
                data = json.loads(p.read_text(encoding="utf-8"))
                _cache["data"] = data if isinstance(data, dict) else {}
            except (OSError, ValueError) as e:
                log(f"[tuning] {p.name} unreadable ({e}), using defaults")
                _cache["data"] = {}
            _cache["mtime"] = mt
        return _cache["data"]


def get(lang: str, override: dict | None = None) -> dict:
    """The tuning to speak `lang` with right now: defaults, then what the
    panel saved, then a one-off override (the Test voice button)."""
    t = defaults(lang)
    t.update(clean(lang, _saved().get(lang) or {}))
    if override:
        t.update(clean(lang, override))
    return t


def write_schema(languages_ok: dict):
    """Tell the face what it can offer. Called once at startup."""
    schema = {
        "language": str(CFG.get("voice_language") or "en"),
        "languages": languages_ok,
        "ranges": {k: list(v) for k, v in RANGES.items()},
        "voices": {lang: voices(lang) for lang in ("en", "no")},
        "defaults": {lang: defaults(lang) for lang in ("en", "no")},
        "samples": {
            "en": "Good evening, sir. All systems are running as they "
                  "should, and the build finished without a single error.",
            "no": "God kveld, sir. Jeg har sjekket systemene, og alt kjører "
                  "som det skal. Vil du at jeg skal starte byggingen nå?",
        },
    }
    p = _bus() / ".voice_tuning_schema"
    try:
        tmp = p.with_name(p.name + ".tmp")
        tmp.write_text(json.dumps(schema, ensure_ascii=False, indent=1),
                       encoding="utf-8")
        os.replace(tmp, p)
    except OSError as e:
        log(f"[tuning] could not write {p.name}: {e}")
