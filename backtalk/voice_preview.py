# SPDX-License-Identifier: AGPL-3.0-or-later
"""Render a Kokoro preview to a WAV file with explicit tuning, through the
live voice's own code path (mouth._stream_kokoro), without touching the live
voice line: no audio device is opened, nothing is written to the signal bus,
.voice_tuning is not read. Used by the Voice Studio app.

  python -m backtalk.voice_preview --text "..." --voice bm_lewis --speed 1.0 [--pause 0.3] --out x.wav

Prints one JSON line: {"ok": true, "seconds": 3.2, "out": "..."}.
"""
import argparse
import json
import sys
import wave

import numpy as np


def render(text: str, voice: str, speed: float, pause: float, out: str) -> float:
    from backtalk import mouth
    # keep preview chatter out of the live log and the black box
    mouth.log = lambda msg: print(msg, file=sys.stderr)
    # process-local: the voice's first letter picks the accent pipeline in warm()
    mouth.CFG["voice"] = voice
    text = mouth.speakable(text)[:600] or "Voice check."
    pcm = [p for p in mouth._stream_kokoro(text, (voice, speed, pause)) if p.size]
    audio = np.concatenate(pcm) if pcm else np.zeros(0, dtype=np.int16)
    with wave.open(out, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(mouth.KOKORO_RATE)
        w.writeframes(audio.astype(np.int16).tobytes())
    return len(audio) / mouth.KOKORO_RATE


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="backtalk.voice_preview")
    ap.add_argument("--text", required=True)
    ap.add_argument("--voice", required=True)
    ap.add_argument("--speed", type=float, default=1.0)
    ap.add_argument("--pause", type=float, default=0.0, help="seconds between sentences")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    speed = min(2.0, max(0.5, a.speed))
    pause = min(2.0, max(0.0, a.pause))
    try:
        secs = render(a.text, a.voice, speed, pause, a.out)
    except Exception as e:
        print(json.dumps({"ok": False, "error": f"{type(e).__name__}: {e}"[:300]}))
        return 1
    print(json.dumps({"ok": True, "seconds": round(secs, 2), "out": a.out}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
