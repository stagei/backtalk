# backtalk: talk to your agent out loud.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""Backend of the Daily Plan app (ai-visualizer/apps/plan).

Builds today's plan from three sources, each failing on its own:
  graph       Microsoft 365 calendars and focused unread mail, every profile
              in graph-profiles.json, through Jarvis-Graph.ps1 (GET only).
  gmail       Gmail important unread, through Read-GmailMail.ps1 (headers
              only, BODY.PEEK, nothing marked read).
  priorities  open items of Active Priorities.md in the vault.

Read-only toward calendars and mail. The one write is send_sms, which needs
confirm=true and goes through the same Twilio module as smsbridge.py.
Event titles and mail subjects are never logged.

ACTIONS = {name: fn(payload) -> dict}, served at /apps/plan/api/<action>.
"""
import datetime as dt
import json
import os
import re
import subprocess
import threading
import time

GRAPH_SCRIPT = os.environ.get(
    "JARVIS_GRAPH_SCRIPT",
    r"D:\opt\src\DedgePsh\DevTools\CodingTools\Jarvis-Graph\Jarvis-Graph.ps1")
GMAIL_SCRIPT = os.environ.get(
    "JARVIS_GMAIL_SCRIPT",
    r"D:\opt\src\DedgePsh\DevTools\CodingTools\Read-GmailMail\Read-GmailMail.ps1")
CACHE_S = 180
QUIET = (22, 7)          # no SMS from 22:00 to 07:00 unless quiet_ok
MAX_SEGMENTS = 3
_NOWIN = 0x08000000
_MARK = "##PLANJSON##"

# Dot-sourcing Jarvis-Graph.ps1 (ListProfiles, output dropped) defines its
# token functions here; only GET requests are made below.
_GRAPH_PS = r"""
$ErrorActionPreference = 'Stop'
. $env:PLAN_GRAPH -Action ListProfiles *> $null
$all = Get-Profiles
$off = [int]$env:PLAN_OFFSET
$res = @()
foreach ($name in @($all.profiles.Keys)) {
  $r = [ordered]@{ profile = $name; account = $all.profiles[$name].account; ok = $true; error = $null; events = @(); unread = $null; mail = @() }
  try {
    $Profile = $name; $p = Resolve-Profile
    $d = (Get-Date).Date.AddDays($off)
    $s = $d.ToUniversalTime().ToString('s') + 'Z'; $e = $d.AddDays(1).ToUniversalTime().ToString('s') + 'Z'
    $u = "/me/calendarView?startDateTime=$s&endDateTime=$e&`$orderby=start/dateTime&`$top=100&`$select=subject,start,end,location,isAllDay,iCalUId,isCancelled,showAs"
    $r.events = @((Invoke-Graph $p GET $u $null @{ Prefer = 'outlook.timezone="W. Europe Standard Time"' }).value | ForEach-Object {
      [ordered]@{ start = $_.start.dateTime; end = $_.end.dateTime; title = $_.subject; location = $_.location.displayName
                  allDay = $_.isAllDay; uid = $_.iCalUId; cancelled = $_.isCancelled; showAs = $_.showAs } })
    $m = Invoke-Graph $p GET "/me/mailFolders/inbox/messages?`$filter=isRead eq false and inferenceClassification eq 'focused'&`$count=true&`$top=5&`$select=subject,from,receivedDateTime,importance" $null @{ ConsistencyLevel = 'eventual' }
    $r.unread = $m.'@odata.count'
    $r.mail = @($m.value | ForEach-Object { [ordered]@{ from = $_.from.emailAddress.name; subject = $_.subject; at = $_.receivedDateTime } })
  } catch { $r.ok = $false; $r.error = "$($_.Exception.Message)" }
  $res += $r
}
'##PLANJSON##' + (ConvertTo-Json @($res) -Depth 6 -Compress)
"""

_GMAIL_PS = r"""
$ErrorActionPreference = 'Stop'
$rows = @(& $env:PLAN_GMAIL -Action Search -Query 'is:important is:unread' -Top 50 6>$null |
  Select-Object Uid, Date, From, Subject)
'##PLANJSON##' + (ConvertTo-Json @($rows) -Depth 3 -Compress)
"""

_SMS_PS = ("$ErrorActionPreference = 'Stop';"
           " Import-Module $env:SMS_MODULE -Force -WarningAction SilentlyContinue"
           " *>$null; Connect-TwilioService *>$null;"
           " $r = Send-TwilioSms -To $env:SMS_TO -Message $env:SMS_TEXT;"
           " '##PLANJSON##' + (@{ status = \"$($r.status)\"; sid = \"$($r.sid)\" }"
           " | ConvertTo-Json -Compress)")

_cache = {}
_lock = threading.Lock()


def _cfg():
    try:
        from backtalk.config import CFG
        return CFG
    except Exception:
        return {}


def _vault():
    v = os.environ.get("JARVIS_VAULT")
    if v:
        return v
    for d in _cfg().get("extra_dirs") or []:
        if "vault" in str(d).lower():
            return str(d)
    return os.path.expanduser(r"~\JarvisVault")


def _pwsh(script, env, timeout=75):
    """Run a PowerShell snippet, return the parsed JSON after the marker."""
    p = subprocess.run(["pwsh.exe", "-NoProfile", "-NonInteractive",
                        "-Command", script],
                       env=dict(os.environ, **env), capture_output=True,
                       text=True, encoding="utf-8", errors="replace",
                       timeout=timeout, creationflags=_NOWIN)
    for line in reversed(p.stdout.splitlines()):
        if line.startswith(_MARK):
            return json.loads(line[len(_MARK):] or "null")
    err = [ln for ln in (p.stderr or p.stdout).splitlines()
           if ln.strip() and "GlobalEnvironment" not in ln]
    raise RuntimeError((err[-1] if err else "no output")[:200])


def _hm(s):
    try:
        return dt.datetime.fromisoformat(s[:19]).strftime("%H:%M")
    except (TypeError, ValueError):
        return ""


# ---------- sources ----------

def _src_graph(offset):
    rows = _pwsh(_GRAPH_PS, {"PLAN_GRAPH": GRAPH_SCRIPT,
                             "PLAN_OFFSET": str(offset)}) or []
    events, mail, status = [], [], []
    for r in rows:
        label = "Dedge" if r["profile"] == "dedge" else r["profile"].title()
        status.append({"id": "graph:" + r["profile"], "name": label + " (M365)",
                       "ok": bool(r.get("ok")), "error": r.get("error")})
        if not r.get("ok"):
            continue
        for e in r.get("events") or []:
            if e.get("cancelled"):
                continue
            events.append({"account": label, "kind": "work",
                           "start": e.get("start"), "end": e.get("end"),
                           "time": "all day" if e.get("allDay") else _hm(e.get("start")),
                           "end_time": "" if e.get("allDay") else _hm(e.get("end")),
                           "all_day": bool(e.get("allDay")),
                           "title": e.get("title") or "(no title)",
                           "location": e.get("location") or "",
                           "show_as": e.get("showAs") or "",
                           "uid": e.get("uid") or ""})
        mail.append({"account": label, "unread": r.get("unread") or 0,
                     "what": "focused unread",
                     "items": [{"from": m.get("from") or "",
                                "subject": m.get("subject") or "",
                                "at": m.get("at") or ""}
                               for m in r.get("mail") or []]})
    return events, mail, status


def _src_gmail():
    rows = _pwsh(_GMAIL_PS, {"PLAN_GMAIL": GMAIL_SCRIPT}) or []
    if isinstance(rows, dict):
        rows = [rows]
    items = [{"from": re.sub(r"\s*<[^>]*>", "", r.get("From") or "").strip('" '),
              "subject": r.get("Subject") or "", "at": r.get("Date") or ""}
             for r in rows]
    n = len(items)
    return {"account": "Gmail", "unread": n, "capped": n >= 50,
            "what": "important unread", "items": items[:5]}


_RANK = [(re.compile(r"\bTOP\b"), 0), (re.compile(r"PRIORITY\s*(\d)"), None),
         (re.compile(r"MORNING REVIEW"), 2)]


def _priorities(today):
    path = os.path.join(_vault(), "Active Priorities.md")
    with open(path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    out = []
    for i, ln in enumerate(lines):
        m = re.match(r"^- \[ \]\s+\*\*(.+?)\*\*\s*(?:\((\d{4}-\d{2}-\d{2})\))?\s*[—-]*\s*(.*)$", ln)
        if not m:
            continue
        title, added, rest = m.group(1).strip(), m.group(2) or "", m.group(3)
        rank = 5
        for rx, r in _RANK:
            mm = rx.search(title)
            if mm:
                rank = int(mm.group(1)) if r is None else r
                break
        due = re.search(r"(\d{4}-\d{2}-\d{2})\)", title)
        due = due.group(1) if due else ""
        if "TOMORROW" in title and due == today:
            rank = min(rank, 1)
        if title.startswith("DONE") or title.startswith("LATER"):
            rank = 8
        label = re.sub(r"^(?:TOP PRIORITY|TOP|PRIORITY\s*\d|TOMORROW|MORNING REVIEW|LATER)"
                       r"[^:]*:\s*", "", title).strip() or title
        detail = re.sub(r"\[\[([^\]|]+)(?:\|[^\]]+)?\]\]", r"\1", rest)
        detail = re.sub(r"[*`]", "", detail).strip()
        out.append({"title": label, "tag": title[:len(title) - len(label)].strip(" :"),
                    "added": added, "due": due, "rank": rank, "order": i,
                    "detail": detail[:220] + ("…" if len(detail) > 220 else "")})
    out.sort(key=lambda p: (p["rank"], p["order"]))
    return out


# ---------- merge, sms ----------

def _dedupe(events):
    seen, out = {}, []
    for e in sorted(events, key=lambda e: (not e["all_day"], e["start"] or "")):
        k = e["uid"] or (e["start"], e["title"].lower())
        if k in seen:
            if e["account"] not in seen[k]["accounts"]:
                seen[k]["accounts"].append(e["account"])
            continue
        e = dict(e, accounts=[e["account"]])
        seen[k] = e
        out.append(e)
    for e in out:
        e.pop("uid", None)
    return out


_GSM = set("@£$¥èéùìòÇ\nØø\rÅåΔ_ΦΓΛΩΠΨΣΘΞÆæßÉ !\"#¤%&'()*+,-./0123456789:;<=>?"
           "¡ABCDEFGHIJKLMNOPQRSTUVWXYZÄÖÑÜ§¿abcdefghijklmnopqrstuvwxyzäöñüà")
_GSM_EXT = set("^{}\\[~]|€")


def gsm_info(s):
    n, ok = 0, True
    for ch in s:
        if ch in _GSM:
            n += 1
        elif ch in _GSM_EXT:
            n += 2
        else:
            ok = False
    if not ok:
        n = len(s)
        return {"enc": "UCS-2", "len": n, "seg": 1 if n <= 70 else -(-n // 67)}
    return {"enc": "GSM-7", "len": n, "seg": 1 if n <= 160 else -(-n // 153)}


_ASCII = str.maketrans({"–": "-", "—": "-", "‘": "'", "’": "'", "“": '"',
                        "”": '"', "…": "...", "\u00a0": " "})


def _sms_text(plan, redact):
    d = dt.date.fromisoformat(plan["date"])
    head = d.strftime("%a %d %b").replace(" 0", " ") + ": "
    evs = []
    for e in plan["events"]:
        title = e["title"]
        if redact and any(a != "Gmail" for a in e["accounts"]):
            title = e["accounts"][0] + " meeting"
        evs.append(("" if e["all_day"] else e["time"] + " ") + title)
    tail = []
    if plan["priorities"]:
        tail.append("Top: " + plan["priorities"][0]["title"])
    mails = ["%d %s" % (m["unread"], m["account"]) for m in plan["mail"] if m["unread"]]
    if mails:
        tail.append("Mail: " + ", ".join(mails))
    tail.append("Reply ACK.")
    tail = ". ".join(t.rstrip(".") for t in tail[:-1]) + (". " if len(tail) > 1 else "") + tail[-1]

    def build(k):
        body = ", ".join(evs[:k]) if evs else "no appointments"
        if k < len(evs):
            body += ", +%d more" % (len(evs) - k)
        return (head + body + ". " + tail).translate(_ASCII)

    k = len(evs)
    text = build(k)
    while k > 0 and gsm_info(text)["seg"] > MAX_SEGMENTS:
        k -= 1
        text = build(k)
    if gsm_info(text)["seg"] > MAX_SEGMENTS:
        text = text[:150 * MAX_SEGMENTS]
    return text


def _quiet(now):
    a, b = QUIET
    return now.hour >= a or now.hour < b


# ---------- actions ----------

def _build(offset):
    today = (dt.date.today() + dt.timedelta(days=offset)).isoformat()
    sources, events, mail, prios = [], [], [], []
    res = {}

    def run(name, fn):
        t0 = time.time()
        try:
            res[name] = (True, fn(), int((time.time() - t0) * 1000))
        except Exception as e:  # noqa: BLE001 — each source fails on its own
            res[name] = (False, "%s: %s" % (type(e).__name__, str(e)[:200]),
                         int((time.time() - t0) * 1000))

    th = [threading.Thread(target=run, args=a) for a in
          (("graph", lambda: _src_graph(offset)), ("gmail", _src_gmail),
           ("priorities", lambda: _priorities(dt.date.today().isoformat())))]
    for t in th:
        t.start()
    for t in th:
        t.join(100)

    ok, val, ms = res.get("graph", (False, "timed out", 0))
    if ok:
        ev, ml, st = val
        events += ev
        mail += ml
        for s in st:
            s["ms"] = ms
        sources += st or [{"id": "graph", "name": "Microsoft 365", "ok": False,
                           "error": "no Graph profiles configured", "ms": ms}]
    else:
        sources.append({"id": "graph", "name": "Microsoft 365", "ok": False,
                        "error": val, "ms": ms})
    ok, val, ms = res.get("gmail", (False, "timed out", 0))
    sources.append({"id": "gmail", "name": "Gmail", "ok": ok,
                    "error": None if ok else val, "ms": ms})
    if ok:
        mail.append(val)
    ok, val, ms = res.get("priorities", (False, "timed out", 0))
    sources.append({"id": "priorities", "name": "Active Priorities", "ok": ok,
                    "error": None if ok else val, "ms": ms})
    if ok:
        prios = val
    sources.append({"id": "gmail-calendar", "name": "Gmail calendar", "ok": None,
                    "error": "not connected (no secret iCal address yet)", "ms": 0})

    now = dt.datetime.now()
    evs = _dedupe(events)
    for e in evs:
        e["past"] = bool(offset == 0 and not e["all_day"] and e["end"]
                         and e["end"][:19] < now.isoformat()[:19])
    return {"date": today, "offset": offset, "built": now.isoformat(timespec="seconds"),
            "sources": sources, "events": evs, "mail": mail,
            "mail_total": sum(m["unread"] for m in mail),
            "priorities": prios[:8], "priorities_open": len(prios)}


def _plan(payload):
    offset = 1 if str(payload.get("day", "today")).lower() in ("1", "tomorrow") else 0
    key = (dt.date.today().isoformat(), offset)
    with _lock:
        hit = _cache.get(key)
        if hit and not payload.get("refresh") and time.time() - hit[0] < CACHE_S:
            return hit[1]
    plan = _build(offset)
    with _lock:
        _cache[key] = (time.time(), plan)
    return plan


def act_today(payload):
    plan = dict(_plan(payload))
    plan["sms"] = act_sms_preview(dict(payload, _plan=plan))
    return {"ok": True, **plan}


def act_sms_preview(payload):
    plan = payload.get("_plan") or _plan(payload)
    redact = payload.get("redact", True) not in (False, "false", "0", 0)
    text = _sms_text(plan, redact)
    owner = _cfg().get("sms_owner_number", "")
    now = dt.datetime.now()
    return {"ok": True, "text": text, "redacted": redact, **gsm_info(text),
            "max_segments": MAX_SEGMENTS,
            "to": (owner[:3] + "…" + owner[-2:]) if owner else "",
            "quiet_now": _quiet(now),
            "can_send": bool(owner and _cfg().get("sms_twilio_module"))}


def act_send_sms(payload):
    """Send the plan by SMS to the owner. Needs confirm=true."""
    payload = {k: v for k, v in payload.items() if k != "_plan"}
    prev = act_sms_preview(payload)
    if payload.get("confirm") is not True:
        return {"ok": False, "sent": False, "needs_confirm": True,
                "error": "send needs confirm=true", "preview": prev}
    if prev["quiet_now"] and payload.get("quiet_ok") is not True:
        return {"ok": False, "sent": False, "error": "quiet hours (22:00-07:00); "
                "resend with quiet_ok=true to override", "preview": prev}
    if not prev["can_send"]:
        return {"ok": False, "sent": False, "error": "SMS not configured "
                "(sms_owner_number / sms_twilio_module)", "preview": prev}
    if payload.get("text") and payload["text"] != prev["text"]:
        return {"ok": False, "sent": False, "error": "plan changed since the "
                "preview; review it again", "preview": prev}
    cfg = _cfg()
    try:
        r = _pwsh(_SMS_PS, {"SMS_MODULE": cfg["sms_twilio_module"],
                            "SMS_TO": cfg["sms_owner_number"],
                            "SMS_TEXT": prev["text"]}, timeout=60) or {}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "sent": False, "error": str(e)[:200], "preview": prev}
    if not r.get("sid"):
        return {"ok": False, "sent": False, "error": "Twilio returned no message id",
                "preview": prev}
    return {"ok": True, "sent": True, "status": r.get("status", ""),
            "segments": prev["seg"], "to": prev["to"]}


def act_status(payload):
    """Cheap probe for the tile: badge = important unread from the cache."""
    hit = _cache.get((dt.date.today().isoformat(), 0))
    if not hit:
        return {"ok": True, "cached": False, "badge": None}
    p = hit[1]
    return {"ok": True, "cached": True, "badge": p["mail_total"],
            "events": len(p["events"]),
            "failed": [s["name"] for s in p["sources"] if s["ok"] is False]}


ACTIONS = {
    "today": act_today,
    "sms_preview": act_sms_preview,
    "send_sms": act_send_sms,
    "status": act_status,
}
