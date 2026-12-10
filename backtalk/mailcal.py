# backtalk: talk to your agent out loud.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
"""Mail connector shared by the Inbox and Daily Plan apps. Standard library
only: the face server loads this file by path.

Accounts come from accounts.json in the Jarvis Secrets folder. It holds no
secrets; secret_ref names where each credential lives:
  dpapi:<path>          Read-GmailMail's GmailSettings.json (Address + DPAPI app password)
  secrets.json:<name>   an app password entry in secrets.json
  jarvis-graph:<prof>   a Jarvis-Graph.ps1 profile (DPAPI refresh token)

Headers only: Gmail uses BODY.PEEK (nothing is marked read), Graph uses
$select. Trash and Archive are recoverable moves, never a delete or an
expunge, and are refused while an account is read_only (2026-11-29 rule).
Every action, dry runs included, is logged to .voice_mail/actions.jsonl.
Subjects and senders are never logged.
"""
import contextlib
import ctypes
import datetime as dt
import email
import email.policy
import email.utils
import imaplib
import json
import os
import re
import secrets
import sqlite3
import subprocess
import threading
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / ".voice_mail"
DB = DATA / "headers.db"
ACTIONS = DATA / "actions.jsonl"
SECRETS_DIR = Path(os.environ.get("JARVIS_SECRETS_DIR",
                                  r"D:\OneDrive - Personal\OneDrive\Jarvis Secrets"))
ACCOUNTS = SECRETS_DIR / "accounts.json"
GRAPH_SCRIPT = os.environ.get(
    "JARVIS_GRAPH_SCRIPT", r"D:\opt\src\DedgePsh\DevTools\CodingTools\Jarvis-Graph\Jarvis-Graph.ps1")
RULES = Path(os.environ.get(
    "JARVIS_GMAIL_RULES", r"D:\opt\src\DedgePsh\DevTools\CodingTools\Gmail-Cleanup\rules.json"))
DAYS, LIMIT, STALE_S, SENT_S, SENT_SCAN = 14, 200, 300, 6 * 3600, 1000
READ_ONLY_WHY = "read-only by Geir's choice (decided 2026-12-10)"
IMMUTABLE = {"Prefer": 'IdType="ImmutableId"'}
GM_FETCH = ("(UID FLAGS X-GM-MSGID X-GM-THRID X-GM-LABELS "
            "BODY.PEEK[HEADER.FIELDS (FROM SUBJECT DATE MESSAGE-ID LIST-UNSUBSCRIBE)])")
G_SELECT = ("subject,from,receivedDateTime,isRead,importance,webLink,"
            "conversationId,internetMessageId,id")
GRAPH_DEST = {"trash": "deleteditems", "archive": "archive"}
NOWIN = getattr(subprocess, "CREATE_NO_WINDOW", 0)
MARK = "##MCJSON##"
COLS = ("account", "id", "thread", "msgid", "from_name", "from_addr", "subject",
        "date", "unread", "important", "list_unsub", "weblink", "conv")


class ReadOnly(Exception):
    pass


# ---------- accounts and credentials ----------

def accounts():
    try:
        data = json.loads(ACCOUNTS.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        return []
    out = []
    for a in (data.get("accounts") or []) if isinstance(data, dict) else []:
        if isinstance(a, dict) and a.get("id") and a.get("provider") in ("gmail-imap", "graph"):
            out.append(dict(a, id=str(a["id"]), read_only=a.get("read_only", True) is not False))
    return out


def account(aid):
    a = next((a for a in accounts() if a["id"] == aid), None)
    if not a:
        raise ValueError(f"no such account: {aid}")
    return a


class _Blob(ctypes.Structure):
    _fields_ = [("n", ctypes.c_uint32), ("p", ctypes.POINTER(ctypes.c_char))]


def _dpapi(hexstr):
    """ConvertFrom-SecureString output (hex DPAPI blob) -> the clear string."""
    raw = bytes.fromhex(hexstr.strip())
    buf = ctypes.create_string_buffer(raw, len(raw))
    src, dst = _Blob(len(raw), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char))), _Blob()
    if not ctypes.windll.crypt32.CryptUnprotectData(ctypes.byref(src), None, None, None,
                                                    None, 0, ctypes.byref(dst)):
        raise OSError("DPAPI decrypt failed")
    try:
        return ctypes.string_at(dst.p, dst.n).decode("utf-16-le")
    finally:
        ctypes.windll.kernel32.LocalFree(dst.p)


def _gmail_cred(a):
    ref = str(a.get("secret_ref") or "")
    kind, _, where = ref.partition(":")
    try:
        if kind == "dpapi":
            cfg = json.loads(Path(os.path.expandvars(where)).read_text(encoding="utf-8-sig"))
            return (cfg.get("Address") or a["address"]).strip(), re.sub(r"\s", "", _dpapi(cfg["AppPassword"]))
        if kind == "secrets.json":
            e = json.loads((SECRETS_DIR / "secrets.json").read_text(encoding="utf-8-sig")).get(where)
            v = e.get("value") if isinstance(e, dict) else e
            if v:
                return a["address"], re.sub(r"\s", "", str(v))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    raise LookupError(f"credential not found: {ref or 'no secret_ref in accounts.json'}")


def _graph_profile(a):
    prof = a.get("graph_profile") or str(a.get("secret_ref") or "").partition(":")[2]
    tok = SECRETS_DIR / f"graph-token-{prof}.enc"
    if not prof or not tok.is_file():
        raise LookupError(f"credential not found: {tok}")
    return prof


# ---------- Gmail (IMAP) ----------

def _clean(s):
    s = str(s or "")
    return s.encode("utf-8", "surrogateescape").decode("utf-8", "replace").replace("\r", "").replace("\n", " ").strip()


def _imap_date(d):
    return f"{d.day:02d}-{'JanFebMarAprMayJunJulAugSepOctNovDec'[3 * d.month - 3:3 * d.month]}-{d.year}"


class _Imap:
    """One logged-in session. In dry mode folders open read-only (EXAMINE),
    only LIST/SEARCH/FETCH reach the server, and every command that would
    change the mailbox is recorded in .plan instead of sent."""

    def __init__(self, a, dry=False):
        user, pw = _gmail_cred(a)
        self.c = imaplib.IMAP4_SSL("imap.gmail.com", 993, timeout=30)
        self.dry, self.plan, self.box, self.sel = dry, [], {}, None
        try:
            self.c.login(user, pw)
            for ln in self.c.list()[1] or []:
                m = re.match(rb'\(([^)]*)\) (?:"[^"]*"|NIL) (.+)$', ln if isinstance(ln, bytes) else b"")
                if m:
                    for flag in (b"\\Trash", b"\\All", b"\\Sent"):
                        if flag in m.group(1).split():
                            self.box[flag.decode()] = m.group(2).decode("ascii", "replace")
        except Exception:
            self.close()
            raise

    def close(self):
        with contextlib.suppress(Exception):
            self.c.logout()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def folder(self, flag):
        name = self.box.get(flag)
        if not name:
            raise RuntimeError(f"Gmail folder with special-use {flag} not found")
        return name

    def select(self, name, write=False):
        typ, d = self.c.select(name, readonly=self.dry or not write)
        if typ != "OK":
            raise RuntimeError(f"cannot open {name}: {d}")
        self.sel = name

    def uid_of(self, msgid):
        typ, d = self.c.uid("SEARCH", "X-GM-MSGID", str(int(msgid)))
        found = (d[0] or b"").split() if typ == "OK" and d else []
        return found[-1].decode() if found else None

    def mut(self, *cmd):
        self.plan.append({"folder": self.sel, "command": "UID " + " ".join(cmd), "sent": not self.dry})
        if not self.dry:
            typ, d = self.c.uid(*cmd)
            if typ != "OK":
                raise RuntimeError(f"IMAP {cmd[0]} failed: {d}")


def _parse_fetch(data, aid):
    recs = []
    for it in data or []:
        if isinstance(it, tuple):
            if re.match(rb"\d+ \(", it[0]) or not recs:
                recs.append([it[0], b""])
            else:
                recs[-1][0] += it[0]
            if b"HEADER.FIELDS" in it[0].rsplit(b"BODY", 1)[-1]:
                recs[-1][1] = it[1]
        elif isinstance(it, bytes) and recs:
            recs[-1][0] += b" " + it
    rows = []
    for meta, hdr in recs:
        meta = meta.decode("utf-8", "replace")
        num = lambda k: (re.search(k + r" (\d+)", meta) or [None, ""])[1]
        flags = (re.search(r"FLAGS \(([^)]*)\)", meta) or [None, ""])[1]
        labels = (re.search(r"X-GM-LABELS \(([^)]*)\)", meta) or [None, ""])[1]
        if not num("X-GM-MSGID"):
            continue
        try:
            msg = email.message_from_bytes(hdr, policy=email.policy.default)
            h = lambda k: _clean(msg.get(k, ""))
            name, addr = email.utils.parseaddr(h("from"))
            subject, mid, unsub = h("subject"), h("message-id"), bool(h("list-unsubscribe"))
        except Exception:  # noqa: BLE001 -- a broken header must not drop the row
            name = addr = subject = mid = ""
            unsub = False
        try:
            d = email.utils.parsedate_to_datetime(h("date"))
            date = (d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)).timestamp()
        except Exception:  # noqa: BLE001
            date = 0.0
        rows.append({"account": aid, "id": num("X-GM-MSGID"), "thread": num("X-GM-THRID"),
                     "msgid": mid, "from_name": _clean(name) or addr.split("@")[0],
                     "from_addr": addr.lower(), "subject": subject, "date": date,
                     "unread": "\\Seen" not in flags, "important": bool(re.search(r"\\+Important", labels)),
                     "list_unsub": unsub, "weblink": "", "conv": ""})
    return rows


def _gmail_list(a, days, limit, want_sent):
    with _Imap(a) as m:
        m.select("INBOX")
        typ, d = m.c.uid("SEARCH", "SINCE", _imap_date(dt.date.today() - dt.timedelta(days=days)))
        uids = sorted((int(x) for x in (d[0] or b"").split()), reverse=True)[:limit] if typ == "OK" else []
        rows = []
        for i in range(0, len(uids), 100):
            typ, d = m.c.uid("FETCH", ",".join(map(str, uids[i:i + 100])), GM_FETCH)
            if typ != "OK":
                raise RuntimeError(f"header fetch failed: {d}")
            rows += _parse_fetch(d, a["id"])
        sent = None
        if want_sent and m.box.get("\\Sent"):
            m.select(m.box["\\Sent"])
            typ, d = m.c.uid("SEARCH", "ALL")
            su = sorted((int(x) for x in (d[0] or b"").split()), reverse=True)[:SENT_SCAN] if typ == "OK" else []
            sent = set()
            for i in range(0, len(su), 250):
                typ, d = m.c.uid("FETCH", ",".join(map(str, su[i:i + 250])), "(BODY.PEEK[HEADER.FIELDS (TO CC BCC)])")
                for it in d or []:
                    if isinstance(it, tuple):
                        sent.update(x.lower() for x in re.findall(
                            r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}", it[1].decode("latin-1")))
    return rows, sent


def _gmail_do(a, kind, ids, dry, reverse=False):
    """trash: UID MOVE INBOX -> Trash (reverse: Trash -> INBOX).
    archive: in All Mail, STORE -X-GM-LABELS (\\Inbox) (reverse: +).
    Mails are found by X-GM-MSGID, which survives moves."""
    with _Imap(a, dry) as m:
        if kind == "trash":
            trash = m.folder("\\Trash")
            m.select(trash if reverse else "INBOX", write=True)
        else:
            m.select(m.folder("\\All"), write=True)
        uids, missing = [], []
        for i in ids:
            u = m.uid_of(i)
            (uids.append(u) if u else missing.append(i))
        if uids:
            if kind == "trash":
                m.mut("MOVE", ",".join(uids), "INBOX" if reverse else trash)
            else:
                m.mut("STORE", ",".join(uids), "+X-GM-LABELS" if reverse else "-X-GM-LABELS", "(\\Inbox)")
        return m.plan, missing


# ---------- Microsoft Graph (through Jarvis-Graph.ps1's token handling) ----------

# Dot-sourcing Jarvis-Graph.ps1 (ListProfiles, output dropped) defines its token
# functions; the request list comes on stdin, so Python decides every call.
_GRAPH_PS = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
. $env:MC_GRAPH -Action ListProfiles *> $null
$Profile = $env:MC_PROFILE; $p = Resolve-Profile
$out = foreach ($q in @([Console]::In.ReadToEnd() | ConvertFrom-Json)) {
  $h = @{}; if ($q.headers) { $q.headers.PSObject.Properties | ForEach-Object { $h[$_.Name] = [string]$_.Value } }
  try {
    $r = Invoke-Graph $p $q.method $q.path $q.body $h
    if ($q.pages) {
      $vals = @($r.value); $n = 1
      while ($r.'@odata.nextLink' -and $n -lt [int]$q.pages) { $r = Invoke-Graph $p GET $r.'@odata.nextLink' $null $h; $vals += @($r.value); $n++ }
      [ordered]@{ ok = $true; value = $vals }
    } else {
      $keep = [ordered]@{}; foreach ($k in @($q.keep)) { if ($k -and $r) { $keep[$k] = $r.$k } }
      [ordered]@{ ok = $true; body = $keep }
    }
  } catch {
    $m = "$($_.Exception.Message)"; try { $m = ($_.ErrorDetails.Message | ConvertFrom-Json).error.message } catch { }
    [ordered]@{ ok = $false; status = [int]($_.Exception.Response.StatusCode); error = "$m" }
  }
}
'##MCJSON##' + (ConvertTo-Json @($out) -Depth 8 -Compress)
"""
_glock = threading.Lock()


def _graph(a, reqs, timeout=120):
    prof = _graph_profile(a)
    with _glock:   # one token refresh at a time (Jarvis-Graph rewrites the token file)
        p = subprocess.run(["pwsh.exe", "-NoProfile", "-NonInteractive", "-Command", _GRAPH_PS],
                           input=json.dumps(reqs), env=dict(os.environ, MC_GRAPH=GRAPH_SCRIPT, MC_PROFILE=prof),
                           capture_output=True, text=True, encoding="utf-8", errors="replace",
                           timeout=timeout, creationflags=NOWIN)
    for ln in reversed(p.stdout.splitlines()):
        if ln.startswith(MARK):
            out = json.loads(ln[len(MARK):] or "[]")
            return out if isinstance(out, list) else [out]
    err = [ln for ln in (p.stderr or p.stdout).splitlines() if ln.strip()]
    raise RuntimeError((err[-1] if err else "Jarvis-Graph gave no output")[:300])


def _gtime(s):
    s = str(s or "")
    try:
        d = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        try:
            d = dt.datetime.fromisoformat(s[:19])
        except ValueError:
            return 0.0
    return (d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)).timestamp()


def _graph_list(a, days, limit):
    since = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    path = (f"/me/mailFolders/inbox/messages?$select={G_SELECT}&$top={min(limit, 100)}"
            f"&$orderby=receivedDateTime%20desc&$filter=receivedDateTime%20ge%20{since}")
    r = _graph(a, [{"method": "GET", "path": path, "headers": IMMUTABLE, "pages": -(-limit // 100)}])[0]
    if not r.get("ok"):
        raise RuntimeError(f"Graph {r.get('status')}: {r.get('error')}")
    rows = []
    for v in (r.get("value") or [])[:limit]:
        f = (v.get("from") or {}).get("emailAddress") or {}
        addr = _clean(f.get("address")).lower()
        rows.append({"account": a["id"], "id": str(v.get("id") or ""), "thread": "",
                     "msgid": _clean(v.get("internetMessageId")),
                     "from_name": _clean(f.get("name")) or addr.split("@")[0], "from_addr": addr,
                     "subject": _clean(v.get("subject")), "date": _gtime(v.get("receivedDateTime")),
                     "unread": v.get("isRead") is False, "important": v.get("importance") == "high",
                     "list_unsub": False, "weblink": str(v.get("webLink") or ""),
                     "conv": str(v.get("conversationId") or "")})
    return [r for r in rows if r["id"]]


def _gid(i):
    i = str(i)
    if not re.fullmatch(r"[A-Za-z0-9_=+/\-]{10,400}", i):
        raise ValueError("bad message id")
    return urllib.parse.quote(i, safe="")


def _graph_moves(ids, dest):
    return [{"method": "POST", "path": f"/me/messages/{_gid(i)}/move", "body": {"destinationId": dest},
             "headers": IMMUTABLE, "keep": ["id"]} for i in ids]


# ---------- header cache ----------

_db_ready = False


@contextlib.contextmanager
def _db():
    global _db_ready
    DATA.mkdir(parents=True, exist_ok=True)
    c = sqlite3.connect(DB, timeout=10)
    c.row_factory = sqlite3.Row
    try:
        if not _db_ready:
            c.executescript(
                "CREATE TABLE IF NOT EXISTS headers(account TEXT, id TEXT, thread TEXT, msgid TEXT,"
                " from_name TEXT, from_addr TEXT, subject TEXT, date REAL, unread INT, important INT,"
                " list_unsub INT, weblink TEXT, conv TEXT, PRIMARY KEY(account, id));"
                "CREATE TABLE IF NOT EXISTS meta(account TEXT PRIMARY KEY, last_refresh REAL,"
                " last_try REAL, error TEXT, count INT, ms INT, sent_at REAL);"
                "CREATE TABLE IF NOT EXISTS sent(account TEXT, addr TEXT, PRIMARY KEY(account, addr));")
            _db_ready = True
        with c:
            yield c
    finally:
        c.close()


def _meta():
    with _db() as c:
        return {r["account"]: dict(r) for r in c.execute("SELECT * FROM meta")}


_busy, _blk = set(), threading.Lock()


def _refresh_one(aid):
    t0 = time.time()
    try:
        a = account(aid)
        if a["provider"] == "gmail-imap":
            rows, sent = _gmail_list(a, DAYS, LIMIT, time.time() - (_meta().get(aid, {}).get("sent_at") or 0) > SENT_S)
        else:
            rows, sent = _graph_list(a, DAYS, LIMIT), None
        ms = int((time.time() - t0) * 1000)
        with _db() as c:
            c.execute("DELETE FROM headers WHERE account=?", (aid,))
            c.executemany(f"INSERT OR REPLACE INTO headers VALUES ({','.join('?' * len(COLS))})",
                          [tuple(int(r[k]) if isinstance(r[k], bool) else r[k] for k in COLS) for r in rows])
            c.execute("INSERT INTO meta(account, last_refresh, last_try, error, count, ms) VALUES (?,?,?,NULL,?,?)"
                      " ON CONFLICT(account) DO UPDATE SET last_refresh=excluded.last_refresh,"
                      " last_try=excluded.last_try, error=NULL, count=excluded.count, ms=excluded.ms",
                      (aid, time.time(), time.time(), len(rows), ms))
            if sent is not None:
                c.execute("DELETE FROM sent WHERE account=?", (aid,))
                c.executemany("INSERT OR IGNORE INTO sent VALUES (?,?)", [(aid, s) for s in sent])
                c.execute("UPDATE meta SET sent_at=? WHERE account=?", (time.time(), aid))
            c.execute("DELETE FROM headers WHERE date < ? AND date > 0", (time.time() - DAYS * 86400,))
    except Exception as e:  # noqa: BLE001 -- each account fails on its own
        err = str(e) if isinstance(e, LookupError) else f"{type(e).__name__}: {e}"
        with _db() as c:
            c.execute("INSERT INTO meta(account, last_try, error, ms) VALUES (?,?,?,?) ON CONFLICT(account)"
                      " DO UPDATE SET last_try=excluded.last_try, error=excluded.error, ms=excluded.ms",
                      (aid, time.time(), err[:300], int((time.time() - t0) * 1000)))
    finally:
        with _blk:
            _busy.discard(aid)


def refresh(aid=None, wait=False):
    started = []
    for a in accounts():
        if aid and a["id"] != aid:
            continue
        with _blk:
            if a["id"] in _busy:
                continue
            _busy.add(a["id"])
        t = threading.Thread(target=_refresh_one, args=(a["id"],), daemon=True, name=f"mailcal-{a['id']}")
        t.start()
        started.append((a["id"], t))
    if wait:
        for _, t in started:
            t.join(150)
    return {"ok": True, "started": [i for i, _ in started], "refreshing": sorted(_busy)}


def refresh_stale(max_age=STALE_S):
    meta = _meta()
    for a in accounts():
        if time.time() - (meta.get(a["id"], {}).get("last_try") or 0) > max_age:
            refresh(a["id"])


def accounts_info():
    meta = _meta()
    with _db() as c:
        cnt = {r["account"]: dict(r) for r in c.execute(
            "SELECT account, COUNT(*) n, SUM(unread) unread, SUM(unread AND important) imp FROM headers GROUP BY account")}
    out = []
    for a in accounts():
        m, n = meta.get(a["id"], {}), cnt.get(a["id"], {})
        out.append({"id": a["id"], "label": a.get("label") or a["id"], "color": a.get("color") or "#7d8f87",
                    "address": a.get("address") or "", "provider": a["provider"], "read_only": a["read_only"],
                    "read_only_why": READ_ONLY_WHY if a["read_only"] else "",
                    "last_refresh": m.get("last_refresh"), "last_try": m.get("last_try"),
                    "error": m.get("error"), "ms": m.get("ms"), "count": n.get("n") or 0,
                    "unread": n.get("unread") or 0, "important_unread": n.get("imp") or 0,
                    "refreshing": a["id"] in _busy})
    return out


# ---------- cleanup rules (Gmail-Cleanup rules.json) ----------

_rules_cache = (0, None)


def _rules():
    global _rules_cache
    try:
        mt = RULES.stat().st_mtime
        if _rules_cache[0] != mt:
            _rules_cache = (mt, json.loads(RULES.read_text(encoding="utf-8-sig")))
    except (OSError, ValueError):
        return {}
    return _rules_cache[1] or {}


def _slug(s):
    return re.sub(r"[^a-z0-9]+", "-", str(s).lower()).strip("-")


def _low(v):
    return [str(x).lower() for x in v or [] if x]


def _rule_hit(m, frm, dom, subj, row):
    if "fromContains" in m and not any(x in frm for x in _low(m["fromContains"])):
        return False
    if "fromDomain" in m and not any(dom == x or dom.endswith("." + x) for x in _low(m["fromDomain"])):
        return False
    if "subjectContains" in m and not any(x in subj for x in _low(m["subjectContains"])):
        return False
    if "listUnsubscribe" in m and bool(m["listUnsubscribe"]) != bool(row["list_unsub"]):
        return False
    if "olderThanDays" in m and (not row["date"] or (time.time() - row["date"]) / 86400 <= float(m["olderThanDays"])):
        return False
    return True


def match_rule(row, cfg, sent):
    """Same order as Gmail-Cleanup: protection wins, then the first enabled rule."""
    addr = (row["from_addr"] or "").lower()
    frm, dom, subj = f"{row['from_name']} <{addr}>".lower(), addr.partition("@")[2], (row["subject"] or "").lower()
    if any(p in frm or dom == p or dom.endswith("." + p) for p in _low(cfg.get("protectedSenders"))):
        return None
    if addr and addr in sent:
        return None
    if any(k in subj for k in _low(cfg.get("protectedSubjectKeywords"))):
        return None
    for r in cfg.get("rules") or []:
        if r.get("enabled") and r.get("action") in ("Trash", "Archive", "MarkRead") \
                and _rule_hit(r.get("match") or {}, frm, dom, subj, row):
            return {"id": _slug(r["name"]), "name": r["name"], "action": r["action"]}
    return None


def _sent(c, aid):
    return {r[0] for r in c.execute("SELECT addr FROM sent WHERE account=?", (aid,))}


# ---------- links ----------

def _gmail_base(a):
    return "https://mail.google.com/mail/?authuser=" + urllib.parse.quote(a.get("address") or "", safe="@")


def _links(a, row):
    """Links that need no write. Gmail has no documented reply URL, so reply
    and forward open the thread (one click away)."""
    if a["provider"] == "gmail-imap":
        mid = (row.get("msgid") or "").strip().strip("<>")
        fb = _gmail_base(a) + "#search/rfc822msgid:" + urllib.parse.quote(mid, safe="@") if mid else ""
        url = _gmail_base(a) + "#all/" + format(int(row["thread"]), "x") if row.get("thread") else fb
        return {"open": url, "fallback": fb, "reply": url, "forward": url}
    w = row.get("weblink") or ""
    draft = "post" if not a["read_only"] else w
    return {"open": w, "fallback": "", "reply": draft, "forward": draft}


def _row(aid, rid):
    with _db() as c:
        r = c.execute("SELECT * FROM headers WHERE account=? AND id=?", (aid, str(rid))).fetchone()
    if not r:
        raise ValueError("message not in the cache (refresh first)")
    return dict(r)


def deep_link(aid, rid="", kind="open", to="", subject="", create=False):
    a = account(aid)
    if kind == "new":
        q = urllib.parse.urlencode({k: v for k, v in (("to", to), ("su" if a["provider"] == "gmail-imap" else "subject", subject)) if v})
        if a["provider"] == "gmail-imap":
            return {"url": _gmail_base(a) + "&view=cm&fs=1" + ("&" + q if q else ""), "kind": kind}
        return {"url": "https://outlook.office.com/mail/deeplink/compose" + ("?" + q if q else ""), "kind": kind}
    if kind not in ("open", "reply", "forward"):
        raise ValueError("kind must be open, reply, forward or new")
    row = _row(aid, rid)
    links = _links(a, row)
    if links[kind] != "post":
        note = "" if kind == "open" or a["provider"] == "graph" and not a["read_only"] else \
            (f"opens the thread; {kind} is one click" if a["provider"] == "gmail-imap" else "read-only: opens the message")
        return {"url": links[kind], "fallback": links["fallback"], "kind": kind, "note": note}
    if not create:
        return {"url": row["weblink"], "kind": kind, "note": "POST link to create a draft"}
    if a["read_only"]:
        raise ReadOnly(READ_ONLY_WHY)
    op = "createReply" if kind == "reply" else "createForward"
    r = _graph(a, [{"method": "POST", "path": f"/me/messages/{_gid(rid)}/{op}", "body": None,
                    "headers": IMMUTABLE, "keep": ["webLink"]}])[0]
    if not r.get("ok"):
        raise RuntimeError(f"Graph {r.get('status')}: {r.get('error')}")
    return {"url": (r.get("body") or {}).get("webLink") or row["weblink"], "kind": kind, "note": "draft created"}


# ---------- listing ----------

SORTS = {"date": "date", "sender": "lower(from_name)", "subject": "lower(subject)", "account": "account"}


def list_rows(account_ids="", unread=False, q="", sender="", sort="-date", limit=100, offset=0):
    refresh_stale()
    accts = {a["id"]: a for a in accounts()}
    want = [i for i in str(account_ids or "").split(",") if i in accts] or list(accts)
    where, args = [f"account IN ({','.join('?' * len(want))})"], list(want)
    if unread:
        where.append("unread=1")
    if q:
        where.append("(instr(lower(from_name), ?) OR instr(lower(from_addr), ?) OR instr(lower(subject), ?))")
        args += [q.lower()] * 3
    if sender:
        where.append("from_addr=?")
        args.append(sender.lower())
    col = SORTS.get(sort.lstrip("-"), "date")
    order = f"{col} {'DESC' if sort.startswith('-') else 'ASC'}, date DESC"
    cfg = _rules()
    with _db() as c:
        total = c.execute(f"SELECT COUNT(*) FROM headers WHERE {' AND '.join(where)}", args).fetchone()[0]
        rows = [dict(r) for r in c.execute(
            f"SELECT * FROM headers WHERE {' AND '.join(where)} ORDER BY {order} LIMIT ? OFFSET ?",
            args + [int(limit), int(offset)])]
        sent = {aid: _sent(c, aid) for aid in {r["account"] for r in rows}}
    out = []
    for r in rows:
        a = accts[r["account"]]
        out.append({"account": r["account"], "id": r["id"], "from_name": r["from_name"],
                    "from_addr": r["from_addr"], "subject": r["subject"], "date": r["date"],
                    "unread": bool(r["unread"]), "important": bool(r["important"]),
                    "rule": match_rule(r, cfg, sent[r["account"]]) if a["provider"] == "gmail-imap" and cfg else None,
                    "links": _links(a, r), "can_write": not a["read_only"]})
    return {"rows": out, "total": total, "offset": int(offset), "limit": int(limit),
            "refreshing": sorted(_busy)}


# ---------- actions ----------

def _log(rec):
    DATA.mkdir(parents=True, exist_ok=True)
    with open(ACTIONS, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec) + "\n")


def _actions():
    try:
        with open(ACTIONS, encoding="utf-8") as f:
            return [json.loads(ln) for ln in f if ln.strip()]
    except (OSError, ValueError):
        return []


def _act(kind, aid, ids, dry_run):
    a = account(aid)
    ids = [str(i).strip() for i in (ids if isinstance(ids, list) else [ids]) if str(i).strip()][:500]
    if not ids:
        raise ValueError("no message ids")
    if not dry_run and a["read_only"]:
        raise ReadOnly(READ_ONLY_WHY)
    if a["provider"] == "gmail-imap":
        ids = [str(int(i)) for i in ids]
        plan, missing = _gmail_do(a, kind, ids, dry_run)
        moved = [i for i in ids if i not in missing]
    else:
        plan = _graph_moves(ids, GRAPH_DEST[kind])
        moved, missing = list(ids), []
        if not dry_run:
            res = _graph(a, plan)
            moved = [(r.get("body") or {}).get("id") or i for i, r in zip(ids, res) if r.get("ok")]
            missing = [i for i, r in zip(ids, res) if not r.get("ok")]
    rec = {"id": "a" + time.strftime("%Y%m%d%H%M%S") + secrets.token_hex(3), "t": time.time(),
           "account": aid, "provider": a["provider"], "kind": kind, "ids": ids, "moved": moved,
           "missing": missing, "dry_run": bool(dry_run)}
    _log(rec)
    if not dry_run and moved:
        with _db() as c:
            c.executemany("DELETE FROM headers WHERE account=? AND id=?", [(aid, i) for i in ids if i not in missing])
    return {"ok": not missing or bool(moved), "action_id": rec["id"], "kind": kind, "account": aid,
            "dry_run": bool(dry_run), "count": len(moved), "missing": missing, "plan": plan}


def trash(aid, ids, dry_run=False):
    return _act("trash", aid, ids, dry_run)


def archive(aid, ids, dry_run=False):
    return _act("archive", aid, ids, dry_run)


def undo(action_id, dry_run=False):
    recs = _actions()
    rec = next((r for r in recs if r.get("id") == action_id and r.get("kind") in ("trash", "archive")), None)
    if not rec:
        raise ValueError("no such action")
    if any(r.get("undo_of") == action_id and not r.get("dry_run") for r in recs):
        raise ValueError("already undone")
    if rec.get("dry_run") and not dry_run:
        raise ValueError("that action was a dry run; nothing to undo")
    a = account(rec["account"])
    if not dry_run and a["read_only"]:
        raise ReadOnly(READ_ONLY_WHY)
    if a["provider"] == "gmail-imap":
        plan, missing = _gmail_do(a, rec["kind"], rec["moved"], dry_run, reverse=True)
    else:
        plan, missing = _graph_moves(rec["moved"], "inbox"), []
        if not dry_run:
            missing = [i for i, r in zip(rec["moved"], _graph(a, plan)) if not r.get("ok")]
    out = {"id": "u" + time.strftime("%Y%m%d%H%M%S") + secrets.token_hex(3), "t": time.time(),
           "kind": "undo", "undo_of": action_id, "account": rec["account"], "dry_run": bool(dry_run),
           "missing": missing}
    _log(out)
    if not dry_run:
        refresh(rec["account"])
    return {"ok": not missing, "action_id": out["id"], "undo_of": action_id, "account": rec["account"],
            "kind": rec["kind"], "dry_run": bool(dry_run),
            "count": len(rec["moved"]) - len(missing), "missing": missing, "plan": plan}


def _matches(aid):
    cfg, a = _rules(), account(aid)
    if a["provider"] != "gmail-imap" or not cfg:
        return []
    with _db() as c:
        rows = [dict(r) for r in c.execute("SELECT * FROM headers WHERE account=? ORDER BY date DESC", (aid,))]
        sent = _sent(c, aid)
    return [(r, m) for r in rows for m in [match_rule(r, cfg, sent)] if m]


def cleanup_preview(aid=""):
    """What a bulk apply would do, per account and rule. Changes nothing."""
    groups = []
    for a in accounts():
        if a["provider"] != "gmail-imap" or (aid and a["id"] != aid):
            continue
        by = {}
        for r, m in _matches(a["id"]):
            g = by.setdefault(m["id"], {"account": a["id"], "label": a.get("label") or a["id"],
                                        "read_only": a["read_only"], "rule_id": m["id"], "rule": m["name"],
                                        "action": m["action"], "ids": [], "sample": []})
            g["ids"].append(r["id"])
            if len(g["sample"]) < 25:
                g["sample"].append({"id": r["id"], "from_name": r["from_name"], "subject": r["subject"],
                                    "date": r["date"]})
        groups += by.values()
    total = sum(len(g["ids"]) for g in groups)
    text = (f"{total} cleanup suggestion(s): " + ", ".join(f"{len(g['ids'])} {g['rule']} -> {g['action']}"
                                                           for g in groups)) if total else "No cleanup suggestions"
    return {"ok": True, "dry_run": True, "total": total, "groups": groups, "text": text,
            "read_only_why": READ_ONLY_WHY if any(g["read_only"] for g in groups) else ""}


def cleanup_apply(aid, rule_ids, confirm=False, dry_run=False):
    a = account(aid)
    if a["provider"] != "gmail-imap":
        raise ValueError("cleanup rules apply to Gmail accounts only")
    if not dry_run and a["read_only"]:
        raise ReadOnly(READ_ONLY_WHY)
    if not dry_run and confirm is not True:
        raise ValueError("cleanup_apply needs confirm=true after a dry run")
    want = {str(r) for r in rule_ids or []}
    if not want:
        raise ValueError("no rule_ids")
    todo = {}
    for r, m in _matches(aid):
        if m["id"] in want:
            todo.setdefault(m["action"], []).append(r["id"])
    results = []
    for action, ids in todo.items():
        if action == "Trash":
            results.append(trash(aid, ids, dry_run))
        elif action == "Archive":
            results.append(archive(aid, ids, dry_run))
        else:
            results.append({"ok": False, "kind": action, "count": 0, "error": f"{action} is not supported here"})
    return {"ok": all(r.get("ok") for r in results), "dry_run": bool(dry_run), "results": results,
            "count": sum(r.get("count") or 0 for r in results)}


def status():
    refresh_stale(STALE_S * 3)
    info = accounts_info()
    if not info:
        return {"state": "off", "badge": 0, "note": f"no accounts in {ACCOUNTS.name}"}
    bad = [a["label"] for a in info if a["error"]]
    return {"state": "warn" if bad else "ok", "badge": sum(a["important_unread"] for a in info),
            "note": ("failed: " + ", ".join(bad)) if bad else ""}
