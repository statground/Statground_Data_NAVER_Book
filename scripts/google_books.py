"""Single-owner Google Books intake. Only the local operator binds policy, clients and store."""

import contextlib
import dataclasses
import fcntl
import hashlib
import http.client
import json
import os
import re
import secrets
import sqlite3
import subprocess
import time
import urllib.parse
import uuid
from pathlib import Path

FIELDS = (
    "totalItems,items(id,volumeInfo(title,subtitle,authors,publisher,publishedDate,"
    "industryIdentifiers,pageCount,categories,language,imageLinks,infoLink),"
    "saleInfo(isEbook),accessInfo(viewability))"
)
PREFIX = {
    "author": "inauthor:",
    "title": "intitle:",
    "subject": "subject:",
    "publisher": "inpublisher:",
    "isbn": "isbn:",
    "keyword": "",
}
PRIORITY = {
    "catalog": 1,
    "incomplete": 2,
    "open_library": 3,
    "nlk": 4,
    "related": 5,
    "webr": 6,
    "mirtype": 7,
    "stale": 8,
    "general": 9,
}
MODES = ("single", "enrich", "discover", "refresh")
DAY = 86400
MAX_BYTES = 524288


class Stop(Exception):
    """Fixed reason safe for operator status."""


def uid():
    return str(
        uuid.UUID(
            int=((time.time_ns() // 1000000) << 80)
            | (7 << 76)
            | (secrets.randbits(12) << 64)
            | (2 << 62)
            | secrets.randbits(62)
        )
    )


def encode(obj):
    return json.dumps(
        obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def digest(data):
    return hashlib.sha256(data).hexdigest()


IDENTITY = Path(__file__).resolve().parents[1] / "bin/book_identity"


def normalize(values):
    if not values:
        return []
    exe = IDENTITY
    p = subprocess.run(
        [exe],
        input=encode(values).encode(),
        stdout=subprocess.PIPE,
        timeout=8,
        check=True,
        env={},
    )
    return json.loads(p.stdout)


def readiness():
    value = os.getenv("GOOGLE_BOOKS_INBOUND_ISBN", "").strip()
    key = bool(os.getenv("GOOGLE_BOOKS_API_KEY", "").strip())
    valid = bool(value and normalize([value])[0])
    return {
        "key_configured": key,
        "isbn_configured": bool(value),
        "valid_isbn": valid,
        "enabled": os.getenv("GOOGLE_BOOKS_INBOUND_ENABLED") == "true",
        "connection": "unverified",
        "quota": "unverified",
        "lookup": False,
        "reason": "no_target"
        if not value
        else "invalid_isbn"
        if not valid
        else "key_missing"
        if not key
        else "ready_only",
    }


@dataclasses.dataclass(frozen=True)
class Policy:
    day: int
    minute: int
    per_run: int
    # Two independent owner references. Neither is accepted from an agent.
    authorization: str = ""
    permanent_rights: str = ""
    refresh_days: int = 30
    retries: int = 2
    pages: int = 5
    related_queries: int = 0

    def check(self):
        if not (
            0 < self.minute <= self.day
            and 0 < self.per_run <= self.day
            and 0 <= self.retries <= 3
            and 0 < self.pages <= 100
            and 0 <= self.related_queries <= 100
            and self.refresh_days > 0
        ):
            raise Stop("invalid_limits")
        if not re.fullmatch("[a-f0-9]{64}", self.authorization):
            raise Stop("paused")


def fetch(params, key):
    conn = http.client.HTTPSConnection("www.googleapis.com", timeout=10)
    try:
        conn.request(
            "GET",
            "/books/v1/volumes?" + urllib.parse.urlencode({**params, "key": key}),
            headers={"Accept": "application/json"},
        )
        res = conn.getresponse()
        return res.status, res.read(MAX_BYTES + 1), res.getheader("Retry-After")
    finally:
        conn.close()


def prepare(path):
    db = sqlite3.connect(path, timeout=5)
    db.row_factory = sqlite3.Row
    db.executescript("""
    PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS calls(at REAL, run TEXT, request TEXT, result TEXT);
    CREATE INDEX IF NOT EXISTS recent ON calls(at);
    CREATE INDEX IF NOT EXISTS run_usage ON calls(run);
    CREATE INDEX IF NOT EXISTS intent_only ON calls(result) WHERE result='intent';
    CREATE TABLE IF NOT EXISTS throttle(id INTEGER PRIMARY KEY, until_at REAL);
    CREATE TABLE IF NOT EXISTS catalog(isbn TEXT, canonical TEXT, data TEXT, PRIMARY KEY(isbn,canonical));
    CREATE TABLE IF NOT EXISTS related(isbn TEXT,edition TEXT,works TEXT,snapshot TEXT,authority TEXT,
        PRIMARY KEY(isbn,edition));
    CREATE TABLE IF NOT EXISTS frontier(key TEXT PRIMARY KEY, mode TEXT, priority INTEGER,
        query TEXT, lang TEXT, cursor INTEGER DEFAULT 0, due REAL DEFAULT 0);
    CREATE INDEX IF NOT EXISTS queue ON frontier(mode,priority,due,key);
    CREATE TABLE IF NOT EXISTS receipts(event TEXT PRIMARY KEY, run TEXT, observed REAL, request TEXT,
        hash TEXT, body BLOB, projection TEXT, rights TEXT, delivery TEXT);
    CREATE INDEX IF NOT EXISTS reuse ON receipts(request,observed);
    CREATE INDEX IF NOT EXISTS by_delivery ON receipts(delivery);
    CREATE INDEX IF NOT EXISTS receipt_run ON receipts(run);
    CREATE INDEX IF NOT EXISTS eligible ON frontier(due);
    CREATE TABLE IF NOT EXISTS editions(volume TEXT PRIMARY KEY, first REAL,last REAL,revision TEXT,isbn TEXT);
    CREATE INDEX IF NOT EXISTS by_isbn ON editions(isbn);
    CREATE TABLE IF NOT EXISTS checkpoints(name TEXT PRIMARY KEY,value TEXT);
    """)
    return db


@contextlib.contextmanager
def owner(directory):
    # One pinned persistent directory per Google project for all clients and keys.
    # A local file lock never grants distributed write authority.
    directory = Path(directory)
    if directory.stat().st_uid != os.getuid() or directory.stat().st_mode & 0o077:
        raise Stop("private_store_required")
    with (directory / "owner.lock").open("ab") as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Stop("resource_busy") from None
        with contextlib.closing(prepare(directory / "google.sqlite")) as db:
            yield db


def enqueue(db, kind, value, source, lang=""):
    if (
        kind not in PREFIX
        or not re.fullmatch("[a-z]{2,3}|", lang)
        or source not in PRIORITY
    ):
        raise Stop("invalid_search")
    if (
        not isinstance(value, str)
        or not 0 < len(value.strip()) <= 160
        or any(ord(c) < 32 for c in value)
    ):
        raise Stop("invalid_search")
    if kind == "isbn":
        value = normalize([value])[0]
        if not value:
            raise Stop("invalid_isbn")
    query = PREFIX[kind] + value.strip()
    key = digest(encode([query, lang]).encode())
    db.execute(
        """INSERT INTO frontier(key,mode,priority,query,lang) VALUES(?,?,?,?,?)
    ON CONFLICT(key) DO UPDATE SET priority=min(priority,excluded.priority)""",
        (key, "discover", PRIORITY[source], query, lang),
    )


def seed(db, records, refresh_days=30):
    """One keyset page of authoritative records or reviewed related-edition seeds."""
    if len(records) > 1000:
        raise Stop("catalog_batch")
    codes = normalize([r["isbn"] for r in records])
    for row, code in zip(records, codes, strict=True):
        if not code:
            continue
        source = row.get("source", "catalog")
        if not row["canonical"] or source not in PRIORITY:
            raise Stop("catalog_identity")
        db.execute(
            "INSERT OR REPLACE INTO catalog VALUES(?,?,?)",
            (code, row["canonical"], encode(row)),
        )
        prior = db.execute(
            "SELECT max(last) FROM editions WHERE isbn=?", (code,)
        ).fetchone()[0]
        last = max(prior or 0, row.get("google_seen") or 0)
        mode = "refresh" if last and source != "incomplete" else "enrich"
        db.execute(
            """INSERT INTO frontier(key,mode,priority,query,lang,due) VALUES(?,?,?,?,?,?)
        ON CONFLICT(key) DO UPDATE SET priority=min(priority,excluded.priority)""",
            (
                code,
                mode,
                8 if mode == "refresh" else PRIORITY[source],
                "isbn:" + code,
                "",
                last + refresh_days * DAY if mode == "refresh" else 0,
            ),
        )
    return len(records) - sum(map(bool, codes))


def sync_catalog(db, reader, refresh_days=30, related_queries=0):
    cursor = db.execute("SELECT value FROM checkpoints WHERE name='catalog'").fetchone()
    after = cursor[0] if cursor else ""
    rows = reader(after)
    if len(rows) > 1000 or any(
        row["canonical"] <= prev
        for row, prev in zip(rows, [after] + [r["canonical"] for r in rows])
    ):
        raise Stop("catalog_cursor")
    with db:
        bad = seed(db, rows, refresh_days)
        # This optional budget belongs to the registered owner, independent
        # of the query type chosen by a discovery planner.
        remaining = related_queries
        for row in rows:
            if not remaining:
                break
            for kind, values in (
                ("author", row.get("authors", [])),
                ("title", [row.get("title")]),
            ):
                for value in values:
                    if not remaining:
                        break
                    if (
                        not isinstance(value, str)
                        or not 0 < len(value.strip()) <= 160
                        or any(ord(c) < 32 for c in value)
                    ):
                        continue
                    enqueue(db, kind, value, "related")
                    remaining -= 1
        db.execute(
            "INSERT OR REPLACE INTO checkpoints VALUES('catalog',?)",
            (rows[-1]["canonical"] if rows else "",),
        )
    return len(rows), bad


def parse(raw):
    if len(raw) > MAX_BYTES:
        raise Stop("response_limit")
    try:
        data = json.loads(raw)
        total = data["totalItems"]
        items = data.get("items", [])
        if (
            type(total) != int
            or total < 0
            or not isinstance(items, list)
            or len(items) > 10
            or len(items) > total
        ):
            raise ValueError
        for item in items:
            if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", item["id"]):
                raise ValueError
            info = item["volumeInfo"]
            if not isinstance(item.get("saleInfo", {}), dict):
                raise TypeError
            if not isinstance(info, dict) or not isinstance(
                info.get("authors", []), list
            ):
                raise TypeError
            if any(
                not isinstance(a, str) for a in info.get("authors", [])
            ) or not isinstance(info.get("publishedDate", ""), str):
                raise TypeError
            for ident in info.get("industryIdentifiers", []):
                if not isinstance(ident.get("identifier"), str):
                    raise TypeError
        return total, items
    except (ValueError, KeyError, AttributeError, TypeError):
        raise Stop("invalid_response") from None


def comparable(v):
    if isinstance(v, list):
        return sorted(comparable(s) for s in v)
    return " ".join(str(v).casefold().split())


def compare(row, info, ebook):
    pairs = {
        "title": "title",
        "authors": "authors",
        "publisher": "publisher",
        "language": "language",
        "subtitle": "subtitle",
        "edition": "edition",
        "format": "format",
    }
    conflicts = []
    for field, name in pairs.items():
        value = info.get(name)
        if field == "format" and ebook is True:
            value = "ebook"
        if value and row.get(field) and comparable(row[field]) != comparable(value):
            conflicts.append(field)
    if row.get("format") == "ebook" and ebook is False:
        conflicts.append("format")
    date = info.get("publishedDate")
    if (
        date
        and row.get("published")
        and not (date.startswith(row["published"]) or row["published"].startswith(date))
    ):
        conflicts.append("published")
    return conflicts


def link_editions(db, directory, seal):
    """Load only verified match edges. No raw dump, replacement or merge of book rows."""
    directory = Path(directory)
    meta = (directory / "receipt.json").read_bytes()
    if digest(meta) != seal:
        raise Stop("receipt_mismatch")
    receipt = json.loads(meta)
    if receipt["provider"] != "open-library" or receipt["status"] != "complete":
        raise Stop("archive_unverified")
    checksum = hashlib.sha256()
    count = 0
    with db, (directory / "editions.jsonl").open("rb") as f:
        for line in f:
            count += 1
            if count > 10000 or len(line) > 64 << 20:
                raise Stop("archive_limit")
            checksum.update(line)
            row = json.loads(line)
            edition = row["edition_key"]
            if (
                not re.fullmatch("/books/OL[0-9]+M", edition)
                or row["source_snapshot"] != receipt["snapshot_date"]
            ):
                raise Stop("edition_mismatch")
            record = row["source_record"]
            works = [w["key"] for w in record.get("works", [])]
            if record["key"] != edition or any(
                not re.fullmatch("/works/OL[0-9]+W", key) for key in works
            ):
                raise Stop("work_mismatch")
            for code in row["matched_isbn_13"]:
                if not db.execute(
                    "SELECT 1 FROM catalog WHERE isbn=?", (code,)
                ).fetchone():
                    continue
                db.execute(
                    "INSERT OR REPLACE INTO related VALUES(?,?,?,?,?)",
                    (code, edition, encode(works), receipt["snapshot_date"], seal),
                )
        if (
            count != receipt["matched_editions"]
            or checksum.hexdigest() != receipt["editions_jsonl_sha256"]
        ):
            raise Stop("archive_unverified")


def project(db, items, target, at):
    identifiers = [
        [
            i["identifier"]
            for i in item["volumeInfo"].get("industryIdentifiers", [])
            if i.get("type") in ("ISBN_10", "ISBN_13")
        ]
        for item in items
    ]
    ids = iter(normalize([v for vs in identifiers for v in vs]))
    codes = [{next(ids) for _ in values} for values in identifiers]
    output = []
    seen = {}
    for item, group in zip(items, codes):
        vid = item["id"]
        info = item["volumeInfo"]
        revision = digest(encode(item).encode())
        if vid in seen:
            if revision != seen[vid]:
                raise Stop("volume_conflict")
            continue
        seen[vid] = revision
        valid = sorted(group - {""})
        isbn = valid[0] if len(valid) == 1 else ""
        existing = db.execute(
            "SELECT * FROM editions WHERE volume=?", (vid,)
        ).fetchone()
        candidates = [
            json.loads(r[0])
            for r in db.execute(
                "SELECT data FROM catalog WHERE isbn=? ORDER BY canonical LIMIT 10",
                (isbn,),
            )
        ]
        related = db.execute(
            "SELECT 1 FROM editions WHERE isbn=? AND volume!=? LIMIT 1", (isbn, vid)
        ).fetchone()
        links = [
            {"edition": e, "works": json.loads(w), "snapshot": snap, "receipt": seal}
            for e, w, snap, seal in db.execute(
                "SELECT edition,works,snapshot,authority FROM related WHERE isbn=? ORDER BY edition LIMIT 10",
                (isbn,),
            )
        ]
        reasons = []
        if len(links) > 1:
            reasons.append("multiple_editions")
        if len(group) != 1 or not isbn:
            reasons.append("invalid_or_multiple_isbn")
        if isbn and (
            related or len({x["id"] for x, g in zip(items, codes) if isbn in g}) > 1
        ):
            reasons.append("multiple_volumes")
        if existing and existing["isbn"] != isbn:
            reasons.append("identity_changed")
        if len(candidates) > 1:
            reasons.append("multiple_catalog_keys")
        if len(candidates) == 1:
            reasons.extend(
                compare(candidates[0], info, item.get("saleInfo", {}).get("isEbook"))
            )
        match = "uncertain" if reasons else "confirmed" if candidates else "candidate"
        if target and target not in valid:
            match = "no_match"
        output.append(
            {
                "volume": vid,
                "isbn": isbn,
                "revision": revision,
                "first": existing["first"] if existing else at,
                "change": "new"
                if not existing
                else "unchanged"
                if revision == existing["revision"]
                else "changed",
                "match": match,
                "evidence": reasons
                or (["checksum_equal"] if match == "confirmed" else []),
                "canonical": candidates[0]["canonical"]
                if match == "confirmed"
                else None,
                "related_ids": [c["canonical"] for c in candidates],
                "open_library": links,
                "nlk_ids": [c["nlk_id"] for c in candidates if c.get("nlk_id")],
                "confidence": "high"
                if match == "confirmed"
                else "review"
                if match == "uncertain"
                else "none",
                "links": {
                    k: "present_unverified" if info.get(k) else "absent"
                    for k in ("infoLink", "imageLinks")
                },
                "metadata": item,
            }
        )
    return output


class Worker:
    def __init__(self, db, policy, transport=fetch, clock=time.time, sleep=time.sleep):
        self.db, self.policy, self.transport, self.clock, self.sleep = (
            db,
            policy,
            transport,
            clock,
            sleep,
        )

    def snapshot(self):
        now = self.clock()
        day, minute = self.db.execute(
            "SELECT count(*),count(CASE WHEN at>? THEN 1 END) FROM calls WHERE at>?",
            (now - 60, now - DAY),
        ).fetchone()
        return {
            "used_day": day,
            "remaining_day": max(0, self.policy.day - day),
            "used_minute": minute,
            "remaining_minute": max(0, self.policy.minute - minute),
            "pending": self.db.execute(
                "SELECT count(*) FROM receipts WHERE delivery='pending'"
            ).fetchone()[0],
            "targets": self.db.execute(
                "SELECT count(*) FROM frontier WHERE due<=?", (now,)
            ).fetchone()[0],
        }

    def request(self, run, params, request, key, deadline):
        p = self.policy
        for attempt in range(1 if self.mode == "single" else p.retries + 1):
            now = self.clock()
            if now >= deadline:
                raise Stop("deadline")
            if self.db.execute(
                "SELECT 1 FROM throttle WHERE until_at>?", (now,)
            ).fetchone():
                raise Stop("rate_limited")
            usage = self.snapshot()
            if not usage["remaining_day"]:
                raise Stop("daily_limit")
            if not usage["remaining_minute"]:
                oldest = self.db.execute(
                    "SELECT min(at) FROM calls WHERE at>?", (now - 60,)
                ).fetchone()[0]
                wait = oldest + 60.01 - now
                if wait <= 0 or now + wait >= deadline:
                    raise Stop("minute_limit")
                self.sleep(wait)
                now = self.clock()
                if now >= deadline or not self.snapshot()["remaining_minute"]:
                    raise Stop("minute_limit")
            if (
                self.db.execute(
                    "SELECT count(*) FROM calls WHERE run=?", (run,)
                ).fetchone()[0]
                >= self.limit
            ):
                raise Stop("run_limit")
            with self.db:
                row = self.db.execute(
                    "INSERT INTO calls VALUES(?,?,?,'intent')", (now, run, request)
                ).lastrowid
            try:
                status, raw, after = self.transport(params, key)
            except (http.client.HTTPException, OSError):
                status, raw, after = 0, b"", None
            now = self.clock()
            if status == 200:
                # Leave the attempt pending until the original and receipt commit together.
                return raw, row
            delay = 2**attempt
            if after:
                try:
                    delay = max(delay, int(after))
                except ValueError:
                    delay = DAY
            with self.db:
                self.db.execute(
                    "UPDATE calls SET result=? WHERE rowid=?", (str(status), row)
                )
                if status in (429, 403) or after:
                    self.db.execute(
                        "INSERT OR REPLACE INTO throttle VALUES(1,?)",
                        (
                            now
                            + max(
                                delay,
                                DAY if status == 403 else 60 if status == 429 else 0,
                            ),
                        ),
                    )
            if status in (429, 403):
                raise Stop("quota_denied")
            if status not in (0, 408, 500, 502, 503, 504):
                raise Stop("http_error")
            if (
                self.mode != "single"
                and attempt < p.retries
                and delay <= 30
                and now + delay < deadline
            ):
                self.sleep(delay)
            else:
                break
        raise Stop("transport_failed")

    def run(self, mode, run, loader=None, timeout=600, checkpoint=None):
        p = self.policy
        p.check()
        if mode not in MODES or uuid.UUID(run).version != 7:
            raise Stop("invalid_operation")
        self.mode = mode
        self.limit = 1 if mode == "single" else p.per_run
        deadline = self.clock() + min(600, timeout)
        keep = bool(re.fullmatch("[a-f0-9]{64}", p.permanent_rights))
        if mode != "single" and not keep:
            raise Stop("rights_required")
        if self.db.execute(
            "SELECT 1 FROM calls WHERE at>? LIMIT 1", (self.clock(),)
        ).fetchone():
            raise Stop("reconcile_required")
        if (
            self.db.execute("SELECT 1 FROM calls WHERE result='intent'").fetchone()
            or self.db.execute(
                "SELECT 1 FROM receipts WHERE delivery IN ('unknown','invalid')"
            ).fetchone()
        ):
            raise Stop("reconcile_required")
        key = os.getenv("GOOGLE_BOOKS_API_KEY", "").strip()
        if not key:
            raise Stop("key_missing")
        if mode == "single":
            ready = readiness()
            if not ready["enabled"]:
                raise Stop("disabled")
            if not ready["valid_isbn"]:
                raise Stop(ready["reason"])
            code = normalize([os.environ["GOOGLE_BOOKS_INBOUND_ISBN"]])[0]
            self.db.execute(
                "INSERT OR IGNORE INTO frontier(key,mode,priority,query,lang) VALUES(?,?,?,?,?)",
                ("single:" + code, mode, 1, "isbn:" + code, ""),
            )
            self.db.commit()
        if self.db.execute("SELECT 1 FROM calls WHERE run=?", (run,)).fetchone():
            raise Stop("existing_run")
        result = {
            "received": 0,
            "loaded": 0,
            "verified": 0,
            "confirmed": 0,
            "uncertain": 0,
            "duplicates": 0,
            "candidates": 0,
            "changed": 0,
            "no_match": 0,
            "cached": 0,
            "reason": "no_target",
        }
        for _ in range(self.limit):
            at = self.clock()
            target = self.db.execute(
                """SELECT * FROM frontier WHERE mode=? AND due<=?
                AND (?!='single' OR key=?) ORDER BY priority,due,key LIMIT 1""",
                (mode, at, mode, "single:" + code if mode == "single" else ""),
            ).fetchone()
            if not target:
                break
            if at >= deadline:
                result["reason"] = "deadline"
                break
            params = {
                "q": target["query"],
                "maxResults": 10,
                "startIndex": target["cursor"],
                "printType": "books",
                "fields": FIELDS,
            }
            if target["lang"]:
                params["langRestrict"] = target["lang"]
            request = digest(encode(params).encode())
            cached = self.db.execute(
                """SELECT * FROM receipts WHERE request=? AND observed>? AND
                body IS NOT NULL AND rights=? ORDER BY observed DESC LIMIT 1""",
                (request, at - DAY, p.permanent_rights),
            ).fetchone()
            try:
                if cached:
                    raw = cached["body"]
                    if digest(raw) != cached["hash"]:
                        raise Stop("cache_corrupt")
                    result["cached"] += 1
                else:
                    raw, attempt = self.request(run, params, request, key, deadline)
                    at = self.clock()
                    event = uid()
                    with self.db:
                        self.db.execute(
                            "UPDATE calls SET result='200' WHERE rowid=?", (attempt,)
                        )
                        self.db.execute(
                            "INSERT INTO receipts VALUES(?,?,?,?,?,?,NULL,?,'invalid')",
                            (
                                event,
                                run,
                                at,
                                request,
                                digest(raw),
                                raw if keep and len(raw) <= MAX_BYTES else None,
                                p.permanent_rights if keep else "",
                            ),
                        )
                    result["received"] += 1
                if not cached and checkpoint:
                    checkpoint("received", result)
                total, items = parse(raw)
                wanted = (
                    target["query"][5:] if target["query"].startswith("isbn:") else ""
                )
                projections = project(self.db, items, wanted, at)
            except Stop as exc:
                result["reason"] = str(exc)
                break
            if not cached:
                result["last_seen_epoch"] = int(at)
            result["reason"] = "processed"
            result["duplicates"] += len(items) - len(projections)
            result["no_match"] += int(
                not projections or all(o["match"] == "no_match" for o in projections)
            )
            for item in projections:
                result["confirmed"] += int(item["match"] == "confirmed")
                result["uncertain"] += int(item["match"] == "uncertain")
                result["candidates"] += int(
                    item["match"] == "candidate" and item["change"] == "new"
                )
                result["duplicates"] += int(item["change"] == "unchanged")
                result["changed"] += int(item["change"] == "changed")
            with self.db:
                if not cached:
                    self.db.execute(
                        "UPDATE receipts SET projection=?,delivery=? WHERE event=?",
                        (
                            encode(projections) if keep else None,
                            "pending" if keep else "receipt_only",
                            event,
                        ),
                    )
                    if keep:
                        for item in projections:
                            if item["match"] in ("confirmed", "candidate"):
                                self.db.execute(
                                    "INSERT OR REPLACE INTO editions VALUES(?,?,?,?,?)",
                                    (
                                        item["volume"],
                                        item["first"],
                                        at,
                                        item["revision"],
                                        item["isbn"],
                                    ),
                                )
                                if item["match"] == "candidate":
                                    self.db.execute(
                                        """INSERT OR IGNORE INTO frontier(key,mode,priority,query,lang,due)
                                        VALUES(?, 'refresh', 8, ?, '', ?)""",
                                        (
                                            item["isbn"],
                                            "isbn:" + item["isbn"],
                                            at + p.refresh_days * DAY,
                                        ),
                                    )
                offset = target["cursor"] + len(items)
                more = (
                    mode == "discover"
                    and len(items) > 0
                    and offset < min(total, p.pages * 10)
                )
                nextmode = (
                    "refresh"
                    if mode == "enrich"
                    and any(i["match"] == "confirmed" for i in projections)
                    else mode
                )
                due = (
                    0
                    if more
                    else at + DAY * (p.refresh_days if nextmode == "refresh" else 1)
                )
                self.db.execute(
                    "UPDATE frontier SET mode=?,cursor=?,due=? WHERE key=?",
                    (nextmode, offset if more else 0, due, target["key"]),
                )
            result["cursor"] = offset if more else 0
            if checkpoint:
                checkpoint("normalized", result)
            if keep and not cached and loader:
                try:
                    self.deliver(event, loader)
                except Stop as exc:
                    result["reason"] = str(exc)
                    break
                result["loaded"] += 1
                result["verified"] += 1
                result["enriched"] = result.get("enriched", 0) + sum(
                    item["match"] == "confirmed" and item["change"] != "unchanged"
                    for item in projections
                )
                if checkpoint:
                    checkpoint("loaded", result)
        result["calls"] = self.db.execute(
            "SELECT count(*) FROM calls WHERE run=?", (run,)
        ).fetchone()[0]
        return {**result, **self.snapshot()}

    def deliver(self, event, loader):
        self.policy.check()
        row = self.db.execute(
            "SELECT * FROM receipts WHERE event=? AND delivery='pending'", (event,)
        ).fetchone()
        if (
            not row
            or not row["rights"]
            or row["rights"] != self.policy.permanent_rights
            or digest(row["body"]) != row["hash"]
        ):
            raise Stop("delivery_blocked")
        # Persist uncertainty before crossing the server boundary. No automatic POST replay.
        with self.db:
            self.db.execute(
                "UPDATE receipts SET delivery='unknown' WHERE event=?", (event,)
            )
        try:
            ack = loader(dict(row))
        except Exception:  # noqa: BLE001 - every ambiguous delivery stays pending
            raise Stop("reconcile_required") from None
        if ack != (event, row["hash"]):
            raise Stop("reconcile_required")
        with self.db:
            self.db.execute(
                "UPDATE receipts SET delivery='verified' WHERE event=?", (event,)
            )


if __name__ == "__main__":
    print(encode(readiness()))
