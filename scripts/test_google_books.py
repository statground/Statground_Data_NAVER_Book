import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import google_books as g

ISBN = "9780306406157"
ROW = {
    "isbn": "0306406152",
    "canonical": "existing",
    "title": "Fixture",
    "authors": ["A"],
    "language": "en",
}
ITEM = {
    "id": "Vol1",
    "volumeInfo": {
        "title": "Fixture",
        "authors": ["A"],
        "language": "en",
        "industryIdentifiers": [{"type": "ISBN_10", "identifier": "0306406152"}],
    },
}


def response(*items, total=None):
    return (
        200,
        g.encode(
            {"totalItems": len(items) if total is None else total, "items": items}
        ).encode(),
        None,
    )


class Intake(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.dir.cleanup)
        path = Path(cls.dir.name) / "book_identity"
        subprocess.run(["go", "build", "-o", path, "./cmd/book_identity"], check=True)
        p = patch.object(g, "IDENTITY", path)
        p.start()
        cls.addClassCleanup(p.stop)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = tmp.name
        store = g.owner(self.path)
        self.db = store.__enter__()
        self.addCleanup(store.__exit__, None, None, None)
        self.calls = []
        self.responses = [response(ITEM)]
        self.now = 2000000000
        self.p = g.Policy(3, 3, 3, "1" * 64, "2" * 64)
        self.w = g.Worker(self.db, self.p, self.request, lambda: self.now, self.delay)
        env = patch.dict(
            os.environ,
            {
                "GOOGLE_BOOKS_API_KEY": "fixture",
                "GOOGLE_BOOKS_INBOUND_ISBN": ISBN,
                "GOOGLE_BOOKS_INBOUND_ENABLED": "true",
            },
            clear=True,
        )
        env.start()
        self.addCleanup(env.stop)

    def delay(self, seconds):
        self.now += seconds

    def request(self, params, key):
        self.calls.append(params)
        self.assertNotIn("description", params["fields"])
        return self.responses.pop(0)

    def test_ready_single(self):
        self.assertEqual(g.readiness()["reason"], "ready_only")
        self.assertFalse(self.calls)
        self.w.policy = g.Policy(5, 2, 2, "1" * 64)
        with self.assertRaisesRegex(g.Stop, "rights_required"):
            self.w.run("discover", g.uid())
        os.environ["GOOGLE_BOOKS_INBOUND_ENABLED"] = "false"
        with self.assertRaisesRegex(g.Stop, "disabled"):
            self.w.run("single", g.uid())
        os.environ["GOOGLE_BOOKS_INBOUND_ENABLED"] = "true"
        os.environ["GOOGLE_BOOKS_INBOUND_ISBN"] = ""
        self.assertEqual(g.readiness()["reason"], "no_target")
        os.environ["GOOGLE_BOOKS_INBOUND_ISBN"] = "0306406153"
        self.assertEqual(g.readiness()["reason"], "invalid_isbn")
        os.environ["GOOGLE_BOOKS_INBOUND_ISBN"] = "0-306-40615-2"
        self.assertEqual(self.w.run("single", g.uid())["received"], 1)
        self.assertEqual(self.w.run("single", g.uid())["received"], 0)
        self.assertEqual(len(self.calls), 1)
        self.assertIsNone(self.db.execute("SELECT body FROM receipts").fetchone()[0])

    def test_matching(self):
        self.assertEqual(g.seed(self.db, [ROW, {**ROW, "isbn": "bad"}]), 1)
        self.assertEqual(
            g.project(self.db, [ITEM], ISBN, self.now)[0]["canonical"], "existing"
        )
        for field, val in (
            ("title", "other"),
            ("authors", ["Other"]),
            ("language", "ko"),
        ):
            other = {**ITEM, "volumeInfo": {**ITEM["volumeInfo"], field: val}}
            self.assertEqual(
                g.project(self.db, [other], ISBN, self.now)[0]["match"], "uncertain"
            )
        rows = g.project(self.db, [ITEM, {**ITEM, "id": "other"}], ISBN, self.now)
        self.assertEqual([o["canonical"] for o in rows], [None, None])
        self.assertEqual(
            g.project(self.db, [ITEM], "9781861972712", self.now)[0]["match"],
            "no_match",
        )

    def test_sync_refresh(self):
        self.assertEqual(g.sync_catalog(self.db, lambda after: [ROW]), (1, 0))
        run = g.uid()
        result = self.w.run("enrich", run, lambda row: (row["event"], row["hash"]))
        self.assertEqual((result["confirmed"], result["verified"]), (1, 1))
        self.assertEqual(self.w.run("refresh", g.uid())["calls"], 0)
        self.delay(31 * g.DAY)
        self.responses = [
            response({**ITEM, "volumeInfo": {**ITEM["volumeInfo"], "publisher": "P"}})
        ]
        self.assertEqual(self.w.run("refresh", g.uid())["changed"], 1)
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM receipts").fetchone()[0], 2
        )
        self.assertEqual(
            self.db.execute("SELECT first FROM editions").fetchone()[0], 2000000000
        )

    def test_dedup_cache(self):
        g.seed(self.db, [ROW])
        self.w.run("enrich", g.uid())
        g.enqueue(self.db, "isbn", ISBN, "related")
        result = self.w.run("discover", g.uid())
        self.assertEqual(
            (result["cached"], result["received"], result["calls"]), (1, 0, 0)
        )

    def test_discover_budget(self):
        g.enqueue(self.db, "publisher", "P", "general", "fr")
        self.responses = [
            (502, b"", None),
            response(ITEM, ITEM, total=4),
            response(ITEM, total=4),
        ]
        result = self.w.run("discover", g.uid())
        self.assertEqual([q["startIndex"] for q in self.calls], [0, 0, 2])
        self.assertEqual(
            (result["duplicates"], result["candidates"], result["remaining_day"]),
            (2, 1, 0),
        )
        self.assertEqual(self.w.run("discover", g.uid())["reason"], "daily_limit")
        self.delay(g.DAY + 1)
        self.responses = [response()]
        self.assertEqual(self.w.run("discover", g.uid())["no_match"], 1)
        self.assertEqual(self.calls[-1]["startIndex"], 3)

    def test_throttle(self):
        g.seed(self.db, [ROW])
        self.responses = [(429, b"", "3600")]
        self.assertEqual(self.w.run("enrich", g.uid())["reason"], "quota_denied")
        self.assertEqual(self.w.run("enrich", g.uid())["reason"], "rate_limited")
        self.assertEqual(self.w.snapshot()["used_day"], 1)

    def test_fencing(self):
        with self.assertRaisesRegex(g.Stop, "resource_busy"), g.owner(self.path):
            self.fail()
        g.seed(self.db, [ROW])
        result = self.w.run("enrich", g.uid(), lambda row: None)
        self.assertEqual(
            (result["received"], result["verified"], result["reason"]),
            (1, 0, "reconcile_required"),
        )
        with self.assertRaisesRegex(g.Stop, "reconcile_required"):
            self.w.run("refresh", g.uid())
        row = self.db.execute("SELECT * FROM receipts").fetchone()
        self.assertEqual(json.loads(row["body"])["items"], [ITEM])
        self.assertEqual(row["delivery"], "unknown")

    def test_edition_relationship_and_conflict(self):
        g.seed(self.db, [ROW])
        artifact = Path(self.path) / "editions.jsonl"
        receipt = Path(self.path) / "receipt.json"

        def index(n):
            with artifact.open("wb") as f:
                for i in range(1, n + 1):
                    edition = f"/books/OL{i}M"
                    f.write(
                        g.encode(
                            {
                                "edition_key": edition,
                                "source_snapshot": "2026-12-01",
                                "matched_isbn_13": [ISBN],
                                "source_record": {
                                    "key": edition,
                                    "works": [{"key": "/works/OL9W"}],
                                },
                            }
                        ).encode()
                        + b"\n"
                    )
            receipt.write_text(
                g.encode(
                    {
                        "provider": "open-library",
                        "status": "complete",
                        "snapshot_date": "2026-12-01",
                        "matched_editions": n,
                        "editions_jsonl_sha256": g.digest(artifact.read_bytes()),
                    }
                )
            )
            g.link_editions(self.db, self.path, g.digest(receipt.read_bytes()))

        index(1)
        item = g.project(self.db, [ITEM], ISBN, self.now)[0]
        self.assertEqual(item["open_library"][0]["works"], ["/works/OL9W"])
        self.assertEqual(item["canonical"], "existing")
        index(2)
        self.assertEqual(
            g.project(self.db, [ITEM], ISBN, self.now)[0]["match"], "uncertain"
        )
        artifact.write_bytes(b"")
        with self.assertRaisesRegex(g.Stop, "archive_unverified"):
            g.link_editions(self.db, self.path, g.digest(receipt.read_bytes()))

    def test_frequency_and_prior_success(self):
        g.seed(self.db, [{**ROW, "google_seen": self.now}])
        self.assertEqual(self.w.run("refresh", g.uid())["reason"], "no_target")
        self.w.policy = g.Policy(3, 1, 3, "1" * 64, "2" * 64)
        for s in ("general", "webr", "mirtype"):
            g.enqueue(self.db, "subject", s, s)
        self.responses = [response(), response(), response()]
        out = self.w.run("discover", g.uid(), timeout=15)
        self.assertEqual((out["calls"], out["reason"]), (1, "minute_limit"))
        out = self.w.run("discover", g.uid())
        self.assertEqual(out["calls"], 2)
        self.assertEqual(self.calls[0]["q"], "subject:webr")

    def test_ambiguous_intent(self):
        self.db.execute(
            "INSERT INTO calls VALUES(?,?,?,'intent')", (self.now, g.uid(), "r")
        )
        self.db.commit()
        with self.assertRaisesRegex(g.Stop, "reconcile_required"):
            self.w.run("discover", g.uid())
        self.assertFalse(self.calls)

    def test_discovery_from_catalog_and_cursor(self):
        g.sync_catalog(self.db, lambda _: [ROW], related_queries=2)
        self.assertEqual(
            sorted(
                x[0]
                for x in self.db.execute(
                    "SELECT query FROM frontier WHERE mode='discover'"
                )
            ),
            ["inauthor:A", "intitle:Fixture"],
        )
        with self.assertRaisesRegex(g.Stop, "catalog_cursor"):
            g.sync_catalog(self.db, lambda _: [ROW], related_queries=2)
        self.assertEqual(
            self.db.execute(
                "SELECT value FROM checkpoints WHERE name='catalog'"
            ).fetchone()[0],
            "existing",
        )
