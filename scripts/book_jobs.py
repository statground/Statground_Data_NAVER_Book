"""Fixed server bindings for the Statground collection queue. No client parameters."""

import hashlib
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from scripts import google_books as google

BIN = Path(__file__).resolve().parents[1] / "bin"


class GoogleJob:
    def __init__(
        self, directory, policy, *, catalog=None, load=None, transport=google.fetch
    ):
        self.directory = Path(directory)
        self.policy = policy
        self.catalog = catalog
        self.load = load
        self.transport = transport

    def readiness_snapshot(self):
        """Owner exports a dated count projection. The TEST gateway receives no DB or API credentials."""
        values = {k: v for k, v in google.readiness().items() if isinstance(v, bool)}
        if (self.directory / "google.sqlite").is_file():
            with google.owner(self.directory) as db:
                values.update(google.Worker(db, self.policy, self.transport).snapshot())
        return {
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "metrics": values,
        }

    def __call__(self, plan, execution, save, timeout):
        # Bind admission to the reviewed owner plan. First provisioning of the
        # common ledger is explicit. A missing volume cannot reset the budget.
        if (
            plan.source_digest != self.policy.authorization
            or not (self.directory / "google.sqlite").is_file()
        ):
            return {"reason": "paused"}
        ready = google.readiness()
        fields = {k: v for k, v in ready.items() if isinstance(v, bool)}
        try:
            self.policy.check()
            with google.owner(self.directory) as db:
                w = google.Worker(db, self.policy, self.transport)
                if plan.mode not in google.MODES:
                    raise google.Stop("invalid_operation")
                if plan.mode != "single" and not self.load:
                    raise google.Stop("paused")
                if self.catalog and plan.mode in ("enrich", "refresh", "discover"):
                    _, fields["invalid_isbn"] = google.sync_catalog(
                        db,
                        self.catalog,
                        self.policy.refresh_days,
                        self.policy.related_queries if plan.mode == "discover" else 0,
                    )
                save("selected", {**fields, **w.snapshot()})
                result = w.run(plan.mode, execution, self.load, timeout, save)
                return {**fields, **result}
        except google.Stop as exc:
            return {**fields, "reason": str(exc)}


class EditionJob:
    def __init__(self, staging):
        self.staging = Path(staging)

    def __call__(self, plan, execution, save, timeout):
        if plan.mode != "editions":
            raise ValueError("invalid mode")
        manifest = (self.staging / "manifest.json").read_bytes()
        if hashlib.sha256(manifest).hexdigest() != plan.source_digest:
            return {"reason": "checkpoint_mismatch"}
        pin = json.loads(manifest)
        save("selected", {"targets": len(pin["ISBNs"])})
        result = subprocess.run(
            [BIN / "open_library_inbound", "-verified-local", "-output", self.staging],
            timeout=min(10800, timeout),
            env={},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        if result.returncode:
            return {"reason": "archive_unverified"}
        receipt = json.loads((self.staging / "receipt.json").read_bytes())
        with (self.staging / "editions.jsonl").open("rb") as f:
            digest = hashlib.sha256()
            count = 0
            for line in f:
                digest.update(line)
                count += 1
        if not (
            receipt["status"] == "complete"
            and receipt["archive_sha256"] == pin["SHA256"]
            and receipt["archive_bytes"] == pin["Bytes"]
            and receipt["snapshot_date"] == pin["Snapshot"]
            and receipt["editions_jsonl_sha256"] == digest.hexdigest()
            and receipt["matched_editions"] == count
        ):
            return {"reason": "archive_unverified"}
        return {
            "reason": "processed",
            "received": count,
            "archive_verified": True,
            "rows": receipt["rows_scanned"],
            "verified": 1,
            "editions": count,
            "matched_isbns": len(receipt.get("matched_isbn_13") or []),
        }
