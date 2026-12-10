"""SQLite-backed state: the single source of truth for leads and calls.

Every state change is one short transaction, and no transaction spans network
I/O. That is what makes `kill -9` safe: at any instant the database describes a
consistent world, and anything it can't know (did the provider accept the POST
I was in the middle of?) is recorded as an open call row that the reconciler
resolves by request_id after a restart.

Lead lifecycle (lead.status):
    pending   -> in_flight            dispatch: an open call row is written first
    in_flight -> pending              call not placed (503, or 504/crash and the provider has no record)
    in_flight -> pending              call ended: retry or callback scheduled
    in_flight -> completed|exhausted|dnd_blocked   call ended with a final outcome
    pending   -> dnd_blocked          another lead with the same phone got `dnd`

Call lifecycle (calls.state):
    intent   -> accepted | not_placed | unknown | rejected | ended
    unknown  -> accepted | not_placed | ended          (resolved by GET ?request_id)
    accepted -> ended                                  (webhook or poll)
"""
from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Iterator

from .clock import parse_ts
from .config import TERMINAL_DISPOSITIONS, Config
from .scheduler import Candidate

FINAL_STATES = ("completed", "exhausted", "dnd_blocked")
OPEN_CALL_STATES = ("intent", "unknown", "accepted")

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS leads (
    campaign_id TEXT NOT NULL,
    lead_id     TEXT NOT NULL,
    tenant_id   TEXT NOT NULL,
    phone       TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','in_flight','completed','exhausted','dnd_blocked')),
    kind        TEXT NOT NULL DEFAULT 'fresh' CHECK (kind IN ('fresh','retry','callback')),
    not_before  REAL,
    PRIMARY KEY (campaign_id, lead_id)
);
CREATE INDEX IF NOT EXISTS leads_status ON leads(status);
CREATE INDEX IF NOT EXISTS leads_phone ON leads(phone);

CREATE TABLE IF NOT EXISTS calls (
    request_id   TEXT PRIMARY KEY,
    campaign_id  TEXT NOT NULL,
    lead_id      TEXT NOT NULL,
    tenant_id    TEXT NOT NULL,
    phone        TEXT NOT NULL,
    state        TEXT NOT NULL
                 CHECK (state IN ('intent','unknown','accepted','ended','not_placed','rejected')),
    accepted     INTEGER NOT NULL DEFAULT 0,
    call_sid     TEXT,
    created_at   REAL NOT NULL,
    status       TEXT,
    disposition  TEXT,
    callback_at  REAL,
    ended_at     REAL,
    error        TEXT,
    FOREIGN KEY (campaign_id, lead_id) REFERENCES leads(campaign_id, lead_id)
);
CREATE INDEX IF NOT EXISTS calls_state ON calls(state);
CREATE INDEX IF NOT EXISTS calls_lead ON calls(campaign_id, lead_id);
-- At most one open call per lead and per phone, enforced by the database itself.
CREATE UNIQUE INDEX IF NOT EXISTS one_open_call_per_lead
    ON calls(campaign_id, lead_id) WHERE state IN ('intent','unknown','accepted');
CREATE UNIQUE INDEX IF NOT EXISTS one_open_call_per_phone
    ON calls(phone) WHERE state IN ('intent','unknown','accepted');

CREATE TABLE IF NOT EXISTS dnd_phones (
    phone TEXT PRIMARY KEY,
    at    REAL NOT NULL
);

-- Append-only audit trail of everything that happened, for debugging and /status.
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    sim_at      REAL NOT NULL,
    kind        TEXT NOT NULL,
    campaign_id TEXT,
    lead_id     TEXT,
    request_id  TEXT,
    detail      TEXT
);
"""


@dataclass(frozen=True)
class CallResult:
    """A call's end result, from a webhook body or GET /v1/calls `result`."""

    request_id: str
    call_sid: str | None
    status: str
    disposition: str | None
    callback_at: float | None
    ended_at: float

    @classmethod
    def from_payload(cls, p: dict) -> "CallResult":
        return cls(
            request_id=p["request_id"],
            call_sid=p.get("call_sid"),
            status=p["status"],
            disposition=p.get("disposition") or None,
            callback_at=parse_ts(p["callback_at"]) if p.get("callback_at") else None,
            ended_at=parse_ts(p["ended_at"]),
        )


@dataclass(frozen=True)
class OpenCall:
    request_id: str
    campaign_id: str
    lead_id: str
    tenant_id: str
    phone: str
    state: str
    call_sid: str | None
    created_at: float


class Store:
    def __init__(self, path: str, cfg: Config):
        self.cfg = cfg
        self.db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")  # durable across process crashes, which is our threat model
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.executescript(SCHEMA)

    # ------------------------------------------------------------------ plumbing
    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield self.db
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        else:
            self.db.execute("COMMIT")

    def close(self) -> None:
        self.db.close()

    def _event(self, now: float, event: str, campaign_id=None, lead_id=None, request_id=None, **detail) -> None:
        self.db.execute(
            "INSERT INTO events (sim_at, kind, campaign_id, lead_id, request_id, detail) VALUES (?,?,?,?,?,?)",
            (now, event, campaign_id, lead_id, request_id, json.dumps(detail) if detail else None),
        )

    # ------------------------------------------------------------------ meta / bootstrap
    def get_meta(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else None

    def set_meta(self, key: str, value: str) -> None:
        with self.tx():
            self.db.execute("INSERT INTO meta(key, value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                            (key, value))

    def seed_leads(self) -> int:
        """Idempotent: re-running after a restart inserts nothing new."""
        with self.tx():
            before = self.db.total_changes
            self.db.executemany(
                "INSERT OR IGNORE INTO leads (campaign_id, lead_id, tenant_id, phone) VALUES (?,?,?,?)",
                [(l.campaign_id, l.lead_id, l.tenant_id, l.phone) for l in self.cfg.leads],
            )
            return self.db.total_changes - before

    # ------------------------------------------------------------------ reads
    def pending_candidates(self) -> list[Candidate]:
        rows = self.db.execute(
            "SELECT campaign_id, lead_id, tenant_id, phone, kind, not_before FROM leads WHERE status='pending'"
        ).fetchall()
        return [Candidate(r["campaign_id"], r["lead_id"], r["tenant_id"], r["phone"], r["kind"], r["not_before"])
                for r in rows]

    def open_calls(self, states: tuple[str, ...] = OPEN_CALL_STATES) -> list[OpenCall]:
        marks = ",".join("?" * len(states))
        rows = self.db.execute(
            f"SELECT request_id, campaign_id, lead_id, tenant_id, phone, state, call_sid, created_at "
            f"FROM calls WHERE state IN ({marks}) ORDER BY created_at",
            states,
        ).fetchall()
        return [OpenCall(**dict(r)) for r in rows]

    def in_flight_by_tenant(self) -> dict[str, int]:
        rows = self.db.execute(
            "SELECT tenant_id, COUNT(*) AS n FROM calls WHERE state IN ('intent','unknown','accepted') GROUP BY tenant_id"
        ).fetchall()
        return {r["tenant_id"]: r["n"] for r in rows}

    def busy_phones(self) -> set[str]:
        return {r["phone"] for r in self.db.execute(
            "SELECT phone FROM calls WHERE state IN ('intent','unknown','accepted')")}

    def dnd_phones(self) -> set[str]:
        return {r["phone"] for r in self.db.execute("SELECT phone FROM dnd_phones")}

    def attempts(self, campaign_id: str, lead_id: str) -> int:
        """R4: an attempt is a call the provider accepted. Derived, never a counter, so replays can't inflate it."""
        return self.db.execute(
            "SELECT COUNT(*) FROM calls WHERE campaign_id=? AND lead_id=? AND accepted=1", (campaign_id, lead_id)
        ).fetchone()[0]

    def unfinished_count(self) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM leads WHERE status NOT IN ('completed','exhausted','dnd_blocked')"
        ).fetchone()[0]

    def status_summary(self) -> dict:
        out: dict[str, dict[str, int]] = {}
        for r in self.db.execute("SELECT campaign_id, status, COUNT(*) n FROM leads GROUP BY campaign_id, status"):
            out.setdefault(r["campaign_id"], {})[r["status"]] = r["n"]
        calls = {r["state"]: r["n"] for r in self.db.execute("SELECT state, COUNT(*) n FROM calls GROUP BY state")}
        return {"leads": out, "calls": calls}

    def final_rows(self) -> list[dict]:
        rows = self.db.execute(
            """
            SELECT l.campaign_id, l.lead_id, l.status,
                   (SELECT COUNT(*) FROM calls c WHERE c.campaign_id=l.campaign_id AND c.lead_id=l.lead_id
                      AND c.accepted=1) AS attempts,
                   (SELECT c.status FROM calls c WHERE c.campaign_id=l.campaign_id AND c.lead_id=l.lead_id
                      AND c.state='ended' ORDER BY c.ended_at DESC LIMIT 1) AS last_status,
                   (SELECT c.disposition FROM calls c WHERE c.campaign_id=l.campaign_id AND c.lead_id=l.lead_id
                      AND c.state='ended' ORDER BY c.ended_at DESC LIMIT 1) AS last_disposition
            FROM leads l ORDER BY l.campaign_id, l.lead_id
            """
        ).fetchall()
        return [
            {
                "campaign_id": r["campaign_id"],
                "lead_id": r["lead_id"],
                "final_state": r["status"],
                "attempts": r["attempts"],
                "last_status": r["last_status"] or "",
                "last_disposition": r["last_disposition"] or "",
            }
            for r in rows
        ]

    # ------------------------------------------------------------------ transitions
    def create_intent(self, c: Candidate, now: float) -> str | None:
        """Persist the decision to dial *before* the POST, so a crash can never lose track of a call.

        Returns the new request_id, or None if the lead was no longer dialable (lost a race).
        The request_id is generated once here and reused for every retry of this POST.
        """
        request_id = f"{c.campaign_id}:{c.lead_id}:{uuid.uuid4().hex[:12]}"
        with self.tx():
            cur = self.db.execute(
                "UPDATE leads SET status='in_flight' WHERE campaign_id=? AND lead_id=? AND status='pending'",
                (c.campaign_id, c.lead_id),
            )
            if cur.rowcount != 1:
                return None
            if self._has_open_call(c.campaign_id, c.lead_id, c.phone):
                # Belt and braces: the partial unique indexes would refuse this row anyway.
                self.db.execute("UPDATE leads SET status='pending' WHERE campaign_id=? AND lead_id=?",
                                (c.campaign_id, c.lead_id))
                return None
            self.db.execute(
                "INSERT INTO calls (request_id, campaign_id, lead_id, tenant_id, phone, state, created_at) "
                "VALUES (?,?,?,?,?,'intent',?)",
                (request_id, c.campaign_id, c.lead_id, c.tenant_id, c.phone, now),
            )
            self._event(now, "intent", c.campaign_id, c.lead_id, request_id, kind=c.kind)
        return request_id

    def mark_accepted(self, request_id: str, call_sid: str | None, now: float) -> None:
        """Provider said 201/200 (or a lookup found the call). Truth wins over our local guess."""
        with self.tx():
            row = self._call(request_id)
            if row is None or row["state"] == "ended":
                if row is not None and call_sid and not row["call_sid"]:
                    self.db.execute("UPDATE calls SET call_sid=? WHERE request_id=?", (call_sid, request_id))
                return
            if row["state"] in ("not_placed", "rejected") and self._has_open_call(
                    row["campaign_id"], row["lead_id"], row["phone"]):
                # We gave up on this request and already dialled again: count the attempt, keep the row closed.
                self.db.execute("UPDATE calls SET accepted=1, call_sid=COALESCE(?, call_sid) WHERE request_id=?",
                                (call_sid, request_id))
                self._event(now, "late_accept", row["campaign_id"], row["lead_id"], request_id, call_sid=call_sid)
                return
            self.db.execute(
                "UPDATE calls SET state='accepted', accepted=1, call_sid=COALESCE(?, call_sid) WHERE request_id=?",
                (call_sid, request_id),
            )
            if row["state"] in ("not_placed", "rejected"):
                # We had given up on this request but the provider did place it: re-occupy the lead.
                self.db.execute(
                    "UPDATE leads SET status='in_flight' WHERE campaign_id=? AND lead_id=? AND status='pending'",
                    (row["campaign_id"], row["lead_id"]),
                )
            self._event(now, "accepted", row["campaign_id"], row["lead_id"], request_id, call_sid=call_sid)

    def mark_unknown(self, request_id: str, now: float, error: str) -> None:
        with self.tx():
            self.db.execute("UPDATE calls SET state='unknown', error=? WHERE request_id=? AND state='intent'",
                            (error, request_id))
            self._event(now, "unknown", request_id=request_id, error=error)

    def mark_not_placed(self, request_id: str, now: float, error: str) -> None:
        """The provider definitely has no such call: release the lead with its priority and timing intact."""
        with self.tx():
            row = self._call(request_id)
            if row is None or row["state"] not in ("intent", "unknown"):
                return
            self.db.execute("UPDATE calls SET state='not_placed', error=? WHERE request_id=?", (error, request_id))
            self.db.execute("UPDATE leads SET status='pending' WHERE campaign_id=? AND lead_id=? AND status='in_flight'",
                            (row["campaign_id"], row["lead_id"]))
            self._event(now, "not_placed", row["campaign_id"], row["lead_id"], request_id, error=error)

    def mark_rejected(self, request_id: str, now: float, error: str, backoff_s: float) -> None:
        """The provider refused on a rule (a bug on our side). Back off rather than hammer it."""
        with self.tx():
            row = self._call(request_id)
            if row is None or row["state"] not in ("intent", "unknown"):
                return
            self.db.execute("UPDATE calls SET state='rejected', error=? WHERE request_id=?", (error, request_id))
            self.db.execute(
                "UPDATE leads SET status='pending', not_before=MAX(COALESCE(not_before, 0), ?) "
                "WHERE campaign_id=? AND lead_id=? AND status='in_flight'",
                (now + backoff_s, row["campaign_id"], row["lead_id"]),
            )
            self._event(now, "rejected", row["campaign_id"], row["lead_id"], request_id, error=error)

    def apply_result(self, result: CallResult, now: float) -> bool:
        """Record a call's end and move its lead on. Idempotent: returns False for duplicates/unknown calls."""
        with self.tx():
            row = self._call(result.request_id)
            if row is None:
                self._event(now, "result_unknown_request", request_id=result.request_id)
                return False
            if row["state"] == "ended":
                self._event(now, "result_duplicate", row["campaign_id"], row["lead_id"], result.request_id)
                return False
            prev_state = row["state"]
            self.db.execute(
                "UPDATE calls SET state='ended', accepted=1, call_sid=COALESCE(?, call_sid), status=?, disposition=?, "
                "callback_at=?, ended_at=? WHERE request_id=?",
                (result.call_sid, result.status, result.disposition, result.callback_at, result.ended_at,
                 result.request_id),
            )
            self._event(now, "ended", row["campaign_id"], row["lead_id"], result.request_id,
                        status=result.status, disposition=result.disposition)
            lead = self.db.execute("SELECT * FROM leads WHERE campaign_id=? AND lead_id=?",
                                   (row["campaign_id"], row["lead_id"])).fetchone()
            if lead["status"] in FINAL_STATES:
                return True  # already settled; the late result is recorded but changes nothing
            if prev_state in ("not_placed", "rejected") and lead["status"] == "in_flight":
                # Another call for this lead is open; let that one drive the lead.
                return True
            self._advance_lead(lead, result, now)
            return True

    # ------------------------------------------------------------------ internals
    def _has_open_call(self, campaign_id: str, lead_id: str, phone: str) -> bool:
        return self.db.execute(
            "SELECT 1 FROM calls WHERE state IN ('intent','unknown','accepted') "
            "AND ((campaign_id=? AND lead_id=?) OR phone=?) LIMIT 1",
            (campaign_id, lead_id, phone),
        ).fetchone() is not None

    def _call(self, request_id: str):
        return self.db.execute("SELECT * FROM calls WHERE request_id=?", (request_id,)).fetchone()

    def _advance_lead(self, lead: sqlite3.Row, result: CallResult, now: float) -> None:
        cid, lid = lead["campaign_id"], lead["lead_id"]
        camp = self.cfg.campaigns[cid]
        attempts = self.attempts(cid, lid)
        disp = result.disposition

        if result.status == "completed" and disp in TERMINAL_DISPOSITIONS:
            self._finalise(cid, lid, "completed", now, disposition=disp)
            if disp == "dnd":
                self._block_phone(lead["phone"], now)
            return
        # Precedence: completed > exhausted > dnd_blocked.
        if attempts >= camp.max_attempts:
            self._finalise(cid, lid, "exhausted", now, attempts=attempts)
            return
        if self.db.execute("SELECT 1 FROM dnd_phones WHERE phone=?", (lead["phone"],)).fetchone():
            self._finalise(cid, lid, "dnd_blocked", now)
            return

        if disp == "callback_requested" and result.callback_at is not None:
            kind, not_before = "callback", result.callback_at
        elif result.status in self.cfg.retry_minutes:
            kind, not_before = "retry", result.ended_at + 60 * self.cfg.retry_minutes[result.status]
        else:
            # completed with no usable disposition: treat like an unanswered call.
            kind, not_before = "retry", result.ended_at + 60 * self.cfg.retry_minutes["no_answer"]
        self.db.execute("UPDATE leads SET status='pending', kind=?, not_before=? WHERE campaign_id=? AND lead_id=?",
                        (kind, not_before, cid, lid))
        self._event(now, "scheduled", cid, lid, kind=kind, not_before=not_before)

    def _finalise(self, cid: str, lid: str, state: str, now: float, **detail) -> None:
        self.db.execute("UPDATE leads SET status=?, not_before=NULL WHERE campaign_id=? AND lead_id=?",
                        (state, cid, lid))
        self._event(now, state, cid, lid, **detail)

    def _block_phone(self, phone: str, now: float) -> None:
        """R8: the number is never dialled again, in any campaign."""
        self.db.execute("INSERT OR IGNORE INTO dnd_phones(phone, at) VALUES (?,?)", (phone, now))
        blocked = self.db.execute(
            "SELECT campaign_id, lead_id FROM leads WHERE phone=? AND status='pending'", (phone,)
        ).fetchall()
        for b in blocked:
            self._finalise(b["campaign_id"], b["lead_id"], "dnd_blocked", now, phone_dnd=True)
        # A lead with this phone that is in_flight can't exist (one open call per phone); if it somehow did,
        # its result would hit the dnd check in _advance_lead.
