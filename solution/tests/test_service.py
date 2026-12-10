"""Dispatcher behaviour against a scripted fake provider: 503, 504, crashes, webhooks."""
from __future__ import annotations

import asyncio
import json

from fastapi.testclient import TestClient

from dispatcher.config import Lead
from dispatcher.provider import Lookup, Outcome, PlaceResult
from dispatcher.service import Dispatcher, create_app, sign
from dispatcher.store import Store

from .conftest import cfg_with_leads

A = Lead("c_acme_renewals", "ren_0001", "acme_insurance", "+916588139986")


class FakeProvider:
    def __init__(self, place=(), lookups=None):
        self.place_script = list(place)
        self.lookups = lookups or {}  # request_id -> Lookup, or a default under None
        self.posts: list[str] = []

    async def place_call(self, request_id, campaign_id, lead_id, phone, callback_url):
        self.posts.append(request_id)
        return self.place_script.pop(0)

    async def lookup(self, request_id):
        return self.lookups.get(request_id, self.lookups.get(None, Lookup(found=False)))


def ended_body(request_id, status="no_answer", disposition=None):
    return {"call_sid": "CA1", "request_id": request_id, "state": "ended",
            "result": {"request_id": request_id, "call_sid": "CA1", "status": status, "disposition": disposition,
                       "callback_at": None, "ended_at": "2026-11-12T17:31:00+05:30"}}


def make(real_cfg, make_store, clock, provider) -> tuple[Dispatcher, Store]:
    store = make_store(cfg_with_leads(real_cfg, A))
    d = Dispatcher(store.cfg, store, provider, clock, "http://cb", min_poll_real_s=0, leftover_grace_real_s=0)
    return d, store


def dispatch(d: Dispatcher) -> None:
    async def go():
        await asyncio.gather(*await d.dispatch_once())
    asyncio.run(go())


def calls(store):
    return [dict(r) for r in store.db.execute("SELECT * FROM calls ORDER BY created_at, rowid")]


def test_503_is_not_an_attempt_and_the_lead_is_redialled_with_a_new_request_id(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.NOT_PLACED, detail="503"),
                            PlaceResult(Outcome.ACCEPTED, call_sid="CA1")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    assert store.attempts(A.campaign_id, A.lead_id) == 0
    dispatch(d)
    assert [c["state"] for c in calls(store)] == ["not_placed", "accepted"]
    assert len(set(p.posts)) == 2
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_504_holds_the_slot_until_a_lookup_resolves_it_as_placed(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.UNKNOWN, detail="504")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    rid = p.posts[0]
    assert calls(store)[0]["state"] == "unknown"
    dispatch(d)  # nothing new is dialled while the outcome is unknown
    assert len(p.posts) == 1
    p.lookups[rid] = Lookup(found=True, body=ended_body(rid, "busy"))
    asyncio.run(d.reconcile_once())
    assert calls(store)[0]["state"] == "ended"
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_504_then_404_releases_the_lead(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.UNKNOWN, detail="504")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    asyncio.run(d.reconcile_once())
    assert calls(store)[0]["state"] == "not_placed"
    assert store.pending_candidates()[0].lead_id == A.lead_id


def test_crash_between_intent_and_post_is_recovered_on_restart(real_cfg, make_store, clock):
    # A previous process wrote the intent and died before (or while) POSTing.
    p = FakeProvider()
    d, store = make(real_cfg, make_store, clock, p)
    rid = store.create_intent(store.pending_candidates()[0], clock.now())
    # New process: nothing in its `posting` set, so the open intent is looked up.
    d2 = Dispatcher(store.cfg, store, p, clock, "http://cb", min_poll_real_s=0, leftover_grace_real_s=0)
    p.lookups[rid] = Lookup(found=True, body={"call_sid": "CA9", "request_id": rid, "state": "active"})
    asyncio.run(d2.reconcile_once())
    assert calls(store)[0]["state"] == "accepted"
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_reconciler_never_looks_up_a_request_still_being_posted(real_cfg, make_store, clock):
    p = FakeProvider()
    d, store = make(real_cfg, make_store, clock, p)
    rid = store.create_intent(store.pending_candidates()[0], clock.now())
    d.posting.add(rid)
    asyncio.run(d.reconcile_once())
    assert calls(store)[0]["state"] == "intent"  # a 404 now would have wrongly released it


def test_lost_webhook_is_recovered_by_polling(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.ACCEPTED, call_sid="CA1")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    rid = p.posts[0]
    p.lookups[rid] = Lookup(found=True, body=ended_body(rid, "completed", "interested"))
    asyncio.run(d.reconcile_once())
    assert calls(store)[0]["state"] == "accepted"  # too early to poll: give the webhook a chance
    clock.advance(d.poll_after_sim_s)
    asyncio.run(d.reconcile_once())
    assert store.final_rows()[0]["final_state"] == "completed"


def test_rule_rejection_backs_off(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.REJECTED, detail="429")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    assert calls(store)[0]["state"] == "rejected"
    assert store.pending_candidates()[0].not_before == clock.now() + d.reject_backoff_sim_s


def test_webhook_signature_and_idempotency(real_cfg, make_store, clock):
    p = FakeProvider(place=[PlaceResult(Outcome.ACCEPTED, call_sid="CA1")])
    d, store = make(real_cfg, make_store, clock, p)
    dispatch(d)
    rid = p.posts[0]
    secret = real_cfg.webhook_secret
    client = TestClient(create_app(d, secret))
    body = json.dumps(ended_body(rid, "completed", "not_interested")["result"]).encode()

    assert client.post("/webhooks/telephony", content=body, headers={"X-AU-Signature": "nope"}).status_code == 401
    assert client.post("/webhooks/telephony", content=body).status_code == 401
    assert calls(store)[0]["state"] == "accepted"

    ok = {"X-AU-Signature": sign(secret, body), "Content-Type": "application/json"}
    r1 = client.post("/webhooks/telephony", content=body, headers=ok)
    r2 = client.post("/webhooks/telephony", content=body, headers=ok)
    assert (r1.status_code, r1.json()["applied"]) == (200, True)
    assert (r2.status_code, r2.json()["applied"]) == (200, False)  # duplicate: acknowledged, ignored
    assert store.final_rows()[0]["final_state"] == "completed"

    bad = b"{not json"
    assert client.post("/webhooks/telephony", content=bad,
                       headers={"X-AU-Signature": sign(secret, bad)}).status_code == 400


def test_crash_leftover_404_is_not_trusted_until_the_grace_has_passed(real_cfg, make_store, clock):
    p = FakeProvider()
    d, store = make(real_cfg, make_store, clock, p)
    rid = store.create_intent(store.pending_candidates()[0], clock.now())
    d2 = Dispatcher(store.cfg, store, p, clock, "http://cb", min_poll_real_s=0, leftover_grace_real_s=60)
    asyncio.run(d2.reconcile_once())  # 404 right after start-up: the dead process's POST may still land
    assert calls(store)[0]["state"] == "intent"
    d2.started_real -= 61
    asyncio.run(d2.reconcile_once())
    assert calls(store)[0]["state"] == "not_placed"
    assert rid not in d2.posting
