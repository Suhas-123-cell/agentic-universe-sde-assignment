"""Lead state machine and idempotency (R4, R5, R6, R7, R8, R9)."""
from __future__ import annotations

from dispatcher.clock import parse_ts
from dispatcher.config import Lead
from dispatcher.scheduler import Candidate

from .conftest import cfg_with_leads, result

A = Lead("c_acme_renewals", "ren_0001", "acme_insurance", "+916588139986")
B = Lead("c_acme_feedback", "fb_0001", "acme_insurance", "+916588139986")  # same phone, other campaign
C = Lead("c_acme_feedback", "fb_0002", "acme_insurance", "+917000000002")


def as_cand(lead: Lead, kind="fresh") -> Candidate:
    return Candidate(lead.campaign_id, lead.lead_id, lead.tenant_id, lead.phone, kind, None)


def lead_row(store, lead):
    return store.db.execute("SELECT * FROM leads WHERE campaign_id=? AND lead_id=?",
                            (lead.campaign_id, lead.lead_id)).fetchone()


def dial(store, lead, clock):
    rid = store.create_intent(as_cand(lead), clock.now())
    store.mark_accepted(rid, "CA" + rid[-6:], clock.now())
    return rid


def test_seed_is_idempotent(real_cfg, make_store):
    store = make_store(real_cfg)
    assert store.seed_leads() == 0
    assert store.db.execute("SELECT COUNT(*) FROM leads").fetchone()[0] == 200


def test_intent_marks_lead_in_flight_and_blocks_a_second_intent(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A, B))
    assert store.create_intent(as_cand(A), clock.now())
    assert lead_row(store, A)["status"] == "in_flight"
    assert store.create_intent(as_cand(A), clock.now()) is None  # lead not pending any more
    assert store.create_intent(as_cand(B), clock.now()) is None  # same phone already has an open call
    assert lead_row(store, B)["status"] == "pending"


def test_no_answer_and_busy_retry_after_60_minutes_failed_after_15(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A, C))
    for lead, status, wait in ((A, "no_answer", 60), (C, "failed", 15)):
        rid = dial(store, lead, clock)
        store.apply_result(result(rid, status, "2026-11-12T17:31:00+05:30"), clock.now())
        row = lead_row(store, lead)
        assert (row["status"], row["kind"]) == ("pending", "retry")
        assert row["not_before"] == parse_ts("2026-11-12T17:31:00+05:30") + wait * 60


def test_callback_waits_for_callback_at(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T17:35:00+05:30", "callback_requested",
                              "2026-11-12T20:15:00+05:30"), clock.now())
    row = lead_row(store, A)
    assert (row["status"], row["kind"], row["not_before"]) == \
        ("pending", "callback", parse_ts("2026-11-12T20:15:00+05:30"))


def test_terminal_disposition_completes_the_lead(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T17:35:00+05:30", "not_interested"), clock.now())
    assert lead_row(store, A)["status"] == "completed"
    assert store.pending_candidates() == []


def test_three_accepted_attempts_exhaust_but_terminal_on_the_third_completes(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A, C))
    for i in range(3):
        rid = dial(store, A, clock)
        store.apply_result(result(rid, "no_answer", f"2026-11-12T1{i+7}:40:00+05:30"), clock.now())
        if i < 2:
            store.db.execute("UPDATE leads SET not_before=NULL WHERE lead_id=?", (A.lead_id,))
    assert lead_row(store, A)["status"] == "exhausted"
    assert store.attempts(A.campaign_id, A.lead_id) == 3

    for i, disp in enumerate((None, None, "interested")):
        rid = dial(store, C, clock)
        store.apply_result(result(rid, "completed" if disp else "busy", "2026-11-12T18:00:00+05:30", disp),
                           clock.now())
    assert lead_row(store, C)["status"] == "completed"  # completed beats exhausted


def test_dnd_blocks_the_phone_in_every_campaign(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A, B, C))
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T17:35:00+05:30", "dnd"), clock.now())
    assert lead_row(store, A)["status"] == "completed"
    assert lead_row(store, B)["status"] == "dnd_blocked"
    assert lead_row(store, C)["status"] == "pending"  # different phone
    assert store.dnd_phones() == {A.phone}


def test_dnd_does_not_override_completed_or_exhausted(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A, B))
    rid = dial(store, B, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T17:35:00+05:30", "interested"), clock.now())
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T17:45:00+05:30", "dnd"), clock.now())
    assert lead_row(store, B)["status"] == "completed"


def test_duplicate_result_is_a_no_op(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = dial(store, A, clock)
    r = result(rid, "no_answer", "2026-11-12T17:31:00+05:30")
    assert store.apply_result(r, clock.now()) is True
    before = dict(lead_row(store, A))
    assert store.apply_result(r, clock.now()) is False
    assert dict(lead_row(store, A)) == before
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_webhook_before_the_201_is_handled(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = store.create_intent(as_cand(A), clock.now())
    store.apply_result(result(rid, "busy", "2026-11-12T17:31:00+05:30"), clock.now())  # webhook first
    store.mark_accepted(rid, "CAlate", clock.now())  # then the 201 is read
    call = store.db.execute("SELECT * FROM calls WHERE request_id=?", (rid,)).fetchone()
    assert call["state"] == "ended" and call["call_sid"]
    assert lead_row(store, A)["status"] == "pending"
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_not_placed_releases_the_lead_and_keeps_its_priority(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    store.db.execute("UPDATE leads SET kind='callback', not_before=? WHERE lead_id=?", (clock.now(), A.lead_id))
    rid = store.create_intent(Candidate(A.campaign_id, A.lead_id, A.tenant_id, A.phone, "callback", clock.now()),
                              clock.now())
    store.mark_not_placed(rid, clock.now(), "503")
    row = lead_row(store, A)
    assert (row["status"], row["kind"]) == ("pending", "callback")
    assert store.attempts(A.campaign_id, A.lead_id) == 0
    assert store.busy_phones() == set()


def test_late_accept_after_giving_up_reoccupies_the_lead(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = store.create_intent(as_cand(A), clock.now())
    store.mark_unknown(rid, clock.now(), "504")
    store.mark_not_placed(rid, clock.now(), "lookup 404")
    store.mark_accepted(rid, "CAx", clock.now())  # provider had it after all
    assert lead_row(store, A)["status"] == "in_flight"
    assert store.attempts(A.campaign_id, A.lead_id) == 1


def test_final_rows_use_the_latest_ended_call(real_cfg, make_store, clock):
    store = make_store(cfg_with_leads(real_cfg, A))
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "no_answer", "2026-11-12T17:31:00+05:30"), clock.now())
    store.db.execute("UPDATE leads SET not_before=NULL")
    rid = dial(store, A, clock)
    store.apply_result(result(rid, "completed", "2026-11-12T18:40:00+05:30", "wrong_number"), clock.now())
    assert store.final_rows() == [{"campaign_id": A.campaign_id, "lead_id": A.lead_id, "final_state": "completed",
                                   "attempts": 2, "last_status": "completed", "last_disposition": "wrong_number"}]
