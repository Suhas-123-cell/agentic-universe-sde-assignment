"""Who gets dialled now: R1, R2, R3, R5/R6 timing, R6 priority, R8."""
from __future__ import annotations

from dispatcher.clock import parse_ts
from dispatcher.scheduler import Candidate, select

NOW = parse_ts("2026-11-12T17:30:00+05:30")


def cand(lead, kind="fresh", not_before=None, campaign="c_acme_renewals", tenant="acme_insurance", phone=None):
    # distinct leads get distinct phones unless the test says otherwise
    return Candidate(campaign, lead, tenant, phone or f"tel:{campaign}/{lead}", kind, not_before)


def run(cfg, pending, now=NOW, in_flight=None, busy=(), dnd=(), reserve=0.0):
    return select(now, pending, cfg.campaigns, cfg.regulatory_window, cfg.tenant_limits,
                  in_flight or {}, set(busy), set(dnd), reserve)


def test_priority_callback_then_retry_then_fresh(real_cfg):
    pending = [cand("f_00001"), cand("r_00002", "retry", NOW - 60), cand("c_00003", "callback", NOW - 30)]
    picked = run(real_cfg, pending, in_flight={"acme_insurance": 3})  # one free slot
    assert [c.lead_id for c in picked] == ["c_00003"]
    picked = run(real_cfg, pending)
    assert [c.kind for c in picked] == ["callback", "retry", "fresh"]


def test_earlier_due_goes_first_within_a_priority(real_cfg):
    pending = [cand("r_00001", "retry", NOW - 10), cand("r_00002", "retry", NOW - 600)]
    assert [c.lead_id for c in run(real_cfg, pending, in_flight={"acme_insurance": 3})] == ["r_00002"]


def test_tenant_limit_is_shared_across_campaigns(real_cfg):
    pending = [cand(f"a_{i:05}") for i in range(5)] + \
              [cand(f"b_{i:05}", campaign="c_acme_feedback") for i in range(5)]
    picked = run(real_cfg, pending, in_flight={"acme_insurance": 1})
    assert len(picked) == 3  # limit 4, one already active, regardless of campaign


def test_tenants_are_independent(real_cfg):
    pending = [cand(f"a_{i:05}") for i in range(6)] + \
              [cand(f"z_{i:05}", campaign="c_zen_winback", tenant="zen_retail") for i in range(6)]
    picked = run(real_cfg, pending)
    assert sum(c.tenant_id == "acme_insurance" for c in picked) == 4
    assert sum(c.tenant_id == "zen_retail" for c in picked) == 3


def test_one_active_call_per_phone_across_campaigns(real_cfg):
    same = "+919999900000"
    pending = [cand("a_00001", phone=same), cand("b_00001", campaign="c_acme_feedback", phone=same)]
    assert len(run(real_cfg, pending)) == 1
    assert run(real_cfg, pending, busy=[same]) == []


def test_waits_for_retry_and_callback_time(real_cfg):
    pending = [cand("r_00001", "retry", NOW + 1), cand("c_00001", "callback", NOW + 1)]
    assert run(real_cfg, pending) == []
    assert len(run(real_cfg, pending, now=NOW + 1)) == 2


def test_nothing_outside_the_window(real_cfg):
    late = parse_ts("2026-11-12T19:00:00+05:30")  # renewals closed, feedback still open
    pending = [cand("a_00001"), cand("b_00001", campaign="c_acme_feedback")]
    assert [c.campaign_id for c in run(real_cfg, pending, now=late)] == ["c_acme_feedback"]


def test_due_callback_outside_window_waits_for_opening(real_cfg):
    cb = cand("c_00001", "callback", parse_ts("2026-11-12T20:15:00+05:30"))
    assert run(real_cfg, [cb], now=parse_ts("2026-11-12T20:16:00+05:30")) == []
    assert len(run(real_cfg, [cb], now=parse_ts("2026-11-13T10:00:00+05:30"))) == 1


def test_dnd_phone_never_selected(real_cfg):
    p = cand("a_00001", phone="+919999900001")
    assert run(real_cfg, [p], dnd=["+919999900001"]) == []


def test_callback_reservation_holds_a_slot(real_cfg):
    soon = cand("c_00001", "callback", NOW + 120)
    fresh = cand("f_00001")
    # one free slot, callback due in 2 min: with reservation the fresh lead waits
    assert run(real_cfg, [soon, fresh], in_flight={"acme_insurance": 3}, reserve=300) == []
    assert [c.lead_id for c in run(real_cfg, [soon, fresh], in_flight={"acme_insurance": 3})] == ["f_00001"]
    # plenty of room: reservation doesn't block
    assert [c.lead_id for c in run(real_cfg, [soon, fresh], reserve=300)] == ["f_00001"]
