"""R1 window maths. All instants are IST."""
from __future__ import annotations

import dataclasses

import pytest

from dispatcher.clock import parse_ts
from dispatcher.config import Window
from dispatcher.windows import can_start, next_eligible, next_open


def ts(s: str) -> float:
    return parse_ts(s + "+05:30")


@pytest.fixture
def renewals(real_cfg):  # 10:00-19:00 Mon-Sat
    return real_cfg.campaigns["c_acme_renewals"]


@pytest.fixture
def feedback(real_cfg):  # 11:00-20:30 every day
    return real_cfg.campaigns["c_acme_feedback"]


@pytest.fixture
def zen(real_cfg):  # 09:30-18:00 Mon-Fri
    return real_cfg.campaigns["c_zen_winback"]


@pytest.fixture
def reg(real_cfg):
    return real_cfg.regulatory_window


@pytest.mark.parametrize("when, expected", [
    ("2026-11-12T09:59:59", False),
    ("2026-11-12T10:00:00", True),   # start is inclusive
    ("2026-11-12T17:30:00", True),
    ("2026-11-12T18:59:59", True),
    ("2026-11-12T19:00:00", False),  # end is exclusive
    ("2026-11-14T12:00:00", True),   # Saturday is a renewals day
    ("2026-11-15T12:00:00", False),  # Sunday is not
])
def test_campaign_window_is_half_open_and_day_aware(renewals, reg, when, expected):
    assert can_start(ts(when), renewals, reg) is expected


def test_weekend_closed_for_zen(zen, reg):
    assert not can_start(ts("2026-11-14T10:00:00"), zen, reg)
    assert can_start(ts("2026-11-13T09:30:00"), zen, reg)


def test_regulatory_window_clips_a_wider_campaign_window(renewals, reg):
    wide = dataclasses.replace(renewals, window=Window("07:00", "23:30", None))
    assert not can_start(ts("2026-11-12T08:59:59"), wide, reg)
    assert can_start(ts("2026-11-12T09:00:00"), wide, reg)
    assert can_start(ts("2026-11-12T20:59:59"), wide, reg)
    assert not can_start(ts("2026-11-12T21:00:00"), wide, reg)


def test_utc_input_is_evaluated_in_ist(renewals, reg):
    # 04:30Z is 10:00 IST
    assert can_start(parse_ts("2026-11-12T04:30:00+00:00"), renewals, reg)
    assert not can_start(parse_ts("2026-11-12T04:29:00+00:00"), renewals, reg)


def test_next_open_inside_window_is_now(renewals, reg):
    t = ts("2026-11-12T17:30:00")
    assert next_open(t, renewals, reg) == t


def test_next_open_before_start_is_same_day_start(feedback, reg):
    assert next_open(ts("2026-11-13T08:00:00"), feedback, reg) == ts("2026-11-13T11:00:00")


def test_next_open_after_close_skips_excluded_days(zen, renewals, reg):
    # Friday evening -> Monday morning for a Mon-Fri campaign
    assert next_open(ts("2026-11-13T18:00:00"), zen, reg) == ts("2026-11-16T09:30:00")
    # Saturday evening -> Monday for a Mon-Sat campaign (Sunday excluded)
    assert next_open(ts("2026-11-14T19:00:00"), renewals, reg) == ts("2026-11-16T10:00:00")


def test_next_open_none_when_window_never_opens(renewals, reg):
    never = dataclasses.replace(renewals, window=Window("22:00", "23:00", None))  # outside 09-21
    assert next_open(ts("2026-11-12T10:00:00"), never, reg) is None


def test_next_eligible_waits_for_not_before_then_window(renewals, reg):
    now = ts("2026-11-12T17:30:00")
    # retry due 18:30 inside the window -> 18:30
    assert next_eligible(now, ts("2026-11-12T18:30:00"), renewals, reg) == ts("2026-11-12T18:30:00")
    # callback at 20:15 after close -> next opening, Fri 10:00
    assert next_eligible(now, ts("2026-11-12T20:15:00"), renewals, reg) == ts("2026-11-13T10:00:00")
    # nothing to wait for -> now
    assert next_eligible(now, None, renewals, reg) == now
