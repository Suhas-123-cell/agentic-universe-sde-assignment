"""Calling-window maths (R1).

A call may start at instant t when t is inside the campaign window *and* the
regulatory window, both evaluated in IST as half-open [start, end) intervals.
The effective window on a given day is the intersection of the two.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from .clock import IST
from .config import Campaign, Window

DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


def _hm(value: str) -> tuple[int, int]:
    h, m = value.split(":")
    return int(h), int(m)


def _bounds(day: datetime, window: Window) -> tuple[datetime, datetime] | None:
    """[start, end) of `window` on the IST calendar day of `day`, or None if the day is excluded."""
    if window.days is not None and DAYS[day.weekday()] not in window.days:
        return None
    sh, sm = _hm(window.start)
    eh, em = _hm(window.end)
    base = day.replace(hour=0, minute=0, second=0, microsecond=0)
    return base + timedelta(hours=sh, minutes=sm), base + timedelta(hours=eh, minutes=em)


def effective_bounds(day: datetime, campaign: Campaign, regulatory: Window) -> tuple[datetime, datetime] | None:
    """Intersection of the campaign and regulatory windows on that IST day."""
    cw = _bounds(day, campaign.window)
    rw = _bounds(day, regulatory)
    if cw is None or rw is None:
        return None
    start, end = max(cw[0], rw[0]), min(cw[1], rw[1])
    return (start, end) if start < end else None


def can_start(ts: float, campaign: Campaign, regulatory: Window) -> bool:
    local = datetime.fromtimestamp(ts, IST)
    bounds = effective_bounds(local, campaign, regulatory)
    return bounds is not None and bounds[0] <= local < bounds[1]


def next_open(ts: float, campaign: Campaign, regulatory: Window, horizon_days: int = 14) -> float | None:
    """Earliest instant >= ts at which a call for `campaign` may start. None if the window never opens."""
    local = datetime.fromtimestamp(ts, IST)
    for d in range(horizon_days + 1):
        bounds = effective_bounds(local + timedelta(days=d), campaign, regulatory)
        if bounds is None:
            continue
        start, end = bounds
        if d == 0:
            if local < start:
                return start.timestamp()
            if local < end:
                return ts
            continue
        return start.timestamp()
    return None


def next_eligible(now: float, not_before: float | None, campaign: Campaign, regulatory: Window) -> float | None:
    """When a lead that must wait until `not_before` (retry/callback) can next be dialled."""
    return next_open(max(now, not_before or now), campaign, regulatory)
