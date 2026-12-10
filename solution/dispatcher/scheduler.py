"""Pure selection logic: given a snapshot of state and the time, decide who to dial now.

No I/O here, so every rule can be tested with a fake clock.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Iterable

from .config import Campaign, Window
from .windows import can_start, next_eligible

# R6: due callbacks before retries, retries before fresh leads.
PRIORITY = {"callback": 0, "retry": 1, "fresh": 2}


@dataclass(frozen=True)
class Candidate:
    campaign_id: str
    lead_id: str
    tenant_id: str
    phone: str
    kind: str  # fresh | retry | callback
    not_before: float | None  # sim epoch seconds; None = no wait


def sort_key(c: Candidate) -> tuple:
    return (PRIORITY[c.kind], c.not_before or 0.0, c.campaign_id, c.lead_id)


def is_due(c: Candidate, now: float, campaigns: dict[str, Campaign], regulatory: Window) -> bool:
    if c.not_before is not None and c.not_before > now:
        return False
    return can_start(now, campaigns[c.campaign_id], regulatory)


def select(
    now: float,
    pending: Iterable[Candidate],
    campaigns: dict[str, Campaign],
    regulatory: Window,
    tenant_limits: dict[str, int],
    in_flight_by_tenant: dict[str, int],
    busy_phones: set[str],
    dnd_phones: set[str],
    callback_reserve_s: float = 0.0,
) -> list[Candidate]:
    """Return the leads to dial right now, in dispatch order.

    Enforces R1 (window), R2 (tenant concurrency), R3 (one active call per phone),
    R5/R6 (not before not_before) and R8 (dnd phones) and the R6 priority order.

    `callback_reserve_s`: hold back one slot per callback that becomes due within
    this many sim seconds, so a fresh lead's 6-minute call doesn't make it late.
    """
    pending = [c for c in pending if c.phone not in dnd_phones]
    due = sorted((c for c in pending if is_due(c, now, campaigns, regulatory)), key=sort_key)

    free = {t: max(0, lim - in_flight_by_tenant.get(t, 0)) for t, lim in tenant_limits.items()}
    reserved: Counter[str] = Counter()
    if callback_reserve_s > 0:
        for c in pending:
            if c.kind != "callback" or c.phone in busy_phones:
                continue
            at = next_eligible(now, c.not_before, campaigns[c.campaign_id], regulatory)
            if at is not None and now < at <= now + callback_reserve_s:
                reserved[c.tenant_id] += 1

    picked: list[Candidate] = []
    taken_phones = set(busy_phones)
    for c in due:
        if c.phone in taken_phones or free.get(c.tenant_id, 0) <= 0:
            continue
        if c.kind != "callback" and free[c.tenant_id] <= reserved[c.tenant_id]:
            continue
        picked.append(c)
        taken_phones.add(c.phone)
        free[c.tenant_id] -= 1
    return picked
