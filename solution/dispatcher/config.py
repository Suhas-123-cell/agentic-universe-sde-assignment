"""Loads campaigns.json and the lead CSVs into plain dataclasses."""
from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from pathlib import Path

TERMINAL_DISPOSITIONS = frozenset({"interested", "not_interested", "wrong_number", "dnd"})


@dataclass(frozen=True)
class Window:
    start: str  # "HH:MM", IST
    end: str  # "HH:MM", IST, exclusive
    days: tuple[str, ...] | None  # None = every day


@dataclass(frozen=True)
class Campaign:
    campaign_id: str
    tenant_id: str
    window: Window
    max_attempts: int


@dataclass(frozen=True)
class Lead:
    campaign_id: str
    lead_id: str
    tenant_id: str
    phone: str


@dataclass(frozen=True)
class Config:
    regulatory_window: Window
    retry_minutes: dict[str, int]  # call status -> minutes to wait after ended_at
    webhook_secret: str
    tenant_limits: dict[str, int]
    campaigns: dict[str, Campaign]
    leads: tuple[Lead, ...]


def load_config(campaigns_json: str | Path) -> Config:
    path = Path(campaigns_json)
    raw = json.loads(path.read_text())
    reg = raw["regulatory_window"]
    retry = raw["retry_policy"]
    campaigns: dict[str, Campaign] = {}
    leads: list[Lead] = []
    for c in raw["campaigns"]:
        w = c["window"]
        camp = Campaign(
            campaign_id=c["campaign_id"],
            tenant_id=c["tenant_id"],
            window=Window(w["start"], w["end"], tuple(w["days"])),
            max_attempts=int(c["max_attempts"]),
        )
        campaigns[camp.campaign_id] = camp
        with open(path.parent / c["leads_file"], newline="") as f:
            for row in csv.DictReader(f):
                leads.append(Lead(camp.campaign_id, row["lead_id"].strip(), camp.tenant_id, row["phone"].strip()))
    return Config(
        regulatory_window=Window(reg["start"], reg["end"], None),
        retry_minutes={
            "no_answer": int(retry["no_answer_minutes"]),
            "busy": int(retry["busy_minutes"]),
            "failed": int(retry["failed_minutes"]),
        },
        webhook_secret=raw["webhook_secret"],
        tenant_limits={t["tenant_id"]: int(t["max_concurrent_calls"]) for t in raw["tenants"]},
        campaigns=campaigns,
        leads=tuple(leads),
    )
