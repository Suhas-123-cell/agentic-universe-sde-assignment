from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest

from dispatcher.clock import FakeClock, parse_ts
from dispatcher.config import Config, Lead, load_config
from dispatcher.store import CallResult, Store

FIXTURES = Path(__file__).resolve().parents[2] / "assignment-b-workflow" / "fixtures" / "campaigns.json"

# Thu 12 Nov 2026 is the provider's sim start.
THU_1730 = "2026-11-12T17:30:00+05:30"


@pytest.fixture(scope="session")
def real_cfg() -> Config:
    return load_config(FIXTURES)


def cfg_with_leads(cfg: Config, *leads: Lead) -> Config:
    return dataclasses.replace(cfg, leads=tuple(leads))


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(THU_1730)


@pytest.fixture
def make_store(tmp_path):
    stores = []

    def _make(cfg: Config) -> Store:
        s = Store(str(tmp_path / f"t{len(stores)}.db"), cfg)
        s.seed_leads()
        stores.append(s)
        return s

    yield _make
    for s in stores:
        s.close()


def result(request_id: str, status: str, ended_at: str, disposition: str | None = None,
           callback_at: str | None = None) -> CallResult:
    return CallResult(request_id=request_id, call_sid="CA" + request_id[-6:], status=status,
                      disposition=disposition, callback_at=parse_ts(callback_at) if callback_at else None,
                      ended_at=parse_ts(ended_at))
