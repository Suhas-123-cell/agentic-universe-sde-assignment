"""Simulated time. Business rules only ever read time through a Clock.

Times are passed around as float epoch seconds (UTC) so they compare and
store trivially; conversion to IST happens only inside the window maths.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30))


def parse_ts(value: str) -> float:
    """ISO-8601 with offset -> epoch seconds."""
    return datetime.fromisoformat(value).timestamp()


def fmt_ts(ts: float) -> str:
    return datetime.fromtimestamp(ts, IST).isoformat()


class Clock:
    def now(self) -> float:  # pragma: no cover - interface
        raise NotImplementedError

    def sim_seconds_to_real(self, sim_seconds: float) -> float:  # pragma: no cover - interface
        raise NotImplementedError


class ProviderClock(Clock):
    """Mirrors the provider's clock: sim_now = sim_epoch + (time.time() - real_epoch) * speed.

    Both processes run on the same machine, so computing it locally is exact and
    saves a round trip on every decision.
    """

    def __init__(self, sim_epoch: float, real_epoch: float, speed: float):
        self.sim_epoch = sim_epoch
        self.real_epoch = real_epoch
        self.speed = speed

    @classmethod
    def from_payload(cls, payload: dict) -> "ProviderClock":
        return cls(parse_ts(payload["sim_epoch"]), float(payload["real_epoch"]), float(payload["speed"]))

    def now(self) -> float:
        return self.sim_epoch + (time.time() - self.real_epoch) * self.speed

    def sim_seconds_to_real(self, sim_seconds: float) -> float:
        return sim_seconds / self.speed


class FakeClock(Clock):
    """Manually advanced clock for tests."""

    def __init__(self, start: float | str):
        self.t = parse_ts(start) if isinstance(start, str) else float(start)

    def now(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds

    def set(self, value: float | str) -> None:
        self.t = parse_ts(value) if isinstance(value, str) else float(value)

    def sim_seconds_to_real(self, sim_seconds: float) -> float:
        return 0.0
