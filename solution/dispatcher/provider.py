"""Thin client for the telephony provider that classifies every outcome.

The important part is the classification, not the HTTP:
  ACCEPTED    201/200            the call exists (200 = replay of the same request_id)
  NOT_PLACED  503                definitely not placed, safe to try again later
  UNKNOWN     504, timeouts,     may or may not have been placed: never re-dial blindly,
              connection errors, resolve with a lookup by request_id first
              other 5xx
  REJECTED    4xx                a rule was broken (already counted as a violation)
"""
from __future__ import annotations

import enum
from dataclasses import dataclass

import httpx


class Outcome(enum.Enum):
    ACCEPTED = "accepted"
    NOT_PLACED = "not_placed"
    UNKNOWN = "unknown"
    REJECTED = "rejected"


@dataclass(frozen=True)
class PlaceResult:
    outcome: Outcome
    call_sid: str | None = None
    body: dict | None = None
    detail: str = ""


@dataclass(frozen=True)
class Lookup:
    found: bool
    body: dict | None = None  # the provider's public call view when found


class ProviderError(Exception):
    """Lookup failed in a way that tells us nothing (network, 5xx). Try again later."""


def classify(status_code: int, body: dict | None) -> PlaceResult:
    if status_code in (200, 201):
        return PlaceResult(Outcome.ACCEPTED, call_sid=(body or {}).get("call_sid"), body=body)
    if status_code == 503:
        return PlaceResult(Outcome.NOT_PLACED, detail="503")
    if status_code >= 500:
        return PlaceResult(Outcome.UNKNOWN, detail=str(status_code))
    return PlaceResult(Outcome.REJECTED, body=body, detail=f"{status_code} {body}")


class Provider:
    def __init__(self, base_url: str, timeout_s: float = 10.0, client: httpx.AsyncClient | None = None):
        self.base_url = base_url.rstrip("/")
        self.client = client or httpx.AsyncClient(base_url=self.base_url, timeout=timeout_s)

    async def aclose(self) -> None:
        await self.client.aclose()

    async def clock(self) -> dict:
        r = await self.client.get("/v1/clock")
        r.raise_for_status()
        return r.json()

    async def place_call(self, request_id: str, campaign_id: str, lead_id: str, phone: str,
                         callback_url: str) -> PlaceResult:
        payload = {"request_id": request_id, "campaign_id": campaign_id, "lead_id": lead_id,
                   "phone": phone, "callback_url": callback_url}
        try:
            r = await self.client.post("/v1/calls", json=payload)
        except httpx.HTTPError as exc:  # timeout or connection drop after sending: outcome unknown
            return PlaceResult(Outcome.UNKNOWN, detail=f"{type(exc).__name__}")
        try:
            body = r.json()
        except ValueError:
            body = None
        return classify(r.status_code, body)

    async def lookup(self, request_id: str) -> Lookup:
        try:
            r = await self.client.get("/v1/calls", params={"request_id": request_id})
        except httpx.HTTPError as exc:
            raise ProviderError(type(exc).__name__) from exc
        if r.status_code == 404:
            return Lookup(found=False)
        if r.status_code != 200:
            raise ProviderError(f"lookup {r.status_code}")
        return Lookup(found=True, body=r.json())

    async def admin_report(self) -> dict:
        r = await self.client.get("/admin/report")
        r.raise_for_status()
        return r.json()

    async def admin_leads(self) -> list[dict]:
        r = await self.client.get("/admin/leads")
        r.raise_for_status()
        return r.json()
