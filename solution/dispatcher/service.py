"""The running service: a dispatch loop, a reconciler, and the webhook receiver.

Everything runs on one asyncio event loop and talks to SQLite synchronously, so
each store transition is atomic with respect to the others (no await inside a
transaction). The provider is only ever called *after* the intent is committed.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import time

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from . import scheduler
from .clock import Clock, fmt_ts
from .config import Config
from .provider import Outcome, Provider, ProviderError
from .scheduler import Candidate
from .store import CallResult, OpenCall, Store

log = logging.getLogger("dispatcher")


def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()


def verify_signature(secret: str, body: bytes, signature: str | None) -> bool:
    return bool(signature) and hmac.compare_digest(sign(secret, body), signature)


class Dispatcher:
    def __init__(
        self,
        cfg: Config,
        store: Store,
        provider: Provider,
        clock: Clock,
        callback_url: str,
        *,
        tick_real_s: float = 0.05,
        poll_after_sim_s: float = 60.0,
        poll_every_sim_s: float = 120.0,
        min_poll_real_s: float = 0.2,
        callback_reserve_s: float = 0.0,
        reject_backoff_sim_s: float = 300.0,
        leftover_grace_real_s: float = 2.0,
    ):
        self.cfg = cfg
        self.store = store
        self.provider = provider
        self.clock = clock
        self.callback_url = callback_url
        self.tick_real_s = tick_real_s
        self.poll_after_sim_s = poll_after_sim_s
        self.poll_every_sim_s = poll_every_sim_s
        self.min_poll_real_s = min_poll_real_s
        self.callback_reserve_s = callback_reserve_s
        self.reject_backoff_sim_s = reject_backoff_sim_s
        # An `intent` row we didn't create in this process was left by a crashed one, whose POST might
        # still be queued inside the provider. Don't trust a 404 for it until this long after start-up.
        self.leftover_grace_real_s = leftover_grace_real_s
        self.started_real = time.monotonic()
        # request_ids whose POST is in progress in *this* process. Anything open in the DB but not
        # here is either waiting on a result or left over from a crash, and is safe to look up.
        self.posting: set[str] = set()
        self._last_poll: dict[str, float] = {}
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ dispatch
    def pick(self, now: float) -> list[Candidate]:
        return scheduler.select(
            now,
            self.store.pending_candidates(),
            self.cfg.campaigns,
            self.cfg.regulatory_window,
            self.cfg.tenant_limits,
            self.store.in_flight_by_tenant(),
            self.store.busy_phones(),
            self.store.dnd_phones(),
            self.callback_reserve_s,
        )

    async def dispatch_once(self) -> list[asyncio.Task]:
        """Pick leads, persist an intent for each, then fire the POSTs concurrently."""
        now = self.clock.now()
        started = []
        for c in self.pick(now):
            request_id = self.store.create_intent(c, now)
            if request_id is None:
                continue
            self.posting.add(request_id)
            log.info(json.dumps({"ev": "dial", "sim": fmt_ts(now), "campaign": c.campaign_id, "lead": c.lead_id,
                                 "kind": c.kind, "request_id": request_id}))
            started.append(self._spawn(self._post(request_id, c)))
        return started

    async def _post(self, request_id: str, c: Candidate) -> None:
        try:
            res = await self.provider.place_call(request_id, c.campaign_id, c.lead_id, c.phone, self.callback_url)
            now = self.clock.now()
            if res.outcome is Outcome.ACCEPTED:
                self.store.mark_accepted(request_id, res.call_sid, now)
            elif res.outcome is Outcome.NOT_PLACED:
                self.store.mark_not_placed(request_id, now, res.detail)
            elif res.outcome is Outcome.UNKNOWN:
                self.store.mark_unknown(request_id, now, res.detail)
                log.warning(json.dumps({"ev": "outcome_unknown", "request_id": request_id, "detail": res.detail}))
            else:
                log.error(json.dumps({"ev": "rejected", "request_id": request_id, "detail": res.detail}))
                self.store.mark_rejected(request_id, now, res.detail, self.reject_backoff_sim_s)
        finally:
            self.posting.discard(request_id)

    # ------------------------------------------------------------------ reconcile
    def _due_for_lookup(self, call: OpenCall, now: float, real_now: float) -> bool:
        if call.request_id in self.posting:
            return False  # our own POST is still in flight; a 404 now would be a lie
        last = self._last_poll.get(call.request_id)
        if call.state == "accepted":
            if now - call.created_at < self.poll_after_sim_s:
                return False  # give the webhook a chance first
            min_gap = max(self.min_poll_real_s, self.clock.sim_seconds_to_real(self.poll_every_sim_s))
        else:  # intent left over from a crash, or unknown after a 504/timeout: resolve quickly
            min_gap = self.min_poll_real_s
        return last is None or real_now - last >= min_gap

    async def reconcile_once(self) -> None:
        """Resolve ambiguous calls and recover results whose webhook never came."""
        now, real_now = self.clock.now(), time.monotonic()
        for call in self.store.open_calls():
            if not self._due_for_lookup(call, now, real_now):
                continue
            self._last_poll[call.request_id] = real_now
            try:
                found = await self.provider.lookup(call.request_id)
            except ProviderError as exc:
                log.warning(json.dumps({"ev": "lookup_failed", "request_id": call.request_id, "error": str(exc)}))
                continue
            self.apply_lookup(call, found.found, found.body)

    def apply_lookup(self, call: OpenCall, found: bool, body: dict | None) -> None:
        now = self.clock.now()
        if call.request_id in self.posting:
            return  # a POST for this request started while we were awaiting; let it decide
        if not found:
            if call.state == "intent" and time.monotonic() - self.started_real < self.leftover_grace_real_s:
                return  # crash leftover: keep holding the slot, ask again shortly
            if call.state == "accepted":
                # Should be impossible: the provider told us it accepted this request.
                log.error(json.dumps({"ev": "accepted_call_missing", "request_id": call.request_id}))
                return
            self.store.mark_not_placed(call.request_id, now, f"lookup 404 after {call.state}")
            log.info(json.dumps({"ev": "resolved_not_placed", "request_id": call.request_id}))
            return
        body = body or {}
        if call.state != "accepted":
            self.store.mark_accepted(call.request_id, body.get("call_sid"), now)
            log.info(json.dumps({"ev": "resolved_accepted", "request_id": call.request_id}))
        if body.get("state") == "ended" and body.get("result"):
            if self.store.apply_result(CallResult.from_payload(body["result"]), now):
                log.info(json.dumps({"ev": "result_via_poll", "request_id": call.request_id}))
            self._last_poll.pop(call.request_id, None)

    # ------------------------------------------------------------------ results
    def handle_result(self, payload: dict) -> bool:
        applied = self.store.apply_result(CallResult.from_payload(payload), self.clock.now())
        if applied:
            log.info(json.dumps({"ev": "result", "request_id": payload.get("request_id"),
                                 "status": payload.get("status"), "disposition": payload.get("disposition")}))
        return applied

    # ------------------------------------------------------------------ loops
    def done(self) -> bool:
        return self.store.unfinished_count() == 0 and not self.store.open_calls()

    async def run_until_done(self) -> None:
        reconciler = self._spawn(self._loop(self.reconcile_once, self.min_poll_real_s / 2))
        try:
            while not self.done():
                await self.dispatch_once()
                await asyncio.sleep(self.tick_real_s)
        finally:
            reconciler.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _loop(self, fn, every_s: float) -> None:
        while True:
            try:
                await fn()
            except Exception:  # keep the loop alive; the next pass retries
                log.exception("loop iteration failed")
            await asyncio.sleep(every_s)

    def _spawn(self, coro) -> asyncio.Task:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task


def create_app(dispatcher: Dispatcher, secret: str) -> FastAPI:
    app = FastAPI(title="Campaign dispatcher")

    @app.post("/webhooks/telephony")
    async def webhook(request: Request):
        raw = await request.body()
        if not verify_signature(secret, raw, request.headers.get("X-AU-Signature")):
            log.warning(json.dumps({"ev": "webhook_bad_signature"}))
            return JSONResponse({"error": "bad_signature"}, status_code=401)
        try:
            payload = json.loads(raw)
            applied = dispatcher.handle_result(payload)
        except (ValueError, KeyError, TypeError) as exc:
            return JSONResponse({"error": "bad_payload", "detail": str(exc)}, status_code=400)
        # 2xx for duplicates too: the provider must stop redelivering.
        return {"ok": True, "applied": applied}

    @app.get("/status")
    async def status():
        return {"sim_now": fmt_ts(dispatcher.clock.now()), **dispatcher.store.status_summary(),
                "posting": len(dispatcher.posting)}

    return app
