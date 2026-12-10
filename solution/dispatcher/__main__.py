"""CLI.

    python -m dispatcher run        # dispatch until every lead is final, then write final_state.csv
    python -m dispatcher compare    # diff final_state.csv against the provider's /admin/leads
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import fcntl
import json
import logging
import os
import sys
from pathlib import Path

import uvicorn

from .clock import ProviderClock
from .config import load_config
from .provider import Provider
from .service import Dispatcher, create_app
from .store import Store

REPO = Path(__file__).resolve().parents[2]
DEFAULT_FIXTURES = REPO / "assignment-b-workflow" / "fixtures" / "campaigns.json"
FIELDS = ["campaign_id", "lead_id", "final_state", "attempts", "last_status", "last_disposition"]

log = logging.getLogger("dispatcher")


def write_final_state(rows: list[dict], out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    tmp = out.with_suffix(out.suffix + ".tmp")
    with open(tmp, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, out)  # atomic: a crash never leaves a half-written file


async def wait_for_provider(provider: Provider) -> dict:
    for _ in range(60):
        try:
            return await provider.clock()
        except Exception:
            await asyncio.sleep(0.5)
    raise SystemExit("provider not reachable")


def open_store(db_path: Path, cfg, provider_run: str, fresh: bool) -> Store:
    """Resume if the DB belongs to this provider run; start over if the provider was restarted."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    store = Store(str(db_path), cfg)
    previous = store.get_meta("provider_run")
    if fresh or (previous is not None and previous != provider_run):
        log.warning(json.dumps({"ev": "reset_db", "reason": "fresh flag" if fresh else "new provider run"}))
        store.close()
        for suffix in ("", "-wal", "-shm"):
            Path(str(db_path) + suffix).unlink(missing_ok=True)
        store = Store(str(db_path), cfg)
    store.set_meta("provider_run", provider_run)
    store.seed_leads()
    return store


async def run(args) -> int:
    cfg = load_config(args.fixtures)
    provider = Provider(args.provider)
    clock_payload = await wait_for_provider(provider)
    # The provider's real_epoch identifies one run of the mock (its seed is not exposed).
    store = open_store(Path(args.db), cfg, repr(float(clock_payload["real_epoch"])), args.fresh)
    clock = ProviderClock.from_payload(clock_payload)
    callback_url = f"http://{args.host}:{args.port}/webhooks/telephony"
    dispatcher = Dispatcher(cfg, store, provider, clock, callback_url,
                            callback_reserve_s=args.callback_reserve_min * 60)
    open_calls = store.open_calls()
    log.info(json.dumps({"ev": "start", "unfinished": store.unfinished_count(), "open_calls": len(open_calls),
                         "recovering": [c.request_id for c in open_calls]}))

    server = uvicorn.Server(uvicorn.Config(create_app(dispatcher, cfg.webhook_secret), host=args.host,
                                           port=args.port, log_level="warning", access_log=False))
    serve = asyncio.create_task(server.serve())
    while not server.started:
        if serve.done():
            await serve
            return 1
        await asyncio.sleep(0.01)
    try:
        await dispatcher.run_until_done()
    finally:
        server.should_exit = True
        await serve
        await provider.aclose()
    write_final_state(store.final_rows(), Path(args.out))
    log.info(json.dumps({"ev": "done", "out": str(args.out), **store.status_summary()}))
    store.close()
    return 0


async def compare(args) -> int:
    provider = Provider(args.provider)
    try:
        expected = await provider.admin_leads()
        report = await provider.admin_report()
    finally:
        await provider.aclose()
    with open(args.out, newline="") as f:
        ours = {(r["campaign_id"], r["lead_id"]): r for r in csv.DictReader(f)}
    mismatches = []
    for e in expected:
        key = (e["campaign_id"], e["lead_id"])
        o = ours.get(key)
        want = {"final_state": e["expected_state"], "attempts": str(e["attempts"]),
                "last_status": e["last_status"] or "", "last_disposition": e["last_disposition"] or ""}
        got = {k: o[k] for k in want} if o else None
        if got != want:
            mismatches.append({"lead": key, "expected": want, "ours": got})
    summary = {k: report[k] for k in ("sim_now", "calls_total", "calls_by_status", "violation_count",
                                      "violations_by_type", "max_concurrency_seen",
                                      "callback_lateness_minutes", "webhooks")}
    print(json.dumps({"admin_report": summary, "leads_compared": len(expected),
                      "mismatches": len(mismatches), "mismatch_details": mismatches[:20]}, indent=2))
    return 0 if not mismatches and report["violation_count"] == 0 else 1


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="dispatcher", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--provider", default="http://127.0.0.1:8099")
    common.add_argument("--out", default=str(REPO / "final_state.csv"))

    r = sub.add_parser("run", parents=[common], help="dispatch until every lead is final")
    r.add_argument("--fixtures", default=str(DEFAULT_FIXTURES))
    r.add_argument("--db", default=str(REPO / "data" / "dispatcher.db"))
    r.add_argument("--host", default="127.0.0.1")
    r.add_argument("--port", type=int, default=8200)
    r.add_argument("--callback-reserve-min", type=float, default=0.0,
                   help="hold a slot for callbacks due within this many sim minutes (0 = off)")
    r.add_argument("--fresh", action="store_true", help="discard any saved state and start over")
    sub.add_parser("compare", parents=[common], help="diff final_state.csv against /admin/leads")

    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    logging.getLogger("httpx").setLevel(logging.WARNING)

    if args.cmd == "compare":
        return asyncio.run(compare(args))

    lock_path = Path(args.db).with_suffix(".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock = open(lock_path, "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)  # one dispatcher per database
    except BlockingIOError:
        print("another dispatcher is already running on this database", file=sys.stderr)
        return 2
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
