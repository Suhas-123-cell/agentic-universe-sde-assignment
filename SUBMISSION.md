# Submission

## Candidate
- **Name:** Suhas Choudary Maddali
- **Assignment chosen:** B (Workflow): Durable Campaign Dispatcher
- **Time spent (honest estimate):** ~3h, working with Claude Code (see `AI_USAGE.md`)

## How to run
```bash
# setup (Python 3.11+)
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# terminal 1: the mock provider
cd assignment-b-workflow && python -m mock_telephony

# terminal 2: the dispatcher (webhooks on :8200, state in data/dispatcher.db)
cd solution && python -m dispatcher run          # exits 0 when every lead is final, writes ../final_state.csv
python -m dispatcher compare                     # diffs final_state.csv vs /admin/leads + prints /admin/report

# kill -9 it whenever you like and run the same command again: it resumes from data/dispatcher.db.
# If the mock is restarted, the dispatcher notices (new provider run) and starts fresh; --fresh forces that.

# tests (from the repo root, no mock needed)
pytest

# end-to-end chaos: starts the mock (failures on), kill -9s the dispatcher N times, diffs the result
python solution/scripts/chaos_run.py --seed 23 --kills 8 --min-gap 2 --max-gap 12
```

## Design

**One process, three cooperating loops, one SQLite database as the source of truth.**

```
             ┌──────────────── dispatcher process (asyncio) ────────────────┐
  fixtures ─►│ dispatch loop ── select() ── create_intent ──► POST /v1/calls │──► provider
             │ reconciler   ── GET /v1/calls?request_id= (unknown / lost)    │◄── (lookups)
             │ webhook app  ── verify HMAC ── apply_result                   │◄── webhooks
             └────────────────────────── SQLite (WAL) ───────────────────────┘
```

- `scheduler.select()` is a pure function: given the time and a snapshot (pending leads, in-flight calls per
  tenant, busy phones, DND phones) it returns who to dial now. All rules R1–R3, R5, R6, R8 live there and are
  unit-tested with a fake clock.
- `store.py` owns every state transition. Each one is a single short SQLite transaction with **no network I/O
  inside it**, and everything runs on one event loop, so transitions never interleave.
- `service.py` runs the loops: dispatch (every 50 ms real), reconcile (every ~100 ms real), plus the FastAPI
  webhook receiver and a `/status` endpoint.
- Time is the provider's simulated clock, computed locally from `/v1/clock` (`sim_epoch + (now - real_epoch) *
  speed`). Business logic only reads time through a `Clock`, which is what makes the fake-clock tests possible.

### Lead state machine

```mermaid
stateDiagram-v2
    [*] --> pending: seeded (kind=fresh)
    pending --> in_flight: create_intent (call row 'intent' committed BEFORE the POST)
    in_flight --> pending: 503, or 504/crash + lookup 404 (not placed: same priority & timing)
    in_flight --> pending: ended no_answer/busy (retry, +60m) / failed (retry, +15m)
    in_flight --> pending: ended callback_requested (kind=callback, not_before=callback_at)
    in_flight --> completed: ended with interested / not_interested / wrong_number / dnd
    in_flight --> exhausted: ended non-terminal and accepted attempts == max_attempts
    in_flight --> dnd_blocked: ended non-terminal and the phone is on the DND list
    pending --> dnd_blocked: another lead with the same phone got dnd
    completed --> [*]
    exhausted --> [*]
    dnd_blocked --> [*]
```

Each dial is a row in `calls`: `intent → accepted → ended`, with side exits `unknown` (504/timeout, resolved
by lookup), `not_placed` (503, or lookup 404) and `rejected` (a 4xx rule violation, which should never happen).

### How at-most-once dialling is guaranteed

1. **Decide, persist, then dial.** `create_intent` atomically flips the lead `pending → in_flight` and inserts
   a call row with a fresh `request_id`. Only after that commit do we POST. If we die before the POST, the row
   is still there; if we die after it, the row is still there.
2. **The open call row holds the slot.** Tenant concurrency (R2) and the busy-phone set (R3) are counted from
   call rows in `intent | unknown | accepted`, i.e. from the moment we *decide*, until we *know* the call ended.
   We release a slot later than the provider does, never earlier. Two partial unique indexes
   (`one_open_call_per_lead`, `one_open_call_per_phone`) make the database itself refuse a second open call.
3. **Ambiguity is never resolved by redialling.** A 504, a timeout, or a crash mid-POST leaves the row
   `intent`/`unknown`. The reconciler asks the provider `GET /v1/calls?request_id=…`: found → it was an
   attempt (accepted, and its result is applied if it has ended); 404 → it was never placed, so the lead goes
   back to `pending` with its priority intact and a *new* request_id is used next time.
4. **Never look up a request that is still being POSTed.** The process keeps an in-memory `posting` set; the
   reconciler skips those rows, because a 404 at that moment would be a lie. After a crash the set is empty, so
   every leftover `intent` is looked up.
5. **Results are idempotent.** Webhooks and polls both go through `apply_result`, keyed by `request_id`. An
   already-`ended` call is a no-op (duplicates), a result for an `intent` row works (webhook before the 201),
   and attempts are *derived* (`COUNT(*) WHERE accepted=1`), never incremented, so a replay can't inflate R4.
6. **Lost webhooks** are recovered by polling any call that has been `accepted` for more than 1 sim minute,
   at most every 2 sim minutes.

## Decisions & assumptions

| Decision | Why | Alternative considered |
|---|---|---|
| DB-backed state machine (SQLite, WAL) instead of Temporal | 200 leads, one box, and the hard part is reasoning about the intent/POST boundary. SQLite makes that boundary explicit and is easy to explain; WAL + `synchronous=NORMAL` survives process crashes (our threat model). | Temporal: durable timers and retries for free, but one more server to run and the at-most-once question moves into activity idempotency anyway. |
| Single process, single event loop, sync SQLite | No locks needed: every transition runs to completion between awaits. The data is tiny. A file lock (`flock`) stops a second dispatcher on the same DB. | Multiple workers with `BEGIN IMMEDIATE` row claims. Not needed at this scale. |
| `request_id = campaign:lead:<random>`, new per decision, reused for retries of the same POST | Readable in logs; a fresh id per decision means a 404'd intent can never be "revived" by a later POST at a different time. | Deterministic `campaign:lead:attempt_n`. Rejected because after a not-placed attempt the same id would be reused at a later time, and a late duplicate of the first POST could then be accepted in the wrong window. |
| On 504 we look up by request_id; we never re-POST the same request_id | Re-POSTing would place the call *now* if the first never landed, bypassing our window/priority checks at a time we didn't choose. A lookup only observes. | Re-POST with same id (safe for duplicates, but not for timing). |
| 503 = not an attempt, lead immediately back to `pending` with the same priority | README: 503 means not placed and doesn't count. | Exponential backoff. 503s are 5% and independent, so the next 50 ms tick is fine. |
| Slots are held from intent until we *learn* the result | Conservative: we can never exceed R2/R3 because of a late or lost webhook. Cost: a lost webhook keeps a slot busy for ≤ ~2 sim minutes until the poll catches it. | Releasing on the provider's `ended_at` estimate: no way to know it without the result. |
| Window check uses the local sim clock with no extra margin | Our decision always happens *before* the provider receives the request, so any skew is in the safe direction for "not before" rules; at window close the provider allows 120 s. | A safety margin before close. It would only lose calls. |
| A `callback_requested` on the last allowed attempt → `exhausted` | R4 caps attempts; the provider's `/admin/leads` agrees. | Keep it open, which would mean dialling a 4th time. |
| A provider-restart detector (`real_epoch` stored in `meta`) wipes the DB | Graders start a fresh mock with a new seed; stale state from a previous run would be wrong. A `kill -9` of the *dispatcher* keeps the same epoch, so it resumes. | Require a manual `--fresh`. Easy to forget. |
| Completed call with no disposition → treated like `no_answer` (+60 min) | Not specified, never produced by the mock; this keeps the lead alive rather than stuck. | Mark completed. Would lose the lead. |
| 4xx rejection → log as error, back off 5 sim minutes | It means our rules are wrong; retrying immediately would just add violations. | Crash. Harder to finish the run. |
| Exit when every lead is final and no call is open, then write `final_state.csv` atomically (tmp + rename) | The contract is "runs until every lead reaches a final state". | Keep serving. |

## Failure modes considered

| What goes wrong | What happens |
|---|---|
| `kill -9` before the intent commit | Nothing was decided; the lead is still `pending`. |
| `kill -9` after the intent, before/while POSTing | Restart finds an open `intent` row → lookup → `accepted` (it's an attempt) or 404 → `pending`. Its slot stays held until resolved. |
| `kill -9` after the 201 but before we save it | Same as above: the lookup finds it. |
| Webhooks while we're down | The provider retries 3× over ~7 s real, then gives up; the reconciler polls every open call on restart. |
| 503 | Not placed; the lead returns to `pending`, and a new request_id is used next tick. |
| 504 (placed or not) / client timeout / connection reset | `unknown`; slot held; lookup decides. |
| Duplicate webhook | `apply_result` no-op, still answers 200 so the provider stops. |
| Webhook before the 201 is read | The intent row exists (committed before the POST), so the result applies; the late 201 just records the `call_sid`. |
| Lost webhook | Polled after 1 sim minute, then every 2 sim minutes. |
| Forged or corrupted webhook | HMAC-SHA256 checked with `compare_digest` → 401. Bad JSON → 400. |
| Two dispatchers on the same DB | `flock` refuses the second one. |
| Same phone in two campaigns | Busy-phone set + unique index; DND propagates by phone. |
| Mock restarted with a new seed | Detected by `real_epoch`; state reset. |

**Restart race (mitigated):** a dying process's POST could in theory still be queued inside the provider
when the restarted process looks it up and gets a 404. For `intent` rows left by a previous process, a 404 is
only trusted 2 s (real) after start-up; until then the slot stays held. If a call is still accepted later, the
webhook is recorded anyway, and `late_accept` keeps the attempt count right.

**Known gaps (not handled):**
- Machine sleep / NTP jumps would skew the locally computed sim clock (we only fetch `/v1/clock` at start).
- Horizontal scale is not implemented (the `flock` makes it single-writer by design).
- OS/power-loss durability: `synchronous=NORMAL` can lose the last transactions on power loss (but not on a
  process crash). `FULL` would fix that at some throughput cost.

## Testing

`pytest` (47 tests, ~0.2 s, no network):
- **Window maths** (`test_windows.py`): half-open boundaries, excluded days, regulatory clipping, UTC input,
  `next_open` across nights and weekends, `next_eligible` for retries and after-hours callbacks.
- **Scheduling** (`test_scheduler.py`): callback > retry > fresh, earliest-due first, tenant limit shared
  across campaigns, tenants independent, one call per phone across campaigns, not-before times, window
  closed, DND phones, callback slot reservation.
- **State machine** (`test_store.py`): retry delays per status, callbacks, terminal, exhausted vs completed
  precedence, DND propagation and precedence, duplicate results, webhook-before-201, not-placed keeps
  priority, late accept, final row selection.
- **Service** (`test_service.py`, fake provider): 503 not counted + new request_id, 504 → lookup found / 404,
  crash between intent and POST, crash-leftover 404 grace, no lookup while a POST is in flight, lost webhook via poll, 4xx backoff,
  HMAC 401, duplicate webhook 200, bad JSON 400.

**End-to-end** with `solution/scripts/chaos_run.py` against the real mock (results below).

Not tested: two dispatcher processes, Postgres, and power-loss durability.

## Results

Full runs against the unmodified mock, `final_state.csv` diffed against `/admin/leads` with `python -m
dispatcher compare`:

| Seed | Failure scale | `kill -9`s | Calls | Violations | Mismatches | Max concurrency (acme/zen) | Webhooks lost / duplicated | Callback lateness p50 / p90 / max (min) | Finished (sim) |
|---|---|---|---|---|---|---|---|---|---|
| 7 | 1× | 0 | 407 | **0** | **0/200** | 4/4, 3/3 | 12 / 45 | 0.4 / 1.0 / 3.7 | Fri 13 Nov 16:21 |
| 11 | 1× | 4 | 410 | **0** | **0/200** | 4/4, 3/3 | 14 / 39 | 0.4 / 1.6 / 6.2 | Fri 13 Nov 15:57 |
| 23 | 1× | 8 | 422 | **0** | **0/200** | 4/4, 3/3 | 13 / 48 | 0.4 / 6.8 / 21.5 | Fri 13 Nov 17:27 |
| 99 | 2× | 6 | 420 | **0** | **0/200** | 4/4, 3/3 | 34 / 77 | 0.5 / 11.7 / 31.3 | Fri 13 Nov 16:29 |

Across these runs the recovery paths fired 116× (`outcome_unknown` after a 504 or timeout), 93× (resolved as
placed by lookup), 44× (resolved as not placed) and 120× (result recovered by polling).

What surprised me / what the numbers say:
- Callback lateness is near zero on a clean run and only grows with downtime: while the dispatcher is dead
  (each restart costs ~1–3 s real, i.e. ~10–30 sim minutes at 600×), due callbacks wait. p90/max rise with the number
  of kills, not with failures alone.
- Roughly two thirds of 504s were "placed, response lost" (the mock injects 4% of those vs 2% genuinely
  unplaced). Treating a 504 as "not placed" and redialling would have meant ~15 double attempts per run, each
  a concurrency/same-phone violation or a wrong attempt count.
- About 7% of results (120 of ~1,660 calls) were recovered by polling. That covers lost webhooks, webhooks
  that hit a dead dispatcher, and some where the poll simply beat the webhook. It's harmless because both paths
  are idempotent.
- Every run finishes on Friday afternoon (sim). Thursday's evening window is short and Zen closes at 18:00, so
  most of the work happens on Friday.

Example `/admin/report` (seed 23, failures on, 8× `kill -9`):

```json
{
  "calls_total": 422,
  "calls_by_status": {
    "completed": 233,
    "failed": 28,
    "no_answer": 113,
    "busy": 48
  },
  "violation_count": 0,
  "violations_by_type": {},
  "max_concurrency_seen": {
    "acme_insurance": 4,
    "zen_retail": 3
  },
  "callback_lateness_minutes": {
    "count": 80,
    "p50": 0.4,
    "p90": 6.8,
    "max": 21.5
  },
  "webhooks": {
    "delivered": 457,
    "lost": 13,
    "duplicates": 48,
    "connect_errors": 22
  }
}
```

## If I had another day
1. Callback lateness: reserve slots ahead of due callbacks (`--callback-reserve-min`, implemented and
   unit-tested but off by default because it trades throughput) and measure the trade-off across seeds.
2. Horizontal scale: move to Postgres, claim leads with `SELECT … FOR UPDATE SKIP LOCKED`, and enforce
   tenant concurrency with a per-tenant slot table instead of in-process counting.
3. Refresh the clock from `/v1/clock` periodically and alert on drift.
4. Metrics (dial rate, 5xx rate, lookup outcomes, slot utilisation) instead of only JSON logs.
5. At 1M leads/day across 50 tenants: partition by tenant, one scheduler shard per group of tenants, an
   outbox table for POSTs, webhook ingestion through a queue, and per-tenant fairness (weighted round-robin)
   so one big tenant can't starve the others.
