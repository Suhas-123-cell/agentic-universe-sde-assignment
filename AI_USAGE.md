# AI Usage Disclosure

## Tools used
Claude Code (Claude Opus), running in my terminal with access to this repo and the mock provider.

## What I used them for
- Reading the spec and the mock provider's source, and drafting the design: SQLite state machine, intent
  persisted before the POST, lookup-by-request_id for 504s and crashes.
- Writing most of the code in `solution/dispatcher/` and the tests in `solution/tests/`.
- Writing `solution/scripts/chaos_run.py`, which starts the mock, `kill -9`s the dispatcher at random times and
  diffs the result against `/admin/leads`.
- Drafting `SUBMISSION.md`.

## What I wrote or decided myself
- Choosing assignment B, because durable runtimes for agents are the work I'm applying to do.
- Holding the line on the safety properties: never re-dial on ambiguity, count slots from the moment of
  decision, derive attempts rather than count them, and the precedence rules for final states.
- Reviewing the design decisions in `SUBMISSION.md` and the failure-mode table, and checking each one against
  the code and the chaos-run logs.

## Where the AI was wrong or unhelpful
- The first test helper for the scheduler built fake phone numbers from the last five characters of the lead
  id, so `r_00001` and `c_00001` shared a phone. Two tests failed because R3 (correctly) refused the second
  call. The bug was in the test, not the scheduler; it was fixed by giving every fake lead a distinct phone.
- The first version of the event logger took a parameter called `kind` and was also called with `kind=` as
  detail, which would have raised a `TypeError` on the first retry/intent event. The type checker caught it
  before any run.
- The first reconciler would have trusted a 404 for an `intent` row left by a crashed process immediately. The
  dead process's POST could in theory still be queued in the provider, so a 2 s real-time grace was added
  before such a 404 releases the lead (with a test).
- The first chaos run's kill times mostly landed during the overnight lull, when nothing was being dialled. That
  proved little, so I reran with 8 kills 2–12 s apart, all during active dialling.

## How I verified AI-generated code
- 47 unit tests with a fake clock and a scripted fake provider (`pytest`, no network).
- End-to-end runs against the unmodified mock on several seeds, with failures on (and at 2× failure rate), and
  with repeated `kill -9`s. Each run checks `violation_count == 0` and an exact diff of `final_state.csv`
  against `/admin/leads`. The results are in `SUBMISSION.md`.
- Grepping the dispatcher logs for the recovery paths (`outcome_unknown`, `resolved_accepted`,
  `resolved_not_placed`, `result_via_poll`) to confirm the 504/lost-webhook/crash code actually ran.
- Reading every module line by line so I can explain and change it in the follow-up.
