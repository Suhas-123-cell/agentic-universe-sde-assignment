"""End-to-end chaos run against the real mock provider.

Starts the mock (failures on by default), runs the dispatcher, kills it with
SIGKILL at random moments, restarts it each time, and when it finishes diffs
final_state.csv against /admin/leads and prints the provider's /admin/report.

    python solution/scripts/chaos_run.py --seed 11 --kills 4
"""
from __future__ import annotations

import argparse
import os
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

REPO = Path(__file__).resolve().parents[2]
PY = sys.executable


def wait_up(url: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            httpx.get(url, timeout=1.0)
            return
        except httpx.HTTPError:
            time.sleep(0.2)
    raise SystemExit(f"{url} did not come up")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--speed", type=float, default=600.0)
    ap.add_argument("--failure-scale", type=float, default=1.0)
    ap.add_argument("--kills", type=int, default=3, help="how many times to kill -9 the dispatcher")
    ap.add_argument("--min-gap", type=float, default=3.0, help="min real seconds between kills")
    ap.add_argument("--max-gap", type=float, default=25.0, help="max real seconds between kills")
    ap.add_argument("--port", type=int, default=8099)
    ap.add_argument("--out-dir", default=str(REPO / "reports" / "chaos"))
    a = ap.parse_args()

    out_dir = Path(a.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(a.seed * 1000 + a.kills)
    provider = f"http://127.0.0.1:{a.port}"
    db = out_dir / "dispatcher.db"
    final = out_dir / "final_state.csv"

    mock_log = open(out_dir / "mock.log", "w")
    mock = subprocess.Popen(
        [PY, "-m", "mock_telephony", "--seed", str(a.seed), "--speed", str(a.speed),
         "--failure-scale", str(a.failure_scale), "--port", str(a.port)],
        cwd=REPO / "assignment-b-workflow", stdout=mock_log, stderr=subprocess.STDOUT,
    )
    try:
        wait_up(provider + "/v1/clock")
        run_log = open(out_dir / "dispatcher.log", "w")
        cmd = [PY, "-m", "dispatcher", "run", "--provider", provider, "--db", str(db), "--out", str(final)]
        env = {**os.environ, "PYTHONPATH": str(REPO / "solution")}
        kills_left, first = a.kills, True
        while True:
            proc = subprocess.Popen(cmd + (["--fresh"] if first else []), cwd=REPO, env=env,
                                    stdout=run_log, stderr=subprocess.STDOUT)
            first = False
            if kills_left > 0:
                gap = rng.uniform(a.min_gap, a.max_gap)
                try:
                    proc.wait(timeout=gap)
                except subprocess.TimeoutExpired:
                    proc.send_signal(signal.SIGKILL)
                    proc.wait()
                    kills_left -= 1
                    print(f"kill -9 after {gap:.1f}s real ({a.kills - kills_left}/{a.kills})", flush=True)
                    run_log.write(f"----- KILLED (SIGKILL) after {gap:.1f}s -----\n")
                    run_log.flush()
                    time.sleep(rng.uniform(0.0, 2.0))  # the provider keeps going while we're dead
                    continue
            rc = proc.wait()
            print(f"dispatcher exited rc={rc}", flush=True)
            if rc != 0:
                return rc
            break
        result = subprocess.run([PY, "-m", "dispatcher", "compare", "--provider", provider, "--out", str(final)],
                                cwd=REPO, env=env, capture_output=True, text=True)
        (out_dir / "compare.json").write_text(result.stdout)
        print(result.stdout)
        return result.returncode
    finally:
        mock.send_signal(signal.SIGTERM)
        mock.wait(timeout=10)


if __name__ == "__main__":
    sys.exit(main())
