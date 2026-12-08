"""Run the full harness and print a pass/fail summary.

    python -m harness                  # 100,000 uploads, load at 50 reads/s, app1 killed mid-run
    python -m harness --no-chaos --events 20000

Needs the stack on the shared test clock:  CLOCK_MODE=test docker compose up -d --build --wait
"""
import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

from .check import Result, check
from .common import http
from .generate import generate
from .replay import replay
from .run import run

OUT = Path(__file__).parent / "out"


def main() -> int:
    p = argparse.ArgumentParser(prog="python -m harness")
    p.add_argument("--events", type=int, default=100_000)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--no-chaos", action="store_true", help="do not kill a replica mid-run")
    p.add_argument("--no-load", action="store_true", help="do not query totals at 50/s during the run")
    args = p.parse_args()

    if http.get("/health").json().get("clock") != "test":
        print("Start the stack with CLOCK_MODE=test first.", file=sys.stderr)
        return 2

    run_id = datetime.now().strftime("%m%d%H%M%S")
    t0 = time.monotonic()
    sc = generate(run_id, seed=args.seed, total=args.events)
    print(f"run {run_id}: {len(sc.uploads)} uploads, {len(sc.stores)} stores, {len(sc.outages)} outages, "
          f"{len(sc.cards)} gift cards")
    log = run(sc, chaos=not args.no_chaos, load=not args.no_load)
    print(f"timeline done in {time.monotonic() - t0:.0f} s ({log.last_tick + 1} hourly ticks); "
          + "; ".join(log.chaos))

    results = check(sc, log)
    results.insert(0, replay(sc))
    if log.load:
        lo = log.load
        results.append(Result(f"totals queried at {lo['target_per_s']}/s during ingest, never half a batch",
                              lo["partial_batches_seen"] == 0 and lo["achieved_per_s"] >= 0.98 * lo["target_per_s"],
                              f"{lo['reads']} reads in {lo['seconds']} s = {lo['achieved_per_s']}/s achieved; "
                              f"p50 {lo['p50_ms']} ms, p95 {lo['p95_ms']} ms, max {lo['max_ms']} ms; "
                              f"{lo['probe_batches']} probe batches; partial seen: {lo['partial_batches_seen']}; "
                              f"read errors: {lo['read_errors']}"))

    width = max(len(r.name) for r in results)
    lines = [f"{'PASS' if r.ok else 'FAIL'}  {r.name.ljust(width)}  {r.detail}" for r in results]
    passed = all(r.ok for r in results)
    lines.append(f"\n{'ALL INVARIANTS HOLD' if passed else 'INVARIANT BROKEN'}: "
                 f"{sum(r.ok for r in results)}/{len(results)} passed in {time.monotonic() - t0:.0f} s")
    print("\n".join(lines))
    OUT.mkdir(exist_ok=True)
    (OUT / f"report-{run_id}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (OUT / f"report-{run_id}.json").write_text(json.dumps([r.__dict__ for r in results], indent=2), encoding="utf-8")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
