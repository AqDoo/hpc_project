"""Local simulator with the same recovery idea; does not require MPI."""
from __future__ import annotations

import argparse
import json
import time
from collections import deque
from pathlib import Path

from core import chunk_sum, make_tasks


def simulate(size: int, chunks: int, workers: int, inject_failure: bool, output: str) -> dict:
    started = time.perf_counter()
    pending = deque(make_tasks(size, chunks))
    completed = {}
    events = []
    failed = False
    turn = 0
    while pending:
        task = pending.popleft()
        worker = turn % workers + 1
        events.append({"event": "task_assigned", "worker": worker, "task": task["id"]})
        if inject_failure and not failed and task["id"] == 1:
            failed = True
            events.append({"event": "failure_detected", "worker": worker, "task": task["id"]})
            pending.append(task)
        else:
            completed[task["id"]] = chunk_sum(task["start"], task["end"])
            events.append({"event": "task_completed", "worker": worker, "task": task["id"]})
        turn += 1
    actual = sum(completed.values())
    result = {
        "mode": "local_simulation",
        "size": size,
        "chunks": len(completed),
        "processes": workers + 1,
        "failure_injected": inject_failure,
        "failures_detected": int(failed),
        "completed_tasks": len(completed),
        "elapsed_seconds": round(time.perf_counter() - started, 6),
        "result": str(actual),
        "expected": str(chunk_sum(0, size)),
        "verified": actual == chunk_sum(0, size),
        "events": events,
    }
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--size", type=int, default=1_000_000)
    p.add_argument("--chunks", type=int, default=20)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--no-failure", action="store_true")
    p.add_argument("--output", default="results/latest.json")
    a = p.parse_args()
    print(json.dumps(simulate(a.size, a.chunks, a.workers, not a.no_failure, a.output), ensure_ascii=False, indent=2))

