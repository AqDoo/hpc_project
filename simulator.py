"""Локальный симулятор восстановления без зависимости от MPI."""
from __future__ import annotations
import argparse, json, time
from collections import deque
from pathlib import Path
from core import chunk_sum, expected_sum, make_tasks

def simulate(size: int, chunks: int, workers: int, inject_failure: bool, output: str) -> dict:
    if size < 1 or chunks < 1 or workers < 1:
        raise ValueError("size, chunks и workers должны быть положительными")
    started = time.perf_counter()
    pending, completed, events, failed, turn = deque(make_tasks(size, chunks)), {}, [], False, 0
    while pending:
        task = pending.popleft()
        worker = turn % workers + 1
        events.append({"event": "task_assigned", "worker": worker, "task": task["id"]})
        if inject_failure and not failed and task["id"] == 1:
            failed = True
            events.append({"event": "failure_detected", "worker": worker, "task": task["id"]})
            events.append({"event": "task_requeued", "task": task["id"]})
            pending.append(task)
        else:
            completed[task["id"]] = chunk_sum(task["start"], task["end"])
            events.append({"event": "task_completed", "worker": worker, "task": task["id"]})
        turn += 1
    actual, expected = sum(completed.values()), expected_sum(size)
    result = {"mode": "local_simulation", "size": size, "chunks": len(completed),
        "processes": workers + 1, "failure_injected": inject_failure, "failures_detected": int(failed),
        "completed_tasks": len(completed), "elapsed_seconds": round(time.perf_counter() - started, 9),
        "result": str(actual), "expected": str(expected), "verified": actual == expected, "events": events}
    path = Path(output); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Локальная проверка алгоритма восстановления")
    parser.add_argument("--size", type=int, default=1_000_000)
    parser.add_argument("--chunks", type=int, default=20)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--no-failure", action="store_true")
    parser.add_argument("--output", default="results/latest.json")
    args = parser.parse_args()
    print(json.dumps(simulate(args.size, args.chunks, args.workers, not args.no_failure, args.output), ensure_ascii=False, indent=2))
