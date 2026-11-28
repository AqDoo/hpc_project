"""Fault-tolerant task scheduling demonstration built with MPI.

Run: mpiexec -n 5 python mpi_fault_tolerance.py --size 1000000 --chunks 20
"""
from __future__ import annotations

import argparse
import json
import os
import time
from collections import deque
from pathlib import Path

from mpi4py import MPI

from core import chunk_sum, make_tasks

READY, TASK, RESULT, FAILED, STOP = range(5)


def save_checkpoint(path: Path, completed: dict[int, int], events: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        json.dumps({"completed": completed, "events": events}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    os.replace(tmp, path)


def event(events: list[dict], kind: str, **data) -> None:
    events.append({"time": round(time.time(), 3), "event": kind, **data})


def master(args, comm, world_size: int) -> None:
    started = time.perf_counter()
    tasks = make_tasks(args.size, args.chunks)
    pending = deque(tasks)
    completed: dict[int, int] = {}
    active: dict[int, dict] = {}
    events: list[dict] = []
    failed_workers: set[int] = set()
    stopped = 0

    event(events, "experiment_started", processes=world_size, tasks=len(tasks))
    while stopped < world_size - 1:
        status = MPI.Status()
        message = comm.recv(source=MPI.ANY_SOURCE, tag=MPI.ANY_TAG, status=status)
        worker = status.Get_source()
        tag = status.Get_tag()

        if tag == READY:
            if pending:
                task = pending.popleft()
                active[worker] = task
                comm.send(task, dest=worker, tag=TASK)
                event(events, "task_assigned", worker=worker, task=task["id"])
            elif len(completed) == len(tasks):
                comm.send(None, dest=worker, tag=STOP)
                stopped += 1
            else:
                # No queued work, but other workers are still computing.
                comm.send({"wait": True}, dest=worker, tag=TASK)

        elif tag == RESULT:
            task = active.pop(worker)
            completed[task["id"]] = int(message["value"])
            event(events, "task_completed", worker=worker, task=task["id"])
            save_checkpoint(Path(args.checkpoint), completed, events)

        elif tag == FAILED:
            task = active.pop(worker)
            pending.appendleft(task)
            failed_workers.add(worker)
            event(events, "failure_detected", worker=worker, task=task["id"])
            event(events, "task_requeued", task=task["id"])

    elapsed = time.perf_counter() - started
    actual = sum(completed.values())
    expected = chunk_sum(0, args.size)
    summary = {
        "size": args.size,
        "chunks": len(tasks),
        "processes": world_size,
        "failed_workers": sorted(failed_workers),
        "completed_tasks": len(completed),
        "elapsed_seconds": round(elapsed, 6),
        "result": str(actual),
        "expected": str(expected),
        "verified": actual == expected,
        "events": events,
    }
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "events"}, ensure_ascii=False, indent=2))


def worker(args, comm, rank: int) -> None:
    failure_used = False
    while True:
        comm.send(None, dest=0, tag=READY)
        status = MPI.Status()
        task = comm.recv(source=0, tag=MPI.ANY_TAG, status=status)
        if status.Get_tag() == STOP:
            return
        if task.get("wait"):
            time.sleep(0.02)
            continue
        if (
                rank == args.fail_rank
                and (args.fail_task == -1 or task["id"] == args.fail_task)
                and not failure_used
        ):
            failure_used = True
            comm.send({"task": task["id"]}, dest=0, tag=FAILED)
            continue
        value = chunk_sum(task["start"], task["end"])
        time.sleep(args.work_delay)
        comm.send({"task": task["id"], "value": value}, dest=0, tag=RESULT)


def parse_args():
    parser = argparse.ArgumentParser(description="MPI fault-tolerance demonstration")
    parser.add_argument("--size", type=int, default=1_000_000)
    parser.add_argument("--chunks", type=int, default=20)
    parser.add_argument("--fail-rank", type=int, default=2)
    parser.add_argument("--fail-task", type=int, default=1)
    parser.add_argument("--work-delay", type=float, default=0.03)
    parser.add_argument("--checkpoint", default="results/checkpoint.json")
    parser.add_argument("--output", default="results/latest.json")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    comm = MPI.COMM_WORLD
    if comm.Get_size() < 2:
        raise SystemExit("Запустите через mpiexec минимум с 2 процессами.")
    if args.fail_rank >= comm.Get_size():
        args.fail_rank = -1
    if comm.Get_rank() == 0:
        master(args, comm, comm.Get_size())
    else:
        worker(args, comm, comm.Get_rank())


if __name__ == "__main__":
    main()

