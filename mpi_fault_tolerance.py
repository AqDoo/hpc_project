"""MPI master-worker с логическим отказом и повторной постановкой задачи."""
from __future__ import annotations
import argparse, json, os, time
from collections import deque
from pathlib import Path
from mpi4py import MPI
from core import chunk_sum, expected_sum, make_tasks

READY, TASK, RESULT, FAILED, STOP = range(5)

def save_checkpoint(path: Path, completed: dict[int, int], events: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps({"completed": completed, "events": events}, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)

def event(events: list[dict], kind: str, **data) -> None:
    events.append({"time": round(time.time(), 3), "event": kind, **data})

def master(args, comm, world_size: int) -> None:
    started = time.perf_counter()
    tasks = make_tasks(args.size, args.chunks)
    pending, completed, active = deque(tasks), {}, {}
    events, failed_workers, checkpoint_writes, stopped = [], set(), 0, 0
    event(events, "experiment_started", processes=world_size, tasks=len(tasks))
    while stopped < world_size - 1:
        status = MPI.Status()
        message = comm.recv(source=MPI.ANY_SOURCE, tag=MPI.ANY_TAG, status=status)
        worker, tag = status.Get_source(), status.Get_tag()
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
                comm.send({"wait": True}, dest=worker, tag=TASK)
        elif tag == RESULT:
            task = active.pop(worker)
            completed[task["id"]] = int(message["value"])
            event(events, "task_completed", worker=worker, task=task["id"])
            if len(completed) % args.checkpoint_interval == 0 or len(completed) == len(tasks):
                save_checkpoint(Path(args.checkpoint), completed, events)
                checkpoint_writes += 1
        elif tag == FAILED:
            task = active.pop(worker)
            pending.appendleft(task)
            failed_workers.add(worker)
            event(events, "failure_detected", worker=worker, task=task["id"])
            event(events, "task_requeued", task=task["id"])
    actual, expected = sum(completed.values()), expected_sum(args.size)
    summary = {"mode": "mpi_dynamic", "size": args.size, "chunks": len(tasks), "processes": world_size,
        "workers": world_size - 1, "checkpoint_interval": args.checkpoint_interval,
        "checkpoint_writes": checkpoint_writes, "failed_workers": sorted(failed_workers),
        "completed_tasks": len(completed), "elapsed_seconds": round(time.perf_counter() - started, 9),
        "result": str(actual), "expected": str(expected), "verified": actual == expected, "events": events}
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
        if status.Get_tag() == STOP: return
        if task.get("wait"):
            time.sleep(0.002); continue
        if rank == args.fail_rank and (args.fail_task == -1 or task["id"] == args.fail_task) and not failure_used:
            failure_used = True
            comm.send({"task": task["id"]}, dest=0, tag=FAILED)
            continue
        value = chunk_sum(task["start"], task["end"])
        if args.work_delay: time.sleep(args.work_delay)
        comm.send({"task": task["id"], "value": value}, dest=0, tag=RESULT)

def parse_args():
    parser = argparse.ArgumentParser(description="MPI fault-tolerance demonstration")
    parser.add_argument("--size", type=int, default=1_000_000)
    parser.add_argument("--chunks", type=int, default=20)
    parser.add_argument("--fail-rank", type=int, default=2)
    parser.add_argument("--fail-task", type=int, default=-1)
    parser.add_argument("--work-delay", type=float, default=0.0)
    parser.add_argument("--checkpoint-interval", type=int, default=1)
    parser.add_argument("--checkpoint", default="results/checkpoint.json")
    parser.add_argument("--output", default="results/latest.json")
    return parser.parse_args()

def main() -> None:
    args = parse_args()
    if args.size < 1 or args.chunks < 1 or args.checkpoint_interval < 1:
        raise SystemExit("size, chunks и checkpoint-interval должны быть положительными")
    comm = MPI.COMM_WORLD
    if comm.Get_size() < 2: raise SystemExit("Запустите через mpiexec минимум с 2 процессами.")
    if args.fail_rank >= comm.Get_size() or args.fail_rank == 0: args.fail_rank = -1
    master(args, comm, comm.Get_size()) if comm.Get_rank() == 0 else worker(args, comm, comm.Get_rank())

if __name__ == "__main__":
    main()
