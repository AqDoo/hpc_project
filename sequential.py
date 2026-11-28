"""Последовательная эталонная версия вычисления суммы квадратов."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from core import chunk_sum, expected_sum


def run_sequential(size: int) -> dict:
    started = time.perf_counter()
    result = chunk_sum(0, size)
    elapsed = time.perf_counter() - started
    expected = expected_sum(size)
    return {
        "mode": "sequential",
        "size": size,
        "processes": 1,
        "elapsed_seconds": round(elapsed, 9),
        "result": str(result),
        "expected": str(expected),
        "verified": result == expected,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Последовательный эталон")
    parser.add_argument("--size", type=int, default=1_000_000)
    parser.add_argument("--output", default="results/sequential.json")
    args = parser.parse_args()
    if args.size < 1:
        raise SystemExit("--size должен быть положительным")
    result = run_sequential(args.size)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
