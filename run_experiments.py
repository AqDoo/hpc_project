import json
import subprocess
import sys
from pathlib import Path

import matplotlib.pyplot as plt


def run(extra, filename):
    cmd = [sys.executable, "simulator.py", "--size", "1000000", "--chunks", "20", "--output", filename, *extra]
    subprocess.run(cmd, check=True, capture_output=True, text=True)
    return json.loads(Path(filename).read_text(encoding="utf-8"))


Path("results").mkdir(exist_ok=True)
normal = run(["--no-failure"], "results/normal.json")
failure = run([], "results/failure.json")

labels = ["Без отказа", "С отказом"]
times = [normal["elapsed_seconds"], failure["elapsed_seconds"]]
plt.figure(figsize=(7, 4))
plt.bar(labels, times, color=["#2d9d78", "#e06c4f"])
plt.ylabel("Время, секунд")
plt.title("Сравнение экспериментов")
plt.tight_layout()
plt.savefig("results/comparison.png", dpi=180)
print("Созданы results/normal.json, results/failure.json и results/comparison.png")

