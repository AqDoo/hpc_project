import tempfile
import unittest
from pathlib import Path
from core import chunk_sum, expected_sum, make_tasks
from sequential import run_sequential
from simulator import simulate

class ProjectTests(unittest.TestCase):
    def test_sum(self):
        self.assertEqual(chunk_sum(0, 10), 285)
        self.assertEqual(chunk_sum(0, 10), expected_sum(10))

    def test_tasks_cover_range_without_gaps(self):
        tasks = make_tasks(101, 8)
        self.assertEqual(tasks[0]["start"], 0)
        self.assertEqual(tasks[-1]["end"], 101)
        for left, right in zip(tasks, tasks[1:]):
            self.assertEqual(left["end"], right["start"])

    def test_sequential_result(self):
        self.assertTrue(run_sequential(10_000)["verified"])

    def test_recovery_preserves_result(self):
        # NamedTemporaryFile блокируется Windows, поэтому используем путь в каталоге.
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "result.json"
            result = simulate(10_000, 17, 4, True, str(output))
        self.assertTrue(result["verified"])
        self.assertEqual(result["failures_detected"], 1)

if __name__ == "__main__":
    unittest.main()
