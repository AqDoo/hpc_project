import tempfile
import unittest

from core import chunk_sum, make_tasks
from simulator import simulate


class ProjectTests(unittest.TestCase):
    def test_sum(self):
        self.assertEqual(chunk_sum(0, 10), 285)

    def test_tasks_cover_range(self):
        tasks = make_tasks(101, 8)
        self.assertEqual(tasks[0]["start"], 0)
        self.assertEqual(tasks[-1]["end"], 101)

    def test_recovery_preserves_result(self):
        with tempfile.NamedTemporaryFile(suffix=".json") as f:
            result = simulate(10_000, 17, 4, True, f.name)
        self.assertTrue(result["verified"])
        self.assertEqual(result["failures_detected"], 1)


if __name__ == "__main__":
    unittest.main()

