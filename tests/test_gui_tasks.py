import threading
import unittest

from gui.tasks import TaskRunner


class TaskRunnerTests(unittest.TestCase):
    def setUp(self):
        self.runner = TaskRunner()

    def test_result_is_queued(self):
        self.runner.run("add", lambda a, b: a + b, 2, b=3).join()
        self.assertEqual(self.runner.drain(), [("done", "add", 5)])

    def test_exception_is_queued(self):
        def boom():
            raise ValueError("bad")

        self.runner.run("boom", boom).join()
        [(kind, name, err)] = self.runner.drain()
        self.assertEqual((kind, name), ("error", "boom"))
        self.assertIsInstance(err, ValueError)

    def test_runs_off_the_calling_thread(self):
        self.runner.run("who", threading.get_ident).join()
        [(_, _, ident)] = self.runner.drain()
        self.assertNotEqual(ident, threading.get_ident())

    def test_post_event_from_other_threads(self):
        threads = [threading.Thread(target=self.runner.post_event, args=({"n": i},))
                   for i in range(20)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        items = self.runner.drain()
        self.assertEqual(len(items), 20)
        self.assertTrue(all(kind == "event" for kind, _, _ in items))
        self.assertEqual(sorted(e["n"] for _, _, e in items), list(range(20)))

    def test_drain_limit_and_empty(self):
        for i in range(10):
            self.runner.post_event({"n": i})
        self.assertEqual(len(self.runner.drain(limit=4)), 4)
        self.assertEqual(len(self.runner.drain()), 6)
        self.assertEqual(self.runner.drain(), [])


if __name__ == "__main__":
    unittest.main()
