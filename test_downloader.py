"""
Unit tests for downloader.py's thread-safe primitives and core logic.
Uses Python's built-in unittest — no external dependencies.

Run with:
    python -m unittest test_downloader.py -v
"""

import unittest
import threading
from downloader import ThreadSafeCounter, ResultsLog, DownloadResult


class TestThreadSafeCounter(unittest.TestCase):
    """Tests for the ThreadSafeCounter class."""

    def test_single_thread_increment(self):
        """Counter increments correctly in a single thread."""
        counter = ThreadSafeCounter()
        self.assertEqual(counter.value, 0)
        counter.increment()
        counter.increment()
        self.assertEqual(counter.value, 2)

    def test_concurrent_increments_no_lost_updates(self):
        """
        Stress test: 50 threads each increment 200 times.
        Without the internal lock, this would lose updates due to race conditions
        (read-modify-write isn't atomic). With the lock, the final count is exact.
        """
        counter = ThreadSafeCounter()
        num_threads = 50
        increments_per_thread = 200

        def hammer():
            for _ in range(increments_per_thread):
                counter.increment()

        threads = [threading.Thread(target=hammer) for _ in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        expected = num_threads * increments_per_thread
        self.assertEqual(counter.value, expected,
                         f"Expected {expected}, got {counter.value} — lost updates due to race condition")


class TestResultsLog(unittest.TestCase):
    """Tests for the ResultsLog class."""

    def test_concurrent_writes_no_loss(self):
        """Multiple threads writing to the log concurrently, no items lost."""
        log = ResultsLog()
        num_threads = 20

        def add_result(i):
            result = DownloadResult(url=f"http://example.com/{i}", success=True, size_bytes=i)
            log.add(result)

        threads = [threading.Thread(target=add_result, args=(i,)) for i in range(num_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        results = log.snapshot()
        self.assertEqual(len(results), num_threads, "All concurrent writes should be captured")
        urls = {r.url for r in results}
        self.assertEqual(len(urls), num_threads, "No duplicates — each write is captured once")

    def test_snapshot_is_independent_copy(self):
        """Mutating a snapshot doesn't affect the internal state."""
        log = ResultsLog()
        log.add(DownloadResult(url="http://example.com/a", success=True))
        snap = log.snapshot()
        snap.append(DownloadResult(url="http://example.com/b", success=True))
        
        # The internal log should still have only 1 item
        self.assertEqual(len(log.snapshot()), 1,
                         "Mutating the snapshot must not affect internal state")


if __name__ == "__main__":
    unittest.main()
