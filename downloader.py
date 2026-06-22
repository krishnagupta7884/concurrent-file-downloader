"""
Concurrent File Downloader & Processor
---------------------------------------
Downloads multiple files concurrently using a thread pool, processes them
(computes SHA-256 hash + file size), and writes a summary report.

Demonstrates:
- Multi-threading with a bounded worker pool (ThreadPoolExecutor)
- Thread-safe shared state using locks (Lock, RLock)
- A synchronized work queue (queue.Queue) for producer-consumer style tasking
- Graceful error handling & retry logic per-thread
- Avoiding race conditions when multiple threads write shared results/logs

Usage:
    python downloader.py urls.txt --workers 8 --out downloads/
"""

import argparse
import hashlib
import os
import queue
import threading
import time
import urllib.request
import urllib.error
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class DownloadResult:
    url: str
    success: bool
    file_path: Optional[str] = None
    size_bytes: int = 0
    sha256: Optional[str] = None
    error: Optional[str] = None
    duration_sec: float = 0.0
    attempts: int = 0


class ThreadSafeCounter:
    """A counter shared across threads, protected by a lock to avoid race conditions."""

    def __init__(self):
        self._value = 0
        self._lock = threading.Lock()

    def increment(self) -> int:
        with self._lock:
            self._value += 1
            return self._value

    @property
    def value(self) -> int:
        with self._lock:
            return self._value


class ResultsLog:
    """
    Thread-safe aggregator for results. Multiple worker threads call `add()`
    concurrently; the internal lock ensures the shared list is never corrupted
    by simultaneous writes (a classic race condition if left unprotected).
    """

    def __init__(self):
        self._results: list[DownloadResult] = []
        self._lock = threading.Lock()

    def add(self, result: DownloadResult) -> None:
        with self._lock:
            self._results.append(result)

    def snapshot(self) -> list[DownloadResult]:
        with self._lock:
            return list(self._results)


def download_one(url: str, out_dir: str, max_retries: int = 3, timeout: int = 10) -> DownloadResult:
    """Download a single URL with retry logic. Runs inside a worker thread."""
    filename = url.split("/")[-1] or f"file_{abs(hash(url))}"
    dest_path = os.path.join(out_dir, filename)

    start = time.time()
    last_error = None

    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "ConcurrentDownloader/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as response:
                data = response.read()

            with open(dest_path, "wb") as f:
                f.write(data)

            sha256 = hashlib.sha256(data).hexdigest()
            duration = time.time() - start

            return DownloadResult(
                url=url,
                success=True,
                file_path=dest_path,
                size_bytes=len(data),
                sha256=sha256,
                duration_sec=duration,
                attempts=attempt,
            )

        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as e:
            last_error = str(e)
            time.sleep(0.5 * attempt)  # simple backoff before retrying

    return DownloadResult(
        url=url,
        success=False,
        error=last_error,
        duration_sec=time.time() - start,
        attempts=max_retries,
    )


def worker(work_queue: "queue.Queue[str]", out_dir: str, results_log: ResultsLog,
           completed_counter: ThreadSafeCounter, total: int, print_lock: threading.Lock) -> None:
    """
    Worker thread loop: pulls URLs off the shared queue until it's empty,
    processes them, and records results. queue.Queue is itself synchronized,
    so multiple threads can safely call get()/task_done() concurrently.
    """
    while True:
        try:
            url = work_queue.get_nowait()
        except queue.Empty:
            return

        result = download_one(url, out_dir)
        results_log.add(result)
        done = completed_counter.increment()

        with print_lock:  # prevent interleaved/garbled console output
            status = "OK" if result.success else "FAIL"
            print(f"[{done}/{total}] {status} - {url} "
                  f"({result.size_bytes} bytes, {result.duration_sec:.2f}s, "
                  f"{result.attempts} attempt(s))")

        work_queue.task_done()


def run(urls: list[str], out_dir: str, num_workers: int) -> list[DownloadResult]:
    os.makedirs(out_dir, exist_ok=True)

    work_queue: "queue.Queue[str]" = queue.Queue()
    for url in urls:
        work_queue.put(url)

    results_log = ResultsLog()
    completed_counter = ThreadSafeCounter()
    print_lock = threading.Lock()

    threads = []
    for _ in range(min(num_workers, len(urls)) or 1):
        t = threading.Thread(
            target=worker,
            args=(work_queue, out_dir, results_log, completed_counter, len(urls), print_lock),
            daemon=True,
        )
        threads.append(t)
        t.start()

    for t in threads:
        t.join()

    return results_log.snapshot()


def print_summary(results: list[DownloadResult]) -> None:
    succeeded = [r for r in results if r.success]
    failed = [r for r in results if not r.success]
    total_bytes = sum(r.size_bytes for r in succeeded)

    print("\n" + "=" * 50)
    print("SUMMARY")
    print("=" * 50)
    print(f"Total URLs:     {len(results)}")
    print(f"Succeeded:      {len(succeeded)}")
    print(f"Failed:         {len(failed)}")
    print(f"Total data:     {total_bytes / 1024:.1f} KB")
    if failed:
        print("\nFailed downloads:")
        for r in failed:
            print(f"  - {r.url}: {r.error}")


def main():
    parser = argparse.ArgumentParser(description="Concurrent multi-threaded file downloader")
    parser.add_argument("url_file", help="Text file with one URL per line")
    parser.add_argument("--workers", type=int, default=4, help="Number of worker threads")
    parser.add_argument("--out", default="downloads", help="Output directory")
    args = parser.parse_args()

    with open(args.url_file) as f:
        urls = [line.strip() for line in f if line.strip() and not line.startswith("#")]

    print(f"Downloading {len(urls)} files using {args.workers} worker threads...\n")
    start = time.time()
    results = run(urls, args.out, args.workers)
    elapsed = time.time() - start

    print_summary(results)
    print(f"\nTotal wall-clock time: {elapsed:.2f}s")


if __name__ == "__main__":
    main()
