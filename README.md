# Concurrent File Downloader

A multi-threaded file downloader and processor built in Python, demonstrating
core concurrency concepts: thread pools, synchronization primitives, and
safe shared-state management across threads.

## What it does

Given a list of URLs, the program downloads all of them **concurrently**
using a configurable pool of worker threads, computes a SHA-256 hash and
size for each file, retries failed downloads with exponential backoff, and
prints a summary report.

## Concurrency concepts demonstrated

- **Thread pool / worker threads** — a fixed number of threads pull work
  from a shared queue rather than spawning one thread per URL.
- **Synchronized work queue** (`queue.Queue`) — a thread-safe producer-consumer
  queue distributes URLs to workers without manual locking.
- **Locks (`threading.Lock`)** — protect shared mutable state (a results list
  and a progress counter) from race conditions when multiple threads write
  to them simultaneously.
- **Avoiding race conditions** — verified with a stress test
  (`test_concurrent_increments_no_lost_updates`) that hammers a shared counter
  from 50 threads at once and asserts the final value is exact.
- **Retry logic with backoff** — transient network failures are retried
  per-thread without blocking other workers.

## Usage

No external dependencies — uses only Python's standard library.

```bash
python downloader.py urls.txt --workers 8 --out downloads/
```

`urls.txt` is a plain text file, one URL per line.

## Running tests

```bash
python -m unittest test_downloader.py -v
```

Uses Python's built-in `unittest` framework — no external test dependencies.

## Why this design

A naive implementation might spawn one thread per URL, which doesn't scale
and risks overwhelming the network or hitting OS thread limits. This version
uses a **bounded worker pool** pulling from a shared queue — a pattern that
generalizes directly to real-world systems (e.g. request handling, batch
processing pipelines, task schedulers).

The `ResultsLog` and `ThreadSafeCounter` classes intentionally wrap their
state behind locks rather than relying on the GIL or "probably fine"
assumptions, since list/dict mutations are not guaranteed atomic in the
presence of context switches mid-operation.
