# Copyright (c) 2026 Victor Miranda (@VicAlexandre)
#
# SPDX-License-Identifier: Apache-2.0

import atexit
import queue
import threading
from datetime import datetime

from backend.z_scraper import HeapInfo, ThreadInfo, ZScraper


class Logger:
    """Logger class for logging thread and heap information to a file."""

    def __init__(self, file_path: str):
        if not file_path:
            raise ValueError("Log file path cannot be empty.")

        self.file_path = file_path
        self._file = open(file_path, "a", encoding="utf-8", buffering=1)
        self.data_queue = queue.Queue()
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        atexit.register(self.close)

    def log(self, level, msg):
        ts = datetime.now().isoformat(timespec='seconds')
        self._file.write(f"[{ts}] [{level}] {msg}\n")

    def info(self, msg):
        self.log("INF", msg)

    def warn(self, msg):
        self.log("WRN", msg)

    def error(self, msg):
        self.log("ERR", msg)

    def close(self):
        if self._file and not self._file.closed:
            self._file.close()

    def _process_data(self, data: dict):
        if data.get("error"):
            self.error(data["error"])
            return

        threads: list[ThreadInfo] = data.get("threads", [])
        heaps: list[HeapInfo] = data.get("heaps", [])

        if threads:
            for t in threads:
                if not t.runtime:
                    continue

                cpu = t.runtime.cpu
                active = t.runtime.active
                wm = t.runtime.stack_watermark
                stack = t.stack_size
                pct = (wm / stack * 100) if stack else 0

                self.info(
                    f"thread={t.name} cpu={cpu:.2f}% active={active} "
                    f"stack={wm}/{stack} ({pct:.1f}%)"
                )
        if heaps:
            for h in heaps:
                allocated = h.allocated_bytes
                free = h.free_bytes
                max_alloc = h.max_allocated_bytes

                self.info(
                    f"heap={h.name} allocated={allocated} free={
                        free} max_allocated={max_alloc}"
                )

    def _run_loop(self):
        try:
            while not self.stop_event.is_set():
                try:
                    data = self.data_queue.get(timeout=0.5)
                except queue.Empty:
                    continue

                self._process_data(data)

        except Exception as e:
            self.error(f"Logger encountered an error: {e}")
        finally:
            self.info("Logger thread terminating.")

    def start(self, z_scraper: ZScraper, inspection_period: float):
        self.scraper = z_scraper

        self.scraper.reset_thread_pool()
        self.scraper.start_polling_thread(
            self.data_queue, self.stop_event, inspection_period)

        self.thread = threading.Thread(target=self._run_loop, daemon=True)
        self.thread.start()

    def stop(self):
        self.stop_event.set()
        self.scraper.finish_polling_thread()
