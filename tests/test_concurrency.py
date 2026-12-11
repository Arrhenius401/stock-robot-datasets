"""可在 Windows、Linux 和 macOS 上独立运行的 CPU 预算及进程池回归测试。"""

import os
import socket
import unittest
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context
from pathlib import Path
from unittest.mock import patch

from stock_datasets.runtime.concurrency import (
    balanced_batches,
    initialize_worker,
    score_budget,
    usable_cpus,
)


class ConcurrencyTests(unittest.TestCase):
    def test_cpu_probe_order_and_fallback(self):
        with (
            patch.object(os, "process_cpu_count", create=True) as effective,
            patch.object(os, "sched_getaffinity", create=True) as affinity,
            patch.object(os, "cpu_count", return_value=24) as system,
        ):
            effective.return_value = 3
            self.assertEqual(usable_cpus(), (3, "process_cpu_count"))
            effective.return_value = None
            affinity.return_value = {2, 5}
            self.assertEqual(usable_cpus(), (2, "sched_getaffinity"))
            affinity.side_effect = OSError
            self.assertEqual(usable_cpus(), (24, "cpu_count"))
            system.return_value = None
            self.assertEqual(usable_cpus(), (1, "fallback"))

    def test_global_budget_and_legacy_override(self):
        rows = dict.fromkeys(range(12), 3000)
        with patch("stock_datasets.runtime.concurrency.usable_cpus", return_value=(4, "test")):
            self.assertEqual(score_budget("auto", None, rows)["workers"], 3)
            self.assertEqual(score_budget("2", "8", rows)["workers"], 2)
            self.assertEqual(score_budget("16", "auto", rows)["workers"], 3)
            self.assertEqual(score_budget(None, "8", rows)["workers"], 8)
            self.assertEqual(score_budget(None, None, rows)["workers"], 1)
            self.assertEqual(score_budget("auto", None, {"a": 2, "b": 4})["workers"], 1)
            self.assertEqual(score_budget("auto", None, {})["workers"], 0)

    def test_balanced_batches_keep_a_stock_together(self):
        rows = {"a": 12, "b": 8, "c": 4, "d": 2, "e": 2}
        batches = balanced_batches(rows, 2)
        self.assertCountEqual([code for batch in batches for code in batch], rows.keys())
        self.assertEqual([sum(rows[code] for code in batch) for batch in batches], [14, 14])

    def test_spawned_worker_stays_offline_across_batches(self):
        with ProcessPoolExecutor(
            max_workers=1, mp_context=get_context("spawn"), initializer=initialize_worker,
            initargs=({"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},),
        ) as pool:
            worker = pool.submit(os.getpid).result(timeout=20)
            self.assertNotEqual(worker, os.getpid())
            with self.assertRaisesRegex(RuntimeError, "离线构建禁止访问网络"):
                pool.submit(socket.getaddrinfo, "localhost", 80).result(timeout=20)
            self.assertEqual(pool.submit(os.getpid).result(timeout=20), worker)
