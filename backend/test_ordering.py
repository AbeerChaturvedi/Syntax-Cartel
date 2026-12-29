"""Run from backend with python -m unittest test_ordering."""
import asyncio
import unittest
from unittest.mock import patch

from ingestion.watermark import EventTimeWatermark
from utils.background import _pending, spawn


class OrderingTest(unittest.TestCase):
    def setUp(self):
        self.tracker = EventTimeWatermark(300)

    def send(self, ts, source="A"):
        return self.tracker.ingest(source, {"epoch_ms": ts, "assets": {"price": ts}})

    def test_in_window_and_late(self):
        for ts, late, advances in [(1000, False, True), (900, False, False), (700, False, False),
                                   (699, True, False), (1000, False, False), (1100, False, True)]:
            result = self.send(ts)
            self.assertEqual((result["is_late"], result["advances_source"]), (late, advances))
        self.assertEqual(self.tracker.patch_with_lkg(["A"])["A"]["epoch_ms"], 1100)

    def test_multiple_sources(self):
        self.send(1000)
        self.assertTrue(self.send(700, "B")["advances_source"])
        self.assertTrue(self.send(699, "C")["is_late"])
        self.assertIsNone(self.tracker.patch_with_lkg(["C"])["C"])

    def test_snapshot_isolation(self):
        self.send(0)["assets"]["price"] = 99
        self.tracker.patch_with_lkg(["A"])["A"]["assets"].clear()
        self.assertEqual(self.tracker.patch_with_lkg(["A"])["A"]["assets"]["price"], 0)

    def test_duplicate_does_not_refresh(self):
        self.tracker.register_source("A", 1000)
        with patch("ingestion.watermark.time.time", return_value=1):
            self.send(1000)
        with patch("ingestion.watermark.time.time", return_value=3):
            self.assertTrue(self.send(1000)["is_degraded"])

    def test_malformed(self):
        for value in (None, True, -1, 0.5, "123", float("inf")):
            with self.assertRaises(ValueError):
                self.send(value)
        self.assertEqual(self.tracker.status()["sources"], {})


class LifecycleTest(unittest.IsolatedAsyncioTestCase):
    async def test_task_reference_released(self):
        task = spawn(asyncio.sleep(0))
        self.assertIn(task, _pending)
        await task
        self.assertNotIn(task, _pending)
