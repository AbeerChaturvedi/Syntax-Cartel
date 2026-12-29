import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import numpy as np
from ingestion.replay import HistoricalReplay
from utils.correlation import row_correlation


class ReplayTest(unittest.IsolatedAsyncioTestCase):
    async def test_seeded_close_and_empty_reload(self):
        with tempfile.TemporaryDirectory() as directory:
            replay = HistoricalReplay(directory)
            path = Path(directory) / "SPY.csv"
            path.write_text("date,close\n2026-02-02,110\n2026-02-03,NaN\n2026-02-04,-1\n")
            runs = []
            for _ in range(2):
                self.assertEqual(replay.load_window("2026-02-01", "2026-02-05", ["SPY"]), 1)
                callback = AsyncMock()
                replay._running = True
                with patch("ingestion.replay.asyncio.sleep", new_callable=AsyncMock):
                    await replay._run(callback)
                runs.append([call.args[0] for call in callback.await_args_list])
            self.assertEqual(runs[0], runs[1])
            self.assertEqual(len(runs[0]), 4)
            self.assertEqual(runs[0][-1]["assets"]["SPY"]["price"], 110.0)
            self.assertEqual(replay.load_window("2026-02-05", "2026-02-06", ["SPY"]), 0)
            self.assertFalse(replay._frames)

    def test_constant_and_inverse(self):
        with np.errstate(all="raise"):
            actual = row_correlation([[1, 1, 1], [1, 2, 3], [3, 2, 1]])
            np.testing.assert_allclose(actual, [[1, 0, 0], [0, 1, -1], [0, -1, 1]])
        with self.assertRaises(ValueError):
            row_correlation([[1, np.nan]])
