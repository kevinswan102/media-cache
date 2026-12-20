import unittest
from datetime import datetime, timezone

from scripts import spy_history
from scripts.iex_hist_daily_cache import _daily_rows, _is_regular_session


class SpyHistoryTests(unittest.TestCase):
    def test_regular_session_window_is_new_york_time(self):
        # 20:59 UTC in December = 15:59 ET (regular); 21:00 UTC = 16:00 ET (closed).
        self.assertTrue(_is_regular_session(datetime(2026, 12, 18, 20, 59, tzinfo=timezone.utc)))
        self.assertFalse(_is_regular_session(datetime(2026, 12, 18, 21, 0, tzinfo=timezone.utc)))
        self.assertFalse(_is_regular_session(datetime(2026, 12, 18, 14, 29, tzinfo=timezone.utc)))
        self.assertTrue(_is_regular_session(datetime(2026, 12, 18, 14, 30, tzinfo=timezone.utc)))

    def test_history_prefers_regular_close_and_upserts_by_date(self):
        rows = _daily_rows({"SPY": {"close": 700.5, "regular_last_trade": 700.0,
                                    "trade_count": 3, "volume": 10}}, "20261218")
        cache = {"source": "iex_hist", "as_of_date": "20261218", "symbols": rows}
        day, close = spy_history.day_close(cache)
        self.assertEqual((day, close), ("2026-12-18", 700.0))
        h = spy_history.upsert({}, "2026-12-18", close)
        h = spy_history.upsert(h, "2026-12-17", 699.0)
        h = spy_history.upsert(h, "2026-12-18", 701.0)  # rerun replaces
        self.assertEqual(h["dates"], ["2026-12-17", "2026-12-18"])
        self.assertEqual(h["closes"], [699.0, 701.0])
        self.assertIn("IEX Historical Data Terms", h["attribution"])

    def test_missing_symbol_or_wrong_source(self):
        self.assertIsNone(spy_history.day_close({"source": "iex_hist", "symbols": {}}))
        with self.assertRaises(ValueError):
            spy_history.day_close({"source": "other", "symbols": {}})


if __name__ == "__main__":
    unittest.main()
