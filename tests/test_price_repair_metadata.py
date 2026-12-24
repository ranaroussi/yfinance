import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd

from yfinance.scrapers.history import PriceHistory


class TestReconstructMetadataPreservation(unittest.TestCase):
    def test_failed_nested_history_preserves_outer_metadata(self):
        ph = PriceHistory(data=None, ticker="TEST", tz="UTC")
        outer_meta = {"currency": "USD", "exchangeName": "NMS", "YF repair?": True}
        ph._history_metadata = outer_meta
        ph._history_metadata_formatted = True
        ph._history_metadata_lazy = {"cached": True}

        idx = pd.date_range("2025-01-06", periods=3, freq="D", tz="UTC")
        df = pd.DataFrame(
            {
                "Open": [10.0, np.nan, 12.0],
                "High": [11.0, np.nan, 13.0],
                "Low": [9.0, np.nan, 11.0],
                "Close": [10.5, np.nan, 12.5],
                "Volume": [100, 0, 120],
            },
            index=idx,
        )

        def fake_nested_history(*args, **kwargs):
            # Simulate a failed Yahoo fetch clearing metadata on the PriceHistory instance
            ph._history_metadata = {}
            ph._history_metadata_formatted = False
            ph._history_metadata_lazy = None
            return pd.DataFrame()

        with patch.object(ph, "history", side_effect=fake_nested_history):
            ph._reconstruct_intervals_batch(df, interval="1d", prepost=False, tag=np.nan)

        self.assertEqual(ph._history_metadata, outer_meta)
        self.assertEqual(ph._history_metadata["currency"], "USD")
        self.assertTrue(ph._history_metadata_formatted)
        self.assertEqual(ph._history_metadata_lazy, {"cached": True})


if __name__ == "__main__":
    unittest.main()
