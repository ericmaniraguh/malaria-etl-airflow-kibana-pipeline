# ======================================
# FILE: tests/test_data_cleaner.py
# ======================================
"""
Unit tests for malaria_utils.data_cleaner
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from malaria_utils.data_cleaner import clean_for_json, clean_value


class TestDataCleaner:

    # ------------------------------
    # clean_value tests
    # ------------------------------

    def test_clean_value_nan(self):
        assert clean_value(np.nan) is None
        assert clean_value(pd.NA) is None

    def test_clean_value_timestamp(self):
        ts = pd.Timestamp("2023-09-22 10:00:00")
        result = clean_value(ts)
        assert result == ts.isoformat()

    def test_clean_value_datetime(self):
        dt = datetime(2023, 9, 22, 10, 0, 0)
        result = clean_value(dt)
        assert result == dt.isoformat()

    def test_clean_value_timedelta(self):
        td = pd.Timedelta("2 days 3 hours")
        result = clean_value(td)
        assert result == str(td)

    def test_clean_value_bytes_and_memoryview(self):
        b = b"hello"
        mv = memoryview(b)
        assert clean_value(b) == str(b)
        assert clean_value(mv) == str(mv)

    def test_clean_value_with_item_method(self):
        arr = np.array([42])
        assert clean_value(arr[0]) == 42  # numpy scalar → .item()

    def test_clean_value_other_types(self):
        assert clean_value("text") == "text"
        assert clean_value(123) == 123
        assert clean_value(3.14) == 3.14

    # ------------------------------
    # clean_for_json recursion tests
    # ------------------------------

    def test_clean_for_json_dict(self):
        data = {
            "a": np.nan,
            "b": pd.Timestamp("2023-09-22"),
            "c": datetime(2023, 9, 22, 10, 0),
            "d": pd.Timedelta("1 day"),
            "e": [1, np.nan, pd.Timestamp("2023-01-01")],
        }
        result = clean_for_json(data)
        assert result["a"] is None
        assert isinstance(result["b"], str)  # isoformat
        assert isinstance(result["c"], str)
        assert isinstance(result["d"], str)
        assert result["e"][1] is None

    def test_clean_for_json_list(self):
        data = [np.nan, pd.Timestamp("2023-09-22"), {"nested": pd.NA}]
        result = clean_for_json(data)
        assert result[0] is None
        assert isinstance(result[1], str)
        assert result[2]["nested"] is None

    def test_clean_for_json_nested_complex(self):
        data = {
            "list": [
                {"ts": pd.Timestamp("2023-09-22")},
                {"value": np.float64(42.0)},
            ]
        }
        result = clean_for_json(data)
        assert isinstance(result["list"][0]["ts"], str)
        assert isinstance(result["list"][1]["value"], float) or isinstance(
            result["list"][1]["value"], str
        )

