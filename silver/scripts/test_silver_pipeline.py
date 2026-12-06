#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Unit and Integration Tests for NOAA Teleconnections Pipeline
============================================================
Tests backward calendar range derivation, LF normalization, fixed-width ENSO
parsing (including glued negative SSTA values), temporal continuity & boundary
checks, NOAA sentinel rejection, Wednesday validation, and Silver-to-Gold
rolling window & Tuesday alignment rules.
"""

from __future__ import annotations

import datetime
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
sys.path.insert(0, str(REPO_ROOT / "bronze" / "scripts"))
sys.path.insert(0, str(SCRIPT_DIR))
sys.path.insert(0, str(REPO_ROOT / "gold" / "scripts"))

from crawl_noaa_cpc import derive_ranges_from_calendar, filter_daily, filter_enso
from noaa_bronze_to_silver import (
    derive_expected_bounds,
    read_daily_csv,
    read_enso_for,
    validate_table,
)
from noaa_silver_to_gold import build_gold


class TestBronzeRangeAndNormalization(unittest.TestCase):
    def test_derive_ranges_matches_report_scope(self):
        """For USDM 2020-01-07..2022-06-28: daily=2020-01-01..2022-06-28 (910d), ENSO=2019-10-23..2022-06-29 (141w)."""
        d_start, d_end, e_start, e_end = derive_ranges_from_calendar(
            REPO_ROOT / "gold" / "data" / "usdm_week_dates.csv"
        )
        self.assertEqual(d_start, datetime.date(2020, 1, 1))
        self.assertEqual(d_end, datetime.date(2022, 6, 28))
        self.assertEqual((d_end - d_start).days + 1, 910)
        self.assertEqual(e_start, datetime.date(2019, 10, 23))
        self.assertEqual(e_end, datetime.date(2022, 6, 29))
        self.assertEqual((e_end - e_start).days // 7 + 1, 141)

    def test_filter_daily_and_enso_normalize_crlf_to_lf(self):
        raw_csv = b"year,month,day,ao_index_cdas\r\n2019,12,31,1.0\r\n2020,1,1,2.0\r\n"
        text, rows = filter_daily(raw_csv, datetime.date(2020, 1, 1), datetime.date(2020, 1, 1))
        self.assertEqual(rows, 1)
        self.assertNotIn("\r", text)

        raw_for = (
            b" Weekly SST data starts week centered on 2Sept1981\r\n\r\n"
            b"               Nino34\r\n"
            b" Week             SST SSTA\r\n"
            b" 16OCT2019       27.0 0.5\r\n"
            b" 23OCT2019       27.4 0.6\r\n"
        )
        text_for, rows_for = filter_enso(raw_for, datetime.date(2019, 10, 23), datetime.date(2019, 10, 23))
        self.assertEqual(rows_for, 1)
        self.assertNotIn("\r", text_for)


class TestValidationRules(unittest.TestCase):
    def test_validate_daily_continuous_passes(self):
        df = pd.DataFrame(
            {
                "date": pd.date_range("2020-01-01", periods=5, freq="D"),
                "ao": [0.1, -0.2, 0.3, 0.4, -0.5],
            }
        )
        out = validate_table(
            df,
            "date",
            "D",
            expected_start=pd.Timestamp("2020-01-01"),
            expected_end=pd.Timestamp("2020-01-05"),
            expected_rows=5,
        )
        self.assertEqual(len(out), 5)

    def test_validate_rejects_truncated_boundaries(self):
        """A continuous series missing start or end dates must fail boundary verification."""
        df = pd.DataFrame(
            {
                "date": pd.date_range("2020-01-02", periods=4, freq="D"),
                "ao": [0.1, 0.2, 0.3, 0.4],
            }
        )
        with self.assertRaises(ValueError):
            validate_table(
                df,
                "date",
                "D",
                expected_start=pd.Timestamp("2020-01-01"),
                expected_end=pd.Timestamp("2020-01-05"),
                expected_rows=5,
            )

    def test_validate_rejects_date_gap(self):
        df = pd.DataFrame(
            {
                "date": pd.to_datetime(["2020-01-01", "2020-01-02", "2020-01-04"]),
                "ao": [0.1, 0.2, 0.3],
            }
        )
        with self.assertRaises(ValueError):
            validate_table(df, "date", "D")

    def test_validate_rejects_duplicates(self):
        df = pd.DataFrame(
            {
                "date": pd.to_datetime(["2020-01-01", "2020-01-01"]),
                "ao": [0.1, 0.2],
            }
        )
        with self.assertRaises(ValueError):
            validate_table(df, "date", "D")

    def test_validate_rejects_noaa_sentinels_and_nan(self):
        df_sentinel = pd.DataFrame(
            {
                "date": pd.date_range("2020-01-01", periods=2, freq="D"),
                "ao": [0.5, -99.9],
            }
        )
        with self.assertRaises(ValueError):
            validate_table(df_sentinel, "date", "D")

        df_nan = pd.DataFrame(
            {
                "date": pd.date_range("2020-01-01", periods=2, freq="D"),
                "ao": [0.5, np.nan],
            }
        )
        with self.assertRaises(ValueError):
            validate_table(df_nan, "date", "D")

    def test_silver_expected_bounds_match_report(self):
        d_s, d_e, d_n, e_s, e_e, e_n = derive_expected_bounds(
            REPO_ROOT / "gold" / "data" / "usdm_week_dates.csv"
        )
        self.assertEqual((d_s, d_e, d_n), (pd.Timestamp("2020-01-01"), pd.Timestamp("2022-06-28"), 910))
        self.assertEqual((e_s, e_e, e_n), (pd.Timestamp("2019-10-23"), pd.Timestamp("2022-06-29"), 141))


class TestEnsoFixedWidthParser(unittest.TestCase):
    def test_parse_glued_negative_ssta_trimmed_format(self):
        """Values like '25.7-0.9' without whitespace must parse cleanly."""
        sample = "\n".join(
            [
                " Weekly SST data starts week centered on 2Sept1981",
                "",
                "               Nino34",
                " Week             SST SSTA",
                " 14DEC2022       25.7-0.9",
                " 21DEC2022       25.8-0.8",
                " 28DEC2022       25.9 0.0",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "wksst9120.for"
            p.write_text(sample + "\n", encoding="utf-8")
            df = read_enso_for(p)
        self.assertEqual(len(df), 3)
        self.assertAlmostEqual(df.loc[0, "nino34_sst"], 25.7)
        self.assertAlmostEqual(df.loc[0, "nino34_ssta"], -0.9)
        self.assertAlmostEqual(df.loc[1, "nino34_ssta"], -0.8)
        self.assertAlmostEqual(df.loc[2, "nino34_ssta"], 0.0)
        self.assertTrue((df["source_week_date"].dt.dayofweek == 2).all())

    def test_reject_non_wednesday_enso(self):
        sample = "\n".join(
            [
                " Weekly SST data starts week centered on 2Sept1981",
                "",
                "               Nino34",
                " Week             SST SSTA",
                " 13DEC2022       25.7-0.9",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "wksst9120.for"
            p.write_text(sample + "\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                read_enso_for(p)

    def test_parse_daily_csv_valid(self):
        sample = "\n".join(
            [
                "year,month,day,ao_index_cdas",
                "2020,1,1,1.25",
                "2020,1,2,-0.75",
            ]
        )
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "ao.csv"
            p.write_text(sample + "\n", encoding="utf-8")
            df = read_daily_csv(p, "ao")
        self.assertEqual(list(df.columns), ["date", "ao"])
        self.assertEqual(len(df), 2)


class TestGoldAggregationLogic(unittest.TestCase):
    def test_tuesday_7day_and_wednesday_enso_rolling(self):
        # Daily starts right on 2020-01-01 (no 2019 buffer needed for 7-day window ending 2020-01-07)
        dates = pd.date_range("2020-01-01", "2020-01-14", freq="D")
        daily = pd.DataFrame(
            {
                "date": dates,
                "ao": np.arange(1, len(dates) + 1, dtype=float),
                "nao": np.full(len(dates), 1.0),
                "pna": np.full(len(dates), -0.5),
            }
        )
        # ENSO Wednesdays: 13 consecutive Wednesdays starting 2019-10-23 through 2020-01-15
        weds = pd.date_range("2019-10-23", "2020-01-15", freq="7D")
        ssta_vals = np.arange(1, len(weds) + 1, dtype=float) / 10.0  # 0.1 .. 1.3
        enso = pd.DataFrame(
            {
                "source_week_date": weds,
                "nino34_sst": np.full(len(weds), 27.0),
                "nino34_ssta": ssta_vals,
            }
        )
        weeks = pd.DatetimeIndex(["2020-01-07", "2020-01-14"])
        gold = build_gold(daily, enso, weeks)

        self.assertEqual(len(gold), 2)
        # 2020-01-07 trailing 7 days: 2020-01-01..2020-01-07 -> values 1..7 -> mean = 4.0
        self.assertAlmostEqual(gold.loc[0, "ao"], 4.0)
        self.assertAlmostEqual(gold.loc[0, "nao"], 1.0)
        self.assertAlmostEqual(gold.loc[0, "pna"], -0.5)
        # 2020-01-07 pairs with Wednesday 2020-01-08 (12th obs -> 1.2)
        self.assertAlmostEqual(gold.loc[0, "enso"], 1.2)
        self.assertAlmostEqual(gold.loc[0, "enso14"], round(np.mean(ssta_vals[10:12]), 3))
        self.assertAlmostEqual(gold.loc[0, "enso28"], round(np.mean(ssta_vals[8:12]), 3))
        self.assertAlmostEqual(gold.loc[0, "enso84"], round(np.mean(ssta_vals[0:12]), 3))

    def test_incomplete_window_raises(self):
        # Only 5 days before first Tuesday -> must fail instead of partial average
        dates = pd.date_range("2020-01-03", "2020-01-07", freq="D")
        daily = pd.DataFrame({"date": dates, "ao": 1.0, "nao": 1.0, "pna": 1.0})
        weds = pd.date_range("2019-10-23", "2020-01-08", freq="7D")
        enso = pd.DataFrame(
            {"source_week_date": weds, "nino34_sst": 27.0, "nino34_ssta": 0.5}
        )
        with self.assertRaises(ValueError):
            build_gold(daily, enso, pd.DatetimeIndex(["2020-01-07"]))


if __name__ == "__main__":
    unittest.main()
