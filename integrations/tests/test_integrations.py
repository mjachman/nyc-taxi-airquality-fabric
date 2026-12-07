import sys
import unittest
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch

import great_expectations as gx
import pandas as pd

INTEGRATIONS_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(INTEGRATIONS_DIR / "01_power_automate"))
sys.path.insert(0, str(INTEGRATIONS_DIR / "02_great_expectations"))
sys.path.insert(0, str(INTEGRATIONS_DIR / "03_grafana_weather"))

from gx_validator import (
    DISCORD_MAX_LEN,
    format_gx_report,
    get_rules,
    inject_dirty_data,
    validate_table,
)
from upload_to_dropbox import build_payload, rows_to_dicts, upload_json
from weather_to_influx import build_point, classify_driving, compute_impact_from_history


class TestPowerAutomate(unittest.TestCase):
    def test_rows_to_dicts_and_payload(self):
        sample = [("2025-01-01", 82397, Decimal("321038.80"), Decimal("2374844.82"), Decimal("2285922.40"))]
        rows = rows_to_dicts(sample)
        self.assertEqual(rows[0]["total_trips"], 82397)
        self.assertEqual(rows[0]["total_revenue_usd"], "2374844.82")
        payload = build_payload(rows, "2025-01-01", "2025-01-01")
        self.assertEqual(payload["row_count"], 1)
        self.assertEqual(payload["source"], "warehouse_gold.dbo.FactTaxiDaily")

    @patch("upload_to_dropbox.requests.post")
    def test_upload_json_raises_cleanly_on_401(self, mock_post):
        mock_post.return_value = Mock(status_code=401)
        with self.assertRaises(SystemExit) as ctx:
            upload_json("expired", "/test.json", {"rows": []})
        self.assertIn("Dropbox token expired", str(ctx.exception))


class TestGreatExpectations(unittest.TestCase):
    def test_inject_dirty_data_preserves_original(self):
        clean = pd.DataFrame(
            [
                {"trip_date": "2025-01-01", "total_revenue_usd": 100.0},
                {"trip_date": "2025-01-02", "total_revenue_usd": 200.0},
            ]
        )
        dirty = inject_dirty_data(clean)
        self.assertEqual(clean.loc[0, "total_revenue_usd"], 100.0)
        self.assertEqual(dirty.loc[0, "total_revenue_usd"], -999.0)
        self.assertIsNone(dirty.loc[1, "trip_date"])

    def test_format_gx_report_caps_length(self):
        item = Mock(
            success=False,
            expectation_config=Mock(type="expect_test", kwargs={"column": "c"}),
            result={"partial_unexpected_list": list(range(500))},
        )
        fake = Mock(
            success=False,
            statistics={"successful_expectations": 0, "evaluated_expectations": 1, "success_percent": 0.0},
            results=[item],
        )
        report = format_gx_report([("FactTaxiDaily", fake, 9)], True)
        self.assertIn("FAILED", report)
        self.assertIn("FactTaxiDaily", report)
        self.assertLessEqual(len(report), DISCORD_MAX_LEN)

    def test_validate_table_catches_bad_rows(self):
        df = pd.DataFrame(
            [
                {
                    "trip_date": "2025-01-01",
                    "total_trips": 100,
                    "total_distance_mi": 50.0,
                    "total_revenue_usd": 200.0,
                },
                {
                    "trip_date": None,
                    "total_trips": 100,
                    "total_distance_mi": 50.0,
                    "total_revenue_usd": -10.0,
                },
            ]
        )
        ctx = gx.get_context(mode="ephemeral")
        ds = ctx.data_sources.add_pandas("test_ds")
        res = validate_table(ctx, ds, "FactTaxiDaily", df, get_rules("FactTaxiDaily"))
        self.assertFalse(res.success)
        self.assertEqual(res.statistics["successful_expectations"], 4)

    def test_inject_dirty_data_empty_df(self):
        empty = pd.DataFrame(columns=["trip_date", "total_revenue_usd"])
        self.assertTrue(inject_dirty_data(empty).empty)


class TestWeatherInflux(unittest.TestCase):
    def test_classify_driving_branches(self):
        self.assertEqual(classify_driving(15.0, 1.2, 10.0), "Rainy")
        self.assertEqual(classify_driving(-2.0, 0.0, 10.0), "Freezing")
        self.assertEqual(classify_driving(15.0, 0.0, 35.0), "Windy")
        self.assertEqual(classify_driving(18.0, 0.0, 15.0), "Good")

    def test_build_point_uses_metric_fields_only(self):
        ts = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
        line = build_point(
            ts, 18.3, 91.0, 0.0, 24.8, baseline_trips=113500, impact_by_cond={"Good": 0.0}
        ).to_line_protocol()
        self.assertIn("temp_c=18.3", line)
        self.assertIn("driving_condition=Good", line)
        self.assertIn("taxi_baseline_trips=113500i", line)
        self.assertIn("est_demand_impact_pct=0", line)
        self.assertNotIn("temp_f", line)

    def test_compute_impact_from_history(self):
        taxi = {"2025-01-01T10:00": 100, "2025-01-01T11:00": 110}
        weather = {
            "time": ["2025-01-01T10:00", "2025-01-01T11:00"],
            "temperature_2m": [10.0, 10.0],
            "precipitation": [0.0, 5.0],
            "wind_speed_10m": [10.0, 10.0],
        }
        avg, impact = compute_impact_from_history(taxi, weather)
        self.assertEqual(avg, 105)
        self.assertEqual(impact["Good"], 0.0)
        self.assertEqual(impact["Rainy"], 10.0)


if __name__ == "__main__":
    unittest.main()
