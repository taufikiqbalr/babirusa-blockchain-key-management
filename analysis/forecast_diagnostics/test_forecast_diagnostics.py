import math
import unittest

import forecast_diagnostics as f


class ForecastDiagnosticsTests(unittest.TestCase):
    def test_duplicate_joins_rejected(self):
        with self.assertRaises(ValueError):
            f.unique_lookup([{"epoch": 1}, {"epoch": 1}], lambda r: r["epoch"])

    def test_issue_interval_is_half_open_and_delays_are_from_issue(self):
        records = [{"issued_ms": 2, "global_ms": 5, "global_H8_ms": 3},
                   {"issued_ms": 10, "global_ms": 19, "global_H8_ms": 9}]
        x = f.cohort_outcomes(records, 0, 10)
        self.assertEqual(x, dict(offered=1, observed=1, timely=1, mean_ms=3))

    def test_missing_and_late_records_remain_in_denominator(self):
        records = [{"issued_ms": 2, "global_ms": None, "global_H8_ms": 8000},
                   {"issued_ms": 3, "global_ms": 9000, "global_H8_ms": 8000},
                   {"issued_ms": 4, "global_ms": 6, "global_H8_ms": 2}]
        x = f.cohort_outcomes(records, 0, 10)
        self.assertEqual((x["offered"], x["observed"], x["timely"]), (3, 2, 1))
        self.assertEqual(x["mean_ms"], 16002 / 3)

    def test_bias_sign_and_absolute_error_are_distinct(self):
        rows = [dict(global_error_ms=-4, forecast_global_ms=6, observed_global_ms=10),
                dict(global_error_ms=2, forecast_global_ms=12, observed_global_ms=10)]
        x = f.error_summary(rows, "global")
        self.assertEqual((x["bias_ms"], x["mae_ms"], x["mse_ms2"]), (-1, 3, 10))

    def test_case_weighting_and_rmse_not_event_pseudoreplication(self):
        rows = []
        for method in f.METHODS:
            for case in range(48):
                for j in range(4):
                    error = 9.0 if case == 0 else 1.0 if case == 1 else 0.0
                    row = dict(method=method, case=case, decision_index=j,
                               switch=j == 0 or (case == 1 and j < 3),
                               elapsed_difference_ms=1, outer_elapsed_ms=3, gate_internal_elapsed_ms=2)
                    for metric in ("global", "drain", "handover"):
                        row.update({f"{metric}_error_ms": error,
                                    f"forecast_{metric}_ms": 100 + error,
                                    f"observed_{metric}_ms": 100})
                    rows.append(row)
        _, summaries, _ = f.summarize(rows)
        s = next(x for x in summaries if x["method"] == "ga" and x["metric"] == "drain" and x["subset"] == "all_switches")
        self.assertEqual(s["observations"], 50)
        self.assertAlmostEqual(s["bias_ms"], 10 / 48)
        self.assertNotAlmostEqual(s["bias_ms"], 12 / 50)
        self.assertAlmostEqual(s["rmse_ms"], math.sqrt(82 / 48))


if __name__ == "__main__":
    unittest.main()
