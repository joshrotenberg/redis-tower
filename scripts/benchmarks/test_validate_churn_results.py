"""Offline checks against a synthetic pair serialized by aggregate_churn."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import validate_churn_results as churn


HERE = Path(__file__).parent
FIXTURE = HERE / "fixtures" / "churn_single.json"
EXPECTED = dict(scenario="reshard", slot=42, workload="get", concurrency=8,
                protocol="resp3", profile="socket-deadlines-v1")


def reports():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def without_churn_successes():
    rows = reports()
    for row in rows:
        row.update(churn_successes=0, churn_error_rate_pct=100 / 901,
                   time_to_first_success_ms_mean=35.0)
        for tail in ("p99", "p999"):
            row[f"churn_{tail}_us_mean"] = None
            row[f"{tail}_delta_us_mean"] = None
            row[f"{tail}_delta_pct_mean"] = None
    return rows


class EvidenceTests(unittest.TestCase):
    def test_keepalive_probe_support_depends_on_the_producer_platform(self):
        rows = reports()
        for row in rows:
            row["configured_policy"]["keepalive_probes_supported"] = False
        churn.validate(rows, **EXPECTED)
        self.reject("configured_policy.keepalive_probes_supported", False)
        for row in rows:
            row["configured_policy"]["keepalive_probes_supported"] = 0
        with self.assertRaises(ValueError):
            churn.validate(rows, **EXPECTED)

    def test_client_order_and_shared_event(self):
        churn.validate(reports()[::-1], **EXPECTED)
        rows = reports()
        for row in rows:
            row["scenario"] = "failover"
            row["topology_changes"] = [
                "slot 42: 127.0.0.1:17800 -> 127.0.0.1:17803 (killed fixture node 0)"
            ]
        churn.validate(rows, **{**EXPECTED, "scenario": "failover"})
        for row in rows:
            row["topology_changes"][0] = row["topology_changes"][0].replace("node 0", "node 2")
        with self.assertRaisesRegex(ValueError, "killed node"):
            churn.validate(rows, **{**EXPECTED, "scenario": "failover"})

    def test_input_is_one_pair_not_failure_diagnostics_or_repeated_runs(self):
        a, b = reports()
        for rows in ([], [a], [a, a], [b, a, a], [a, None], {"record_type": "churn_failure"}):
            with self.subTest(rows=type(rows)), self.assertRaises(ValueError):
                churn.validate(rows, **EXPECTED)
        self.reject("runs", 2)

    def reject(self, field, value, index=0):
        rows = reports()
        row = rows[index]
        keys = field.split(".")
        for key in keys[:-1]:
            row = row[key]
        row[keys[-1]] = value
        with self.subTest(index=index, field=field, value=value), self.assertRaises(ValueError):
            churn.validate(rows, **EXPECTED)

    def test_matched_identity_and_event(self):
        for field, value in [
            ("schema_version", True), ("concurrency", 7), ("scenario", "failover"),
            ("configured_protocol", "auto"), ("configured_policy.profile", "client-defaults"),
            ("configured_policy.fully_matched_failure_policy", True),
            ("configured_policy.connect_timeout_ms", None), ("workload", "set"),
            ("event_duration_ms_mean", 120), ("topology_convergence_ms_mean", 20),
            ("event_duration_ms_stddev", 1), ("topology_changes", []),
            ("topology_changes", ["slot 41: a -> b"]), ("redirects", None),
        ]:
            self.reject(field, value)
        self.reject("redirects", {"ask": 0, "moved": 0}, 1)
        self.reject("topology_refreshes", {}, 1)
        for field, value in [("slot", 1), ("concurrency", 16), ("protocol", "resp2")]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                churn.validate(reports(), **{**EXPECTED, field: value})

    def test_both_rows_agree_but_report_no_owner_change(self):
        rows = reports()
        for row in rows:
            row["topology_changes"] = [
                "slot 42: 127.0.0.1:17800 -> 127.0.0.1:17800 (migrated 1 keys)"
            ]
        with self.assertRaises(ValueError):
            churn.validate(rows, **EXPECTED)

    def test_failure_accounting_and_useful_recovery(self):
        for phase in ("warmup", "stable", "churn", "recovery"):
            self.reject(f"{phase}_failures.invalid_payload", 1)
        for field, value in [
            ("stable_successes", False), ("churn_errors", -1), ("recovery_successes", 0),
            ("dropped_ops", 0), ("churn_failures.client", 0), ("churn_error_rate_pct", 0),
            ("first_success_runs", 0), ("recovered_after_error_runs", 0),
            ("time_to_first_success_ms_mean", None), ("error_window_ms_mean", None),
            ("recovery_after_error_ms_mean", None), ("p99_delta_us_mean", 0),
            ("churn_p999_us_mean", float("inf")), ("stable_p99_us_mean", True),
        ]:
            self.reject(field, value)

    def test_pre_trigger_errors_are_distinct_from_triggered_errors(self):
        rows = reports()
        for row in rows:
            row.update(runs_with_errors=0, recovered_after_error_runs=0,
                       error_window_ms_mean=None, recovery_after_error_ms_mean=None)
        churn.validate(rows, **EXPECTED)
        for row in rows:
            row.update(churn_errors=0, dropped_ops=0, churn_error_rate_pct=0.0)
            row["churn_failures"]["client"] = 0
        churn.validate(rows, **EXPECTED)

    def test_one_failure_cannot_span_two_timestamps(self):
        for index in (0, 1):
            self.reject("error_window_ms_mean", 14.5, index)

    def test_multiple_failures_can_share_a_timestamp_or_follow_an_early_success(self):
        rows = reports()
        row = rows[0]
        row.update(churn_errors=2, dropped_ops=2, churn_error_rate_pct=200 / 1702)
        row["churn_failures"]["client"] = 2
        for span in (0.0, 14.5):
            with self.subTest(span=span):
                row["error_window_ms_mean"] = span
                churn.validate(rows, **EXPECTED)

    def test_only_success_must_cover_the_error_window_and_recovery(self):
        rows = without_churn_successes()
        row = rows[1]
        row.update(recovery_successes=1, churn_error_rate_pct=50.0,
                   recovery_after_error_ms_mean=40.0)
        with self.assertRaisesRegex(ValueError, "first success"):
            churn.validate(rows, **EXPECTED)

        # Two errors, then the only success. Allow rounding when adding milliseconds.
        row.update(churn_errors=2, dropped_ops=2, churn_error_rate_pct=200 / 3,
                   error_window_ms_mean=32.1, recovery_after_error_ms_mean=4.2,
                   time_to_first_success_ms_mean=36.3)
        row["churn_failures"]["client"] = 2
        churn.validate(rows, **EXPECTED)
        row["time_to_first_success_ms_mean"] = 36.2
        with self.assertRaisesRegex(ValueError, "first success"):
            churn.validate(rows, **EXPECTED)

    def test_first_success_cannot_precede_recovery_without_churn_successes(self):
        rows = without_churn_successes()
        # At least 110 - 81 ms elapsed between the trigger and recovery.
        rows[0]["time_to_first_success_ms_mean"] = 29.0
        churn.validate(rows, **EXPECTED)
        rows[0]["time_to_first_success_ms_mean"] = 28.999
        with self.assertRaisesRegex(ValueError, "recovery phase"):
            churn.validate(rows, **EXPECTED)

    def test_success_can_coincide_with_the_trigger_and_last_error(self):
        rows = reports()
        rows[0].update(time_to_first_success_ms_mean=0.0, recovery_after_error_ms_mean=0.0)
        churn.validate(rows, **EXPECTED)

    def test_zero_churn_samples_keep_null_tails(self):
        rows = without_churn_successes()
        churn.validate(rows, **EXPECTED)
        rows[0]["churn_p99_us_mean"] = 0
        with self.assertRaises(ValueError):
            churn.validate(rows, **EXPECTED)

    def test_missing_fields_and_duplicate_keys(self):
        original = FIXTURE.read_text(encoding="utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "report.json"
            for raw, code in [(original, 0), (original[:-12], 1),
                              (original.replace('"runs": 1', '"runs": 1, "runs": 1'), 1),
                              (original.replace('"runs": 1,', ''), 1),
                              (original.replace('"runs": 1', '"runs": NaN'), 1)]:
                path.write_text(raw, encoding="utf-8")
                flags = [arg for key, value in EXPECTED.items() for arg in ("--" + key, str(value))]
                result = subprocess.run(
                    [sys.executable, str(HERE / "validate_churn_results.py"), *flags, str(path)],
                    text=True, capture_output=True, timeout=10,
                )
                self.assertEqual(result.returncode, code, result.stderr)
                self.assertNotIn("Traceback", result.stderr)


if __name__ == "__main__":
    unittest.main()
