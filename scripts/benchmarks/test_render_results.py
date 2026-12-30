#!/usr/bin/env python3

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
import math
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from typing import Any
from unittest import mock


SCRIPT_DIR = Path(__file__).parent
sys.path.insert(0, str(SCRIPT_DIR))


def load_module(name: str):
    path = SCRIPT_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


render_results = load_module("render_results")
sanitize_metadata = load_module("sanitize_metadata")
artifact_manifest = load_module("artifact_manifest")
check_disk_budget = load_module("check_disk_budget")
execution_fingerprint = load_module("execution_fingerprint")
validate_weekly_results = load_module("validate_weekly_results")


def record(
    client: str,
    workload: str,
    payload: int,
    concurrency: int,
    *,
    commands_per_batch: int = 1,
) -> dict[str, object]:
    elapsed_values = [10.1, 10.0, 9.9]
    batches_per_run = 100 * concurrency
    batch_rates = [batches_per_run / elapsed for elapsed in elapsed_values]
    command_rates = [rate * commands_per_batch for rate in batch_rates]
    samples = [
        {
            "run": index,
            "total_batches": batches_per_run,
            "total_commands": batches_per_run * commands_per_batch,
            "errors": 0,
            "elapsed_secs": elapsed,
            "batches_per_sec": batch_rate,
            "commands_per_sec": command_rate,
            "p50_us": 10.0,
            "p90_us": 20.0,
            "p99_us": 30.0,
            "p999_us": 40.0,
            "max_us": 50.0,
        }
        for index, (elapsed, batch_rate, command_rate) in enumerate(
            zip(elapsed_values, batch_rates, command_rates, strict=True), start=1
        )
    ]
    batch_mean = sum(batch_rates) / len(batch_rates)
    batch_stddev = math.sqrt(
        sum((rate - batch_mean) ** 2 for rate in batch_rates) / len(batch_rates)
    )
    total_batches = batches_per_run * len(samples)
    return {
        "schema_version": 2,
        "client": render_results.CLIENT_VARIANTS.get(client, client),
        "client_id": client,
        "workload": workload,
        "payload_bytes": payload,
        "concurrency": concurrency,
        "runs": 3,
        "commands_per_batch": commands_per_batch,
        "latency_unit": "batch" if workload == "Pipeline" else "command",
        "total_ops": total_batches,
        "total_batches": total_batches,
        "total_commands": total_batches * commands_per_batch,
        "errors": 0,
        "batches_per_sec_mean": batch_mean,
        "batches_per_sec_stddev": batch_stddev,
        "ops_per_sec_mean": batch_mean,
        "ops_per_sec_stddev": batch_stddev,
        "commands_per_sec_mean": batch_mean * commands_per_batch,
        "commands_per_sec_stddev": batch_stddev * commands_per_batch,
        "p50_us": 10.0,
        "p90_us": 20.0,
        "p99_us": 30.0,
        "p999_us": 40.0,
        "max_us": 50.0,
        "samples": samples,
    }


def soak_fixture(
    *, chaos_index: int = 121, reconnect_index: int = 121, recovery_index: int = 121
) -> list[dict[str, Any]]:
    metadata: dict[str, Any] = {
        "schema_version": 1,
        "record_type": "metadata",
        "started_unix_ms": 1_800_000_000_000,
        "mode": "standalone",
        "workload": "get_validate",
        "key": "redis-tower:soak:standalone",
        "payload_bytes": 1024,
        "concurrency": 32,
        "warmup_secs": 60.0,
        "duration_secs": 14400.0,
        "report_interval_secs": 60.0,
        "operation_timeout_ms": 2000,
        "error_backoff_ms": 1,
        "startup_timeout_secs": 30.0,
        "recovery_timeout_secs": 30.0,
        "cluster_slot": 42,
        "cluster_node_timeout_ms": 1000,
        "standalone_port": 6481,
        "chaos": "standalone_sigkill",
        "chaos_after_secs": 7200.0,
        "reconnect_accounting": "exact_connection_event_reconnected",
        "recovery_accounting": "exact_connection_event_reconnected",
        "latency_accounting": "successful_get_completions_only",
        "rss_accounting": "current_soak_process_resident_set",
    }
    intervals = []
    reconnect_total = 0
    recovery_total = 0
    chaos_total = 0
    for index in range(1, 241):
        reconnect_delta = int(index == reconnect_index)
        recovery_delta = int(index == recovery_index)
        chaos_delta = int(index == chaos_index)
        reconnect_total += reconnect_delta
        recovery_total += recovery_delta
        chaos_total += chaos_delta
        errors = int(index == chaos_index)
        successes = 10
        attempts = successes + errors
        intervals.append(
            {
                "schema_version": 1,
                "record_type": "interval",
                "interval": index,
                "elapsed_secs": float(index * 60),
                "window_secs": 60.0,
                "operations": successes,
                "attempts": attempts,
                "successes": successes,
                "errors": errors,
                "ops_per_sec": successes / 60.0,
                "attempted_ops_per_sec": attempts / 60.0,
                "p50_us": 10,
                "p99_us": 20,
                "p999_us": 30,
                "max_us": 40,
                "reconnects": reconnect_delta,
                "reconnects_total": reconnect_total,
                "recoveries": recovery_delta,
                "recoveries_total": recovery_total,
                "chaos_injections": chaos_delta,
                "chaos_injections_total": chaos_total,
                "rss_bytes": 1024,
            }
        )
    successes = sum(record["successes"] for record in intervals)
    errors = sum(record["errors"] for record in intervals)
    attempts = successes + errors
    summary = {
        "schema_version": 1,
        "record_type": "summary",
        "elapsed_secs": 14400.0,
        "operations": successes,
        "attempts": attempts,
        "successes": successes,
        "errors": errors,
        "ops_per_sec": successes / 14400.0,
        "attempted_ops_per_sec": attempts / 14400.0,
        "p50_us": 10,
        "p99_us": 20,
        "p999_us": 30,
        "max_us": 40,
        "reconnects_total": reconnect_total,
        "recoveries_total": recovery_total,
        "chaos_injections_total": chaos_total,
        "rss_bytes": 1024,
    }
    return [metadata, *intervals, summary]


def set_soak_window(record: dict[str, Any], seconds: float) -> None:
    record["window_secs"] = seconds
    record["ops_per_sec"] = record["successes"] / seconds
    record["attempted_ops_per_sec"] = record["attempts"] / seconds


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.write_text(
        "\n".join(json.dumps(record) for record in records) + "\n", encoding="utf-8"
    )


def execution_fixture(*, cpu_model: str = "Synthetic CPU") -> dict[str, Any]:
    return {
        "hardware": {
            "cpu_model": cpu_model,
            "logical_cpu_count": 8,
            "memory_bytes": 16 * 1024**3,
        },
        "operating_system": {
            "name": "TestOS",
            "kernel_release": "1.2.3",
            "architecture": "test64",
            "product": "Test OS",
            "version": "1.0",
            "build": "42",
        },
        "tools": {
            "rustc_vv": "rustc 1.99.0\nrelease: 1.99.0",
            "cargo_vv": "cargo 1.99.0\nrelease: 1.99.0",
            "python": "CPython 3.13.0",
            "redis_server": "Redis server v=8.8.0",
            "redis_cli": "redis-cli 8.8.0",
        },
    }


def checkpoint_records(spec: dict[str, Any]) -> list[dict[str, object]]:
    if spec["kind"] == "standalone-throughput":
        return [
            record(client, workload, spec["payload_bytes"], spec["concurrency"])
            for client in render_results.STANDALONE_CLIENTS
            for workload in ("Set", "Get")
        ]
    if spec["kind"] == "cluster-throughput":
        return [
            record(client, workload, spec["payload_bytes"], spec["concurrency"])
            for client in render_results.CLUSTER_CLIENTS
            for workload in ("Set", "Get")
        ]
    return [
        record(
            client,
            "Pipeline",
            spec["payload_bytes"],
            spec["concurrency"],
            commands_per_batch=spec["depth"],
        )
        for client in render_results.STANDALONE_CLIENTS
    ]


def prepare_artifact_set(
    root: Path,
    *,
    mode: str = "matrix-only",
    cpu_model: str = "Synthetic CPU",
    finalize: bool = False,
) -> dict[str, Any]:
    result_dir = root / "results"
    fingerprint_path = root / "current-fingerprint.json"
    source_sha = "a" * 40
    lock_data = b"synthetic Cargo.lock\n"
    lock_sha256 = hashlib.sha256(lock_data).hexdigest()
    fingerprint = execution_fingerprint.build_fingerprint(
        source_sha,
        lock_sha256,
        mode,
        execution_fixture(cpu_model=cpu_model),
    )
    fingerprint_path.write_text(
        json.dumps(fingerprint, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    artifact_manifest.initialize(
        result_dir, source_sha, mode, lock_sha256, fingerprint_path
    )
    (result_dir / artifact_manifest.FINGERPRINT_NAME).write_bytes(
        fingerprint_path.read_bytes()
    )
    (result_dir / "environment.txt").write_text(
        execution_fingerprint.describe(fingerprint), encoding="utf-8"
    )
    (result_dir / "build-environment.json").write_text(
        json.dumps(artifact_manifest.BUILD_ENVIRONMENT, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    (result_dir / "cargo-lock.txt").write_bytes(lock_data)
    (result_dir / "cargo-lock.sha256").write_text(
        f"{lock_sha256}  cargo-lock.txt\n", encoding="utf-8"
    )
    (result_dir / "dependency-graph.json").write_text(
        '{"packages":[],"schema_version":1}\n', encoding="utf-8"
    )
    (result_dir / "commands.txt").write_text(
        artifact_manifest.commands_text(mode), encoding="utf-8"
    )
    fingerprint_sha256 = artifact_manifest.fingerprint_digest(fingerprint_path)
    for spec in artifact_manifest.checkpoint_specs(mode):
        directory = result_dir / "checkpoints" / spec["name"]
        directory.mkdir(parents=True)
        if spec["kind"] == "standalone-soak":
            write_jsonl(directory / spec["result_name"], soak_fixture())
        else:
            (directory / spec["result_name"]).write_text(
                json.dumps(checkpoint_records(spec)), encoding="utf-8"
            )
        (directory / "stderr.log").write_text("", encoding="utf-8")
        artifact_manifest.finalize_checkpoint(
            directory,
            spec["name"],
            mode,
            fingerprint_sha256,
            artifact_manifest.expected_command(spec),
        )
    artifact_manifest.regenerate_rendered(result_dir, mode, result_dir / "rendered")
    if finalize:
        artifact_manifest.finalize(result_dir)
    return {
        "result_dir": result_dir,
        "fingerprint_path": fingerprint_path,
        "source_sha": source_sha,
        "lock_sha256": lock_sha256,
        "fingerprint_sha256": fingerprint_sha256,
    }


class ResultTests(unittest.TestCase):
    def test_matrix_requires_every_cell_zero_errors_and_raw_samples(self) -> None:
        rows = [
            record(client, workload, payload, concurrency)
            for client in ("a", "b")
            for workload in ("Get", "Set")
            for payload in (16, 64)
            for concurrency in (1, 8)
        ]
        render_results.validate_matrix(
            rows,
            name="fixture",
            clients=("a", "b"),
            workloads=("Get", "Set"),
            payloads=(16, 64),
            concurrencies=(1, 8),
            require_samples=True,
        )

        broken = copy.deepcopy(rows)
        broken[0]["samples"][0]["commands_per_sec"] = 99_999.0
        with self.assertRaisesRegex(render_results.ResultError, "rates do not match counts/time"):
            render_results.validate_matrix(
                broken,
                name="fixture",
                clients=("a", "b"),
                workloads=("Get", "Set"),
                payloads=(16, 64),
                concurrencies=(1, 8),
                require_samples=True,
            )

    def test_checkpoint_rejects_hidden_errors_and_invalid_numbers(self) -> None:
        spec = artifact_manifest.checkpoint_specs("matrix-only")[0]
        raw = json.dumps(checkpoint_records(spec))
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / spec["result_name"]
            path.write_text(raw)
            artifact_manifest._validate_checkpoint_result(root, spec)
            for field in ('"errors": 8', '"extra": NaN', '"extra": 1e999', '"extra": ' + '9' * 400):
                with self.subTest(field=field):
                    path.write_text(raw.replace('"errors": 0', field + ', "errors": 0', 1))
                    with self.assertRaises(artifact_manifest.ManifestError):
                        artifact_manifest._validate_checkpoint_result(root, spec)

    def test_matrix_rejects_schema_alias_and_unit_corruption(self) -> None:
        mutations = (
            ("schema", lambda row: row.update(schema_version=2.0)),
            ("runs", lambda row: row.update(runs=3.0)),
            ("errors", lambda row: row.update(errors=False)),
            ("commands_per_batch", lambda row: row.update(commands_per_batch=True)),
            ("total_ops", lambda row: row.update(total_ops=float(row["total_ops"]))),
            ("sample numbering", lambda row: row["samples"][0].update(run=True)),
            ("client", lambda row: row.__setitem__("client", "WrongClient")),
            ("latency_unit", lambda row: row.__setitem__("latency_unit", "batch")),
            (
                "commands_per_batch",
                lambda row: row.__setitem__("commands_per_batch", 2),
            ),
            ("total_ops", lambda row: row.__setitem__("total_ops", 299)),
            (
                "raw batch count",
                lambda row: row["samples"][0].pop("total_batches"),
            ),
        )
        for expected_error, mutate in mutations:
            with self.subTest(expected_error=expected_error):
                row = record("a", "Get", 16, 1)
                mutate(row)
                with self.assertRaisesRegex(render_results.ResultError, expected_error):
                    render_results.validate_matrix(
                        [row],
                        name="fixture",
                        clients=("a",),
                        workloads=("Get",),
                        payloads=(16,),
                        concurrencies=(1,),
                        require_samples=True,
                    )

    def test_matrix_recomputes_rates_and_checks_measurement_window(self) -> None:
        row = record("a", "Get", 16, 1)
        render_results.validate_matrix(
            [row],
            name="fixture",
            clients=("a",),
            workloads=("Get",),
            payloads=(16,),
            concurrencies=(1,),
            measurement_secs=10.0,
            require_samples=True,
        )

        broken_rate = copy.deepcopy(row)
        broken_rate["samples"][0]["elapsed_secs"] = 0.5
        with self.assertRaisesRegex(render_results.ResultError, "rates do not match counts/time"):
            render_results.validate_matrix(
                [broken_rate],
                name="fixture",
                clients=("a",),
                workloads=("Get",),
                payloads=(16,),
                concurrencies=(1,),
                require_samples=True,
            )

        implausible_window = copy.deepcopy(row)
        sample = implausible_window["samples"][0]
        sample["elapsed_secs"] = 20.0
        sample["batches_per_sec"] = sample["total_batches"] / 20.0
        sample["commands_per_sec"] = sample["total_commands"] / 20.0
        with self.assertRaisesRegex(render_results.ResultError, "measurement window"):
            render_results.validate_matrix(
                [implausible_window],
                name="fixture",
                clients=("a",),
                workloads=("Get",),
                payloads=(16,),
                concurrencies=(1,),
                measurement_secs=10.0,
                require_samples=True,
            )

    def test_aggregate_max_is_the_largest_run_maximum(self) -> None:
        row = record("a", "Get", 16, 1)
        row["samples"][0]["max_us"] = 50.0
        row["samples"][1]["max_us"] = 75.0
        row["samples"][2]["max_us"] = 60.0
        row["max_us"] = 75.0
        render_results.validate_matrix(
            [row],
            name="fixture",
            clients=("a",),
            workloads=("Get",),
            payloads=(16,),
            concurrencies=(1,),
            require_samples=True,
        )

        row["max_us"] = (50.0 + 75.0 + 60.0) / 3.0
        with self.assertRaisesRegex(render_results.ResultError, "sample maximum"):
            render_results.validate_matrix(
                [row],
                name="fixture",
                clients=("a",),
                workloads=("Get",),
                payloads=(16,),
                concurrencies=(1,),
                require_samples=True,
            )

    def test_matrix_rejects_duplicate_missing_and_extra_cells(self) -> None:
        rows = [record("a", "Get", 16, 1)]
        with self.assertRaisesRegex(render_results.ResultError, "matrix mismatch"):
            render_results.validate_matrix(
                rows,
                name="fixture",
                clients=("a", "b"),
                workloads=("Get",),
                payloads=(16,),
                concurrencies=(1,),
            )
        with self.assertRaisesRegex(render_results.ResultError, "duplicate"):
            render_results.validate_matrix(
                rows * 2,
                name="fixture",
                clients=("a",),
                workloads=("Get",),
                payloads=(16,),
                concurrencies=(1,),
            )

    def test_pipeline_sweeps_are_intentionally_non_cartesian(self) -> None:
        depth_rows = [
            record("a", "Pipeline", payload, 1, commands_per_batch=10)
            for payload in render_results.PAYLOADS
        ]
        render_results.validate_matrix(
            depth_rows,
            name="pipeline-depth",
            clients=("a",),
            workloads=("Pipeline",),
            concurrencies=(1,),
            commands_per_batch=10,
            require_samples=True,
        )
        concurrency_rows = [
            record("a", "Pipeline", 1024, concurrency, commands_per_batch=100)
            for concurrency in render_results.CONCURRENCIES
        ]
        render_results.validate_matrix(
            concurrency_rows,
            name="pipeline-concurrency",
            clients=("a",),
            workloads=("Pipeline",),
            payloads=(1024,),
            commands_per_batch=100,
            require_samples=True,
        )
        with self.assertRaisesRegex(render_results.ResultError, "matrix mismatch"):
            render_results.validate_matrix(
                [*depth_rows, record("a", "Pipeline", 16, 8, commands_per_batch=10)],
                name="pipeline-depth",
                clients=("a",),
                workloads=("Pipeline",),
                concurrencies=(1,),
                commands_per_batch=10,
            )

    def test_cli_separates_incomplete_matrix_mode_from_publication(self) -> None:
        standalone = [
            record(client, workload, payload, concurrency)
            for client in render_results.STANDALONE_CLIENTS
            for workload in ("Set", "Get")
            for payload in render_results.PAYLOADS
            for concurrency in render_results.CONCURRENCIES
        ]
        cluster = [
            record(client, workload, payload, concurrency)
            for client in render_results.CLUSTER_CLIENTS
            for workload in ("Set", "Get")
            for payload in render_results.PAYLOADS
            for concurrency in render_results.CONCURRENCIES
        ]
        pipelines = {
            depth: [
                record(
                    client,
                    "Pipeline",
                    payload,
                    1,
                    commands_per_batch=depth,
                )
                for client in render_results.STANDALONE_CLIENTS
                for payload in render_results.PAYLOADS
            ]
            for depth in render_results.PIPELINE_DEPTHS
        }
        pipeline_concurrency = [
            record(client, "Pipeline", 1024, concurrency, commands_per_batch=100)
            for client in render_results.STANDALONE_CLIENTS
            for concurrency in render_results.CONCURRENCIES
        ]
        with tempfile.TemporaryDirectory() as temporary:
            directory = Path(temporary)
            standalone_path = directory / "standalone.json"
            cluster_path = directory / "cluster.json"
            concurrency_path = directory / "pipeline-concurrency.json"
            standalone_path.write_text(json.dumps(standalone), encoding="utf-8")
            cluster_path.write_text(json.dumps(cluster), encoding="utf-8")
            concurrency_path.write_text(json.dumps(pipeline_concurrency), encoding="utf-8")
            pipeline_args = []
            for depth, rows in pipelines.items():
                path = directory / f"pipeline-{depth}.json"
                path.write_text(json.dumps(rows), encoding="utf-8")
                pipeline_args.extend(("--pipeline-depth", f"{depth}={path}"))
            common = [
                "render_results.py",
                "--standalone",
                str(standalone_path),
                "--cluster",
                str(cluster_path),
                *pipeline_args,
                "--pipeline-concurrency",
                str(concurrency_path),
            ]

            matrix_output = directory / "matrix-output"
            with mock.patch.object(
                sys,
                "argv",
                [*common, "--matrix-only", "--output-dir", str(matrix_output)],
            ):
                self.assertEqual(render_results.main(), 0)
            incomplete = json.loads(
                (matrix_output / "summary.incomplete.json").read_text(encoding="utf-8")
            )
            self.assertFalse(incomplete["publication_complete"])
            self.assertFalse((matrix_output / "summary.json").exists())

            with mock.patch.object(
                sys, "argv", [*common, "--output-dir", str(directory / "missing-soak")]
            ):
                with self.assertRaisesRegex(render_results.ResultError, "requires --soak"):
                    render_results.main()

            soak_path = directory / "soak.jsonl"
            write_jsonl(soak_path, soak_fixture())
            publication_output = directory / "publication-output"
            with mock.patch.object(
                sys,
                "argv",
                [
                    *common,
                    "--soak",
                    str(soak_path),
                    "--output-dir",
                    str(publication_output),
                ],
            ):
                self.assertEqual(render_results.main(), 0)
            publication = json.loads(
                (publication_output / "summary.json").read_text(encoding="utf-8")
            )
            self.assertTrue(publication["publication_complete"])
            self.assertFalse((publication_output / "summary.incomplete.json").exists())

            for summary, output in ((incomplete, matrix_output), (publication, publication_output)):
                with self.subTest(mode=summary["mode"]):
                    self.assertEqual(summary["schema_version"], 3)
                    self.assertEqual(
                        summary["matrix_latency"],
                        {
                            "measurement_model": "closed_loop_saturation",
                            "accounting": "successful_completions_only",
                            "percentile_aggregation": "mean_of_per_run_percentiles",
                            "max_aggregation": "maximum_of_run_maxima",
                            "coordinated_omission_corrected": False,
                            "runs_per_cell": 3,
                            "sample_count_field": "total_batches",
                        },
                    )
                    chart = (output / "p99-vs-concurrency.svg").read_text(encoding="utf-8")
                    self.assertIn("Mean of per-run p99", chart)
                    self.assertIn("Closed-loop", chart)
                    self.assertIn("successful GETs only", chart)
                    self.assertIn("No correction for coordinated omission", chart)
                    throughput = (output / "throughput-vs-concurrency.svg").read_text(encoding="utf-8")
                    self.assertNotIn("per-run p99", throughput)

    def test_svg_render_is_deterministic_and_escapes_labels(self) -> None:
        standalone = [
            record("a&b", "Get", 1024, concurrency)
            for concurrency in render_results.CONCURRENCIES
        ]
        cluster = [
            record("cluster", "Get", 1024, concurrency)
            for concurrency in render_results.CONCURRENCIES
        ]
        with tempfile.TemporaryDirectory() as temporary:
            first = Path(temporary) / "first.svg"
            second = Path(temporary) / "second.svg"
            for output in (first, second):
                render_results.render_svg(
                    standalone,
                    cluster,
                    metric="p99_us",
                    title="p99 <test>",
                    subtitle="GETs & successes",
                    output=output,
                )
            self.assertEqual(first.read_bytes(), second.read_bytes())
            text = first.read_text(encoding="utf-8")
            self.assertIn("p99 &lt;test&gt;", text)
            self.assertIn("GETs &amp; successes", text)
            self.assertIn("a&amp;b", text)

    def test_four_hour_soak_requires_full_accounting(self) -> None:
        records = soak_fixture()
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            self.assertEqual(render_results.validate_soak(path), records[-1])

    def test_soak_requires_contiguous_windows_even_when_durations_sum_to_four_hours(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            for offset in (-0.001, 0.001):
                with self.subTest(offset=offset):
                    records = soak_fixture()
                    set_soak_window(records[1], 60.0 + offset)
                    set_soak_window(records[2], 60.0 - offset)
                    write_jsonl(path, records)
                    with self.assertRaisesRegex(render_results.ResultError, "interval 1 window"):
                        render_results.validate_soak(path)

                    # Uneven windows are fine when they share the same boundary.
                    records[1]["elapsed_secs"] = records[1]["window_secs"]
                    write_jsonl(path, records)
                    self.assertEqual(render_results.validate_soak(path), records[-1])

    def test_soak_requires_the_last_boundary_and_summary_to_cover_four_hours(self) -> None:
        records = soak_fixture()
        records[-2]["elapsed_secs"] = 14_399.0
        set_soak_window(records[-2], 59.0)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "final interval"):
                render_results.validate_soak(path)

            summary = records[-1]
            summary["elapsed_secs"] = 14_399.0
            summary["ops_per_sec"] = summary["successes"] / 14_399.0
            summary["attempted_ops_per_sec"] = summary["attempts"] / 14_399.0
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "four-hour run"):
                render_results.validate_soak(path)

    def test_soak_rejects_duplicate_interval_and_summary_fields(self) -> None:
        lines = [json.dumps(row) for row in soak_fixture()]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            for index in (1, -1):
                with self.subTest(index=index):
                    corrupt = lines.copy()
                    corrupt[index] = '{"errors": 8, ' + lines[index][1:]
                    path.write_text("\n".join(corrupt))
                    line = index % len(lines) + 1
                    with self.assertRaisesRegex(render_results.ResultError, f"line {line}: .*duplicate field .*errors"):
                        render_results.validate_soak(path)

    def test_four_hour_soak_rejects_corruptions(self) -> None:
        cases = {
            "metadata": (lambda rows: rows[0].__setitem__("payload_bytes", 16), "metadata payload"),
            "boolean_backoff": (lambda rows: rows[0].update(error_backoff_ms=True), "metadata"),
            "boolean_schema": (lambda rows: rows[1].update(schema_version=True), "schema"),
            "boolean_interval": (lambda rows: rows[1].update(interval=True), "interval"),
            "boolean_recovery": (lambda rows: rows[-1].update(recoveries_total=True), "summary"),
            "float_count": (
                lambda rows: rows[-1].update(errors=float(rows[-1]["errors"])), "summary"
            ),
            "window": (lambda rows: rows[1].__setitem__("window_secs", 30.0), "60-second window"),
            "rate": (lambda rows: rows[1].__setitem__("ops_per_sec", 99.0), "does not match"),
            "rss": (lambda rows: rows[1].__setitem__("rss_bytes", 0), "positive RSS"),
            "quantiles": (lambda rows: rows[1].__setitem__("p99_us", 5), "unordered"),
            "lifecycle": (
                lambda rows: rows[121].__setitem__("recoveries_total", 0),
                "does not reconcile",
            ),
            "summary_count": (
                lambda rows: rows[-1].__setitem__("successes", 1),
                "does not equal interval totals",
            ),
            "summary_rate": (
                lambda rows: rows[-1].__setitem__("ops_per_sec", 1.0),
                "does not match",
            ),
        }
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            for name, (mutate, message) in cases.items():
                with self.subTest(name=name):
                    rows = soak_fixture()
                    mutate(rows)
                    write_jsonl(path, rows)
                    with self.assertRaisesRegex(render_results.ResultError, message):
                        render_results.validate_soak(path)

    def test_four_hour_soak_rejects_reconnect_before_chaos(self) -> None:
        records = soak_fixture(chaos_index=121, reconnect_index=120, recovery_index=121)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "reconnect.*before chaos"):
                render_results.validate_soak(path)

    def test_four_hour_soak_rejects_late_reconnect_and_recovery(self) -> None:
        records = soak_fixture(chaos_index=120, reconnect_index=122, recovery_index=122)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "too late"):
                render_results.validate_soak(path)

    def test_four_hour_soak_allows_next_interval_bounded_recovery(self) -> None:
        records = soak_fixture(chaos_index=120, reconnect_index=121, recovery_index=121)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            self.assertEqual(render_results.validate_soak(path), records[-1])

    def test_four_hour_soak_rejects_a_post_recovery_outage(self) -> None:
        records = soak_fixture()
        interval = records[122]
        interval["operations"] = 0
        interval["attempts"] = 0
        interval["successes"] = 0
        interval["errors"] = 0
        interval["ops_per_sec"] = 0.0
        interval["attempted_ops_per_sec"] = 0.0
        for field in ("p50_us", "p99_us", "p999_us", "max_us"):
            interval[field] = None
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "no successful operations"):
                render_results.validate_soak(path)

    def test_four_hour_soak_rejects_errors_outside_chaos_recovery(self) -> None:
        records = soak_fixture()
        interval = records[200]
        interval["attempts"] += 1
        interval["errors"] += 1
        interval["attempted_ops_per_sec"] = interval["attempts"] / interval["window_secs"]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "outside the chaos/recovery"):
                render_results.validate_soak(path)

    def test_four_hour_soak_rejects_unbounded_rss_growth(self) -> None:
        records = soak_fixture()
        for interval in records[231:241]:
            interval["rss_bytes"] = 100 * 1024 * 1024
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "soak.jsonl"
            write_jsonl(path, records)
            with self.assertRaisesRegex(render_results.ResultError, "RSS tail mean"):
                render_results.validate_soak(path)


class MetadataTests(unittest.TestCase):
    def test_dependency_graph_removes_paths_credentials_and_raw_metadata(self) -> None:
        metadata = {
            "workspace_members": ["path+file:///Users/alice/private/repo#crate@0.1.0"],
            "packages": [
                {
                    "id": "path+file:///Users/alice/private/repo#crate@0.1.0",
                    "name": "crate",
                    "version": "0.1.0",
                    "source": None,
                    "manifest_path": "/Users/alice/private/repo/Cargo.toml",
                },
                {
                    "id": "git+https://alice:secret@example.com/team/repo.git?branch=main#abc",
                    "name": "dependency",
                    "version": "1.2.3",
                    "source": "git+https://alice:secret@example.com/team/repo.git?branch=main#abc",
                },
            ],
            "resolve": {
                "nodes": [
                    {
                        "id": "path+file:///Users/alice/private/repo#crate@0.1.0",
                        "features": ["z", "a"],
                        "deps": [],
                    },
                    {
                        "id": "git+https://alice:secret@example.com/team/repo.git?branch=main#abc",
                        "features": ["default"],
                        "deps": [],
                    },
                ]
            },
        }
        result = sanitize_metadata.sanitize(metadata)
        encoded = json.dumps(result)
        self.assertNotIn("/Users/", encoded)
        self.assertNotIn("alice:secret", encoded)
        self.assertNotIn("manifest_path", encoded)
        self.assertEqual(
            set(result["packages"][0]),
            {"name", "version", "source", "resolved_features"},
        )
        workspace = next(row for row in result["packages"] if row["name"] == "crate")
        self.assertEqual(workspace["source"], "workspace")
        self.assertEqual(workspace["resolved_features"], ["a", "z"])


class FingerprintTests(unittest.TestCase):
    def test_hardware_preflight_requires_numeric_cpu_and_ram(self) -> None:
        execution = execution_fixture()
        execution["hardware"]["logical_cpu_count"] = "8"
        execution["hardware"]["memory_bytes"] = "17179869184"
        with self.assertRaisesRegex(
            execution_fingerprint.FingerprintError, "rerun outside the sandbox"
        ):
            execution_fingerprint.validate_execution(execution)

    def test_fingerprint_is_path_free_and_covers_full_contract(self) -> None:
        fingerprint = execution_fingerprint.build_fingerprint(
            "a" * 40,
            "b" * 64,
            "publication",
            execution_fixture(),
        )
        self.assertEqual(fingerprint["config"]["throughput"]["workloads"], ["set", "get"])
        self.assertEqual(
            fingerprint["config"]["throughput"]["duration_secs"],
            render_results.PUBLICATION_MEASUREMENT_SECS,
        )
        self.assertEqual(
            fingerprint["config"]["soak"]["rss_stability"],
            {
                "tail_window_intervals": render_results.SOAK_RSS_TAIL_WINDOW_INTERVALS,
                "max_growth_bytes": render_results.SOAK_RSS_MAX_GROWTH_BYTES,
                "max_growth_fraction": render_results.SOAK_RSS_MAX_GROWTH_FRACTION,
            },
        )
        leaked = copy.deepcopy(fingerprint["execution"])
        leaked["tools"]["cargo_vv"] = "cargo /Users/alice/private/bin/cargo"
        with self.assertRaisesRegex(execution_fingerprint.FingerprintError, "filesystem path"):
            execution_fingerprint.build_fingerprint(
                "a" * 40, "b" * 64, "publication", leaked
            )

    def test_publication_requires_sixteen_gibibytes_of_memory(self) -> None:
        execution = execution_fixture()
        execution["hardware"]["memory_bytes"] = 16 * 1024**3 - 1
        with self.assertRaisesRegex(
            execution_fingerprint.FingerprintError, "at least 16 GiB"
        ):
            execution_fingerprint.build_fingerprint(
                "a" * 40, "b" * 64, "publication", execution
            )
        execution_fingerprint.build_fingerprint(
            "a" * 40, "b" * 64, "matrix-only", execution
        )


class DiskBudgetTests(unittest.TestCase):
    def _state_fixture(self, root: Path) -> tuple[Path, Path]:
        source_sha = "a" * 40
        state_file = root / ".run-state.json"
        state_file.write_text(
            json.dumps(
                {
                    "schema_version": 2,
                    "source_sha": source_sha,
                    "cargo_lock_sha256": "b" * 64,
                    "mode": "matrix-only",
                    "config": artifact_manifest.PUBLICATION_CONFIG,
                    "execution_fingerprint_sha256": "c" * 64,
                },
                indent=2,
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
        return state_file, root / "workspace" / "target" / f"publication-{source_sha}"

    def test_resume_credits_owned_bytes_but_fresh_run_never_does(self) -> None:
        gib = check_disk_budget.GIB_KIB
        self.assertEqual(
            check_disk_budget.workspace_required_kib(
                resume=False, owned_kib=6 * gib
            ),
            10 * gib,
        )
        self.assertEqual(
            check_disk_budget.workspace_required_kib(
                resume=True, owned_kib=6 * gib
            ),
            4 * gib,
        )

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            paths = {
                "workspace": root / "workspace",
                "temporary": root / "tmp",
                "result": root / "results",
                "target": target,
            }
            for name, path in paths.items():
                if name == "target":
                    continue
                path.mkdir(parents=True, exist_ok=True)
            check_disk_budget.claim_target(target, state_file)
            with mock.patch.object(
                check_disk_budget, "available_kib", return_value=6 * gib
            ), mock.patch.object(
                check_disk_budget, "owned_target_kib", return_value=6 * gib
            ):
                with self.assertRaisesRegex(
                    check_disk_budget.DiskBudgetError, "workspace/build"
                ):
                    check_disk_budget.check_budget(mode="fresh", **paths)
                result = check_disk_budget.check_budget(
                    mode="resume", state_file=state_file, **paths
                )
                self.assertEqual(result["workspace_owned_kib"], 6 * gib)
                self.assertEqual(result["workspace_required_kib"], 4 * gib)

    def test_resume_caps_huge_target_credit_at_six_gib(self) -> None:
        gib = check_disk_budget.GIB_KIB
        self.assertEqual(
            check_disk_budget.workspace_required_kib(
                resume=True, owned_kib=100 * gib
            ),
            4 * gib,
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            workspace = root / "workspace"
            workspace.mkdir()
            check_disk_budget.claim_target(target, state_file)
            with mock.patch.object(
                check_disk_budget, "allocated_kib", return_value=100 * gib
            ):
                self.assertEqual(
                    check_disk_budget.owned_target_kib(
                        workspace, target, state_file
                    ),
                    6 * gib,
                )

    def test_result_directory_is_never_credited(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            workspace = root / "workspace"
            result = root / "results"
            workspace.mkdir()
            result.mkdir()
            (result / "arbitrary-large-file").write_bytes(b"not owned target data")
            check_disk_budget.claim_target(target, state_file)
            with mock.patch.object(
                check_disk_budget, "allocated_kib", return_value=123
            ) as allocated:
                self.assertEqual(
                    check_disk_budget.owned_target_kib(
                        workspace, target, state_file
                    ),
                    123,
                )
            allocated.assert_called_once_with(target)

    def test_resume_rejects_missing_or_mismatched_target_marker(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            workspace = root / "workspace"
            target.mkdir(parents=True)
            with self.assertRaisesRegex(check_disk_budget.DiskBudgetError, "marker"):
                check_disk_budget.owned_target_kib(workspace, target, state_file)

            check_disk_budget.claim_target(target, state_file)
            marker_path = target / check_disk_budget.TARGET_MARKER_NAME
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
            marker["config_sha256"] = "d" * 64
            marker_path.write_text(json.dumps(marker), encoding="utf-8")
            with self.assertRaisesRegex(
                check_disk_budget.DiskBudgetError, "does not match"
            ):
                check_disk_budget.owned_target_kib(workspace, target, state_file)

    def test_fresh_claim_refuses_stale_or_mismatched_target(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            target.mkdir(parents=True)
            (target / "stale-object").write_bytes(b"stale")
            with self.assertRaisesRegex(
                check_disk_budget.DiskBudgetError, "non-empty"
            ):
                check_disk_budget.claim_target(target, state_file)

            (target / "stale-object").unlink()
            check_disk_budget.claim_target(target, state_file)
            marker_path = target / check_disk_budget.TARGET_MARKER_NAME
            marker = json.loads(marker_path.read_text(encoding="utf-8"))
            marker["source_sha"] = "d" * 40
            marker_path.write_text(json.dumps(marker), encoding="utf-8")
            with self.assertRaisesRegex(
                check_disk_budget.DiskBudgetError, "does not match"
            ):
                check_disk_budget.claim_target(target, state_file)

    def test_claim_recovers_an_exact_interrupted_marker(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state_file, target = self._state_fixture(root)
            check_disk_budget.claim_target(target, state_file)
            marker = target / check_disk_budget.TARGET_MARKER_NAME
            partial = marker.with_name(marker.name + ".partial")
            marker.rename(partial)

            check_disk_budget.claim_target(target, state_file)

            self.assertTrue(marker.is_file())
            self.assertFalse(partial.exists())

    def test_disk_budget_rejects_symlinked_target_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            workspace = root / "workspace"
            real_target = root / "real-target"
            temporary_dir = root / "tmp"
            result = root / "results"
            for path in (workspace, real_target, temporary_dir, result):
                path.mkdir()
            target = workspace / "target"
            os.symlink(real_target, target)
            with self.assertRaisesRegex(check_disk_budget.DiskBudgetError, "symlink"):
                check_disk_budget.check_budget(
                    mode="fresh",
                    workspace=workspace,
                    temporary=temporary_dir,
                    result=result,
                    target=target,
                )


class ManifestTests(unittest.TestCase):
    def test_initialize_refuses_unowned_nonempty_directory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result_dir = root / "results"
            result_dir.mkdir()
            (result_dir / "unknown.txt").write_text("mine\n", encoding="utf-8")
            fingerprint_path = root / "fingerprint.json"
            fingerprint = execution_fingerprint.build_fingerprint(
                "a" * 40, "b" * 64, "matrix-only", execution_fixture()
            )
            fingerprint_path.write_text(
                json.dumps(fingerprint, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "no provenance"):
                artifact_manifest.initialize(
                    result_dir,
                    "a" * 40,
                    "matrix-only",
                    "b" * 64,
                    fingerprint_path,
                )

    def test_synthetic_matrix_only_is_resumable_and_exactly_verified(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            artifact_manifest.initialize(
                context["result_dir"],
                context["source_sha"],
                "matrix-only",
                context["lock_sha256"],
                context["fingerprint_path"],
            )
            artifact_manifest.finalize(context["result_dir"])
            artifact_manifest.verify(
                context["result_dir"],
                context["source_sha"],
                "matrix-only",
                context["lock_sha256"],
                context["fingerprint_path"],
            )
            manifest = json.loads(
                (context["result_dir"] / "manifest.json").read_text(encoding="utf-8")
            )
            self.assertTrue(manifest["run_complete"])
            self.assertFalse(manifest["publication_complete"])
            self.assertIn("four_hour_soak_missing", manifest["completion"])
            self.assertEqual(
                {artifact["path"] for artifact in manifest["artifacts"]},
                artifact_manifest.expected_artifact_paths("matrix-only"),
            )

    def test_recorded_verification_is_self_contained(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary), finalize=True)

            artifact_manifest.verify_recorded(context["result_dir"])

            archived_fingerprint = context["result_dir"] / "execution-fingerprint.json"
            fingerprint = json.loads(archived_fingerprint.read_text(encoding="utf-8"))
            fingerprint["execution"]["hardware"]["cpu_model"] = "tampered"
            archived_fingerprint.write_text(
                json.dumps(fingerprint, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "run state does not match"
            ):
                artifact_manifest.verify_recorded(context["result_dir"])

    def test_verify_rejects_extra_manifest_fields(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary), finalize=True)
            manifest_path = context["result_dir"] / "manifest.json"
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["sensitive_note"] = "must not be accepted"
            manifest_path.write_text(
                json.dumps(manifest, indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "missing or unexpected fields"
            ):
                artifact_manifest.verify(
                    context["result_dir"],
                    context["source_sha"],
                    "matrix-only",
                    context["lock_sha256"],
                    context["fingerprint_path"],
                )

    def test_manifest_operations_reject_symlinked_result_root(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            context = prepare_artifact_set(root)
            linked_result = root / "linked-results"
            os.symlink(context["result_dir"], linked_result)
            operations = (
                lambda: artifact_manifest.initialize(
                    linked_result,
                    context["source_sha"],
                    "matrix-only",
                    context["lock_sha256"],
                    context["fingerprint_path"],
                ),
                lambda: artifact_manifest.finalize(linked_result),
            )
            for operation in operations:
                with self.subTest(operation=operation):
                    with self.assertRaisesRegex(artifact_manifest.ManifestError, "root.*symlink"):
                        operation()
            artifact_manifest.finalize(context["result_dir"])
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "root.*symlink"):
                artifact_manifest.verify(
                    linked_result,
                    context["source_sha"],
                    "matrix-only",
                    context["lock_sha256"],
                    context["fingerprint_path"],
                )

    def test_resume_refuses_execution_host_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            context = prepare_artifact_set(root)
            other_path = root / "other-fingerprint.json"
            other = execution_fingerprint.build_fingerprint(
                context["source_sha"],
                context["lock_sha256"],
                "matrix-only",
                execution_fixture(cpu_model="Different CPU"),
            )
            other_path.write_text(
                json.dumps(other, indent=2, sort_keys=True) + "\n", encoding="utf-8"
            )
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "execution host fingerprint"
            ):
                artifact_manifest.initialize(
                    context["result_dir"],
                    context["source_sha"],
                    "matrix-only",
                    context["lock_sha256"],
                    other_path,
                )

    def test_checkpoint_corruption_is_rejected_before_reuse(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            spec = artifact_manifest.checkpoint_specs("matrix-only")[0]
            checkpoint = context["result_dir"] / "checkpoints" / spec["name"]
            rows = json.loads((checkpoint / "result.json").read_text(encoding="utf-8"))
            rows[0]["samples"][0]["commands_per_sec"] = 999_999.0
            (checkpoint / "result.json").write_text(json.dumps(rows), encoding="utf-8")
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "metadata or content hashes"
            ):
                artifact_manifest.verify_checkpoint(
                    checkpoint,
                    spec["name"],
                    "matrix-only",
                    context["fingerprint_sha256"],
                )

    def test_checkpoint_cli_seals_the_exact_logical_command(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            spec = artifact_manifest.checkpoint_specs("matrix-only")[0]
            checkpoint = context["result_dir"] / "checkpoints" / spec["name"]
            (checkpoint / "checkpoint.json").unlink()
            (checkpoint / "checkpoint.json.partial").write_text(
                "interrupted metadata write\n", encoding="utf-8"
            )
            with mock.patch.object(
                sys,
                "argv",
                [
                    "artifact_manifest.py",
                    "checkpoint-finalize",
                    "--checkpoint-dir",
                    str(checkpoint),
                    "--name",
                    spec["name"],
                    "--mode",
                    "matrix-only",
                    "--fingerprint-sha256",
                    context["fingerprint_sha256"],
                    "--",
                    *artifact_manifest.expected_command(spec),
                ],
            ):
                self.assertEqual(artifact_manifest.main(), 0)
            artifact_manifest.verify_checkpoint(
                checkpoint,
                spec["name"],
                "matrix-only",
                context["fingerprint_sha256"],
            )

    def test_finalize_rejects_stray_secret_and_partial_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            (context["result_dir"] / ".credentials.env").write_text(
                "TOKEN=secret\n", encoding="utf-8"
            )
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "unexpected files"):
                artifact_manifest.finalize(context["result_dir"])
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            partial = context["result_dir"] / "checkpoints" / "abandoned.partial"
            partial.mkdir()
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "unexpected directories"
            ):
                artifact_manifest.finalize(context["result_dir"])

    def test_finalize_requires_matrix_latency_labels(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result_dir = prepare_artifact_set(Path(temporary))["result_dir"]
            path = result_dir / "rendered" / "summary.incomplete.json"
            summary = json.loads(path.read_text(encoding="utf-8"))
            summary.pop("matrix_latency", None)
            path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "matrix latency"):
                artifact_manifest.finalize(result_dir)

    def test_legacy_summary_is_only_accepted_for_verification(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result_dir = prepare_artifact_set(Path(temporary))["result_dir"]
            artifact_manifest.regenerate_rendered(
                result_dir, "matrix-only", result_dir / "rendered", summary_schema=2
            )
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "summary schema"):
                artifact_manifest.finalize(result_dir)
            artifact_manifest._verify_rendered_reproduction(
                result_dir, "matrix-only", allow_legacy=True
            )

    def test_finalize_rejects_symlink_and_rendered_corruption(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            os.symlink(
                context["result_dir"] / "commands.txt",
                context["result_dir"] / "commands-link.txt",
            )
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "symlink"):
                artifact_manifest.finalize(context["result_dir"])
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary))
            chart = context["result_dir"] / "rendered" / "p99-vs-concurrency.svg"
            chart.write_text("not derived from raw data\n", encoding="utf-8")
            with self.assertRaisesRegex(
                artifact_manifest.ManifestError, "does not match raw evidence"
            ):
                artifact_manifest.finalize(context["result_dir"])

    def test_publication_refuses_to_seal_a_soak_missing_eight_minutes(self) -> None:
        records = soak_fixture()
        for interval in records[1:-1]:
            set_soak_window(interval, 58.0)
        spec = next(
            item for item in artifact_manifest.checkpoint_specs("publication")
            if item["kind"] == "standalone-soak"
        )
        with tempfile.TemporaryDirectory() as temporary:
            checkpoint = Path(temporary)
            write_jsonl(checkpoint / spec["result_name"], records)
            (checkpoint / "stderr.log").touch()
            with self.assertRaisesRegex(artifact_manifest.ManifestError, "interval 1 window"):
                artifact_manifest.finalize_checkpoint(
                    checkpoint, spec["name"], "publication", "a" * 64,
                    artifact_manifest.expected_command(spec),
                )
            self.assertFalse((checkpoint / "checkpoint.json").exists())

    def test_publication_inventory_adds_only_validated_soak_checkpoint(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            context = prepare_artifact_set(Path(temporary), mode="publication", finalize=True)
            artifact_manifest.verify(
                context["result_dir"],
                context["source_sha"],
                "publication",
                context["lock_sha256"],
                context["fingerprint_path"],
            )
            matrix_paths = artifact_manifest.expected_artifact_paths("matrix-only")
            publication_paths = artifact_manifest.expected_artifact_paths("publication")
            self.assertEqual(
                publication_paths - matrix_paths,
                {
                    "checkpoints/standalone-soak-4h/result.jsonl",
                    "checkpoints/standalone-soak-4h/stderr.log",
                    "checkpoints/standalone-soak-4h/checkpoint.json",
                    "rendered/summary.json",
                },
            )
            self.assertEqual(
                matrix_paths - publication_paths, {"rendered/summary.incomplete.json"}
            )


def weekly_record(client, workload, payload, concurrency, *, commands_per_batch=1):
    row = record(client, workload, payload, concurrency, commands_per_batch=commands_per_batch)
    for sample in row["samples"]:
        sample["elapsed_secs"] *= 0.3
        for field in ("batches_per_sec", "commands_per_sec"):
            sample[field] /= 0.3
    for field in ("batches_per_sec_mean", "batches_per_sec_stddev", "commands_per_sec_mean",
                  "commands_per_sec_stddev", "ops_per_sec_mean", "ops_per_sec_stddev"):
        row[field] /= 0.3
    if client == "redis-tower-mux-replica":
        row["client"] = "RedisTowerMuxReplica"
    return row


def weekly_fixture(package, *, replica=False):
    clients = ("redis-tower-mux", "redis-tower-mux-replica") if replica else (
        render_results.STANDALONE_CLIENTS if package == "standalone-bench"
        else render_results.CLUSTER_CLIENTS)
    rows = [weekly_record(client, workload, payload, concurrency)
        for client in clients for workload in (("Get",) if replica else ("Set", "Get"))
        for payload in (64, 1024, 16384) for concurrency in (1, 32, 128)]
    if package == "standalone-bench":
        rows += [weekly_record(client, "Pipeline", payload, 1, commands_per_batch=100)
            for client in clients for payload in (64, 1024, 16384)]
    return rows


class WeeklyResultValidationTests(unittest.TestCase):
    def validate(self, root, package):
        return validate_weekly_results.validate_weekly(
            root, package, payloads=(64, 1024, 16384), concurrencies=(1, 32, 128),
            runs=3, measurement_secs=3,
        )

    def write_fixtures(self, root):
        for name in ("standalone-bench", "cluster-bench", "cluster-bench-replica"):
            rows = weekly_fixture("cluster-bench" if name.endswith("replica") else name,
                                  replica=name.endswith("replica"))
            (root / f"{name}.json").write_text(json.dumps(rows), encoding="utf-8")

    def test_exact_weekly_defaults_accept_all_cells(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write_fixtures(root)
            self.assertEqual(self.validate(root, "standalone-bench"), 126)
            self.assertEqual(self.validate(root, "cluster-bench"), 90 + 18)

    def test_weekly_rejects_hidden_sample_errors(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write_fixtures(root)
            path = root / "cluster-bench-replica.json"
            raw = path.read_text()
            path.write_text(raw.replace('"run": 1', '"errors": 8, "run": 1', 1))
            with self.assertRaisesRegex(validate_weekly_results.render_results.ResultError,
                                        "duplicate field"):
                self.validate(root, "cluster-bench")

    def test_each_artifact_rejects_incomplete_duplicate_or_extra_cells(self):
        mutations = {
            "missing": lambda rows: rows.pop(),
            "duplicate": lambda rows: rows.append(copy.deepcopy(rows[0])),
            "extra payload": lambda rows: rows[0].update(payload_bytes=65),
            "unknown workload": lambda rows: rows.append(dict(rows[0], workload="Unknown")),
            "mislabelled client": lambda rows: rows[0].update(client="Unknown"),
        }
        for name in ("standalone-bench", "cluster-bench", "cluster-bench-replica"):
            for reason, mutate in mutations.items():
                with self.subTest(artifact=name, reason=reason), tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    self.write_fixtures(root)
                    path = root / f"{name}.json"
                    rows = json.loads(path.read_text())
                    mutate(rows)
                    path.write_text(json.dumps(rows), encoding="utf-8")
                    package = "cluster-bench" if name.endswith("replica") else name
                    with self.assertRaises(validate_weekly_results.render_results.ResultError):
                        self.validate(root, package)

    def test_each_artifact_requires_consistent_raw_samples(self):
        mutations = {
            "missing samples": lambda row: row.pop("samples"),
            "non-object sample": lambda row: row["samples"].__setitem__(0, None),
            "duplicate run": lambda row: row["samples"][0].update(run=2),
            "wrong runs": lambda row: row.update(runs=2),
            "aggregate errors": lambda row: row.update(errors=1),
            "sample errors": lambda row: row["samples"][0].update(errors=1),
            "zero duration": lambda row: row["samples"][0].update(elapsed_secs=0),
            "nonfinite duration": lambda row: row["samples"][0].update(elapsed_secs=float("nan")),
            "outside window": lambda row: row["samples"][0].update(elapsed_secs=30),
            "wrong count": lambda row: row["samples"][0].update(total_commands=1),
            "wrong rate": lambda row: row["samples"][0].update(commands_per_sec=1),
            "wrong mean": lambda row: row.update(commands_per_sec_mean=1),
            "wrong spread": lambda row: row.update(commands_per_sec_stddev=1),
            "unordered quantiles": lambda row: row["samples"][0].update(p90_us=1),
            "wrong max": lambda row: row.update(max_us=51),
        }
        for name in ("standalone-bench", "cluster-bench", "cluster-bench-replica"):
            for reason, mutate in mutations.items():
                with self.subTest(artifact=name, reason=reason), tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    self.write_fixtures(root)
                    path = root / f"{name}.json"
                    rows = json.loads(path.read_text())
                    mutate(rows[0])
                    path.write_text(json.dumps(rows), encoding="utf-8")
                    package = "cluster-bench" if name.endswith("replica") else name
                    with self.assertRaises(validate_weekly_results.render_results.ResultError):
                        self.validate(root, package)

    def test_pipeline_depth_and_strict_replica_identity_are_checked(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write_fixtures(root)
            with self.assertRaises(validate_weekly_results.render_results.ResultError):
                validate_weekly_results.validate_weekly(
                    root, "standalone-bench", payloads=(64, 1024, 16384),
                    concurrencies=(1, 32, 128), runs=3, measurement_secs=3,
                    pipeline_commands=99,
                )
            path = root / "cluster-bench-replica.json"
            rows = json.loads(path.read_text())
            next(row for row in rows if row["client_id"] == "redis-tower-mux-replica")["client"] = "RedisTowerMux"
            path.write_text(json.dumps(rows), encoding="utf-8")
            with self.assertRaises(validate_weekly_results.render_results.ResultError):
                self.validate(root, "cluster-bench")

    def test_cli_returns_success_or_actionable_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.write_fixtures(root)
            command = [sys.executable, str(SCRIPT_DIR / "validate_weekly_results.py"),
                       "--result-dir", str(root), "--package", "cluster-bench",
                       "--payload-sizes", "64,1024,16384", "--concurrency", "1,32,128",
                       "--runs", "3", "--secs", "3"]
            result = subprocess.run(command, capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("108 cells, 324 retained samples", result.stdout)
            (root / "cluster-bench-replica.json").unlink()
            result = subprocess.run(command, capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 1)
            self.assertIn("weekly validation failed", result.stderr)
            self.assertIn("cluster-bench-replica.json", result.stderr)
            self.assertNotIn("Traceback", result.stderr)

    def test_cli_rejects_invalid_expected_matrix_knobs(self):
        for value in ("0", "-1", "nan", "1.5", ""):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                validate_weekly_results.positive_integer(value)
        for value in ("1,1", "1,", "0,1", "nan"):
            with self.subTest(value=value), self.assertRaises(argparse.ArgumentTypeError):
                validate_weekly_results.integer_csv(value)


class WeeklyConfigurationTests(unittest.TestCase):
    def command(self, root, package):
        return [sys.executable, str(SCRIPT_DIR / "validate_weekly_results.py"),
                "--result-dir", str(root), "--package", package]

    def record(self, root, package, *extra):
        command = self.command(root, package) + ["--record-config", "--payload-sizes",
            "64,1024,16384", "--concurrency", "1,32,128", "--runs", "3", "--secs", "3",
            "--warmup", "1", *extra]
        return subprocess.run(command, capture_output=True, text=True, timeout=10)

    def test_recorded_archive_roundtrip_including_replica(self):
        for package in ("standalone-bench", "cluster-bench"):
            with self.subTest(package=package), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                WeeklyResultValidationTests().write_fixtures(root)
                result = self.record(root, package)
                self.assertEqual(result.returncode, 0, result.stderr)
                config = validate_weekly_results.load_configuration(root, package)
                self.assertEqual(config["clients"], list(render_results.STANDALONE_CLIENTS
                    if package == "standalone-bench" else render_results.CLUSTER_CLIENTS))
                self.assertEqual(config["replica_clients"], [] if package == "standalone-bench"
                                 else ["redis-tower-mux", "redis-tower-mux-replica"])
                result = subprocess.run(self.command(root, package) + ["--recorded-config"],
                    capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                rows = json.loads((root / f"{package}.json").read_text())
                rows.pop()
                (root / f"{package}.json").write_text(json.dumps(rows))
                result = subprocess.run(self.command(root, package) + ["--recorded-config"],
                    capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 1)
                self.assertIn("matrix mismatch", result.stderr)

    def test_records_overrides_zero_warmup_and_refuses_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = self.record(root, "standalone-bench", "--payload-sizes", "64",
                "--concurrency", "2", "--runs", "2", "--secs", "1", "--warmup", "0",
                "--pipeline-concurrency", "1,8", "--pipeline-commands", "7")
            self.assertEqual(result.returncode, 0, result.stderr)
            path = root / "configuration.json"
            original = path.read_bytes()
            config = json.loads(original)
            self.assertEqual(config["warmup_secs"], 0)
            self.assertEqual(config["payload_sizes"], [64])
            self.assertEqual(config["concurrencies"], [2])
            self.assertEqual(config["runs"], 2)
            self.assertEqual(config["measurement_secs"], 1)
            self.assertEqual(config["pipeline_concurrencies"], [1, 8])
            self.assertEqual(config["pipeline_commands"], 7)
            self.assertEqual(self.record(root, "standalone-bench").returncode, 1)
            self.assertEqual(path.read_bytes(), original)

    def test_config_rejects_schema_types_missing_extra_and_policy_drift(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.assertEqual(self.record(root, "cluster-bench").returncode, 0)
            config = json.loads((root / "configuration.json").read_text())
            mutations = {
                "schema": lambda c: c.update(schema_version=2),
                "schema bool": lambda c: c.update(schema_version=True),
                "package": lambda c: c.update(package="standalone-bench"),
                "missing": lambda c: c.pop("warmup_secs"),
                "extra": lambda c: c.update(secret="unexpected"),
                "clients": lambda c: c["clients"].pop(),
                "workloads": lambda c: c.update(workloads=["Get"]),
                "replicas": lambda c: c.update(replica_clients=[]),
                "replica workloads": lambda c: c.update(replica_workloads=["Set"]),
            }
            for field in ("runs", "measurement_secs", "pipeline_commands"):
                for value in (0, -1, True, 3.0, "3", None, float("nan")):
                    mutations[f"{field}={value!r}"] = lambda c, f=field, v=value: c.update({f: v})
            for value in (-1, True, 1.0, "1", None):
                mutations[f"warmup={value!r}"] = lambda c, v=value: c.update(warmup_secs=v)
            for field in ("payload_sizes", "concurrencies", "pipeline_concurrencies"):
                for value in ([], [1, 1], [0], [True], [1.0], "1", [None], [[1]]):
                    mutations[f"{field}={value!r}"] = lambda c, f=field, v=value: c.update({f: v})
            for reason, mutate in mutations.items():
                with self.subTest(reason=reason):
                    bad = copy.deepcopy(config)
                    mutate(bad)
                    with self.assertRaises(validate_weekly_results.render_results.ResultError):
                        validate_weekly_results.validate_configuration(bad, "cluster-bench")
            for bad in (None, [], 1, "not config"):
                with self.subTest(root=bad), self.assertRaises(validate_weekly_results.render_results.ResultError):
                    validate_weekly_results.validate_configuration(bad, "cluster-bench")

    def test_recorded_cli_rejects_missing_malformed_and_ambiguous_inputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            command = self.command(root, "cluster-bench") + ["--recorded-config"]
            for content in (None, "{", "[]", '{}', '{"schema_version":NaN}'):
                with self.subTest(content=content):
                    if content is not None:
                        (root / "configuration.json").write_text(content)
                    result = subprocess.run(command, capture_output=True, text=True, timeout=10)
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("weekly validation failed", result.stderr)
                    self.assertNotIn("Traceback", result.stderr)
            for option, value in (("--runs", "3"), ("--secs", "3"), ("--warmup", "1"),
                ("--payload-sizes", "64"), ("--concurrency", "1"),
                ("--pipeline-concurrency", "1"), ("--pipeline-commands", "100")):
                with self.subTest(option=option):
                    result = subprocess.run(command + [option, value], capture_output=True,
                                            text=True, timeout=10)
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("cannot be combined", result.stderr)
            self.assertEqual(subprocess.run(command + ["--record-config"],
                capture_output=True, timeout=10).returncode, 2)

    def test_recorded_configuration_rejects_duplicate_json_fields(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.assertEqual(self.record(root, "cluster-bench").returncode, 0)
            path = root / "configuration.json"
            path.write_text('{"runs":99,' + path.read_text()[1:])
            with self.assertRaisesRegex(validate_weekly_results.render_results.ResultError,
                                        "duplicate field"):
                validate_weekly_results.load_configuration(root, "cluster-bench")


class WeeklyComparisonExecutionTests(unittest.TestCase):
    def run_step(self, package: str, *, existing_lock: bool = False, fail: bool = False,
                 corrupt: str | None = None):
        workflow = (
            SCRIPT_DIR.parent.parent / ".github/workflows/benchmarks.yml"
        ).read_text(encoding="utf-8")
        start = workflow.index("      - name: Run comparison benchmark\n")
        end = workflow.index("      - name: Upload benchmark results\n", start)
        script = textwrap.dedent(workflow[start:end].split("        run: |\n", 1)[1])
        script = script.replace("${{ matrix.package }}", package)
        self.assertNotIn("${{", script)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            tools = root / "tools"
            tools.mkdir()
            scripts = root / "scripts/benchmarks"
            scripts.mkdir(parents=True)
            for name in ("artifact_manifest.py", "sanitize_metadata.py", "render_results.py",
                         "validate_weekly_results.py"):
                if (SCRIPT_DIR / name).exists():
                    (scripts / name).write_text((SCRIPT_DIR / name).read_text(), encoding="utf-8")
            for name in ("standalone-bench", "cluster-bench", "cluster-bench-replica"):
                rows = weekly_fixture("cluster-bench" if name.endswith("replica") else name,
                                      replica=name.endswith("replica"))
                if name == corrupt:
                    rows[0]["errors"] = 1
                (root / f"fixture-{name}.json").write_text(json.dumps(rows), encoding="utf-8")
            if existing_lock:
                (root / "Cargo.lock").write_text("retained lockfile\n", encoding="utf-8")
            stub = f"#!{sys.executable}\n" + textwrap.dedent('''\
                import json, os, sys
                from pathlib import Path

                tool, args = Path(sys.argv[0]).name, sys.argv[1:]
                with Path("calls.jsonl").open("a") as trace:
                    trace.write(json.dumps({"tool": tool, "args": args,
                        "scenario": os.environ.get("BENCH_SCENARIO")}) + "\\n")
                if tool == "cargo" and args[0] == "generate-lockfile":
                    Path("Cargo.lock").write_text("generated lockfile\\n")
                elif tool == "cargo" and args[0] == "metadata":
                    assert "--locked" in args and Path("Cargo.lock").is_file()
                    print(json.dumps({"packages": [{"id": "private-workspace-id",
                        "name": "cluster-bench", "version": "0.0.0", "source": None,
                        "manifest_path": "/private/checkout/Cargo.toml"}],
                        "workspace_members": ["private-workspace-id"],
                        "resolve": {"nodes": [{"id": "private-workspace-id",
                            "features": ["default"]}]}, "workspace_root": "/private/checkout"}))
                elif tool == "cargo" and args[0] == "run":
                    assert "--locked" in args and Path("Cargo.lock").is_file()
                    assert "--include-samples" in args and "--json" in args
                    if os.environ.get("FAIL_MEASUREMENT") == "1":
                        print("fixture measurement failure", file=sys.stderr)
                        sys.exit(23)
                    package = args[args.index("-p") + 1]
                    if os.environ.get("BENCH_SCENARIO") == "replica":
                        package += "-replica"
                    print(Path("fixture-" + package + ".json").read_text())
                elif tool == "git":
                    assert args == ["rev-parse", "HEAD"]
                    print("a" * 40)
                else:
                    assert args in (["-Vv"], ["--version"])
                    print(tool + " fixture version")
                ''')
            for tool in ("cargo", "rustc", "redis-server", "git"):
                executable = tools / tool
                executable.write_text(stub, encoding="utf-8")
                executable.chmod(0o755)
            environment = os.environ.copy()
            environment.pop("BENCH_SCENARIO", None)
            environment.update({
                "PATH": str(tools) + os.pathsep + environment["PATH"],
                "FAIL_MEASUREMENT": "1" if fail else "0",
                "BENCH_SECS": "3", "BENCH_WARMUP": "1", "BENCH_RUNS": "3", "BENCH_PAYLOAD_SIZES": "64,1024,16384",
                "BENCH_CONCURRENCY": "1,32,128", "BENCH_PIPELINE_CONCURRENCY": "1",
                "BENCH_PIPELINE_COMMANDS": "100",
            })
            execution = subprocess.run(
                ["bash", "-e", "-o", "pipefail", "-c", script],
                cwd=root, env=environment, capture_output=True, text=True, timeout=15,
            )
            artifacts = {
                path.name: path.read_bytes()
                for path in (root / "benchmark-results").iterdir()
            }
            calls = [json.loads(line) for line in (root / "calls.jsonl").read_text().splitlines()]
            return execution, artifacts, calls

    def assert_provenance(self, artifacts, *, existing_lock=False):
        expected_lock = b"retained lockfile\n" if existing_lock else b"generated lockfile\n"
        self.assertEqual(artifacts["Cargo.lock"], expected_lock)
        self.assertEqual(artifacts["source-sha.txt"], b"a" * 40 + b"\n")
        for tool in ("cargo", "rust", "redis"):
            self.assertTrue(artifacts[f"{tool}-version.txt"])
        self.assertEqual(json.loads(artifacts["dependencies.json"]), {
            "schema_version": 1,
            "packages": [{"name": "cluster-bench", "version": "0.0.0",
                "source": "workspace", "resolved_features": ["default"]}],
        })
        self.assertNotIn(b"/private/checkout", artifacts["dependencies.json"])
        self.assertNotIn(b"private-workspace-id", artifacts["dependencies.json"])

    def test_weekly_comparisons_preserve_raw_samples_and_locked_resolution(self):
        for package in ("standalone-bench", "cluster-bench"):
            for existing_lock in (False, True):
                with self.subTest(package=package, existing_lock=existing_lock):
                    execution, artifacts, calls = self.run_step(package, existing_lock=existing_lock)
                    self.assertEqual(execution.returncode, 0, execution.stderr)
                    self.assert_provenance(artifacts, existing_lock=existing_lock)
                    generated = [c for c in calls if c["args"][0] == "generate-lockfile"]
                    self.assertEqual(len(generated), 0 if existing_lock else 1)
                    measurements = [c for c in calls if c["args"][0] == "run"]
                    self.assertEqual(len(measurements), 2 if package == "cluster-bench" else 1)
                    self.assertIsNone(measurements[0]["scenario"])
                    if package == "cluster-bench":
                        self.assertEqual(measurements[1]["scenario"], "replica")
                    names = [package] + (["cluster-bench-replica"] if package == "cluster-bench" else [])
                    for name in names:
                        rows = json.loads(artifacts[f"{name}.json"])
                        self.assertEqual(len(rows[0]["samples"]), 3)
                        self.assertIn(f"{name}.log", artifacts)
                    self.assertEqual(len(artifacts), 8 + 2 * len(names))
                    manifest = json.loads(artifacts["weekly-manifest.json"])
                    self.assertEqual(manifest["package"], package)
                    self.assertEqual(set(manifest["files"]), set(artifacts) - {"weekly-manifest.json"})
                    for name, record in manifest["files"].items():
                        self.assertEqual(record["bytes"], len(artifacts[name]))
                        self.assertEqual(record["sha256"], hashlib.sha256(artifacts[name]).hexdigest())

    def test_weekly_archive_verification_requires_the_original_complete_files(self):
        package = "cluster-bench"
        execution, artifacts, _ = self.run_step(package)
        self.assertEqual(execution.returncode, 0, execution.stderr)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, data in artifacts.items():
                (root / name).write_bytes(data)

            def verify(expected):
                result = subprocess.run(
                    WeeklyConfigurationTests().command(root, package) + ["--recorded-config", "--verify-manifest"],
                    capture_output=True, text=True, timeout=10,
                )
                self.assertEqual(result.returncode, expected, result.stderr)
                if expected:
                    self.assertIn("weekly validation failed", result.stderr)
                return result.stderr

            verify(0)
            for name in ["Cargo.lock", "source-sha.txt", "configuration.json", "cluster-bench.log",
                         "cluster-bench-replica.json", "dependencies.json", "weekly-manifest.json"]:
                with self.subTest(name=name):
                    path = root / name
                    path.write_bytes(artifacts[name] + b" ")
                    verify(1)
                    path.write_bytes(artifacts[name])
            extra = root / "old-run.json"
            extra.write_text("[]")
            self.assertIn("unexpected files ['old-run.json']", verify(1))
            extra.unlink()
            metadata = root / "dependencies.json"
            metadata.unlink()
            self.assertIn("missing files ['dependencies.json']", verify(1))
            metadata.symlink_to(root / "configuration.json")
            verify(1)

    def test_failed_measurement_retains_provenance_and_diagnostics(self):
        for package in ("standalone-bench", "cluster-bench"):
            with self.subTest(package=package):
                execution, artifacts, calls = self.run_step(package, existing_lock=True, fail=True)
                self.assertEqual(execution.returncode, 23, execution.stderr)
                self.assertNotIn("weekly-manifest.json", artifacts)
                self.assert_provenance(artifacts, existing_lock=True)
                self.assertIn(b"fixture measurement failure", artifacts[f"{package}.log"])
                self.assertEqual(artifacts[f"{package}.json"], b"")
                self.assertEqual(len([c for c in calls if c["args"][0] == "run"]), 1)

    def test_weekly_configuration_survives_success_and_measurement_failure(self):
        for package in ("standalone-bench", "cluster-bench"):
            for fail in (False, True):
                with self.subTest(package=package, fail=fail), mock.patch.dict(
                    os.environ, {"UNRELATED_SECRET": "do-not-record", "BENCH_OTHER_PATH": "/private/secret"}
                ):
                    execution, artifacts, _ = self.run_step(package, existing_lock=True, fail=fail)
                    self.assertEqual(execution.returncode, 23 if fail else 0, execution.stderr)
                    recorded = artifacts["configuration.json"]
                    config = json.loads(recorded)
                    self.assertEqual(config["schema_version"], 1)
                    self.assertEqual(config["package"], package)
                    self.assertEqual(config["runs"], 3)
                    self.assertEqual(config["measurement_secs"], 3)
                    self.assertEqual(config["warmup_secs"], 1)
                    self.assertEqual(config["payload_sizes"], [64, 1024, 16384])
                    self.assertEqual(config["concurrencies"], [1, 32, 128])
                    self.assertEqual(config["pipeline_concurrencies"], [1])
                    self.assertEqual(config["pipeline_commands"], 100)
                    self.assertNotIn(b"do-not-record", recorded)
                    self.assertNotIn(b"/private/secret", recorded)

    def test_invalid_results_fail_workflow_gate_but_retain_artifacts(self):
        for name in ("standalone-bench", "cluster-bench", "cluster-bench-replica"):
            package = "cluster-bench" if name.endswith("replica") else name
            with self.subTest(corrupt=name):
                execution, artifacts, _ = self.run_step(package, existing_lock=True, corrupt=name)
                self.assertNotEqual(execution.returncode, 0)
                self.assertIn("weekly validation failed", execution.stderr)
                self.assert_provenance(artifacts, existing_lock=True)
                self.assertNotIn("weekly-manifest.json", artifacts)
                self.assertEqual(json.loads(artifacts[f"{name}.json"])[0]["errors"], 1)
                self.assertIn(f"{name}.log", artifacts)


class RunnerContractTests(unittest.TestCase):
    def test_weekly_validator_uses_the_measurement_configuration(self) -> None:
        workflow = (SCRIPT_DIR.parent.parent / ".github/workflows/benchmarks.yml").read_text()
        self.assertIn('  BENCH_PIPELINE_CONCURRENCY: "1"', workflow)
        self.assertIn('  BENCH_PIPELINE_COMMANDS: "100"', workflow)
        for option, variable in (
            ("payload-sizes", "BENCH_PAYLOAD_SIZES"), ("concurrency", "BENCH_CONCURRENCY"),
            ("runs", "BENCH_RUNS"), ("secs", "BENCH_SECS"),
            ("pipeline-concurrency", "BENCH_PIPELINE_CONCURRENCY"),
            ("pipeline-commands", "BENCH_PIPELINE_COMMANDS"),
        ):
            self.assertIn(f'--{option} "${variable}"', workflow)
        self.assertLess(workflow.index("validate_weekly_results.py"),
                        workflow.index("      - name: Upload benchmark results"))
        self.assertLess(workflow.index("--record-config"),
                        workflow.index("cargo run --locked -p ${{ matrix.package }}"))
        self.assertIn('--warmup "$BENCH_WARMUP"', workflow)
        self.assertIn("--recorded-config --result-dir benchmark-results", workflow)

    def test_weekly_benchmark_retains_failure_diagnostics(self) -> None:
        workflow = (
            SCRIPT_DIR.parent.parent / ".github/workflows/benchmarks.yml"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "2> benchmark-results/${{ matrix.package }}.log",
            workflow,
        )
        self.assertIn(
            "2> benchmark-results/cluster-bench-replica.log",
            workflow,
        )
        upload = workflow[workflow.index("      - name: Upload benchmark results") :]
        self.assertIn("        if: always()", upload)
        self.assertIn("          if-no-files-found: warn", upload)

    def test_runner_has_privacy_sleep_and_mode_guards(self) -> None:
        runner = (SCRIPT_DIR / "run_publication.sh").read_text(encoding="utf-8")
        fingerprint = (SCRIPT_DIR / "execution_fingerprint.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")"', runner)
        self.assertIn("caffeinate -ims", runner)
        self.assertNotIn("caffeinate -dimsu", runner)
        self.assertNotIn("uname -a", runner)
        self.assertNotIn("hostname", runner)
        self.assertIn("rerun outside the sandbox", fingerprint)
        self.assertIn("fingerprint-digest", runner)
        self.assertIn("checkpoint-finalize", runner)
        self.assertIn("checkpoint-verify", runner)
        self.assertIn('initial_disk_mode="fresh"', runner)
        self.assertIn('initial_disk_mode="minima"', runner)
        self.assertIn('--mode claim', runner)
        self.assertIn('--mode resume', runner)
        self.assertIn('--state-file "$result_dir/.run-state.json"', runner)
        self.assertLess(
            runner.index('if [[ -f "$result_dir/manifest.json" ]]'),
            runner.index('--mode claim'),
        )
        self.assertEqual(
            check_disk_budget.FRESH_WORKSPACE_KIB, 10 * check_disk_budget.GIB_KIB
        )
        self.assertEqual(
            check_disk_budget.TARGET_CREDIT_CAP_KIB,
            6 * check_disk_budget.GIB_KIB,
        )
        self.assertIn("--workloads", artifact_manifest.commands_text("publication"))
        self.assertIn("--workloads set,get", artifact_manifest.commands_text("publication"))
        self.assertIn('run_mode="publication"', runner)
        self.assertIn('run_mode="matrix-only"', runner)
        self.assertNotIn("RUN_FOUR_HOUR_SOAK", runner)
        contract_text = runner + artifact_manifest.commands_text("publication")
        for variable in (
            "SOAK_MODE",
            "SOAK_CHAOS",
            "SOAK_DURATION_SECS",
            "SOAK_WARMUP_SECS",
            "SOAK_REPORT_INTERVAL_SECS",
            "SOAK_CHAOS_AFTER_SECS",
            "SOAK_CONCURRENCY",
            "SOAK_OPERATION_TIMEOUT_MS",
            "SOAK_ERROR_BACKOFF_MS",
            "SOAK_STARTUP_TIMEOUT_SECS",
            "SOAK_RECOVERY_TIMEOUT_SECS",
            "SOAK_PAYLOAD_BYTES",
            "SOAK_CLUSTER_SLOT",
            "SOAK_CLUSTER_NODE_TIMEOUT_MS",
            "SOAK_STANDALONE_PORT",
        ):
            self.assertGreaterEqual(contract_text.count(variable), 2, variable)

    def test_ci_runs_the_complete_benchmark_contract_suite(self) -> None:
        workflow = (SCRIPT_DIR.parent.parent / ".github/workflows/ci.yml").read_text(
            encoding="utf-8"
        )
        self.assertIn("benchmark-evidence-contract:", workflow)
        self.assertIn("bash -n scripts/benchmarks/run_publication.sh", workflow)
        self.assertIn(
            "ludeeus/action-shellcheck@00cae500b08a931fb5698e11e79bfbd38e612a38",
            workflow,
        )
        self.assertIn(
            "python3 -m unittest discover -s scripts/benchmarks -p 'test_*.py' -v",
            workflow,
        )
        self.assertIn("cargo test -p standalone-bench --bin standalone-bench", workflow)
        self.assertIn("cargo test -p cluster-bench --bin cluster-bench", workflow)
        self.assertIn("cargo test -p soak-bench --lib --bin soak-bench", workflow)
        self.assertIn(
            "cargo test -p standalone-bench -p cluster-bench live_get_payload_integrity -- --ignored --test-threads=1",
            workflow,
        )


if __name__ == "__main__":
    unittest.main()
