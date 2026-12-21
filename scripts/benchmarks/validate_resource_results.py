#!/usr/bin/env python3
"""Record the weekly resource settings or validate an exact resource archive."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

import artifact_manifest
import validate_weekly_results as weekly

ROOT = Path(__file__).resolve().parents[2] / "crates/resource-bench"
MATCHED = "matched-mux-resp2-v1"
SUBJECTS = {"redis-tower": "redis-tower", "redis-rs": "redis", "fred": "fred"}
PROBES = {f"{client}.json": (client, "baseline") for client in SUBJECTS}
PROBES.update({f"{client}-matched.json": (client, MATCHED)
               for client in ("redis-tower-mux", "redis-rs")})
FIELDS = ("connections", "target_ops_per_sec", "warmup_secs", "duration_secs",
          "drain_timeout_ms", "payload_bytes", "runtime_workers", "build_runs")


def require(valid, message):
    if not valid:
        raise ValueError(message)


def configuration(settings):
    require(isinstance(settings, dict) and set(settings) == set(FIELDS), "unexpected resource settings")
    for name, value in settings.items():
        require(type(value) is int and value >= (0 if name == "warmup_secs" else 1),
                f"invalid {name}")
    return dict(schema_version=1, package="resource-bench", settings=settings)


def read_object(path):
    def unique(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), f"duplicate key in {path.name}")
        return obj

    obj = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    require(isinstance(obj, dict), f"expected one object in {path.name}")
    return obj


def checked_report(path, kind):
    # Keep the same jq contracts as the live probe checks. Parse a single
    # document first so a trailing valid report cannot mask an earlier error.
    report = read_object(path)
    result = subprocess.run(["jq", "-e", "-f", str(ROOT / f"validate-{kind}-result.jq")],
                            input=json.dumps(report, allow_nan=False), text=True,
                            stdout=subprocess.DEVNULL)
    require(result.returncode == 0, f"invalid {path.name}")
    return report


def validate(directory, manifest):
    record = read_object(directory / "configuration.json")
    settings = record["settings"]
    require(record == configuration(settings) and type(record["schema_version"]) is int,
            "invalid resource configuration")
    build = checked_report(directory / "build-footprint.json", "build")
    require(build["git_sha"] == manifest["source_sha"] and build["git_dirty"] is False,
            "source revision mismatch or dirty build")
    require(build["cargo_lock_sha256"] == manifest["files"]["Cargo.lock"]["sha256"],
            "build lock mismatch")
    require(type(build["runs_per_client"]) is int and build["runs_per_client"] == settings["build_runs"],
            "unexpected build count")
    require({item["client"]: item["dependency"] for item in build["artifacts"]} == SUBJECTS,
            "missing or repeated build subject")
    for key, filename in (("rustc_version", "rust-version.txt"), ("cargo_version", "cargo-version.txt")):
        require(build[key] == (directory / filename).read_text(encoding="utf-8").strip(),
                f"toolchain mismatch for {key}")

    matched = []
    features = {}
    inputs = {key: settings[key] for key in FIELDS if key != "build_runs"}
    for filename, (client, profile) in PROBES.items():
        probe = checked_report(directory / filename, "probe")
        require(probe["client"] == client and probe["policy"]["transport"] == "tcp",
                f"incorrect client or transport in {filename}")
        require(probe["config"] == dict(inputs, profile=profile, redis_endpoint="<redacted>"),
                f"configuration mismatch in {filename}")
        require((probe["os"], probe["arch"]) == (build["os"], build["arch"]),
                f"platform mismatch in {filename}")
        if profile == MATCHED:
            matched.append({k: v for k, v in probe["policy"].items() if k != "client_path"})
        else:
            features[client] = probe["client_features"]
    require(matched[0] == matched[1], "matched probe policies differ")
    for item in build["artifacts"]:
        require(features[item["client"]] == item["client_features"], "build features differ from probe")


def run(directory, *, record=False, verify=False):
    artifact_manifest._require_result_directory(directory)
    if record:
        values = {key: int(os.environ["RESOURCE_" + key.upper()]) for key in FIELDS}
        data = configuration(values)
        with (directory / "configuration.json").open("x", encoding="utf-8") as output:
            json.dump(data, output, indent=2, sort_keys=True)
        return
    files = set(PROBES) | {"Cargo.lock", "configuration.json", "source-sha.txt", "redis-version.txt",
                           "rust-version.txt", "cargo-version.txt", "build-footprint.json"}
    data = weekly.inventory_bytes(directory, "resource-bench", files, verify=verify)
    path = directory / weekly.WEEKLY_MANIFEST
    if verify:
        artifact_manifest._require_regular_file(path)
        require(path.read_bytes() == data, "resource manifest mismatch")
    validate(directory, json.loads(data))
    if not verify:
        with path.open("xb") as output:
            output.write(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result-dir", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--record-config", action="store_true")
    mode.add_argument("--write-manifest", action="store_true")
    mode.add_argument("--verify-manifest", action="store_true")
    args = parser.parse_args()
    try:
        run(args.result_dir, record=args.record_config, verify=args.verify_manifest)
    except (ValueError, KeyError, TypeError, RecursionError, OSError) as error:
        print(f"resource validation failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
