#!/usr/bin/env python3
"""Validate one retained cluster-bench reshard or failover pair offline."""

import argparse
import json
import math
from pathlib import Path
import re
import sys

TOWER = "RedisTowerMux"
REDIS_RS = "RedisRsAsync"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique_fields(pairs):
    result = {}
    for name, value in pairs:
        require(name not in result, f"duplicate field {name!r}")
        result[name] = value
    return result


def reject_constant(value):
    raise ValueError(f"invalid JSON number {value}")


def expect(row, **values):
    for field, expected in values.items():
        value = row[field]
        require(type(value) is type(expected) and value == expected,
                f"{field} must be {expected!r}")


def count(row, field):
    value = row[field]
    require(type(value) is int and 0 <= value < 2**64, f"invalid count {field}")
    return value


def metric(row, field, *, signed=False):
    value = row[field]
    require(type(value) in (int, float) and math.isfinite(value) and (signed or value >= 0),
            f"invalid measurement {field}")
    return value


def same_measurement(row, field, expected):
    if expected is None:
        expect(row, **{field: None})
    else:
        actual = metric(row, field, signed=True)
        require(math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9),
                f"{field} inconsistent with reported values")


def validate_policy(row, protocol, profile):
    tower = row["client"] == TOWER
    if protocol == "client-defaults":
        protocol = "auto" if tower else "resp2"
    expect(row, configured_protocol=protocol)
    policy = row["configured_policy"]
    explicit = profile == "socket-deadlines-v1"
    keepalive = tower or explicit
    expect(policy, profile=profile, fully_matched_failure_policy=False,
           tcp_nodelay=keepalive,
           keepalive_idle_ms=60000 if keepalive else None,
           keepalive_interval_ms=10000 if keepalive else None,
           keepalive_probes=3 if keepalive else None,
           connect_timeout_ms=1000 if explicit or not tower else None,
           response_timeout_ms=2000 if explicit else None,
           overall_response_timeout_ms=2000 if explicit and not tower else None,
           max_redirects=5 if tower else None, reconnect_retries=3 if tower else None,
           cluster_retries=None if tower else 16, max_batch_size=100 if tower else None,
           batch_window_ms=0 if tower else None, queue_capacity=1024 if tower else None)
    for key in ("provenance", "connect_boundary", "response_boundary", "retry_policy", "internal_policy"):
        require(isinstance(policy[key], str) and policy[key].strip(), f"missing {key}")
    if not tower:
        expect(row, redirects=None, topology_refreshes=None)
        return
    for field in ("ask", "moved"):
        count(row["redirects"], field)
    refresh = row["topology_refreshes"]
    total = sum(count(refresh, field) for field in ("success", "partial", "error"))
    mean = metric(refresh, "mean_duration_ms")
    maximum = metric(refresh, "max_duration_ms")
    require(mean <= maximum and (total or maximum == 0), "inconsistent refresh durations")


def covers_ms(elapsed, minimum):
    # Adding separately rounded millisecond values can shift the last few bits.
    return elapsed >= minimum or math.isclose(elapsed, minimum, rel_tol=1e-15)


def validate_accounting(row):
    for phase in ("warmup", "stable", "churn", "recovery"):
        failures = row[phase + "_failures"]
        require(set(failures) == {"client", "invalid_payload", "unresolved"},
                f"invalid {phase} failure categories")
        expect(failures, invalid_payload=0, unresolved=0)
        errors = count(failures, "client")
        if phase != "warmup":
            expect(row, **{phase + "_errors": errors})
            successes = count(row, phase + "_successes")
            require(successes + errors > 0, f"empty {phase} phase")
    expect(row, stable_errors=0, first_success_runs=1)
    require(row["recovery_successes"] > 0, "no useful recovery work")
    dropped = row["churn_errors"] + row["recovery_errors"]
    expect(row, dropped_ops=dropped)
    successes = row["churn_successes"] + row["recovery_successes"]
    same_measurement(row, "churn_error_rate_pct", dropped / (dropped + successes) * 100)
    first_success = metric(row, "time_to_first_success_ms_mean")

    # The conservative churn window starts before the confirmed fault.
    # Errors before confirmation affect dropped_ops but not runs_with_errors.
    error_runs = count(row, "runs_with_errors")
    require(error_runs <= min(1, dropped) and (error_runs or not row["recovery_errors"]),
            "inconsistent post-trigger error count")
    expect(row, recovered_after_error_runs=error_runs)
    if error_runs:
        recovery = metric(row, "recovery_after_error_ms_mean")
        span = metric(row, "error_window_ms_mean")
        require(dropped >= 2 or span == 0, "one error cannot span multiple timestamps")
        # With just one success, the first success and the first one after the
        # last error must coincide. The first error can be as early as the trigger.
        if successes == 1:
            require(covers_ms(first_success, span + recovery),
                    "first success is too early for the reported error window and recovery")
    else:
        expect(row, recovery_after_error_ms_mean=None, error_window_ms_mean=None)


def validate_tails(row):
    for tail in ("p99", "p999"):
        stable = metric(row, f"stable_{tail}_us_mean")
        churn_field = f"churn_{tail}_us_mean"
        delta = None
        if row["churn_successes"]:
            delta = metric(row, churn_field) - stable
        else:
            expect(row, **{churn_field: None})
        same_measurement(row, f"{tail}_delta_us_mean", delta)
        percent = delta / stable * 100 if delta is not None and stable else None
        same_measurement(row, f"{tail}_delta_pct_mean", percent)
    for phase in ("stable", "churn"):
        if row[phase + "_successes"]:
            require(row[phase + "_p99_us_mean"] <= row[phase + "_p999_us_mean"],
                    f"unordered {phase} percentiles")


def event(row, scenario, slot, base_port):
    duration = metric(row, "event_duration_ms_mean")
    convergence = metric(row, "topology_convergence_ms_mean")
    require(0 < convergence <= duration and metric(row, "event_duration_ms_stddev") == 0,
            "invalid event or convergence duration")
    if not row["churn_successes"]:
        # The trigger precedes convergence. Recovery starts after the event ends.
        # Add to the earlier timestamp to avoid subtracting nearly equal durations.
        require(covers_ms(convergence + row["time_to_first_success_ms_mean"], duration),
                "first success predates the recovery phase")
    changes = row["topology_changes"]
    require(isinstance(changes, list) and len(changes) == 1, "expected one topology change")
    detail = "migrated 1 keys" if scenario == "reshard" else r"killed fixture node ([0-5])"
    endpoint = r"127\.0\.0\.1:([1-9][0-9]{0,4})"
    match = re.fullmatch(rf"slot {slot}: {endpoint} -> {endpoint} \({detail}\)", changes[0])
    require(match, "unexpected topology change for slot or scenario")
    old, new = (int(port) - base_port for port in match.groups()[:2])
    require(0 <= old < 6 and 0 <= new < 6 and old != new, "expected a new fixture owner")
    if scenario == "failover":
        require(int(match.group(3)) == old, "killed node was not the old owner")
    return changes[0], duration, convergence


def validate(rows, *, scenario, slot, workload, concurrency, profile, protocol, base_port=17800):
    require(1 <= base_port <= 65535 - 10000 - 5, "invalid fixture base port")
    require(0 <= slot < 16384 and concurrency > 0, "invalid expected slot or concurrency")
    require(isinstance(rows, list) and len(rows) == 2 and all(isinstance(r, dict) for r in rows),
            "expected exactly two client reports")
    events = []
    probe_support = set()
    clients = set()
    for row in rows:
        try:
            name = row["client"]
            require(name in (TOWER, REDIS_RS) and name not in clients, "unexpected or repeated client")
            clients.add(name)
            expect(row, schema_version=1, runs=1, scenario=scenario, workload=workload,
                   concurrency=concurrency)
            validate_policy(row, protocol, profile)
            # The producer reports !cfg!(windows), independent of the reader's platform.
            supported = row["configured_policy"]["keepalive_probes_supported"]
            require(isinstance(supported, bool), "invalid keepalive_probes_supported")
            probe_support.add(supported)
            validate_accounting(row)
            validate_tails(row)
            events.append(event(row, scenario, slot, base_port))
        except (KeyError, TypeError, ValueError, OverflowError) as error:
            raise ValueError(f"{row.get('client', 'report')}: {error}") from error
    require(len(probe_support) == 1, "clients disagree on keepalive probe support")
    require(events[0] == events[1], "clients disagree on topology event or timing")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("--scenario", choices=["reshard", "failover"], required=True)
    parser.add_argument("--workload", choices=["get", "set"], required=True)
    parser.add_argument("--slot", type=int, required=True)
    parser.add_argument("--base-port", type=int, default=17800)
    parser.add_argument("--concurrency", type=int, required=True)
    parser.add_argument("--protocol", choices=["client-defaults", "resp2", "resp3"], required=True)
    parser.add_argument("--profile", choices=["client-defaults", "socket-deadlines-v1"], required=True)
    options = vars(parser.parse_args())
    path = options.pop("report")
    try:
        rows = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields,
                          parse_constant=reject_constant)
        validate(rows, **options)
    except (OSError, ValueError, RecursionError) as error:
        print(f"churn validation failed: {error}", file=sys.stderr)
        return 1
    print(f"Validated one {options['scenario']} pair for slot {options['slot']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
