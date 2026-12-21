"""Executable contracts for resource profile identity and accounting."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import validate_resource_results as resources

ROOT = Path(__file__).resolve().parents[2]
FILTER = ROOT / 'crates/resource-bench/validate-probe-result.jq'


def matched(client='redis-tower-mux'):
    report = json.loads((ROOT / 'crates/resource-bench/tests/fixtures/probe-valid.json').read_text())
    report['schema_version'] = 4
    report['client'] = client
    report['config'].update(profile='matched-mux-resp2-v1', runtime_workers=2)
    report['client_features'] = {
        'harness_feature': 'client-redis-rs' if client == 'redis-rs' else 'client-redis-tower',
        'dependency_default_features': False,
        'dependency_features': ['tokio-comp'] if client == 'redis-rs' else []}
    report['policy'] = {
        'transport': 'tcp',
        'client_path': 'redis-rs-multiplexed' if client == 'redis-rs' else 'redis-tower-multiplexed',
        'protocol_selection': 'resp2', 'socket_policy': 'matched-v1',
        'tcp_nodelay': True, 'keepalive': {'idle_secs': 60, 'interval_secs': 10, 'probes': 3},
        'physical_connections': report['config']['connections'], 'inflight_per_socket': 1,
        'runtime_workers': 2, 'measurement_model': 'completion-gated-staggered-get'}
    return report


class ResourceProfiles(unittest.TestCase):
    def accepts(self, report):
        return subprocess.run(['jq', '-e', '-f', str(FILTER)], input=json.dumps(report),
                              text=True, capture_output=True).returncode == 0

    def test_matched_subjects(self):
        for client in ('redis-tower-mux', 'redis-rs'):
            with self.subTest(client=client):
                self.assertTrue(self.accepts(matched(client)))

    def test_target_bounds_attempts_but_does_not_guarantee_delivery(self):
        report = matched()
        report['config']['target_ops_per_sec'] = 8
        cpu = report['cpu']
        cpu['target_ops_per_sec'] = 8
        for attempts, accepted in [(5, True), (8, True), (9, False)]:
            cpu.update(attempted_ops=attempts, successful_ops=attempts,
                       attempted_ops_per_sec=attempts / cpu['launch_window_seconds'],
                       achieved_ops_per_sec=attempts / cpu['wall_seconds'])
            with self.subTest(attempts=attempts):
                self.assertEqual(self.accepts(report), accepted)

    def test_rejects_policy_drift(self):
        original = matched()
        for section, field, value in [
            ('policy', 'transport', 'unix'),
            ('policy', 'tcp_nodelay', False), ('policy', 'protocol_selection', 'resp3'),
            ('policy', 'client_path', 'redis-tower-direct'), ('policy', 'runtime_workers', 3),
            ('policy', 'physical_connections', 7), ('policy', 'inflight_per_socket', 2),
            ('policy', 'socket_policy', 'redis-rs-default'), ('config', 'profile', 'unknown'),
            ('config', 'runtime_workers', 0), ('client_features', 'harness_feature', 'client-fred'),
            ('client_features', 'dependency_features', ['unexpected'])]:
            report = copy.deepcopy(original)
            report[section][field] = value
            with self.subTest(field=field):
                self.assertFalse(self.accepts(report))

    def test_rejects_missing_policy_fields(self):
        for field in matched()['policy']:
            report = matched()
            del report['policy'][field]
            with self.subTest(field=field):
                self.assertFalse(self.accepts(report))

    def test_rejects_wrong_subject_and_failures(self):
        for field, value in [('client', 'redis-tower'), ('schema_version', 3)]:
            report = matched()
            report[field] = value
            self.assertFalse(self.accepts(report))
        for field in ('errors', 'cutoff_ops'):
            report = matched()
            report['cpu'][field] = 1
            self.assertFalse(self.accepts(report))
        report = matched()
        report['policy']['keepalive']['idle_secs'] = 1
        self.assertFalse(self.accepts(report))

    def test_unix_baseline_has_no_tcp_options(self):
        report = json.loads((ROOT / 'crates/resource-bench/tests/fixtures/probe-valid.json').read_text())
        report['policy'].update(transport='unix', socket_policy='not-applicable-unix',
                                tcp_nodelay=None, keepalive=None)
        self.assertTrue(self.accepts(report))
        report['policy']['tcp_nodelay'] = True
        self.assertFalse(self.accepts(report))

    def test_rejects_impossible_cpu_and_wall_drain_accounting(self):
        for mutation in ('negative_cpu', 'short_wall', 'wrong_drain'):
            report = matched()
            cpu = report['cpu']
            if mutation == 'negative_cpu':
                cpu['process_cpu_seconds'] = -1
                cpu['process_cpu_percent'] = -100 / cpu['wall_seconds']
            elif mutation == 'short_wall':
                cpu['wall_seconds'] = 0.1
                cpu['achieved_ops_per_sec'] = cpu['successful_ops'] / 0.1
                cpu['process_cpu_percent'] = 100 * cpu['process_cpu_seconds'] / 0.1
            else:
                cpu['drain_seconds'] = 1
            with self.subTest(mutation=mutation):
                self.assertFalse(self.accepts(report))


class ResourceArchives(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.results = Path(temp.name)
        template = json.loads((FILTER.parent / 'tests/fixtures/probe-valid.json').read_text())
        inputs = dict(template['config'], build_runs=1)
        env = {'RESOURCE_' + name.upper(): str(inputs[name]) for name in resources.FIELDS}
        with patch.dict(os.environ, env, clear=True):
            resources.run(self.results, record=True)
        for name, value in [('Cargo.lock', 'lock'), ('source-sha.txt', 'a' * 40),
                            ('redis-version.txt', 'Redis'), ('cargo-version.txt', 'cargo'),
                            ('rust-version.txt', 'rust')]:
            (self.results / name).write_text(value + '\n', encoding='utf-8')
        artifacts = []
        for client, dependency in resources.SUBJECTS.items():
            report = copy.deepcopy(template)
            report['client'] = client
            if client != 'redis-tower':
                report['policy'].update(client_path='redis-rs-multiplexed' if client == 'redis-rs' else 'fred',
                                        socket_policy='redis-rs-default' if client == 'redis-rs' else 'fred-default-uninspected',
                                        tcp_nodelay=False if client == 'redis-rs' else None, keepalive=None)
                report['client_features'].update(harness_feature='client-' + client,
                                                 dependency_features=['tokio-comp'] if client == 'redis-rs' else ['i-keys'])
            self.write(client + '.json', report)
            artifacts.append(dict(client=client, dependency=dependency, dependency_version='1',
                                  client_features=report['client_features'], clean_build_seconds=[1],
                                  resolved_dependency_graph='$WORKSPACE [build-dependencies]',
                                  stripped_binary_bytes=1, unstripped_binary_bytes=2))
        self.build = dict(schema_version=3, os='linux', arch='x86_64', git_dirty=False,
                          cargo_version='cargo', rustc_version='rust', git_sha='a' * 40,
                          cargo_lock_sha256=hashlib.sha256(b'lock\n').hexdigest(), runs_per_client=1,
                          resolved_dependency_versions=dict.fromkeys(resources.SUBJECTS.values(), '1'),
                          artifacts=artifacts)
        self.write('build-footprint.json', self.build)
        for client in ('redis-rs', 'redis-tower-mux'):
            self.write(client + '-matched.json', matched(client))

    def write(self, name, data):
        (self.results / name).write_text(json.dumps(data), encoding='utf-8')

    def test_roundtrip_and_exact_contents(self):
        resources.run(self.results)
        resources.run(self.results, verify=True)
        with self.assertRaises(ValueError):
            resources.run(self.results)
        (self.results / 'redis-version.txt').write_text('changed', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'manifest mismatch'):
            resources.run(self.results, verify=True)

    def test_build_provenance_is_bound_to_recorded_inputs(self):
        for key, wrong in [('git_dirty', True), ('git_sha', 'b' * 40), ('cargo_lock_sha256', '0' * 64),
                           ('runs_per_client', 2), ('rustc_version', 'different'),
                           ('artifacts', self.build['artifacts'][:1] * 3)]:
            self.write('build-footprint.json', {**self.build, key: wrong})
            with self.subTest(key=key), self.assertRaises(ValueError):
                resources.run(self.results)
            self.assertFalse((self.results / 'weekly-manifest.json').exists())

    def test_wrong_subject_profile_and_config(self):
        baseline = (self.results / 'redis-rs.json').read_text()
        for value in [(self.results / 'fred.json').read_text(), json.dumps(matched('redis-rs')),
                      baseline + baseline, baseline.replace('"warmup_secs": 0', '"warmup_secs": 3'),
                      baseline.replace('"errors": 0', '"errors": 1'),
                      baseline.replace('"errors": 0', '"errors": 1, "errors": 0')]:
            self.assertNotEqual(value, baseline)
            (self.results / 'redis-rs.json').write_text(value)
            with self.assertRaises(ValueError):
                resources.run(self.results)
            self.assertFalse((self.results / 'weekly-manifest.json').exists())

    def test_missing_unexpected_and_linked_files(self):
        original = self.results / 'redis-rs.json'
        extra = self.results / 'extra.json'
        extra.write_bytes(original.read_bytes())
        with self.assertRaises(ValueError):
            resources.run(self.results)
        extra.unlink()
        original.unlink()
        with self.assertRaises(ValueError):
            resources.run(self.results)
        original.symlink_to('fred.json')
        with self.assertRaisesRegex(ValueError, 'symlink'):
            resources.run(self.results)


if __name__ == '__main__':
    unittest.main()
