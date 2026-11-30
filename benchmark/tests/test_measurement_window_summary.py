"""The public report must use one half-open measurement window."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from benchmark.logs import LogParser
from benchmark.measurements import format_clock_metrics
from test_clock_measurements import EPOCH_US, PLAN, client, line, primary, worker


class MeasurementWindowSummaryTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / 'measurement-window.json').write_text(json.dumps(PLAN))
        (self.root / 'client-0-0.log').write_text(client())
        (self.root / 'worker-0-0.log').write_text(worker())
        pool = patch('benchmark.logs.Pool')
        self.addCleanup(pool.stop)
        pool.start().return_value.__enter__.return_value.map.side_effect = (
            lambda function, values: list(map(function, values)))

    def write_primary(self, replica, log):
        (self.root / f'primary-{replica}.log').write_text(log)

    def parser(self):
        return LogParser.process(str(self.root))

    def test_both_tps_use_the_full_plan_and_latency_requires_both_endpoints(self):
        first = primary({'batchA=': 4_000_000, 'batchB=': 6_000_000, 'batchC=': 8_000_000})
        for final_ms, ready_ms in ((4000, 1999), (6000, 2000), (8000, 7999)):
            first = first.replace(f'@ {EPOCH_US // 1000 + final_ms} ',
                                  f'@ {EPOCH_US // 1000 + ready_ms} ')
        first += line(EPOCH_US + 1_500_000, 'Created B1(author) -> batchB=')
        first += line(EPOCH_US + 3_000_000, 'Created B2(author) -> batchC=')
        self.write_primary(0, first)
        self.write_primary(1, primary({'batchB=': 6_500_000}))
        parser = self.parser()
        metrics = parser.clock_metrics()
        self.assertIn('measurement_window', metrics)
        window = metrics['measurement_window']
        self.assertEqual(window['seconds'], 6)
        self.assertAlmostEqual(window['consensus']['tps'], 5 / 6)
        self.assertEqual(window['consensus']['proposal_to_ready']['count'], 1)
        self.assertEqual(window['consensus']['proposal_to_ready']['p50_ms'], 4999)
        e2e = window['end_to_end']
        self.assertAlmostEqual(e2e['tps'], 5 / 12)
        self.assertEqual(e2e['release_to_final']['count'], 2)
        self.assertEqual(e2e['release_to_final']['p50_ms'], 3000)
        self.assertEqual(e2e['release_to_final']['p99_ms'], 3500)
        self.assertIn('Consensus TPS: 0.833 tx/s', parser.result(orca_window=True))
        self.assertIn('End-to-end latency P99: 3,500.000 ms', parser.result(orca_window=True))
        self.assertIn('Consensus TPS: 0.833 tx/s', format_clock_metrics(metrics))

    def test_bullshark_report_uses_observed_span_and_earliest_final_commits(self):
        first = primary({'batchA=': 4_000_000, 'batchB=': 8_600_000})
        first = first.replace(f'@ {EPOCH_US // 1000 + 8600} ',
                              f'@ {EPOCH_US // 1000 + 3500} ')
        first += line(EPOCH_US + 500_000, 'Created B1(author) -> batchA=')
        first += line(EPOCH_US + 2_500_000, 'Created B1(author) -> batchB=')
        self.write_primary(0, first)
        self.write_primary(1, primary({'batchA=': 5_000_000, 'batchB=': 8_500_000}))
        (self.root / 'measurement-window.json').unlink()

        parser = LogParser.process(str(self.root), use_clock_plan=False)
        report = parser.result()
        self.assertIn('Summary calculation: Bullshark', report)
        self.assertIn('Consensus duration: 8.000 s', report)
        self.assertIn('Consensus TPS: 0 tx/s', report)
        self.assertIn('Consensus BPS: 38 B/s', report)
        self.assertIn('Consensus latency P99: 6,000 ms', report)
        self.assertIn('End-to-end duration: 8.500 s', report)
        self.assertIn('End-to-end TPS: 0 tx/s', report)
        self.assertIn('End-to-end BPS: 35 B/s', report)
        self.assertIn('End-to-end latency: 4,250 ms', report)
        self.assertIn('End-to-end latency P50: 3,000 ms', report)
        self.assertIn('End-to-end latency P99: 5,500 ms', report)

        saved = self.root / 'result.txt'
        parser.print(str(saved))
        self.assertEqual(saved.read_text(), report)
        data = json.loads(saved.with_suffix('.txt.metrics.jsonl').read_text())
        self.assertAlmostEqual(data['bullshark_summary']['end_to_end']['tps'], 3 / 8.5)
        self.assertEqual(data['bullshark_summary']['end_to_end']['latency']['p99_ms'], 5500)

    def test_counts_starts_inputs_and_decisions_independently_per_replica_round(self):
        first = primary({'batchB=': 6_000_000})
        for at, message in (
                (0, 'Benchmark ABA lifecycle version 1'),
                (1_500_000, 'Benchmark ABA started round 16'),
                (2_000_000, 'ABA duration round 16 ms 500'),
                (2_000_000, 'Benchmark ABA started round 17'),
                (2_050_000, 'Benchmark ABA local input round 17 value One'),
                (2_200_000, 'ABA duration round 17 ms 200'),
                (2_200_000, 'ABA duration round 17 ms 200'),
                (4_000_000, 'Benchmark ABA started round 18'),
                (4_100_000, 'Benchmark ABA local input round 18 value Zero'),
                (8_000_000, 'ABA duration round 18 ms 4000')):
            first += line(EPOCH_US + at, message)
        self.write_primary(0, first)
        second = primary({}) + line(EPOCH_US, 'Benchmark ABA lifecycle version 1')
        second += line(EPOCH_US + 2_100_000, 'Benchmark ABA started round 17')
        second += line(EPOCH_US + 2_400_000, 'ABA duration round 17 ms 300')
        self.write_primary(1, second)
        metrics = self.parser().clock_metrics()
        self.assertIn('measurement_window', metrics)
        aba = metrics['measurement_window']['aba']
        self.assertEqual(aba['starts'], 3)
        self.assertEqual(aba['local_inputs'], 2)
        self.assertEqual(aba['decisions'], 3)
        self.assertEqual(aba['distinct_decided_rounds'], 2)
        self.assertEqual(aba['carry_in_decisions'], 1)
        self.assertEqual(aba['started_without_decision_by_end'], 1)
        self.assertEqual(aba['duration']['count'], 2)
        self.assertEqual(aba['duration']['p99_ms'], 300)
        self.assertEqual(aba['local_input_to_decision']['count'], 1)
        self.assertEqual(aba['local_input_to_decision']['p99_ms'], 150)

    def test_old_elapsed_milliseconds_cannot_resolve_a_start_on_the_boundary(self):
        log = primary({}) + line(EPOCH_US + 2_100_000, 'ABA duration round 1 ms 100')
        log += line(EPOCH_US + 2_099_000, 'ABA duration round 2 ms 100')
        log += line(EPOCH_US + 2_101_000, 'ABA duration round 3 ms 100')
        log += line(EPOCH_US + 8_000_000, 'ABA duration round 4 ms 6500')
        self.write_primary(0, log)
        metrics = self.parser().clock_metrics()
        self.assertIn('measurement_window', metrics)
        aba = metrics['measurement_window']['aba']
        self.assertIsNone(aba['starts'])
        self.assertIsNone(aba['local_inputs'])
        self.assertIsNone(aba['started_without_decision_by_end'])
        self.assertEqual(aba['decisions'], 3)
        self.assertEqual(aba['ambiguous_start_decisions'], 1)
        self.assertEqual(aba['carry_in_decisions'], 1)
        self.assertEqual(aba['duration']['count'], 1)
        self.assertEqual(aba['duration']['max_ms'], 100)

    def test_header_latency_and_commit_rule_ratios_exclude_other_periods(self):
        log = primary({'batchB=': 6_000_000})
        for at, message in (
                (0, 'Header created round 1 digest X='),
                (1_000_000, 'Commit rule stats leader X= rule 1 outcome commit blocks 4'),
                (2_000_000, 'Header created round 2 digest Y='),
                (3_000_000, 'Leader commit-ready round 2 digest Y= at ' + str(EPOCH_US // 1000 + 3000)),
                (4_000_000, 'Header committed round 2 digest Y= leader true'),
                (4_000_000, 'Commit rule stats leader Y= rule 2 outcome commit blocks 2'),
                (7_000_000, 'Header committed round 1 digest X= leader true'),
                (8_000_000, 'Commit rule stats leader round-3 rule 3 outcome skip blocks 0')):
            log += line(EPOCH_US + at, message)
        self.write_primary(0, log)
        report = self.parser().result(orca_window=True)
        self.assertIn('All committed headers latency: 2,000.000 ms', report)
        self.assertIn('Rule 2 leader ratio: 100.00%', report)
        self.assertIn('Rule 3 skip leader ratio: 0.00%', report)

    def test_no_activity_has_zero_tps_and_undefined_percentiles(self):
        self.write_primary(0, primary({}) + line(EPOCH_US, 'Benchmark ABA lifecycle version 1'))
        parser = self.parser()
        window = parser.clock_metrics()['measurement_window']
        self.assertEqual(window['consensus']['tps'], 0)
        self.assertEqual(window['end_to_end']['tps'], 0)
        self.assertIsNone(window['end_to_end']['release_to_final']['p50_ms'])
        self.assertEqual(window['aba']['starts'], 0)
        self.assertEqual(window['aba']['decisions'], 0)
        self.assertIn('ABA maximum duration: N/A ms', parser.result(orca_window=True))

    def test_excluded_replica_cannot_supply_rule_ready_or_aba_events(self):
        self.write_primary(2, primary({'batchB=': 4_000_000}) +
                           line(EPOCH_US, 'Benchmark ABA instrumentation version 1'))
        self.write_primary(10, primary({'batchC=': 7_000_000}) +
                           line(EPOCH_US + 5_000_000, 'ABA duration round 19 ms 300'))
        (self.root / 'measurement-population.json').write_text(json.dumps({
            'schema_version': 1, 'primary_ids': [2, 10], 'excluded_primary_ids': [10]}))
        window = self.parser().clock_metrics()['measurement_window']
        self.assertEqual(window['consensus']['rule_ready_batches'], 1)
        self.assertEqual(window['aba']['decisions'], 0)
        for rows in (window['end_to_end']['replicas'], window['aba']['replicas']):
            self.assertEqual([row['replica'] for row in rows], [2])
