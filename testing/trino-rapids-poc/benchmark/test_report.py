# Licensed under the Apache License, Version 2.0
import csv
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from report import Monitor, combine, main, validate


class TestReport(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.out = self.root / 'report'

    def save(self, path, rows):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(''.join(json.dumps(row) + '\n' for row in rows))

    def trino(self, arm, query='q01', iteration=0, seconds=1, **kwargs):
        record = dict(query=query, mode=arm, round=iteration, concurrency=1,
                      ok=True, rows=2, startMs=0, endMs=seconds * 1000, durationNs=seconds * 1e9)
        record.update(kwargs)
        return record

    def run_report(self, *arms, extra=()):
        args = ['--output', str(self.out)]
        for arm in arms:
            args += ['--' + arm, str(self.root / arm)]
        return main(args + list(extra))

    def csv(self, name):
        with (self.out / (name + '.csv')).open() as stream:
            return list(csv.DictReader(stream))

    def test_round_zero_warmups_and_partial_coverage(self):
        for arm in ['cpu', 'gpu']:
            rows = [self.trino(arm, iteration=-1, seconds=200),
                    self.trino(arm, seconds=6 if arm == 'cpu' else 3, filters=1,
                               orc={'splits': 2, 'fallback.acid': 4}, rmmPeakBytes=4321),
                    self.trino(arm, 'q02', ok=arm == 'cpu', error='failed'),
                    self.trino(arm, 'q03'), self.trino(arm, 'q04')]
            self.save(self.root / arm / 'queries.jsonl', rows)
            for q in ['q01', 'q02', 'q03', 'q04']:
                result = [['001'], [None]]
                if arm == 'gpu' and q == 'q03':
                    result.reverse()
                if arm == 'gpu' and q == 'q04':
                    result[1] = ['001']
                self.save(self.root / arm / 'rows' / (q + '.jsonl'), result)
        self.assertEqual(self.run_report('cpu', 'gpu', extra=['--strict']), 1)
        gpu = self.csv('summary')[1]
        self.assertEqual(gpu['sql_not_run'], '99')
        self.assertEqual(gpu['sql_failed'], '1')
        self.assertEqual(gpu['sql_order_differs'], '1')
        self.assertEqual(gpu['sql_mismatch'], '1')
        self.assertEqual(gpu['orc_fallbacks'], '4')
        self.assertEqual(gpu['rmm_peak_bytes'], '4321')
        self.assertEqual(float(gpu['sum_s']), 5)
        self.assertEqual(gpu['cpu_core_s'], '')
        ratio = self.csv('comparisons')[0]
        self.assertEqual(ratio['paired'], '1')
        self.assertEqual(float(ratio['geometric_speedup']), 2)
        self.assertEqual(len(self.csv('queries')), 206)

    def test_changed_result_and_absent_round(self):
        for arm in ['cpu', 'legacy']:
            records = [self.trino(arm, iteration=0),
                       self.trino(arm, iteration=1, seconds=3, orderOrValuesChanged=arm == 'legacy')]
            self.save(self.root / arm / 'queries.jsonl', records)
            self.save(self.root / arm / 'rows/q01.jsonl', [['a'], ['b']])
        self.save(self.root / 'legacy/rows/q01.1.jsonl', [['b'], ['c']])
        self.run_report('cpu', 'legacy', extra=['--queries', 'q01'])
        legacy = self.csv('queries')[1]
        self.assertEqual(legacy['status'], 'mismatch')
        self.assertEqual(float(legacy['p50_s']), 2)
        self.assertAlmostEqual(float(legacy['p95_s']), 2.9)
        self.assertEqual(self.csv('comparisons')[0]['paired'], '0')
        self.run_report('cpu', extra=['--rounds', '3', '--queries', 'q01'])
        self.assertEqual(self.csv('queries')[0]['status'], 'incomplete')

    def test_spark_iterations_and_numeric_rules(self):
        self.save(self.root / 'cpu/queries.jsonl', [self.trino('cpu', seconds=4)])
        self.save(self.root / 'cpu/rows/q01.jsonl', [['1.0', '0.01'], ['0.01', '1']])
        self.save(self.root / 'spark/manifest.json', [{'args': {'warmups': 1, 'rounds': 1, 'concurrency': 1}}])
        self.save(self.root / 'spark/rows/q01.jsonl', [['1.00', '0.010000000001'], ['0.01', '1.0']])
        self.save(self.root / 'spark/results.jsonl', [
            dict(mode='gpu', iteration=i, warmup=not i, seconds=100 if not i else 2, query='q01',
                 rows=2, types=['decimal(3,2)', 'double'], gpu_nodes=['GpuHashAggregateExec'],
                 cpu_nodes=['FilterExec'], placement='mixed', status='ok') for i in range(2)])
        self.save(self.root / 'spark/plans/001-q01.json', [[{'metrics': {'filesSize': {'value': 42}}}]])
        self.assertEqual(self.run_report('cpu', 'spark', extra=['--queries', 'q01', '--strict']), 0)
        spark = self.csv('queries')[1]
        self.assertEqual(spark['aggregate_gpu_nodes'], '1')
        self.assertEqual(spark['fallback_nodes'], 'FilterExec')
        self.assertEqual(spark['scan_file_bytes'], '42')
        self.assertEqual(float(spark['speedup_vs_cpu']), 2)
        self.assertEqual(validate([['001']], [['1']], ['string']), 'mismatch')
        self.assertEqual(validate([['1.00001']], [['1.0']], ['decimal(9,5)'], 1), 'mismatch')

    def test_resource_windows_and_noise(self):
        windows = combine([(0, 1), (0.5, 1.25), (2, 3)])
        self.assertEqual(windows, [[0, 1.25], [2, 3]])
        jvm = self.root / 'jvm.csv'
        jvm.write_text('epoch_s,user_ticks,system_ticks,rss_pages\n0,0,0,256\n1,200,0,1024\n'
                       '2,250,50,768\n3,250,150,0\n')
        cpu = Monitor(jvm).metrics(windows)
        self.assertEqual(cpu['cpu_core_s'], 3.25)
        self.assertEqual(cpu['rss_peak_mib'], 4)
        gpu = self.root / 'gpu.csv'
        gpu.write_text('HAMi-core message\n1970/01/01 00:00:00.000, 0, 10, 100, 50\n'
                       '1970/01/01 00:00:01.000, 0, 30, 300, 80\n'
                       '1970/01/01 00:00:02.000, 0, 100, 200, 100\n')
        metrics = Monitor(gpu, gpu=True).metrics([[0, 2]], gpu=True)
        self.assertEqual(metrics['gpu_avg_w'], 65)
        self.assertEqual(metrics['gpu_j'], 130)
        self.assertEqual(metrics['gpu_peak_mib'], 300)
        self.assertEqual(metrics['gpu_avg_pct'], 20)

    def test_missing_rows_and_concurrency(self):
        self.save(self.root / 'cpu/queries.jsonl', [self.trino('cpu')])
        self.save(self.root / 'gpu/queries.jsonl', [self.trino('gpu', concurrency=4)])
        self.save(self.root / 'gpu/rows/q01.jsonl', [['a'], ['b']])
        self.run_report('cpu', 'gpu', extra=['--queries', 'q01'])
        self.assertEqual(self.csv('queries')[0]['status'], 'missing_rows')
        self.assertEqual(self.csv('queries')[1]['status'], 'no_baseline')
        self.save(self.root / 'cpu/rows/q01.jsonl', [['a'], ['b']])
        self.run_report('cpu', 'gpu', extra=['--queries', 'q01'])
        self.assertEqual(self.csv('comparisons')[0]['paired'], '0')
