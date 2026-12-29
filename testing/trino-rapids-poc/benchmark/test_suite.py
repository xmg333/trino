# Licensed under the Apache License, Version 2.0
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import report
import suite


class TestSuite(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.raw = self.root / 'queries.jsonl'
        self.records = [dict(mode='cpu', round=0, concurrency=1, splitSize='512MB',
                             queryMemoryPerNode='16GB', query=q) for q in report.TPCDS]

    def write(self):
        self.raw.write_text(''.join(json.dumps(x) + '\n' for x in self.records))

    def test_rejects_different_scale_settings_or_order(self):
        self.write()
        self.assertEqual(len(suite.read_run(self.root, 'cpu')), 103)
        self.records[8]['splitSize'] = '64MB'
        self.write()
        with self.assertRaisesRegex(ValueError, 'Incompatible settings'):
            suite.read_run(self.root, 'cpu')
        self.records.pop()
        self.write()
        with self.assertRaisesRegex(ValueError, 'one pass'):
            suite.read_run(self.root, 'cpu')

    def test_same_row_count_does_not_prove_correctness(self):
        (self.root / 'rows').mkdir()
        f = self.root / 'rows/q01.jsonl'
        record = dict(query='q01', ok=True, rows=2)
        f.write_text('[1]\n[2]\n')
        first = suite.fingerprint(self.root, record)
        f.write_text('[2]\n[1]\n')
        self.assertNotEqual(first, suite.fingerprint(self.root, record))
        f.write_text('[2]\n')
        with self.assertRaisesRegex(ValueError, 'row count'):
            suite.fingerprint(self.root, record)

    def test_rejects_bad_arms(self):
        with self.assertRaisesRegex(ValueError, 'mismatched'):
            suite.aggregate('cache', {}, [{'cache_status': 'mismatch'}], {})
        with self.assertRaisesRegex(ValueError, 'coverage'):
            suite.aggregate('direct', {}, [{'direct_status': 'match'}], {'jvm_coverage': '1', 'gpu_coverage': '0.3'})

    def test_new_metrics(self):
        raw = dict(expressionRows=500, finalInputRows=10, hashProbeRows=2,
                   exchangePartitionRows=32768, exchangePressureFallbacks=1)
        fields = report.trino_metrics(raw)
        for key, value in raw.items():
            self.assertEqual(fields[key], value)
        self.assertIsNone(report.trino_metrics({}).get('hashProbeRows'))


if __name__ == '__main__':
    unittest.main()
