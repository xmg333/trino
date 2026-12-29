# Licensed under the Apache License, Version 2.0
from decimal import Decimal
from pathlib import Path
import unittest
import json
from tempfile import TemporaryDirectory
from unittest.mock import patch

from benchmark import QUERIES, align_expressions, compare, digest, encode, execution_kind, main, translate


class TestSparkBenchmark(unittest.TestCase):
    def test_diagnose_decimal_scales(self):
        from check_types import match_scale
        result, fields = match_scale(['["-1.235",null,"01"]'], ['decimal(7,2)', 'decimal(7,2)', 'char(2)'],
                                     ['decimal(8,3)', 'decimal(8,4)', 'string'])
        self.assertEqual(result, ['["-1.24",null,"01"]'])
        self.assertEqual(fields, [1, 2])
        with self.assertRaises(ValueError):
            match_scale(['["999.995"]'], ['decimal(5,2)'], ['decimal(7,3)'])


    def test_translate_with_schema(self):
        with TemporaryDirectory() as temp:
            schema = Path(temp) / 'types.json'
            schema.write_text(json.dumps({'q54': ['integer', 'bigint', 'integer']}))
            out = Path(temp) / 'translated'
            with patch('sys.argv', ['benchmark', '--mode', 'gpu', '--phase', 'translate',
                                    '--output', str(out), '--queries', 'q54', '--trino-types', str(schema)]):
                self.assertEqual(main(), 0)
            self.assertIn('ROUND(', (out / 'sql' / 'q54.sql').read_text())

    def test_templates(self):
        templates = (Path(__file__).resolve().parents[3] /
                     'trino-benchmark-queries/src/main/resources/sql/trino/tpcds')
        self.assertEqual(len(QUERIES), 103)
        self.assertCountEqual(QUERIES, [p.stem for p in templates.glob('q*.sql')])
        for query in QUERIES:
            with self.subTest(query=query):
                sql = translate((templates / (query + '.sql')).read_text())
                self.assertNotIn('${database}', sql)
                self.assertNotIn("DECIMAL '", sql)
                self.assertNotRegex(sql, r'\b(?:ASC|DESC)\b(?! NULLS LAST)')
                adjusted = align_expressions(query, sql)
                if query == 'q44':
                    self.assertEqual(adjusted.count('AS DECIMAL(7,2)'), 6)
                if query == 'q54':
                    self.assertIn("ROUND(`revenue` / 50, 0)", adjusted)
                if query == 'q58':
                    self.assertEqual(adjusted.count('AS DECIMAL(38,6)'), 6)
                if query == 'q66':
                    self.assertEqual(adjusted.count('AS DECIMAL(38,6)'), 12)
                if query == 'q84':
                    self.assertEqual(adjusted.count('rtrim('), 2)
                if query == 'q98':
                    self.assertIn("AS DECIMAL(38,6)) `revenueratio`", sql)
                if query in ('q07', 'q27'):
                    self.assertEqual(sql.count('AS DECIMAL(7,2)'), 3)
                if query in ('q23b', 'q24a', 'q24b'):
                    self.assertEqual(sql.split('ORDER BY')[-1].count(' NULLS LAST'), 3)

    def test_translation_respects_literals(self):
        sql = """SELECT "a", DECIMAL '1.00', 'it''s DESC' -- "quoted"
FROM ${database}.${schema}.t ORDER BY "a" ASC, b DESC NULLS FIRST"""
        self.assertEqual(translate(sql), """SELECT `a`, 1.00BD, 'it''s DESC' -- "quoted"
FROM t ORDER BY `a` ASC NULLS LAST, b DESC NULLS FIRST""")

    def test_reference(self):
        types = ['string', 'bigint', 'decimal(9,3)', 'double']
        row = encode(['001', None, Decimal('3.400'), 0.0])
        self.assertEqual(row, '["001",null,"3.400","0.0"]')
        other = encode(['001', 0, Decimal('3.400'), 0.0])
        self.assertEqual(compare([row], ['["001",null,"3.4","1e-11"]'], types, 1e-9), 'ordered_match')
        self.assertEqual(compare([row], ['["001",null,"3.40000000001","0"]'], types, 1e-9), 'mismatch')
        self.assertEqual(compare([row, row], [row, other], types, 1e-9), 'mismatch')
        self.assertEqual(compare([row, other], [other, row], types, 0), 'order_differs')
        self.assertNotEqual(digest([row, other]), digest([other, row]))
        with self.assertRaises(ValueError):
            compare([row], ['["001"]'], types, 0)

    def test_placement(self):
        transfer = {'class': 'com.nvidia.spark.rapids.GpuColumnarToRowExec'}
        scan = {'class': 'com.nvidia.spark.rapids.GpuFileSourceScanExec'}
        join = {'class': 'org.apache.spark.sql.execution.joins.BroadcastHashJoinExec'}
        self.assertEqual(execution_kind([transfer])['placement'], 'cpu')
        self.assertEqual(execution_kind([transfer, scan])['placement'], 'gpu')
        self.assertEqual(execution_kind([scan, join])['placement'], 'mixed')
