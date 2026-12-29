#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Diagnose cross-engine decimal precision differences without changing benchmark scores."""

import argparse
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
import csv
import json
from pathlib import Path
import re

from benchmark import compare


def match_scale(lines, trino, spark):
    if len(trino) != len(spark):
        raise ValueError("Output widths differ")
    adjustments = {}
    for pos, (left, right) in enumerate(zip(trino, spark)):
        target = re.fullmatch(r'decimal\((\d+),\s*(\d+)\)', left)
        source = re.fullmatch(r'decimal\((\d+),\s*(\d+)\)', right)
        if target and source and int(source[2]) > int(target[2]):
            adjustments[pos] = (int(target[1]), int(target[2]))
    converted = []
    with localcontext() as context:
        context.prec = 80
        for line in lines:
            row = json.loads(line)
            if len(row) != len(trino):
                raise ValueError("Output row does not match schema")
            for pos, (precision, scale) in adjustments.items():
                if row[pos] is not None:
                    value = Decimal(row[pos]).quantize(Decimal(1).scaleb(-scale), rounding=ROUND_HALF_UP)
                    if abs(value) >= Decimal(10) ** (precision - scale):
                        raise ValueError("Rounded output would overflow Trino precision")
                    row[pos] = format(value, 'f')
            converted.append(json.dumps(row, ensure_ascii=False, separators=(',', ':')))
    return converted, [i + 1 for i in sorted(adjustments)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--spark', required=True, type=Path)
    parser.add_argument('--reference', required=True, type=Path, help='Directory with Trino CPU rows')
    parser.add_argument('--types', required=True, type=Path, help='Sf100Types output')
    parser.add_argument('--output', required=True, type=Path)
    args = parser.parse_args()
    types = json.loads(args.types.read_text())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('w', encoding='utf-8-sig', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(('query', 'iteration', 'raw_status', 'after_decimal_rounding', 'columns', 'error'))
        for record in map(json.loads, (args.spark / 'results.jsonl').read_text().splitlines()):
            if record.get('warmup'):
                continue
            name, status, i = record['query'], record['status'], record['iteration']
            if status not in ('mismatch', 'order_review'):
                writer.writerow((name, i, status, 'unchanged', '', record.get('error', '')))
                continue
            try:
                actual = (args.spark / 'rows' / f'{i:03}-{name}.jsonl').read_text().splitlines()
                expected = (args.reference / f'{name}.jsonl').read_text().splitlines()
                adjusted, changed = match_scale(actual, types[name], record['types'])
                result = compare(expected, adjusted, record['types'], 1e-9)
                writer.writerow((name, i, status, result, ' '.join(map(str, changed)), ''))
            except (InvalidOperation, KeyError, OSError, ValueError) as error:
                writer.writerow((name, i, status, 'unavailable', '', str(error)))


if __name__ == '__main__':
    main()
