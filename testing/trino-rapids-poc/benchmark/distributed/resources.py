#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Compute per-node resource use for a collected distributed run."""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from report import Monitor, combine, write_csv


def collect(root):
    attempts = [json.loads(row) for row in (root / 'queries.jsonl').read_text().splitlines()]
    measured = [r for r in attempts if r['round'] >= 0]
    if not measured:
        raise ValueError('No measured attempts')
    windows = combine((r['startMs'] / 1000, r['endMs'] / 1000) for r in measured)
    summaries = []
    tasks = []
    totals = Counter()
    for record in measured:
        for task in record.get('tasks', []):
            tasks.append(dict(query=record['query'], iteration=record['round'], **task))
            totals[task['node']] += 1
    for name in ('coordinator', 'worker-1', 'worker-2'):
        node = 'trino-sf100-' + name
        role = 'coordinator' if name == 'coordinator' else 'worker'
        folder = root / node
        info = json.loads((folder / role / 'node.json').read_text())
        if info['id'] != node or info['coordinator'] != (role == 'coordinator'):
            raise ValueError(f'Unexpected node identity in {folder}')
        usage = dict(node=node, tasks=totals[node], successful=sum(r['ok'] for r in measured),
                     failed=sum(not r['ok'] for r in measured))
        usage.update(Monitor(folder / (role + '.jvm.csv')).metrics(windows))
        usage.update(Monitor(folder / (role + '.gpu.csv'), gpu=True).metrics(windows, gpu=True))
        counter = folder / role / 'counters.json'
        if counter.exists():
            values = json.loads(counter.read_text())
            orc = values.pop('orc')
            usage.update({'including_warmups_' + k: v for k, v in values.items()})
            usage.update({'including_warmups_orc_' + k: v for k, v in orc.items()})
        summaries.append(usage)
    write_csv(root / 'resources.csv', summaries)
    write_csv(root / 'tasks.csv', tasks)
    if totals['trino-sf100-coordinator']:
        raise ValueError('Unexpected data tasks on coordinator')
    if any(r['ok'] and r.get('workers') != 2 for r in measured):
        raise ValueError('Worker count changed')
    if any(r['ok'] and r['mode'] in ('strict', 'gpu') and
           r.get('rapidsMode') != {'strict': 'STRICT', 'gpu': 'AUTO'}[r['mode']] for r in measured):
        raise ValueError('Unexpected session mode')
    if any(r['mode'] != 'cpu' for r in measured):
        for worker in summaries[1:]:
            if 'including_warmups_rmmPeakBytes' not in worker or 'gpu_coverage' not in worker:
                raise ValueError(f"Missing worker GPU measurements for {worker['node']}")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run', type=Path)
    collect(parser.parse_args().run)
