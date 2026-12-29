#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Compare one SF100 pass per engine and cache policy, including raw operator evidence."""

import argparse
from collections import Counter
import csv
from hashlib import sha256
import json
from pathlib import Path

import dashboard
import report


COVERAGE = {
    'expressionRows': '表达式',
    'deviceExpressionRows': '扫描直连表达式',
    'conditionalRows': '条件表达式',
    'aggregateRows': '部分聚合',
    'finalInputRows': '最终聚合',
    'finalFallbackRows': '最终聚合 CPU 回退',
    'hashBuildRows': 'Hash Join 构建',
    'hashProbeRows': 'Hash Join 探测',
    'distinctProbeRows': '唯一键单映射探测',
    'payloadRows': '显存构建表取列',
    'exchangeHashRows': '本地分区哈希',
    'exchangePartitionRows': '列式分区',
}


def read_run(path, mode):
    records = list(map(json.loads, (path / 'queries.jsonl').read_text().splitlines()))
    if [row['query'] for row in records] != report.TPCDS:
        raise ValueError(f'Expected one pass in repository order in {path}')
    for row in records:
        if (row['mode'] != mode or row['round'] != 0 or row['concurrency'] != 1 or
                row['splitSize'] != '512MB' or row['queryMemoryPerNode'] != '16GB'):
            raise ValueError(f"Incompatible settings for {row['query']} in {path}")
    return {r['query']: r for r in records}


def fingerprint(path, record):
    if not record['ok']:
        return ''
    source = path / 'rows' / (record['query'] + '.jsonl')
    content = source.read_bytes()
    if len(content.splitlines()) != record['rows']:
        raise ValueError(f'Inconsistent row count for {source}')
    return sha256(content).hexdigest()


def query_details(runs, paths):
    details = []
    for name in report.TPCDS:
        cpu = runs['cpu'][name]
        expected = fingerprint(paths['cpu'], cpu)
        if not expected:
            raise ValueError(f'CPU reference failed for {name}')
        detail = dict(query=name, rows=cpu['rows'], cpu_sha256=expected)
        for tag, records in runs.items():
            row = records[name]
            digest = fingerprint(paths[tag], row)
            status = 'error' if not digest else 'match' if digest == expected else 'mismatch'
            detail[tag + '_status'] = status
            detail[tag + '_s'] = row['durationNs'] / 1e9 if status == 'match' else None
            if tag != 'cpu':
                detail[tag + '_sha256'] = digest
                detail[tag + '_error'] = row.get('error', '')
            if tag in ('direct', 'cache'):
                for key in COVERAGE:
                    detail[tag + '_' + key] = row.get(key)
                orc = row.get('orc', {})
                for key in ('cacheHits', 'cacheMisses', 'cacheReclaims', 'cacheTargetBytes'):
                    detail[tag + '_' + key] = orc.get(key)
                for key in ('hashBuilds', 'hashReleases', 'rmmEndBytes', 'rmmPeakBytes'):
                    detail[tag + '_' + key] = row.get(key)
        details.append(detail)
    return details


def read_csv(path):
    with path.open(encoding='utf-8-sig') as stream:
        return list(csv.DictReader(stream))


def aggregate(tag, records, details, summary):
    if any(d[tag + '_status'] != 'match' for d in details):
        raise ValueError(f'{tag} has missing or mismatched results, refusing an aggregate comparison')
    if any(float(summary[k] or 0) < .98 for k in ('jvm_coverage', 'gpu_coverage')):
        raise ValueError(f'Insufficient hardware sample coverage in {tag}')
    seconds = sum(d[tag + '_s'] for d in details)
    cpu = sum(d['cpu_s'] for d in details)
    stats = dict(arm=tag, matched=len(details), seconds=seconds, cpu_speedup=cpu / seconds,
                 faster=sum(d[tag + '_s'] < d['cpu_s'] for d in details))
    for key in ('p50_s', 'p95_s', 'cpu_core_s', 'avg_cores', 'rss_peak_mib', 'gpu_peak_mib',
                'gpu_avg_pct', 'gpu_avg_w', 'gpu_j', 'jvm_coverage', 'gpu_coverage'):
        stats[key] = float(summary[key])
    if tag != 'cpu':
        for key in ('cacheHits', 'cacheMisses', 'cacheEvictions', 'cacheReclaims'):
            stats[key] = sum(r['orc'][key] for r in records.values())
        stats['orc_return_bytes'] = sum(r['orc']['downloaded'] for r in records.values())
        stats['upload_bytes'] = sum(r['uploaded'] for r in records.values())
        stats['download_bytes'] = sum(r['downloaded'] for r in records.values())
    if tag in ('direct', 'cache'):
        for key in COVERAGE:
            stats[key + '_queries'] = sum(r[key] > 0 for r in records.values())
            stats[key] = sum(r[key] for r in records.values())
        for key in ('hashBuilds', 'hashReleases', 'distinctBuilds', 'payloadBuilds', 'payloadReleases',
                    'exchangeLocalBatches', 'exchangeOutputBatches', 'exchangePressureFallbacks'):
            stats[key] = sum(r[key] for r in records.values())
        stats['max_end_minus_cache_bytes'] = max(r['rmmEndBytes'] - r['orc']['cacheBytes'] for r in records.values())
    return stats


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    tags = ('cpu', 'previous', 'previous-cache', 'direct', 'cache', 'strict')
    for tag in tags:
        p.add_argument('--' + tag, dest=tag, type=Path, required=True)
    p.add_argument('--output', type=Path, required=True)
    args = p.parse_args(argv)
    paths = {name: vars(args)[name] for name in tags}
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    runs = {k: read_run(v, k if k in ('cpu', 'strict') else 'gpu') for k, v in paths.items()}
    details = query_details(runs, paths)
    report.write_csv(out / 'validation.csv', details)
    stats = []
    for name in tags[1:-1]:
        target = out / name
        status = report.main(['--cpu', str(args.cpu), '--gpu', str(paths[name]), '--rounds', '1',
                              '--output', str(target), '--strict'])
        if status:
            raise ValueError(f'Check raw validation.csv and {target}/queries.csv before comparing these runs')
        dashboard.main(['--report', str(target), '--output', str(target / 'index.html')])
        summaries = {r['arm']: r for r in read_csv(target / 'summary.csv')}
        if not stats:
            stats.append(aggregate('cpu', runs['cpu'], details, summaries['cpu']))
        stats.append(aggregate(name, runs[name], details, summaries['gpu']))
    report.write_csv(out / 'resources.csv', stats)
    reasons = Counter()
    for record in runs['strict'].values():
        if not record['ok']:
            error = record['error']
            if 'STRICT requires GPU implementations for [' in error:
                reasons.update(error.split('STRICT requires GPU implementations for [', 1)[1].split(']')[0].split(', '))
            else:
                reasons[error] += 1
    report.write_csv(out / 'strict.csv', [dict(reason=name, queries=n) for name, n in reasons.most_common()])
    for row in stats:
        print(row['arm'], row['matched'], round(row['seconds'], 3), round(row['cpu_speedup'], 3))
    print('Strict matches', sum(d['strict_status'] == 'match' for d in details))


if __name__ == '__main__':
    main()
