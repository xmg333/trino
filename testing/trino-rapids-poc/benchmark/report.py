#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Summarize Sf100Bench and Spark measurements with the Python standard library."""

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from itertools import combinations
import json
import math
from pathlib import Path
import re
from statistics import geometric_mean
import sys

ARMS = ('cpu', 'legacy', 'gpu', 'spark')
TPCDS = [f'q{i:02}{suffix}' for i in range(1, 100)
         for suffix in ('ab' if i in (14, 23, 24, 39) else [''])]
MIB = 1024 ** 2
COUNTERS = ('filters', 'filterRows', 'partialBatches', 'aggregateRows', 'probeBatches', 'builds',
            'buildRows', 'avoidedRows', 'exchangeBatches', 'topBatches', 'deviceRows',
            'multiKeyBuilds', 'multiKeyProbes', 'multiKeyBuildRows', 'payloadBuilds', 'payloadBuildRows',
            'payloadBatches', 'payloadRows', 'payloadOutputBytes', 'payloadReleases',
            'expressionBatches', 'expressionRows', 'deviceExpressionRows', 'conditionalRows',
            'finalBatches', 'finalInputRows', 'finalOutputRows', 'finalMerges', 'finalFallbacks', 'finalFallbackRows',
            'hashBuilds', 'hashBuildRows', 'hashProbes', 'hashProbeRows', 'hashOutputRows', 'hashReleases', 'distinctBuilds', 'distinctProbeRows',
            'exchangeLocalBatches', 'exchangeOutputBatches', 'exchangeHashRows', 'exchangePartitionRows', 'exchangePartitionBytes',
            'exchangePressureFallbacks')
HITS = ('filters', 'partialBatches', 'probeBatches', 'exchangeBatches', 'topBatches', 'multiKeyProbes', 'payloadBatches',
        'expressionBatches', 'finalBatches', 'hashProbes', 'exchangeLocalBatches', 'exchangeOutputBatches')
VALIDATION = ('mismatch', 'missing_rows', 'order_differs', 'no_baseline', 'ordered_match')
RESOURCES = ('active_s', 'cpu_core_s', 'avg_cores', 'rss_peak_mib', 'jvm_coverage', 'gpu_avg_pct',
             'gpu_peak_pct', 'gpu_peak_mib', 'gpu_avg_w', 'gpu_peak_w', 'gpu_j', 'gpu_coverage')


def total(values):
    values = [x for x in values if x is not None]
    return sum(values) if values else None


def quantile(values, p):
    if not values:
        return None
    values = sorted(values)
    index = (len(values) - 1) * p
    lower = int(index)
    return values[lower] + (values[math.ceil(index)] - values[lower]) * (index - lower)


def combine(intervals):
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(end, merged[-1][1])
        elif end > start:
            merged.append([start, end])
    return merged


def number(value):
    try:
        value = float(value)
        if math.isfinite(value):
            return value
    except (TypeError, ValueError):
        pass
    return None


class Monitor:
    """Integrate over the union of measured windows. Never count simultaneous work twice."""

    def __init__(self, path, gpu=False):
        self.times, self.data = [], []
        if not path.exists():
            return
        with path.open() as stream:
            for fields in csv.reader(stream, skipinitialspace=True):
                try:
                    if gpu:
                        if len(fields) != 5 or fields[1] != '0':
                            continue
                        stamp = datetime.fromisoformat(fields[0].replace('/', '-'))
                        time = stamp.replace(tzinfo=timezone.utc).timestamp()
                        values = tuple(map(number, fields[2:]))
                    else:
                        stamp, user, system, rss = map(float, fields)
                        time = stamp
                        values = ((user + system) / 100, rss * 4096 / MIB)
                    if not self.times or time > self.times[-1]:
                        self.times.append(time)
                        self.data.append(values)
                except (ValueError, OverflowError):
                    # Header and HAMi diagnostics can appear before or between samples.
                    continue

    def metrics(self, intervals, gpu=False):
        seconds, ticks, peak, power, utilization, covered = 0, 0, [], [], [], 0
        for start, end in intervals:
            seconds += end - start
            i = max(0, bisect_right(self.times, start) - 1)
            while i + 1 < len(self.times) and self.times[i] < end:
                left, right = self.times[i:i + 2]
                a, b = self.data[i:i + 2]
                i += 1
                elapsed = min(right, end) - max(left, start)
                if elapsed <= 0 or right - left > 1:
                    continue
                covered += elapsed
                if gpu:
                    if a[0] is not None:
                        utilization.append((a[0], elapsed))
                    if a[2] is not None:
                        power.append((a[2], elapsed))
                else:
                    ticks += max(0, b[0] - a[0]) * elapsed / (right - left)
                if a[1] is not None:
                    peak.append(a[1])

        def average(entries):
            if entries:
                return sum(v * t for v, t in entries) / sum(t for _, t in entries)

        if not seconds or not covered:
            return {}
        if gpu:
            return dict(gpu_coverage=covered / seconds, gpu_avg_pct=average(utilization),
                        gpu_peak_pct=max((v for v, _ in utilization), default=None),
                        gpu_peak_mib=max(peak, default=None), gpu_avg_w=average(power),
                        gpu_peak_w=max((v for v, _ in power), default=None),
                        gpu_j=total(v * t for v, t in power))
        return dict(jvm_coverage=covered / seconds, cpu_core_s=ticks,
                    avg_cores=ticks / covered, rss_peak_mib=max(peak, default=None))


def read_rows(path, expected):
    values = [json.loads(line) for line in path.read_text().splitlines()]
    if len(values) != expected or any(not isinstance(row, list) for row in values):
        raise ValueError('Result file and recorded row counts or structure differ')
    return values


def validate(left, right, types=None, tolerance=1e-9):
    """Use exact Trino strings, with typed decimal and floating-point rules for Spark."""
    if len(left) != len(right):
        return 'mismatch'
    if left == right:
        return 'ordered_match'

    def normalize(row):
        if types and len(row) != len(types):
            raise ValueError('Different column counts')
        keys, floats = [], []
        for i, value in enumerate(row):
            kind = types[i] if types else ''
            if value is None:
                keys.append((False, ''))
            elif kind in ('float', 'double'):
                keys.append((True, ''))
                floats.append(float(value))
            elif kind.startswith('decimal') or kind in ('bigint', 'int', 'smallint', 'tinyint'):
                keys.append((True, Decimal(value)))
            else:
                keys.append((True, value))
        return keys, floats

    def equal(a, b):
        return all(x == y and all(math.isclose(i, j, rel_tol=tolerance, abs_tol=tolerance)
                                  for i, j in zip(u, v))
                   for (x, u), (y, v) in zip(a, b))

    a, b = list(map(normalize, left)), list(map(normalize, right))
    if equal(a, b):
        return 'ordered_match'
    if equal(sorted(a), sorted(b)):
        return 'order_differs'
    return 'mismatch'


def spark_metrics(path, record):
    gpu, cpu = record.get('gpu_nodes', []), record.get('cpu_nodes', [])
    fields = dict(gpu_nodes=len(gpu), cpu_nodes=len(cpu), gpu_hits=bool(gpu),
                  placement=record.get('placement'), fallback_nodes=','.join(sorted(set(cpu))),
                  accelerated_nodes=','.join(sorted(set(gpu))))
    for key, pattern in [('filter', 'Filter'), ('aggregate', 'Aggregate'), ('join', 'Join'),
                         ('scan', 'Scan'), ('exchange', 'Exchange'), ('top', 'TopN|TakeOrdered')]:
        fields[key + '_gpu_nodes'] = sum(bool(re.search(pattern, name)) for name in gpu)
    plan = path / 'plans' / f"{record['iteration']:03}-{record['query']}.json"
    if plan.is_file():
        operators = json.loads(plan.read_text())
        # Spark's filesSize measures selected file lengths, not physical bytes read.
        for metric, key in [('filesSize', 'scan_file_bytes'), ('spillSize', 'spilled_bytes')]:
            fields[key] = total(op.get('metrics', {}).get(metric, {}).get('value') for op in operators)
    return fields


def trino_metrics(record):
    fields = {name: record[name] for name in COUNTERS if name in record}
    for key, dest in [('cpuMs', 'query_cpu_ms'), ('peakBytes', 'reservation_bytes'),
                      ('readBytes', 'read_bytes'), ('readMs', 'read_ms'), ('spilledBytes', 'spilled_bytes'),
                      ('uploaded', 'pipeline_upload_bytes'), ('downloaded', 'pipeline_download_bytes')]:
        fields[dest] = record.get(key)
    orc = record.get('orc', {})
    for name in ('splits', 'stripes', 'rows', 'bytes', 'downloaded', 'pruned', 'dynamicUpdates',
                 'cacheHits', 'cacheMisses', 'cacheHitBytes', 'cacheEvictions', 'cacheBytes', 'cacheLimitBytes',
                 'cacheReclaims', 'cacheTargetBytes', 'splitRetries'):
        fields['orc_' + name] = orc.get(name)
    fields.update({k: v for k, v in orc.items() if k.startswith('fallback.')})
    fields['orc_fallbacks'] = total(v for k, v in orc.items() if k.startswith('fallback.'))
    if 'filters' in record or orc:
        fields['gpu_hits'] = bool(orc.get('splits') or record.get('deviceRows') or
                                  any(record.get(name) for name in HITS))
    fields['rmm_peak_bytes'] = record.get('rmmPeakBytes')
    fields['rmm_end_bytes'] = record.get('rmmEndBytes')
    operators = record.get('operators', [])
    fields['accelerated_nodes'] = ','.join(sorted({op['type'] for op in operators
                                                   if 'Rapids' in op['type']}))
    return fields


class Run:
    def __init__(self, arm, path, rounds):
        self.arm, self.path = arm, path
        self.jvm = Monitor(Path(str(path) + '.jvm.csv'))
        self.gpu = Monitor(Path(str(path) + '.gpu.csv'), gpu=True)
        self.spark = arm == 'spark'
        manifest = path / 'manifest.json'
        self.args = json.loads(manifest.read_text()).get('args', {}) if manifest.is_file() else {}
        self.records = defaultdict(list)
        source = path / ('results.jsonl' if self.spark else 'queries.jsonl')
        seen = set()
        if not path.is_dir():
            raise ValueError(f'{path} is not a directory')
        lines = source.read_text().splitlines(keepends=True) if source.exists() else []
        for line in lines:
            if not line.strip():
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                if not line.endswith('\n'):
                    print(f'Skipping truncated final record in {source}', file=sys.stderr)
                    continue
                raise
            if self.spark and r.get('phase', 'measure') != 'measure':
                continue
            if not self.spark and r['mode'] not in (arm, 'strict' if arm == 'gpu' else arm):
                raise ValueError(f"Unexpected mode {r['mode']} for {arm} in {source}")
            q = r['query']
            if not re.fullmatch(r'[\w-]+', q):
                raise ValueError(f'Invalid query name {q!r}')
            index = r['iteration'] if self.spark else r['round']
            if (q, index) in seen:
                raise ValueError(f'Duplicate query {q}, iteration {index} in {source}')
            seen.add((q, index))
            self.records[q].append(r)
        observed = max((r['iteration'] + 1 if self.spark else r['round'] + 1
                        for rows in self.records.values() for r in rows), default=0)
        self.warmups = self.args.get('warmups', 0) if self.spark else 0
        if self.spark and 'warmups' not in self.args:
            self.warmups = max((r['iteration'] + 1 for rows in self.records.values()
                                for r in rows if r.get('warmup')), default=0)
        self.rounds = rounds or self.args.get('rounds') or max(1, observed - self.warmups)

    def resources(self, records):
        windows = combine((r['start'], r['end']) for r in records
                          if r.get('start') is not None and r.get('end') is not None)
        data = dict(active_s=total(end - start for start, end in windows))
        data.update(self.jvm.metrics(windows))
        data.update(self.gpu.metrics(windows, gpu=True))
        return data

    def operators(self, queries):
        if self.spark:
            return
        for q in queries:
            for record in self.records.get(q, []):
                if record['round'] < 0 or not record['ok']:
                    continue
                for op in record.get('operators', []):
                    yield dict(arm=self.arm, query=q, iteration=record['round'], **op)

    def rows(self, record):
        q = record['query']
        filename = q
        if self.spark and record.get('status') in ('mismatch', 'order_review'):
            filename = f"{record['iteration']:03}-{q}"
        if not self.spark and record.get('orderOrValuesChanged'):
            filename = f"{q}.{record['round']}"
        return read_rows(self.path / 'rows' / (filename + '.jsonl'), record['rows'])

    def attempts(self, q, baseline):
        records = []
        for r in self.records.get(q, []):
            if self.spark:
                iteration = r['iteration'] - self.warmups
                warmup = r.get('warmup', iteration < 0)
                ok = r['status'] in ('ok', 'mismatch', 'order_review')
                seconds = r.get('seconds')
                start = r['start_ns'] / 1e9 if 'start_ns' in r else None
                end = r['end_ns'] / 1e9 if 'end_ns' in r else None
            else:
                iteration = r['round']
                warmup = iteration < 0
                ok = r['ok']
                seconds = r['durationNs'] / 1e9 if 'durationNs' in r else None
                start = r['startMs'] / 1000 if 'startMs' in r else None
                end = r['endMs'] / 1000 if 'endMs' in r else None
            item = dict(arm=self.arm, mode=r['mode'], query=q, iteration=iteration, warmup=warmup,
                        concurrency=r.get('concurrency', self.args.get('concurrency', 1)),
                        status='ok' if ok else 'error', error=r.get('error', ''), rows=r.get('rows'),
                        seconds=seconds, start=start, end=end)
            if ok:
                item.update(spark_metrics(self.path, r) if self.spark else trino_metrics(r))
                if not warmup:
                    try:
                        actual = self.rows(r)
                        check = 'no_baseline' if baseline is None else validate(
                            baseline, actual, r.get('types'), self.args.get('tolerance', 1e-9))
                        if self.spark and r['status'] == 'mismatch':
                            check = 'mismatch'
                        if self.spark and r['status'] == 'order_review' and check != 'mismatch':
                            check = 'order_differs'
                        item['validation'] = check
                    except (OSError, ValueError, InvalidOperation) as error:
                        item.update(validation='missing_rows', error=str(error))
            records.append(item)
        return records


def summarize(run, attempts, query=None):
    measured = [r for r in attempts if not r['warmup']]
    good = [r for r in measured if r['status'] == 'ok']
    durations = [r['seconds'] for r in good if r['seconds'] is not None and r['seconds'] > 0]
    parallelism = {r['concurrency'] for r in measured}
    item = dict(arm=run.arm, query=query, mode=','.join(sorted({r['mode'] for r in attempts})),
                concurrency=next(iter(parallelism)) if len(parallelism) == 1 else None,
                rounds=run.rounds, warmups=len(attempts) - len(measured),
                warmup_failed=sum(r['status'] == 'error' for r in attempts if r['warmup']),
                measured=len(measured), ok=len(good), failed=len(measured) - len(good),
                sum_s=total(durations), p50_s=quantile(durations, .5), p95_s=quantile(durations, .95))
    if query:
        item['missing_rounds'] = len(set(range(run.rounds)) - {r['iteration'] for r in measured})
        checks = {r.get('validation') for r in good}
        item['validation'] = next((check for check in VALIDATION if check in checks), None)
        if not measured:
            status = 'not_run'
        elif item['failed']:
            status = 'failed'
        elif (item['missing_rounds'] or len(durations) != run.rounds or not item['concurrency']):
            status = 'incomplete'
        else:
            status = item['validation']
        item['status'] = status
        item['rows'] = good[0]['rows'] if good else None
    item.update(dict.fromkeys(RESOURCES))
    if not query or item['concurrency'] == 1:
        item.update(run.resources(measured))
    columns = set(COUNTERS)
    for record in good:
        columns.update(k for k in record if k.startswith(('orc_', 'fallback.')) or
                       k.endswith(('_nodes', '_ms', '_bytes')))
    peaks = {'reservation_bytes': 'reservation_peak_bytes', 'rmm_peak_bytes': 'rmm_peak_bytes',
             'rmm_end_bytes': 'max_rmm_end_bytes', 'orc_cacheBytes': 'cache_peak_bytes',
             'orc_cacheLimitBytes': 'cache_limit_bytes', 'orc_cacheTargetBytes': 'cache_target_peak_bytes'}
    for key in sorted(columns - {'fallback_nodes', 'accelerated_nodes'} - set(peaks)):
        item[key] = total(r.get(key) for r in good)
    for key, dest in peaks.items():
        item[dest] = max((r[key] for r in good if r.get(key) is not None), default=None)
    item['operator_samples'] = sum('gpu_hits' in r for r in good)
    item['gpu_hit_queries'] = len({r['query'] for r in good if r.get('gpu_hits')}) if item['operator_samples'] else None
    item['orc_hit_queries'] = (len({r['query'] for r in good if r.get('orc_splits')})
                               if item.get('orc_splits') is not None else None)
    for key in ('accelerated_nodes', 'fallback_nodes', 'placement'):
        item[key] = ','.join(sorted({name for r in good for name in (r.get(key) or '').split(',') if name}))
    return item


def compare_runs(queries, runs, results):
    comparisons = []
    for a, b in combinations(runs, 2):
        times = []
        for q in queries:
            base, target = results[a, q], results[b, q]
            if (base['status'] == target['status'] == 'ordered_match' and
                    base['concurrency'] == target['concurrency']):
                times.append((base['p50_s'], target['p50_s']))
                target['speedup_vs_' + a] = base['p50_s'] / target['p50_s']
        ratios = [x / y for x, y in times]
        base_time = total(x for x, _ in times)
        target_time = total(y for _, y in times)
        comparisons.append(dict(baseline=a, target=b, paired=len(times), excluded=len(queries) - len(times),
                                baseline_sum_p50_s=base_time, target_sum_p50_s=target_time,
                                ratio_of_sums=base_time / target_time if times else None,
                                geometric_speedup=geometric_mean(ratios) if ratios else None,
                                faster=sum(r > 1 for r in ratios), slower=sum(r < 1 for r in ratios)))
    return comparisons


def write_csv(path, records):
    fields = dict.fromkeys(key for row in records for key in row)
    with path.open('w', newline='') as stream:
        output = csv.DictWriter(stream, fieldnames=list(fields))
        output.writeheader()
        output.writerows(records)


def table(headers, rows):
    return ['| ' + ' | '.join(str(x) for x in row) + ' |'
            for row in (headers, ['---'] * len(headers), *rows)] + ['']


def fmt(value, scale=1):
    if value is None:
        return '—'
    if isinstance(value, int) and scale == 1:
        return str(value)
    return f'{value / scale:.3f}'


def markdown(queries, runs, summary, comparisons, results, baseline):
    lines = ['# SF100 查询对比', '',
             f'共列出 {len(queries)} 条 SQL，使用 {baseline} 实测第 0 轮结果核对。'
             '只有各自预期轮次全部成功、结果同序一致且并发相同的 SQL 进入配对。'
             '每条 SQL 取实测中位耗时，基准耗时除以对照耗时为加速比。大于 1 表示对照更快。', '',
             '## 通过校验的配对', '']
    lines += table(['基准', '对照', '配对', '排除', '基准合计 s', '对照合计 s', '总耗时比',
                    '几何平均加速比', '变快', '变慢'],
                   ([r['baseline'], r['target'], r['paired'], r['excluded'], fmt(r['baseline_sum_p50_s']),
                     fmt(r['target_sum_p50_s']), fmt(r['ratio_of_sums']), fmt(r['geometric_speedup']),
                     r['faster'], r['slower']] for r in comparisons))
    lines += ['## 执行与结果校验', '',
              '各列按 SQL 计数。实测出错优先标为失败，缺轮或计时无效列为不完整。预热不计入耗时与配对。', '']
    lines += table(['组别', '运行模式', '并发', '预热失败次数', '同序一致', '顺序不同', '值不同', '结果缺失',
                    '无基准', '失败', '不完整', '未执行'],
                   ([arm, r['mode'] or '—', fmt(r['concurrency']), r['warmup_failed']] +
                    [r['sql_' + key] for key in ('ordered_match', 'order_differs', 'mismatch', 'missing_rows',
                                                'no_baseline', 'failed', 'incomplete', 'not_run')]
                    for arm, r in summary.items()))
    lines += ['## 耗时与硬件', '',
              '此处统计各组实际运行范围，可能包含未通过校验的查询。累计、p50、p95 仅统计成功尝试，'
              '活跃时间与资源按所有有起止时间的实测区间取并集。组间工作量不一致时应使用上方配对表。', '']
    lines += table(['组别', '成功次数', '累计 s', 'p50 s', 'p95 s', '活跃 s', 'CPU 核秒', '平均核数',
                    'RSS 峰值 MiB', 'JVM 覆盖率'],
                   ([arm, r['ok']] + [fmt(r.get(key)) for key in
                                       ('sum_s', 'p50_s', 'p95_s', 'active_s', 'cpu_core_s', 'avg_cores',
                                        'rss_peak_mib', 'jvm_coverage')] for arm, r in summary.items()))
    lines += table(['组别', '平均利用率 %', '峰值利用率 %', '峰值显存 MiB', '平均 W', '峰值 W', '能耗 J', 'GPU 覆盖率'],
                   ([arm] + [fmt(r.get(key)) for key in ('gpu_avg_pct', 'gpu_peak_pct', 'gpu_peak_mib',
                                                          'gpu_avg_w', 'gpu_peak_w', 'gpu_j', 'gpu_coverage')]
                    for arm, r in summary.items()))
    lines += table(['组别', 'RMM 查询增量峰值 MiB', '查询结束时 RMM 最大值 MiB', 'Trino 内存预留峰值 MiB'],
                   ([arm] + [fmt(r.get(key), MIB) for key in ('rmm_peak_bytes', 'max_rmm_end_bytes',
                                                              'reservation_peak_bytes')]
                    for arm, r in summary.items()))
    lines += ['RMM 增量从每条查询开始时清零，查询结束时的用量包含显存缓存。JVM 核秒按每秒 100 tick 插值，RSS 按 4096 字节页换算。GPU 按 UTC、设备 0 的整卡读数计算，'
              '间隔超过 1 秒的缺口跳过。覆盖率取 0 至 1，短查询仅为近似值。并发时只报告整组资源。'
              '缺失或未采集项记为 —。', '', '## GPU 算子、ORC 与传输', '']
    lines += table(['组别', 'GPU 命中 SQL', 'ORC 命中 SQL', 'ORC split', 'ORC 回退', '过滤批', '聚合批',
                    'Join 探测批', '构建次数', '复用省去的行数', '交换批', '排序与 TopN 批'],
                   ([arm] + [fmt(r.get(key)) for key in ('gpu_hit_queries', 'orc_hit_queries', 'orc_splits',
                            'orc_fallbacks', 'filters', 'partialBatches', 'probeBatches', 'builds',
                            'avoidedRows', 'exchangeBatches', 'topBatches')] for arm, r in summary.items()))
    lines += table(['组别', 'Trino 物理读取 MiB', 'Spark 选中文件 MiB', 'ORC 输入 MiB', 'ORC 下载 MiB',
                    '流水线上传 MiB', '流水线下载 MiB', '溢写 MiB'],
                   ([arm] + [fmt(r.get(key), MIB) for key in ('read_bytes', 'scan_file_bytes', 'orc_bytes',
                              'orc_downloaded', 'pipeline_upload_bytes', 'pipeline_download_bytes',
                              'spilled_bytes')] for arm, r in summary.items()))
    if any(row.get('orc_dynamicUpdates') is not None for row in summary.values()):
        lines += table(['组别', '动态条件更新', '扫描过滤行', '构建表上传次数', '批量取列行数', '缓存命中',
                        '缓存未命中', '淘汰次数', '缓存上限 GiB', '查询结束缓存峰值 GiB'],
                       ([arm] + [fmt(row.get(key)) for key in
                                 ('orc_dynamicUpdates', 'orc_pruned', 'payloadBuilds', 'payloadRows', 'orc_cacheHits',
                                  'orc_cacheMisses', 'orc_cacheEvictions')] +
                        [fmt(row.get(key), 1024 ** 3) for key in ('cache_limit_bytes', 'cache_peak_bytes')]
                        for arm, row in summary.items()))
    lines += ['Trino 命中来自后端计数器。并发时禁用全局计数，GPU 命中不代表整条查询均在显卡执行。'
              '传输量是已埋点数据列的字节估算，不含全部 PCIe 流量。Spark 命中来自执行计划节点，'
              '选中文件长度与物理读取口径不同。', '']
    for arm, row in summary.items():
        fallback = [f'{k[9:]}={v}' for k, v in row.items() if k.startswith('fallback.') and v]
        if fallback:
            lines += [f'- {arm} ORC 回退次数 ' + '，'.join(fallback)]
        if arm == 'spark':
            lines += [f"- Spark 计划累计 GPU 节点 {fmt(row.get('gpu_nodes'))}，"
                      f"CPU 节点 {fmt(row.get('cpu_nodes'))}。"
                      f"CPU 算子包括 {row['fallback_nodes'] or '—'}。"]
    lines += ['', '## Trino 算子 CPU 热点', '',
              '每组按累计 CPU 时间列出前五项。阻塞时间跨任务累加，不等同于查询墙钟时间。', '']
    hotspots = []
    for arm, run in runs.items():
        costs = defaultdict(Counter)
        for op in run.operators(queries):
            costs[op['type']].update({k: op.get(k, 0) for k in ('cpuMs', 'blockedMs', 'in', 'out')})
        for name, cost in sorted(costs.items(), key=lambda entry: -entry[1]['cpuMs'])[:5]:
            hotspots.append([arm, name, fmt(cost['cpuMs'], 1000), fmt(cost['blockedMs'], 1000),
                             cost['in'], cost['out']])
    lines += table(['组别', '算子', 'CPU 秒', '阻塞秒', '输入行', '输出行'], hotspots)
    lines += ['', '## 逐 SQL', '', '各组单元格显示 p50 秒和校验状态。加速比均相对首个基准组。', '']
    labels = dict(ordered_match='一致', order_differs='顺序不同', mismatch='值不同', missing_rows='结果缺失',
                  no_baseline='无基准', failed='失败', incomplete='不完整', not_run='未执行')
    detail = []
    for q in queries:
        row = [q]
        for arm in runs:
            r = results[arm, q]
            row.append(f"{fmt(r['p50_s'])} {labels[r['status']]}")
            if arm != baseline:
                row.append(fmt(r.get('speedup_vs_' + baseline)))
        detail.append(row)
    headers = ['SQL', baseline] + [item for arm in runs if arm != baseline for item in (arm, '加速比')]
    lines += table(headers, detail)
    lines += ['Trino 逐字段精确比较。Spark 以自身列类型比较十进制与整数值，'
              '浮点按运行参数允许相对和绝对误差，默认 1e-9。顺序变化保留重复行计数，单独复核。'
              '基准组的一致性只表示结果文件可读且各轮相同，单次执行无法独立验证基准正确性。'
              '详见 attempts.csv、queries.csv、summary.csv、operators.csv 和 comparisons.csv。', '']
    return '\n'.join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for arm in ARMS:
        parser.add_argument('--' + arm, type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--queries', nargs='+', help='Expected subset instead of all repository templates')
    parser.add_argument('--rounds', type=int, help='Expected measured rounds if a run was interrupted')
    parser.add_argument('--strict', action='store_true', help='Exit 1 for any non-matching or absent query')
    args = parser.parse_args(argv)
    if args.rounds is not None and args.rounds < 1:
        parser.error('rounds must be positive')
    runs = {arm: Run(arm, getattr(args, arm), args.rounds)
            for arm in ARMS if getattr(args, arm)}
    if not runs:
        parser.error('Provide one or more input directories')
    observed = set().union(*(set(run.records) for run in runs.values()))
    queries = args.queries or (TPCDS + sorted(observed - set(TPCDS))
                               if not observed or observed.intersection(TPCDS) else sorted(observed))
    if len(set(queries)) != len(queries):
        parser.error('Duplicate query names')
    baseline = next(iter(runs))
    reference = runs[baseline]
    attempts, results, summary = [], {}, {}
    for q in queries:
        expected = None
        for record in reference.records.get(q, []):
            if (record.get('round', record.get('iteration')) == reference.warmups and
                    (record.get('ok') or record.get('status') == 'ok')):
                try:
                    expected = reference.rows(record)
                except (OSError, ValueError):
                    pass
        for arm, run in runs.items():
            records = run.attempts(q, expected)
            attempts.extend(records)
            results[arm, q] = summarize(run, records, q)
    for arm, run in runs.items():
        summary[arm] = summarize(run, [r for r in attempts if r['arm'] == arm])
        counts = Counter(results[arm, q]['status'] for q in queries)
        summary[arm].update({'sql_' + key: counts[key]
                             for key in VALIDATION + ('failed', 'not_run', 'incomplete')})
    comparisons = compare_runs(queries, runs, results)
    args.output.mkdir(parents=True, exist_ok=True)
    operators = (op for run in runs.values() for op in run.operators(queries))
    for name, rows in [('attempts', attempts), ('operators', operators), ('queries', results.values()),
                       ('summary', summary.values()), ('comparisons', comparisons)]:
        write_csv(args.output / (name + '.csv'), list(rows))
    (args.output / 'report.md').write_text(markdown(queries, runs, summary, comparisons, results, baseline))
    return int(args.strict and any(row['status'] != 'ordered_match' or row['warmup_failed']
                                   for row in results.values()))


if __name__ == '__main__':
    sys.exit(main())
