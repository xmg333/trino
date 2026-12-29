#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Run the repository's TPC-DS variants on the same Hive ORC files as Trino."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime
from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path
import re
import sys
import time


TABLES = """
    call_center catalog_page catalog_returns catalog_sales customer customer_address
    customer_demographics date_dim household_demographics income_band inventory item
    promotion reason ship_mode store store_returns store_sales time_dim warehouse web_page
    web_returns web_sales web_site
""".split()
QUERIES = tuple(
    f"q{number:02}{suffix}"
    for number in range(1, 100)
    for suffix in ("ab" if number in (14, 23, 24, 39) else [""])
)
TOKENS = re.compile(
    r"""--[^\n]*|/\*.*?\*/|'(?:''|[^'])*'|"(?:""|[^"])*"|"""
    r"""\$\{database\}\.\$\{schema\}\.|\bDECIMAL\s*'(-?\d+(?:\.\d+)?)'|"""
    r"""\b(?:ASC|DESC)\b(?!\s+NULLS\b)""", re.IGNORECASE | re.DOTALL)


def translate(sql):
    """Convert these fixed templates only, preserving SQL strings and comments."""
    def replace(match):
        token = match.group()
        if token.startswith('"'):
            name = token[1:-1].replace('""', '"').replace('`', '``')
            return '`' + name.replace('${database}.${schema}.', '') + '`'
        if token.startswith('$'):
            return ''
        if match[1] is not None:
            return match[1] + 'BD'
        if token.upper() in ('ASC', 'DESC'):
            return token + ' NULLS LAST'
        return token

    translated = TOKENS.sub(replace, sql)
    # The input scale of the three DECIMAL(7,2) averages in Q07/Q27 is
    # also the result scale in Trino. Spark would otherwise emit six places.
    translated = re.sub(
        r'(?m)^(, )(`avg`\(`ss_(?:list_price|coupon_amt|sales_price)`\)) (`agg[234]`)$',
        r'\1CAST(\2 AS DECIMAL(7,2)) \3', translated)
    # Q98 divides two sums. Trino emits DECIMAL with six fractional digits.
    translated = re.sub(
        r'(?m)^, (\(\(`sum`\(`ss_ext_sales_price`\) \* 100\) / .*\)) `revenueratio`$',
        r', CAST(\1 AS DECIMAL(38,6)) `revenueratio`', translated)
    # Q23b, Q24a and Q24b use implicit ascending sort on exactly three keys.
    return re.sub(
        r'(?m)^ORDER BY (`c_last_name`, `c_first_name`, `(?:s_store_name|sales)`)$',
        lambda m: 'ORDER BY ' + ', '.join(key + ' ASC NULLS LAST' for key in m[1].split(', ')),
        translated)


def align_expressions(query, sql):
    """Optional compatibility pass for operator semantics in the fixed Trino templates."""
    if query == 'q44':
        # Rank and HAVING both see a scale-two AVG in Trino.
        sql = sql.replace('`avg`(`ss_net_profit`)', 'CAST(`avg`(`ss_net_profit`) AS DECIMAL(7,2))')
    if query == 'q54':
        # Trino rounds decimal-to-integer casts. Spark truncates.
        sql = sql.replace('CAST((`revenue` / 50) AS INTEGER)', 'CAST(ROUND(`revenue` / 50, 0) AS INTEGER)')
    if query == 'q58':
        # DESCRIBE OUTPUT gives DECIMAL(38,6) for both nested divisions.
        for channel in ('ss', 'cs', 'ws'):
            ratio = f'(`{channel}_item_rev` / ((CAST(`ss_item_rev` AS DECIMAL(16,7)) + `cs_item_rev`) + `ws_item_rev`))'
            sql = sql.replace(f'({ratio} / 3)', f'CAST((CAST({ratio} AS DECIMAL(38,6)) / 3) AS DECIMAL(38,6))')
    if query == 'q66':
        # Round per-square-foot revenue within each branch before summing.
        sql = re.sub(r'`sum`\((\(`[a-z]{3}_sales` / `w_warehouse_sq_ft`\))\)',
                     r'`sum`(CAST(\1 AS DECIMAL(38,6)))', sql)
    if query == 'q84':
        # Hive stores padded CHAR values. Trino converts to VARCHAR before concat.
        for column in ('c_last_name', 'c_first_name'):
            sql = sql.replace(f'`{column}`', f'rtrim(`{column}`)')
    return sql


def cast_output(frame, expected):
    """Match only decimal output types declared by Trino. Preserve positional columns."""
    from pyspark.sql import functions as sf
    if len(expected) != len(frame.columns):
        raise ValueError("Unexpected result width")
    names = [f'field_{i}' for i in range(len(expected))]
    columns = []
    for name, target, field in zip(names, expected, frame.schema.fields):
        col = sf.col(name)
        if re.fullmatch(r'decimal\(\d+,\s*\d+\)', target) and field.dataType.simpleString().startswith('decimal'):
            col = col.cast(target)
        columns.append(col.alias(field.name))
    return frame.toDF(*names).select(*columns)


def encode(row):
    def field(value):
        if value is None:
            return None
        if isinstance(value, Decimal):
            return format(value, "f")
        if isinstance(value, datetime.date):
            return value.isoformat()
        return str(value)

    return json.dumps([field(v) for v in row], ensure_ascii=False, separators=(',', ':'))


def digest(lines):
    hasher = hashlib.sha256()
    for line in lines:
        hasher.update((line + '\n').encode())
    return hasher.hexdigest()


def compare(expected, actual, types, tolerance):
    """Compare typed rows by position, retaining duplicates, NULL and exact strings."""
    def normalize(line):
        values = json.loads(line)
        if len(values) != len(types):
            raise ValueError("Reference and Spark column counts differ")
        keys, floats = [], []
        for value, kind in zip(values, types):
            if value is None:
                keys.append((False, ''))
            elif kind in ('float', 'double'):
                keys.append((True, ''))
                floats.append(float(value))
            elif kind.startswith("decimal") or kind in ('bigint', 'int', 'smallint', 'tinyint'):
                keys.append((True, Decimal(value)))
            else:
                keys.append((True, value))
        return keys, floats

    def same(left, right):
        return all(a == b and all(math.isclose(x, y, rel_tol=tolerance, abs_tol=tolerance)
                                  for x, y in zip(xs, ys))
                   for (a, xs), (b, ys) in zip(left, right))

    if len(expected) != len(actual):
        return 'mismatch'
    left = list(map(normalize, expected))
    right = list(map(normalize, actual))
    if same(left, right):
        return 'ordered_match'
    if same(sorted(left), sorted(right)):
        return 'order_differs'
    return 'mismatch'


def register_tables(spark, root):
    for name in TABLES:
        path = root / name
        metadata = json.loads((path / ".trinoSchema").read_text())
        if metadata['storageFormat'] != 'ORC' or metadata['partitionColumns']:
            raise ValueError(f"Expected an unpartitioned Hive ORC table at {path}")
        # Spark ignores hidden metastore files. Use file: on the NFS mount, no Hive service.
        frame = spark.read.orc(path.resolve().as_uri())
        if frame.columns != [col['name'] for col in metadata['dataColumns']]:
            raise ValueError(f"ORC columns differ from Hive metadata for {name}")
        frame.createOrReplaceTempView(name)


def nodes(root):
    """Read SQL metrics after collection. Traverse subqueries and final adaptive stages."""
    stack = [root]
    seen = set()
    while stack:
        node = stack.pop()
        cls = node.getClass().getName()
        key = (cls, node.id())
        if key in seen:
            continue
        seen.add(key)
        if cls.endswith("AdaptiveSparkPlanExec"):
            stack.append(node.executedPlan())
            continue
        if cls.endswith("QueryStageExec"):
            stack.append(node.plan())
        for children in [node.children(), node.subqueries()]:
            stack.extend(children.apply(i) for i in range(children.size()))
        metrics = {}
        entries = node.metrics().iterator()
        while entries.hasNext():
            entry = entries.next()
            metric = entry._2()
            metrics[entry._1()] = {"type": metric.metricType(), "value": metric.value()}
        yield {"id": key[1], "class": cls, "name": node.nodeName(), "metrics": metrics}


def execution_kind(operators):
    # An upload or download alone does not constitute accelerated execution.
    wrappers = ('WholeStageCodegenExec', 'InputAdapter', 'ColumnarToRowExec', 'RowToColumnarExec',
                'ReusedExchangeExec', 'ReusedSubqueryExec', 'SubqueryExec', 'ShuffleQueryStageExec',
                'BroadcastQueryStageExec', 'AQEShuffleReadExec')
    gpu, cpu = [], []
    for op in operators:
        cls = op["class"]
        name = cls.rsplit('.', 1)[-1]
        if name in wrappers or any(edge in name for edge in
                                   ('GpuColumnarToRow', 'GpuRowToColumnar', 'HostColumnarToGpu',
                                    'GpuBringBackToHost', 'GpuCoalesceBatches')):
            continue
        if name.startswith('Gpu') and ('rapids' in cls or 'cudf' in cls):
            gpu.append(name)
        else:
            cpu.append(name)
    return {"gpu_nodes": gpu, "cpu_nodes": cpu,
            "placement": "cpu" if not gpu else "mixed" if cpu else "gpu"}


def run_query(spark, args, query, sql, iteration, schema=None):
    tag = f"{iteration:03}-{query}"
    spark.sparkContext.setJobGroup(tag, query, interruptOnCancel=True)
    record = {"query": query, "iteration": iteration, "warmup": iteration < args.warmups,
              "status": "error", "mode": args.mode, "phase": args.phase, "start_ns": time.time_ns()}
    start = time.monotonic_ns()
    try:
        frame = spark.sql(sql)
        if schema is not None:
            frame = cast_output(frame, schema)
            record["target_types"] = schema
        execution = frame._jdf.queryExecution()
        if args.phase == "analyze":
            (args.output / "plans" / f"{tag}.txt").write_text(execution.analyzed().toString())
            record["status"] = "analyzed"
            return record
        result = frame.collect()
        record.update(seconds=(time.monotonic_ns() - start) / 1e9, end_ns=time.time_ns())
        plan = execution.executedPlan()
        (args.output / "plans" / f"{tag}.txt").write_text(plan.toString())
        operators = list(nodes(plan))
        (args.output / "plans" / f"{tag}.json").write_text(json.dumps(operators, indent=2))
        record.update(execution_kind(operators))
        types = [field.dataType.simpleString() for field in frame.schema]
        lines = [encode(row) for row in result]
        record.update(rows=len(lines), types=types, ordered_sha256=digest(lines),
                      multiset_sha256=digest(sorted(lines)))
        rows_path = args.output / "rows" / f"{query}.jsonl"
        if not rows_path.exists():
            rows_path.write_text(''.join(line + '\n' for line in lines))
        else:
            record["repeat"] = compare(rows_path.read_text().splitlines(), lines, types, args.tolerance)
        if args.reference:
            expected = (args.reference / f"{query}.jsonl").read_text().splitlines()
            record["reference"] = compare(expected, lines, types, args.tolerance)
        else:
            record["reference"] = "not_checked"
        record["status"] = "ok"
        if "mismatch" in (record["reference"], record.get("repeat")):
            record["status"] = "mismatch"
        elif "order_differs" in (record["reference"], record.get("repeat")):
            record["status"] = "order_review"
        if record["status"] != "ok":
            (args.output / "rows" / f"{tag}.jsonl").write_text(''.join(line + '\n' for line in lines))
    except Exception as error:
        record["error"] = str(error)
    finally:
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    return record


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('cpu', 'gpu'), required=True)
    parser.add_argument('--phase', choices=('analyze', 'measure', 'translate'), default='measure')
    parser.add_argument('--tables', type=Path, default=Path('/warehouse/metastore/sf100'))
    parser.add_argument('--templates', type=Path, default=Path(__file__).resolve().parent /
                        '../../../trino-benchmark-queries/src/main/resources/sql/trino/tpcds')
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--queries', nargs='+', choices=QUERIES, default=QUERIES)
    parser.add_argument('--concurrency', type=int, default=1)
    parser.add_argument('--warmups', type=int, default=2)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--trino-types', type=Path, help='Opt in to Trino decimal, rounding and CHAR compatibility casts')
    parser.add_argument('--reference', type=Path, help='Directory of positional JSONL query results')
    parser.add_argument('--tolerance', type=float, default=1e-9)
    parser.add_argument('--require-all-gpu', action='store_true')
    args = parser.parse_args()
    if not (args.concurrency > 0 and args.rounds > 0 and args.warmups >= 0 and args.tolerance >= 0):
        parser.error('Invalid rounds, concurrency, warmups or tolerance')
    if len(set(args.queries)) != len(args.queries):
        parser.error("Duplicate queries")
    if args.require_all_gpu and (args.mode != 'gpu' or args.phase != 'measure'):
        parser.error('--require-all-gpu requires an actual GPU measurement')
    return args


def main():
    args = arguments()
    args.output.mkdir(parents=True, exist_ok=False)
    for subdir in ("sql", "rows", "plans"):
        (args.output / subdir).mkdir()
    sql = {}
    schemas = json.loads(args.trino_types.read_text()) if args.trino_types else {}
    if args.trino_types:
        missing = set(args.queries) - schemas.keys()
        if missing:
            raise ValueError(f'Missing Trino schema for {sorted(missing)}')
        (args.output / 'trino-types.json').write_text(json.dumps(schemas))
    for query in args.queries:
        text = translate((args.templates / f"{query}.sql").read_text())
        sql[query] = align_expressions(query, text) if args.trino_types else text
        (args.output / "sql" / f"{query}.sql").write_text(sql[query])
    if args.phase == "translate":
        return 0

    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName('TPC-DS comparison').getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        config = spark.sparkContext.getConf()
        plugin = 'com.nvidia.spark.SQLPlugin' in config.get('spark.plugins', '').split(',')
        if (args.mode == 'gpu') != plugin:
            raise ValueError("Requested engine mode differs from the loaded NVIDIA plugin")
        register_tables(spark, args.tables)
        jvm = spark.sparkContext._jvm
        manifest = {"spark": spark.version, "java": jvm.java.lang.System.getProperty('java.version'),
                    "args": vars(args), "master": spark.sparkContext.master, "plugin": plugin,
                    "gpu_orc": config.get("spark.rapids.sql.format.orc.read.enabled", "false"),
                    "pid": jvm.java.lang.ProcessHandle.current().pid()}
        (args.output / "manifest.json").write_text(json.dumps(manifest, indent=2, default=str))
        failures = 0
        accelerated = 0
        rounds = args.warmups + args.rounds if args.phase == 'measure' else 1
        with (args.output / 'results.jsonl').open('w') as output, ThreadPoolExecutor(args.concurrency) as pool:
            for iteration in range(rounds):
                futures = [pool.submit(run_query, spark, args, query, text, iteration, schemas.get(query))
                           for query, text in sql.items()]
                for future in futures:
                    record = future.result()
                    output.write(json.dumps(record) + '\n')
                    output.flush()
                    if record['status'] not in ('ok', 'analyzed'):
                        failures += 1
                    if record.get('gpu_nodes') and not record['warmup']:
                        accelerated += 1
                    if args.require_all_gpu and record.get('placement') != 'gpu':
                        failures += 1
        if args.mode == 'gpu' and args.phase == 'measure' and not accelerated:
            print("No measured GPU operator was observed", file=sys.stderr)
            return 2
        return int(failures != 0)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
