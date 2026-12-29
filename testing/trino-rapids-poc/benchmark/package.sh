#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0
# Build an offline overlay. No cluster access, dependency installation or uploads.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=${1:?path for a new overlay.tgz}
python3 - "$here" "$out" <<'PY'
from io import BytesIO
from pathlib import Path
import subprocess
import sys
import tarfile

here = Path(sys.argv[1])
out = Path(sys.argv[2])
project = here.parent
root = project.parents[1]
engine = root / 'core/trino-main'
sources = engine / 'src/main/java'
classes = engine / 'target/classes'
hive = root / 'plugin/trino-hive/src/main/java/io/trino/plugin/hive'
templates = root / 'testing/trino-benchmark-queries/src/main/resources/sql/trino/tpcds'
files = {}


def include(path, name=None):
    if not path.is_file():
        raise SystemExit(f'Missing package input {path}')
    name = name or path.name
    if name in files:
        raise SystemExit(f'Duplicate package entry {name}')
    files[name] = path


# Keep nested classes alongside the patched parent and exclude unrelated host artifacts.
needed = [
    'SystemSessionProperties', 'operator/OrderByOperator', 'operator/PagesIndex',
    'operator/TableScanOperator', 'operator/WindowOperator', 'operator/exchange/LocalExchange',
    'operator/exchange/PartitioningExchanger', 'operator/output/PagePartitioner', 'operator/join/DefaultPagesHash',
    'operator/join/JoinHashSupplier', 'sql/planner/LocalExecutionPlanner',
    'server/testing/TestingTrinoServer',
    *('operator/join/nonspilling/' + name for name in
      ('HashBuilderOperator', 'JoinProbe', 'LookupJoinOperator', 'LookupJoinPageBuilder', 'PageJoiner',
       'PartitionedLookupSourceFactory', 'PartitionedLookupSource')),
]
paths = [sources / 'io/trino' / (name + '.java') for name in needed]
for group in ('operator', 'operator/join', 'operator/join/nonspilling'):
    paths.extend(sorted((sources / 'io/trino' / group).glob('Rapids*.java')))
for source in paths:
    compiled = classes / source.relative_to(sources).with_suffix('.class')
    if not compiled.exists() or compiled.stat().st_mtime < source.stat().st_mtime:
        raise SystemExit(f'Compile core/trino-main first. Missing or stale {compiled}')
    for path in [compiled, *sorted(compiled.parent.glob(compiled.stem + '$*.class'))]:
        include(path, path.relative_to(classes).as_posix())

for tree in ('main', 'test'):
    for path in sorted((project / f'src/{tree}/java/io/trino/rapids').glob('*.java')):
        include(path)
include(hive / 'orc/RapidsOrcPageSourceFactory.java')
include(hive / 'orc/OrcPageSourceFactory.java')
include(hive / 'TransformConnectorPageSource.java')
include(hive / 'HivePageSourceProvider.java')
for tree, service in [('main', 'io.trino.plugin.hive.orc.RapidsOrcPageSourceFactory'),
                      ('test', 'io.trino.operator.RapidsBackend')]:
    entry = 'META-INF/services/' + service
    include(project / f'src/{tree}/resources' / entry, entry)
for path in sorted((here / 'trino').glob('*')):
    if path.suffix in ('.java', '.sh', '.yaml'):
        include(path)
for group in ('spark', 'distributed'):
    for path in sorted((here / group).glob('*')):
        if path.suffix in ('.java', '.sh', '.py', '.yaml', '.md'):
            include(path, group + '/' + path.name)
include(here / 'report.py')
include(here / 'suite.py')
include(here / 'dashboard.py')
include(here / 'PACKAGING.md')
queries = sorted(templates.glob('q*.sql'))
if len(queries) != 103:
    raise SystemExit(f'Expected 103 SQL templates, found {len(queries)}')
for path in queries:
    include(path, 'templates/' + path.name)

# CPU and legacy use a separate classpath. Package just their original provider sources.
baseline = '7dcd773c73beefe3faf6470a90216b3f7db734da'
for tree, name in [('main', 'CudfBackend'), ('test', 'TrackingBackend')]:
    source = f'testing/trino-rapids-poc/src/{tree}/java/io/trino/rapids/{name}.java'
    result = subprocess.run(['git', '-C', str(root), 'show', f'{baseline}:{source}'],
                            stdout=subprocess.PIPE)
    if result.returncode:
        raise SystemExit(f'Local Git history must contain baseline {baseline}')
    files[f'baseline-src/{name}.java'] = result.stdout

out.parent.mkdir(parents=True, exist_ok=True)
with tarfile.open(out, 'x:gz') as archive:
    for name, source in sorted(files.items()):
        if isinstance(source, bytes):
            header = tarfile.TarInfo(name)
            header.size = len(source)
            archive.addfile(header, BytesIO(source))
        else:
            archive.add(source, name)
print(f'Created {out} with {len(files)} files and {len(queries)} SQL templates')
PY
