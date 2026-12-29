#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0
"""Compare logical SF100 data with the captured reference, ignoring physical writer layout."""
import csv
import hashlib
import sys
from pathlib import Path


def tables(path):
    with path.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    result = {row["table"]: row for row in rows}
    if len(rows) != 24 or len(result) != 24:
        raise ValueError(f"Expected 24 distinct tables in {path}")
    return result


def digest(buckets):
    canonical = "".join(f"{key},{count},{checksum}\n" for key, (count, checksum) in sorted(buckets.items()))
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def check(directory):
    reference = tables(Path(__file__).with_name("sf100-reference.csv"))
    actual = tables(directory / "tables.csv")
    if reference.keys() != actual.keys():
        raise ValueError(f"Unexpected or missing tables: {reference.keys() ^ actual.keys()}")
    checks = {table: {} for table in actual}
    with (directory / "checksums.csv").open(newline="") as stream:
        for row in csv.DictReader(stream):
            table = row["table"]
            bucket = int(row["bucket"])
            if bucket in checks[table]:
                raise ValueError(f"Duplicate bucket {bucket} for {table}")
            checks[table][bucket] = (int(row["rows"]), row["checksum"])
    total = 0
    for name, expected in reference.items():
        rows = sum(count for count, _ in checks[name].values())
        if rows != int(expected["rows"]) or rows != int(actual[name]["rows"]):
            raise ValueError(f"Unexpected row count for {name}: {rows}")
        if digest(checks[name]) != expected["bucket_sha256"]:
            raise ValueError(f"Bucket checksum mismatch for {name}")
        total += rows
    print(f"Verified {len(actual)} SF100 tables, {total:,} rows and {sum(map(len, checks.values()))} nonempty buckets")


if __name__ == "__main__":
    check(Path(sys.argv[1]))
