#!/usr/bin/env python3
"""
Import key/value pairs from CSV into WatzDB via Watzup.

Examples:
  # Import a single file to default local Watzup pair
  python -m clients.python.import_csv \
      --watzup-addrs localhost:50071,localhost:50072 \
      --file testdata/sample_1.csv

  # Import multiple files with 8 workers, custom delimiter and header
  python -m clients.python.import_csv \
      --watzup-addrs localhost:50071,localhost:50072 \
      --file 'testdata/sample_*.csv' \
      --concurrency 8 --has-header --delimiter ';'
"""
import argparse
import csv
import glob
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Iterable, List, Tuple

# Import the client from sibling module
from .watzdb_pyclient import WatzDBClient


def iter_rows(paths: Iterable[str], delimiter: str, has_header: bool, key_col: int, value_col: int) -> Iterable[Tuple[str, bytes]]:
    for path in paths:
        with open(path, 'r', newline='') as f:
            reader = csv.reader(f, delimiter=delimiter)
            first = True
            for row in reader:
                if not row:
                    continue
                if first and has_header:
                    first = False
                    continue
                first = False
                try:
                    key = row[key_col]
                    val = row[value_col].encode('utf-8')
                except IndexError:
                    raise RuntimeError(f"Row has insufficient columns in {path}: {row}")
                yield key, val


def main(argv: List[str]) -> int:
    ap = argparse.ArgumentParser(description="Import CSV key/value pairs into WatzDB via Watzup")
    ap.add_argument('--watzup-addrs', required=True,
                    help='Comma-separated list of Watzup endpoints, e.g. localhost:50071,localhost:50072')
    ap.add_argument('--file', required=True,
                    help='CSV file path or glob (e.g. testdata/*.csv)')
    ap.add_argument('--delimiter', default=',', help='CSV delimiter (default: ,)')
    ap.add_argument('--has-header', action='store_true', help='Treat first row as header and skip it')
    ap.add_argument('--key-column', type=int, default=0, help='Zero-based key column index (default: 0)')
    ap.add_argument('--value-column', type=int, default=1, help='Zero-based value column index (default: 1)')
    ap.add_argument('--concurrency', type=int, default=4, help='Number of concurrent worker threads (default: 4)')
    ap.add_argument('--batch-size', type=int, default=0,
                    help='If >0, send writes in batches using WriteBatch (default: 0 = individual puts)')
    args = ap.parse_args(argv)

    addrs = [a.strip() for a in args.watzup_addrs.split(',') if a.strip()]
    if not addrs:
        print('No Watzup endpoints provided', file=sys.stderr)
        return 2

    paths = sorted(glob.glob(args.file))
    if not paths:
        print(f'No files matched: {args.file}', file=sys.stderr)
        return 2

    client = WatzDBClient(addrs)

    t0 = time.time()
    total = 0

    if args.batch_size and args.batch_size > 0:
        # Batch mode: accumulate items and send via WriteBatch with a thread pool
        batch: List[Tuple[str, bytes]] = []
        def flush(b: List[Tuple[str, bytes]]):
            if not b:
                return
            client.write_batch(b)
        for kv in iter_rows(paths, args.delimiter, args.has_header, args.key_column, args.value_column):
            batch.append(kv)
            total += 1
            if len(batch) >= args.batch_size:
                flush(batch)
                batch = []
        if batch:
            flush(batch)
    else:
        # Individual put with a thread pool
        with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as ex:
            futures = []
            for kv in iter_rows(paths, args.delimiter, args.has_header, args.key_column, args.value_column):
                key, val = kv
                futures.append(ex.submit(client.put, key, val))
                total += 1
            # Drain with basic error reporting
            for fut in as_completed(futures):
                try:
                    fut.result()
                except Exception as e:
                    print(f"Put failed: {e}", file=sys.stderr)
                    return 1

    dt = time.time() - t0
    rate = (total / dt) if dt > 0 else 0.0
    print(f"Imported {total} items from {len(paths)} file(s) in {dt:.2f}s ({rate:.1f}/s)")
    return 0


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
