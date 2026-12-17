#!/usr/bin/env python3
"""One-off: current-version-only object count + total bytes for the payer buckets.

CloudWatch S3 storage metrics count ALL versions on a versioned bucket (and lag a
day), so they overcount "what is stored". list_objects_v2 returns only the CURRENT
version of each key. The split bucket has ~13.5M keys concentrated in one mega-host
(fhir.devoted.com ~= 75%), so a serial or host-parallel walk has a long pole. We
descend host/format/type prefixes (Delimiter='/'), then shard each leaf 16 ways by
the first hex nibble of the uuid5 filename, and sum all shards concurrently. Only
running totals are kept (bounded RAM, no key dump).
"""
import json
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

BUCKETS = [
    "npd-payer-slurp-raw-dev",
    "npd-payer-slurp-split-dev",
    "npd-payer-slurp-build-dev",
]
HEX = "0123456789abcdef"
_cfg = Config(max_pool_connections=128, retries={"max_attempts": 10, "mode": "adaptive"})


def _list_level(client, bucket, prefix):
    """One Delimiter='/' listing: (child_prefixes, [(size)], manifest_bytes_or_None)."""
    paginator = client.get_paginator("list_objects_v2")
    child_prefixes, sizes, manifest = [], [], None
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            child_prefixes.append(cp["Prefix"])
        for obj in page.get("Contents", []):
            sizes.append(obj["Size"])
            if obj["Key"] == "data_lineage.csv":
                manifest = obj["Size"]
    return child_prefixes, sizes, manifest


def _sum_prefix(client, bucket, prefix):
    """Full recursive sum of everything under `prefix` (no delimiter)."""
    paginator = client.get_paginator("list_objects_v2")
    n = total = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            n += 1
            total += obj["Size"]
    return n, total


def stat(client, bucket, depth=3, hex_shard=False):
    """Descend to `depth` levels of prefixes. When hex_shard (split entity leaves,
    uuid5 filenames are hex), each leaf child is split 16 ways by the next hex char
    for extra parallelism; otherwise each leaf child is summed whole."""
    n = total = 0
    manifest = None
    tasks = []  # prefixes to sum in parallel

    # BFS descent, summing any stray objects found at each intermediate level.
    frontier = [("", 0)]
    while frontier:
        prefix, lvl = frontier.pop()
        children, sizes, m = _list_level(client, bucket, prefix)
        n += len(sizes)
        total += sum(sizes)
        if m is not None:
            manifest = m
        if lvl + 1 >= depth or not children:
            for c in children:
                if hex_shard:
                    tasks.extend(c + h for h in HEX)  # host/fmt/type/<hex>
                else:
                    tasks.append(c)                   # sum this child whole
        else:
            frontier.extend((c, lvl + 1) for c in children)

    done = [0]
    lock = threading.Lock()

    def work(p):
        cn, cb = _sum_prefix(client, bucket, p)
        nonlocal n, total
        with lock:
            n += cn
            total += cb
            done[0] += 1
            if done[0] % 100 == 0:
                print(f"  {bucket}: {done[0]}/{len(tasks)} shards, {n:,} objects...",
                      file=sys.stderr, flush=True)

    with ThreadPoolExecutor(max_workers=96) as ex:
        list(ex.map(work, tasks))

    out = {"bucket": bucket, "objects": n, "bytes": total,
           "gib": round(total / 1024**3, 2), "shard_tasks": len(tasks)}
    if manifest is not None:
        out["data_lineage_csv_bytes"] = manifest
    return out


def main():
    client = boto3.client("s3", config=_cfg)
    results = []
    for b in BUCKETS:
        # Split: descend to host/format/type then hex-shard leaves (uuid5 = hex).
        # Small buckets: host-level parallelism, summed whole (keys aren't hex).
        if "split" in b:
            results.append(stat(client, b, depth=3, hex_shard=True))
        else:
            results.append(stat(client, b, depth=1, hex_shard=False))
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
