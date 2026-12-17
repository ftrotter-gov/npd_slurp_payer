#!/usr/bin/env python3
"""Fetch a REPRESENTATIVE sample of the split layer to local disk for Step-40.

Step 40 hydrates every split object serially then recomputes a sha256 per file;
at 13.5M entities that cannot finish in any Batch window. This validation is
ADVISORY, so we validate a representative sample instead: for every
(host, format, resourceType) leaf we take up to CAP entities (uuid5 filenames are
hash-uniform, so the first CAP keys per leaf is effectively a random sample). That
exercises every inlaw test across every host and every resource type -- including
"every payer publishes all 7 Plan-Net types" and the per-type NPI/identifier checks
-- at a few tens of thousands of files instead of 13.5M.

Public payer provider-directory data only (no PII/PHI); safe to stage locally.
Downloads preserve the <host>/<format>/<type>/<uuid5>.json layout so Step-40's
globs work unchanged.
"""
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

BUCKET = os.getenv("SAMPLE_BUCKET", "npd-payer-slurp-split-dev")
PREFIX = os.getenv("SAMPLE_PREFIX", "")            # split objects live at bucket root
CAP = int(os.getenv("SAMPLE_CAP_PER_LEAF", "600"))  # entities per (host,format,type)
DEST = os.getenv("SAMPLE_DEST", "/tmp/payer_split_sample")
_cfg = Config(max_pool_connections=128, retries={"max_attempts": 10, "mode": "adaptive"})


def _children(client, prefix):
    """Immediate child prefixes (Delimiter='/') of `prefix`."""
    out = []
    token = None
    while True:
        kw = dict(Bucket=BUCKET, Prefix=prefix, Delimiter="/")
        if token:
            kw["ContinuationToken"] = token
        r = client.list_objects_v2(**kw)
        out.extend(cp["Prefix"] for cp in r.get("CommonPrefixes", []))
        if not r.get("IsTruncated"):
            break
        token = r.get("NextContinuationToken")
    return out


def _leaf_keys(client, leaf, cap):
    """Up to `cap` object keys directly under a host/format/type leaf."""
    keys = []
    token = None
    while len(keys) < cap:
        kw = dict(Bucket=BUCKET, Prefix=leaf, MaxKeys=min(1000, cap - len(keys)))
        if token:
            kw["ContinuationToken"] = token
        r = client.list_objects_v2(**kw)
        for obj in r.get("Contents", []):
            if obj["Key"].endswith(".json"):
                keys.append(obj["Key"])
        if not r.get("IsTruncated"):
            break
        token = r.get("NextContinuationToken")
    return keys[:cap]


def main():
    client = boto3.client("s3", config=_cfg)
    root = PREFIX
    hosts = _children(client, root)
    print(f"hosts: {len(hosts)}", file=sys.stderr, flush=True)

    # Collect all keys to fetch, capped per (host, format, type).
    to_fetch = []
    leaves = 0
    for h in hosts:
        for fmt in _children(client, h):
            for typ in _children(client, fmt):
                keys = _leaf_keys(client, typ, CAP)
                if keys:
                    leaves += 1
                    to_fetch.extend(keys)
    print(f"leaves: {leaves}  files to fetch: {len(to_fetch)}", file=sys.stderr, flush=True)

    done = [0]
    lock = threading.Lock()

    def fetch(key):
        rel = key[len(PREFIX):] if PREFIX and key.startswith(PREFIX) else key
        target = os.path.join(DEST, rel)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        client.download_file(BUCKET, key, target)
        with lock:
            done[0] += 1
            if done[0] % 5000 == 0:
                print(f"  fetched {done[0]}/{len(to_fetch)}...", file=sys.stderr, flush=True)

    with ThreadPoolExecutor(max_workers=64) as ex:
        list(ex.map(fetch, to_fetch))

    print(f"DONE: {done[0]} files -> {DEST} (leaves={leaves}, cap={CAP})")


if __name__ == "__main__":
    main()
