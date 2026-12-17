#!/usr/bin/env python3
"""
Option-A parallel harvest, piece 1 of 2: shard the seed by HOST.

Splits the seed CSV into K shard CSVs such that every row for a given FHIR host
lands in exactly ONE shard. That partition is what makes parallel harvesting
safe: because each host lives in a single shard (and each shard is run by a
single, unchanged, polite-serial step_10 worker), no host is EVER hit by more
than one request at a time, and the existing 0.5s per-host spacing is preserved.
From any payer's point of view the request cadence is identical to a serial run,
so parallelism across DIFFERENT hosts cannot trip a rate limit or ban heuristic.

Host derivation reuses the harvester's own FhirTarget.derive so shard grouping
matches exactly how step_10 groups pages on disk (per-host dirs), which in turn
is what lets the runner merge shard outputs without collision.

Usage:
    python make_shards.py [seed.csv] [--shards K] [--out-prefix payer_shard_]
                          [--exclude-host h1 --exclude-host h2 ...]
Defaults: seed=payer_url_list_active.csv, K=5, prefix=payer_shard_

Writes payer_shard_0.csv .. payer_shard_{K-1}.csv (header preserved) and prints
a per-shard summary (hosts, rows). Rows with a blank URL harvest nothing and are
dropped from the shards (reported as a count).
"""
from __future__ import annotations
import csv, os, sys
from collections import defaultdict, OrderedDict
from urllib.parse import urlsplit

# reuse the harvester's exact host derivation so shards match on-disk grouping
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    from step_10_download import FhirTarget
    def host_of(cell: str) -> str:
        urls = cell.split()
        base = FhirTarget.derive(urls=urls).base_url
        return urlsplit(base).netloc.lower()
    _DERIVE = "FhirTarget.derive"
except Exception as e:                       # dependency-free fallback
    def host_of(cell: str) -> str:
        return urlsplit(cell.split()[0].strip()).netloc.lower()
    _DERIVE = f"fallback ({e.__class__.__name__})"


def parse_args(argv):
    seed = "payer_url_list_active.csv"
    shards = 5
    prefix = "payer_shard_"
    excludes = set()
    i = 0
    positional = []
    while i < len(argv):
        a = argv[i]
        if a == "--shards":
            shards = int(argv[i + 1]); i += 2
        elif a == "--out-prefix":
            prefix = argv[i + 1]; i += 2
        elif a == "--exclude-host":
            excludes.add(argv[i + 1].strip().lower()); i += 2
        else:
            positional.append(a); i += 1
    if positional:
        seed = positional[0]
    return seed, shards, prefix, excludes


def main():
    seed, K, prefix, excludes = parse_args(sys.argv[1:])
    if K < 1:
        sys.exit("--shards must be >= 1")

    with open(seed, newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)

    # find the URL column (named "URL", else assume index 2)
    try:
        url_idx = [h.strip().lower() for h in header].index("url")
    except ValueError:
        url_idx = 2

    # group rows by host, preserving first-seen host order for stable sharding
    by_host: "OrderedDict[str, list]" = OrderedDict()
    blank = 0
    excluded_rows = 0
    for row in rows:
        cell = (row[url_idx] if url_idx < len(row) else "").strip()
        if not cell:
            blank += 1
            continue
        try:
            h = host_of(cell)
        except Exception:
            h = urlsplit(cell.split()[0]).netloc.lower()
        if h in excludes:
            excluded_rows += 1
            continue
        by_host.setdefault(h, []).append(row)

    hosts = list(by_host.keys())
    # round-robin hosts across shards -> balances host COUNT per shard (on a cold
    # run we don't know per-host sizes up front, so count-balancing is the honest
    # default; a whole host never splits across shards).
    shard_hosts = defaultdict(list)
    for n, h in enumerate(hosts):
        shard_hosts[n % K].append(h)

    print(f"[shards] host-derivation = {_DERIVE}")
    print(f"[shards] seed={seed}  rows={len(rows)}  blank-url(dropped)={blank}"
          f"  excluded-rows={excluded_rows}  unique-hosts={len(hosts)}  K={K}")

    for s in range(K):
        out = f"{prefix}{s}.csv"
        shard_rows = []
        for h in shard_hosts[s]:
            shard_rows.extend(by_host[h])
        with open(out, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(header)
            w.writerows(shard_rows)
        print(f"  {out:24s} hosts={len(shard_hosts[s]):3d}  rows={len(shard_rows):4d}")

    print(f"[shards] wrote {K} shard file(s) with prefix {prefix!r}")


if __name__ == "__main__":
    main()
