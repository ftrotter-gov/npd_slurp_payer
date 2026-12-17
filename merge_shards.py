#!/usr/bin/env python3
"""
Merge per-shard report CSVs into the canonical single-writer reports.

A parallel (array-job) run of Step 20/30 has each shard write its report under
`_shards/<stem>.<index>.csv` (see mirror_paths.sharded_report_rel_path), because
the classification.csv / data_lineage.csv contract is single-writer and parallel
writers would clobber one another. This step concatenates every shard group back
into one canonical `<stem>.csv` at the split root: the FIRST shard's header row
is kept, subsequent shards contribute data rows only.

Backend-agnostic (SPLIT_BACKEND=local|s3) and idempotent (last-write-wins put of
the merged CSV). Reports are small metadata, so this runs with trivial memory and
no local disk. Advisory: nothing downstream is gated on it (Step 40 rebuilds its
views from the split entities' provenance, not from these CSVs).
"""

import argparse
import logging
import os
import sys
import tempfile
from collections import defaultdict
from pathlib import PurePosixPath

from dotenv import load_dotenv

from storage import make_backend

_SHARDS_DIR = "_shards"


def _group_stem(rel_path: str) -> str:
    """'_shards/data_lineage.3.csv' -> 'data_lineage' (drop the .<index> + suffix)."""
    name = PurePosixPath(rel_path).name       # data_lineage.3.csv
    stem = name[: -len(".csv")] if name.endswith(".csv") else name  # data_lineage.3
    dot = stem.rfind(".")
    return stem[:dot] if dot != -1 else stem  # data_lineage


def _merge_group(*, split_backend, stem: str, shard_paths) -> dict | None:
    """Stream one shard group into `<stem>.csv` at BOUNDED memory.

    A mega-host shard's data_lineage.<i>.csv can be multi-GB (~millions of rows);
    the previous read()+splitlines()+join()+encode() held every row in RAM at once
    and tripled peak memory, OOM-killing (exit 247) the 16 GB merge container and
    silently breaking the unattended dependency chain. Instead: download each shard
    to a temp file, then copy its rows a LINE AT A TIME into a merged temp file --
    keeping the first shard's header, dropping every later shard's header line --
    and stream-upload the merged temp file with write_fileobj. Peak RAM is one line;
    peak disk is the merged file plus one shard temp (each unlinked as consumed)."""
    merged_tmp = tempfile.NamedTemporaryFile(
        mode="wb", prefix=f"{stem}.merged.", suffix=".csv", delete=False)
    shard_tmp_path = None
    header = None
    data_rows = 0
    try:
        for sp in shard_paths:
            st = tempfile.NamedTemporaryFile(
                mode="wb", prefix="shard.", suffix=".csv", delete=False)
            shard_tmp_path = st.name
            st.close()
            with open(shard_tmp_path, "wb") as sf:
                found = split_backend.read_fileobj(rel_path=sp, fileobj=sf)
            if not found:
                os.unlink(shard_tmp_path)
                shard_tmp_path = None
                continue
            with open(shard_tmp_path, "rb") as sf:
                first = True
                for line in sf:
                    if first:
                        first = False
                        if header is None:
                            header = line if line.endswith(b"\n") else line + b"\n"
                            merged_tmp.write(header)
                        # else: skip this later shard's duplicate header row.
                        continue
                    merged_tmp.write(line if line.endswith(b"\n") else line + b"\n")
                    data_rows += 1
            os.unlink(shard_tmp_path)
            shard_tmp_path = None
        merged_tmp.flush()
        merged_tmp.close()
        if header is None:
            return None  # no shard in the group had any content
        with open(merged_tmp.name, "rb") as fh:
            split_backend.write_fileobj(rel_path=f"{stem}.csv", fileobj=fh)
        logging.info(f"merged {len(shard_paths)} shard(s) -> {stem}.csv "
                     f"({data_rows} data rows)")
        return {"shards": len(shard_paths), "rows": data_rows}
    finally:
        try:
            merged_tmp.close()
        except Exception:
            pass
        try:
            os.unlink(merged_tmp.name)
        except OSError:
            pass
        if shard_tmp_path:
            try:
                os.unlink(shard_tmp_path)
            except OSError:
                pass


def merge(*, split_backend) -> dict:
    """Concatenate each `_shards/<stem>.*.csv` group into `<stem>.csv`. Returns
    {stem: {"shards": n, "rows": data_row_count}} for what was merged. Streams each
    group through temp files so a multi-GB mega-host shard cannot OOM the container."""
    groups = defaultdict(list)
    for rel in split_backend.iter_files(prefix=_SHARDS_DIR):
        if rel.endswith(".csv"):
            groups[_group_stem(rel)].append(rel)

    result = {}
    for stem, shard_paths in sorted(groups.items()):
        shard_paths.sort()
        merged = _merge_group(
            split_backend=split_backend, stem=stem, shard_paths=shard_paths)
        if merged is not None:
            result[stem] = merged
    if not result:
        logging.info("merge_shards: no _shards/*.csv found -- nothing to merge.")
    return result


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(
        description="Merge per-shard report CSVs into the canonical reports")
    parser.add_argument("split_root", nargs="?", default=None,
                        help="Split layer root (local dir); ignored under SPLIT_BACKEND=s3")
    args = parser.parse_args()

    load_dotenv()
    split_backend = make_backend(
        kind=os.getenv("SPLIT_BACKEND", "local"),
        root=args.split_root or os.getenv("SPLIT_OUTPUT_DIRECTORY", "payer_split_data"),
        bucket=os.getenv("SPLIT_S3_BUCKET"),
        prefix=os.getenv("SPLIT_S3_PREFIX", ""),
    )
    try:
        merge(split_backend=split_backend)
    except Exception as e:
        logging.error(f"merge_shards.py Error: Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
