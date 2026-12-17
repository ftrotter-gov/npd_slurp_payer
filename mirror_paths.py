#!/usr/bin/env python3
"""
Raw-mirror path helpers shared by Step 20 (classify) and Step 30 (split).

Step 10 writes a filesystem mirror: `<raw_root>/<host>/<url path...>`, with a
trailing-slash / no-path URL stored as `index.json`. Steps 20 and 30 walk that
mirror and need to recover the ORIGINAL source URL for each file (for the
classification report and for provenance.source_url). This is the inverse of Step
10's url->path mapping, kept in one place so both steps agree.
"""

import os
from pathlib import Path, PurePosixPath
from urllib.parse import urlunparse

# Pipeline metadata CSVs that live in the raw tree but are NOT payer content.
_SKIP_NAMES = {"classification.csv", "data_lineage.csv"}


def shard_config_from_env():
    """(shard_count, shard_index) for Step 20/30, or (None, None) when unsharded.

    Sharded mode is on when SHARD_COUNT is set (the array size). The index is the
    Batch-injected AWS_BATCH_JOB_ARRAY_INDEX. Both must be present and valid, and
    0 <= index < count, else we fall back to a single unsharded run."""
    raw_count = os.getenv("SHARD_COUNT")
    raw_index = os.getenv("AWS_BATCH_JOB_ARRAY_INDEX")
    if not raw_count or raw_index is None:
        return None, None
    try:
        count = int(raw_count)
        index = int(raw_index)
    except ValueError:
        return None, None
    if count <= 1 or not (0 <= index < count):
        return None, None
    return count, index


def only_hosts_from_env():
    """A frozenset of mirror hosts to restrict Step 20/30 to, from ONLY_HOSTS
    (comma-separated), or None when unset/empty. Used to RE-RUN a specific set of
    hosts (e.g. mega-hosts that timed out) without reprocessing the whole mirror:
    the run's split entities live under <host>/... so restricting hosts touches
    only those hosts' objects (idempotent, last-write-wins) and leaves the rest
    untouched. Combine with SHARD_COUNT == len(hosts) to put one host per child."""
    raw = os.getenv("ONLY_HOSTS")
    if not raw:
        return None
    hosts = frozenset(h.strip() for h in raw.split(",") if h.strip())
    return hosts or None


def reconstruct_url_from_rel(*, rel_path: str) -> str:
    """
    Inverse of Step 10's url_to_filepath, operating on a backend rel_path string
    (`host/a/b` -> https://host/a/b, `host/a/index.json` -> https://host/a/).
    Always https (the crawler is https-only). Backend-agnostic: the rel_path is
    identical whether the raw layer is a local dir or an S3 prefix.
    """
    parts = list(PurePosixPath(rel_path).parts)
    if not parts:
        return ""
    host = parts[0]
    path_parts = parts[1:]
    trailing_slash = False
    if path_parts and path_parts[-1] == "index.json":
        path_parts = path_parts[:-1]
        trailing_slash = True
    path = "/" + "/".join(path_parts)
    if trailing_slash and not path.endswith("/"):
        path += "/"
    return urlunparse(("https", host, path, "", "", ""))


def reconstruct_url_from_path(*, filepath, raw_root: str) -> str:
    """Local-filesystem convenience wrapper around reconstruct_url_from_rel:
    `<raw_root>/host/a/b` -> https://host/a/b. Kept for callers that still hold
    an absolute Path (and for existing tests); new code passes a rel_path."""
    filepath = Path(filepath)
    try:
        rel = filepath.relative_to(raw_root)
    except ValueError:
        rel = filepath
    return reconstruct_url_from_rel(rel_path=rel.as_posix())


def _is_content_rel(rel_path: str) -> bool:
    """True if a raw rel_path is payer content (not a metadata CSV, not under the
    reserved `_harvest/` dir where Step-10 manifests + the DQ report live)."""
    parts = PurePosixPath(rel_path).parts
    if not parts:
        return False
    if parts[-1] in _SKIP_NAMES:
        return False
    return "_harvest" not in parts


def _host_of(rel_path: str) -> str:
    """The mirror host (first path segment) for a raw rel_path."""
    parts = PurePosixPath(rel_path).parts
    return parts[0] if parts else ""


def iter_mirror_rel_paths(*, backend, shard_count: int = None,
                          shard_index: int = None, only_hosts=None):
    """Yield the rel_path of every raw-mirror CONTENT file via a StorageBackend,
    in the backend's deterministic order. Backend-agnostic counterpart of
    iter_mirror_files (local Path walk): applies the identical skip rules so a
    local raw layer and an S3 raw layer are iterated the same way.

    Optional HOST-SHARDING (for parallel Step 20/30 array jobs): when both
    shard_count and shard_index are given, only files whose mirror HOST falls in
    this shard are yielded. Hosts are assigned round-robin over a sorted host
    list (host n -> shard n % shard_count), so shards are host-DISJOINT: every
    file for a given host is processed by exactly one shard. Because Step 30's
    split entities are keyed by <host>/..., disjoint hosts => no cross-shard
    write collisions on entity objects (only the report CSVs are per-shard)."""
    rels = [rel for rel in backend.iter_files() if _is_content_rel(rel)]
    if only_hosts is not None:
        # Restrict to an explicit host set BEFORE sharding, so a targeted re-run
        # touches only those hosts and any co-run sharding round-robins over just
        # them (SHARD_COUNT == len(only_hosts) => one host per child).
        rels = [rel for rel in rels if _host_of(rel) in only_hosts]
    if shard_count and shard_index is not None:
        hosts = sorted({_host_of(rel) for rel in rels})
        keep = {h for i, h in enumerate(hosts) if i % shard_count == shard_index}
        rels = [rel for rel in rels if _host_of(rel) in keep]
    for rel in rels:
        yield rel


def sharded_report_rel_path(*, report_rel_path: str, shard_index: int) -> str:
    """Per-shard report key: '_shards/<stem>.<index><suffix>' (e.g.
    classification.csv -> _shards/classification.3.csv). Kept under a reserved
    '_shards/' dir so a later merge can concatenate them into the canonical
    single-writer report, and so Step 40's <host>/<fmt>/**/*.json globs never
    pick them up."""
    p = PurePosixPath(report_rel_path)
    return f"_shards/{p.stem}.{shard_index}{p.suffix}"


def iter_mirror_files(*, raw_root: str):
    """Yield every regular file under the raw mirror root, in sorted order for
    deterministic runs. Skips the pipeline's own metadata CSVs if present, and the
    reserved `_harvest/` dir (Step-10 FHIR harvest manifests + the data-quality
    report live there and are NOT payer directory content)."""
    root = Path(raw_root)
    if not root.exists():
        return
    skip = {"classification.csv", "data_lineage.csv"}
    for path in sorted(root.rglob("*")):
        if path.is_file() and path.name not in skip and "_harvest" not in path.relative_to(root).parts:
            yield path
