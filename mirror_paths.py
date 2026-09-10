#!/usr/bin/env python3
"""
Raw-mirror path helpers shared by Step 20 (classify) and Step 30 (split).

Step 10 writes a filesystem mirror: `<raw_root>/<host>/<url path...>`, with a
trailing-slash / no-path URL stored as `index.json`. Steps 20 and 30 walk that
mirror and need to recover the ORIGINAL source URL for each file (for the
classification report and for provenance.source_url). This is the inverse of Step
10's url->path mapping, kept in one place so both steps agree.
"""

from pathlib import Path
from urllib.parse import urlunparse


def reconstruct_url_from_path(*, filepath, raw_root: str) -> str:
    """
    Inverse of Step 10's url_to_filepath: `<raw_root>/host/a/b` -> https://host/a/b,
    and `<raw_root>/host/a/index.json` -> https://host/a/ (the trailing slash the
    mirror encoded). Always https (the crawler is https-only).
    """
    filepath = Path(filepath)
    try:
        rel = filepath.relative_to(raw_root)
    except ValueError:
        rel = filepath
    parts = list(rel.parts)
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
