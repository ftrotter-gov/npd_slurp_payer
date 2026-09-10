#!/usr/bin/env python3
"""
Storage backends for the payer slurp.

A single small interface -- StorageBackend {write, exists, open_append} -- with two
implementations so the RAW mirror layer and the SPLIT (provenance-stamped) layer
can each be pointed at either a local git-checkout directory or a versioned S3
bucket by config ALONE (RAW_BACKEND / SPLIT_BACKEND = local|s3), with no code
change. The identical rel_path + identical bytes are written to whichever backend
is selected, so `SPLIT_BACKEND=local` and `SPLIT_BACKEND=s3` produce the same
object tree in two places (AC15/AC16).

The S3 backend is exercised against `moto` in the tests; NO real AWS bucket is
created or written during the build (PO decision D1) -- real bucket wiring happens
later at live-run authorization.
"""

import io
import os
from abc import ABC, abstractmethod
from contextlib import contextmanager
from pathlib import Path


def safe_path_segment(name) -> str:
    """Collapse an attacker-influenceable value (source_host, resourceType, ...)
    to a SINGLE safe path segment that cannot traverse or escape a root.

    Path separators and null bytes are replaced with '_', and the bare traversal
    tokens ('', '.', '..') become '_'. Ordinary hostname/type characters (letters,
    digits, '.', '-') pass through unchanged, so legitimate segments like
    'pay.example.org' or 'Practitioner' are preserved. A value such as
    '../../../../tmp/evil' becomes a harmless single directory name."""
    s = str(name).replace("\x00", "").replace("/", "_").replace("\\", "_")
    if s in ("", ".", ".."):
        return "_"
    return s


class StorageBackend(ABC):
    """Where the crawler/splitter puts bytes and appends CSV rows."""

    @abstractmethod
    def write(self, *, rel_path: str, data: bytes) -> None:
        """Write `data` at `rel_path` (idempotent: last write wins)."""

    @abstractmethod
    def exists(self, *, rel_path: str) -> bool:
        """True if an object/file already exists at `rel_path`."""

    @abstractmethod
    def open_append(self, *, rel_path: str):
        """
        Context manager yielding a text stream to which the caller appends CSV
        rows. On exit the rows are durably appended to `rel_path`. Single-writer:
        exactly one component opens a given CSV per run (classification.csv from
        Step 20, data_lineage.csv from Step 30).
        """


class LocalDirBackend(StorageBackend):
    """Writes under a configured root directory (a git-checkout dir for the split
    layer, or the gitignored raw cache for the raw layer)."""

    def __init__(self, *, root: str):
        self._root = Path(root)

    def _abs(self, rel_path: str) -> Path:
        return self._root / rel_path

    def _confined(self, rel_path: str) -> Path:
        """Resolve `rel_path` under the root and REFUSE anything that escapes it
        (C2 backstop: the backend is the real write sink, so even if an upstream
        sanitizer is bypassed, a `..`-bearing rel_path cannot write outside root)."""
        root = self._root.resolve()
        target = (self._root / rel_path).resolve()
        if not (target == root or target.is_relative_to(root)):
            raise ValueError(
                f"refusing write outside split root {root}: rel_path={rel_path!r}")
        return target

    def write(self, *, rel_path: str, data: bytes) -> None:
        target = self._confined(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        # Atomic within the local fs: write a temp sibling then os.replace.
        tmp = Path(str(target) + ".tmp")
        with open(tmp, "wb") as f:
            f.write(data)
        os.replace(tmp, target)

    def exists(self, *, rel_path: str) -> bool:
        return self._abs(rel_path).exists()

    @contextmanager
    def open_append(self, *, rel_path: str):
        target = self._abs(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        f = open(target, "a", encoding="utf-8", newline="")
        try:
            yield f
        finally:
            f.close()


class S3Backend(StorageBackend):
    """
    Writes the SAME rel_path + bytes to a versioned S3 bucket via put_object.
    Object versioning (enabled on the bucket at provisioning time) is what makes an
    overwrite non-destructive; this backend does not itself manage the bucket.
    """

    def __init__(self, *, bucket: str, prefix: str = "", client=None):
        import boto3  # imported lazily so `local`-only runs need no boto3
        self._bucket = bucket
        # Normalize prefix to "" or "some/prefix" (no leading/trailing slash).
        self._prefix = prefix.strip("/")
        self._client = client if client is not None else boto3.client("s3")

    def _key(self, rel_path: str) -> str:
        rel = rel_path.lstrip("/")
        return f"{self._prefix}/{rel}" if self._prefix else rel

    def write(self, *, rel_path: str, data: bytes) -> None:
        self._client.put_object(Bucket=self._bucket, Key=self._key(rel_path), Body=data)

    def exists(self, *, rel_path: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self._client.head_object(Bucket=self._bucket, Key=self._key(rel_path))
            return True
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    @contextmanager
    def open_append(self, *, rel_path: str):
        # S3 objects are not append-able; emulate append with a single-writer
        # read-modify-write. The caller writes rows into an in-memory buffer; on
        # exit we prepend any existing object body and put_object once. Correct
        # because a given CSV has exactly one writer per run.
        key = self._key(rel_path)
        existing = b""
        if self.exists(rel_path=rel_path):
            obj = self._client.get_object(Bucket=self._bucket, Key=key)
            existing = obj["Body"].read()
        buf = io.StringIO()
        try:
            yield buf
        finally:
            combined = existing + buf.getvalue().encode("utf-8")
            self._client.put_object(Bucket=self._bucket, Key=key, Body=combined)


def make_backend(*, kind: str, root: str = None, bucket: str = None,
                 prefix: str = "", client=None) -> StorageBackend:
    """Factory: `kind` is 'local' or 's3'. Keeps Step 10/20/30 free of backend
    branching -- they call make_backend() with the resolved .env values."""
    kind = (kind or "local").strip().lower()
    if kind == "local":
        if not root:
            raise ValueError("LocalDirBackend requires a root directory")
        return LocalDirBackend(root=root)
    if kind == "s3":
        if not bucket:
            raise ValueError("S3Backend requires a bucket name")
        return S3Backend(bucket=bucket, prefix=prefix, client=client)
    raise ValueError(f"unknown storage backend kind: {kind!r} (expected 'local' or 's3')")
