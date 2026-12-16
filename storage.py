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
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional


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
    def write_fileobj(self, *, rel_path: str, fileobj) -> None:
        """Stream a binary, seekable file object to `rel_path` (idempotent: last
        write wins), WITHOUT holding the whole payload in memory. Use this for a
        large derived artifact -- e.g. the Step-30 lineage CSV spilled to a temp
        file -- so RAM stays bounded regardless of size (a mega-host's multi-GB
        manifest otherwise OOM-kills the container). Equivalent in effect to
        write(rel_path=..., data=fileobj.read()) but without the in-memory copy."""

    @abstractmethod
    def read_fileobj(self, *, rel_path: str, fileobj) -> bool:
        """Stream the bytes at `rel_path` INTO a writable binary file object,
        WITHOUT holding the whole payload in memory (the read-side counterpart of
        write_fileobj). Returns True if the object existed and was streamed, False
        if it does not exist. Use this to consume a large derived artifact -- e.g.
        a mega-host shard's multi-GB data_lineage.<i>.csv during the Step-50 merge
        -- at bounded RAM instead of read()'ing it fully into a bytes object."""

    @abstractmethod
    def exists(self, *, rel_path: str) -> bool:
        """True if an object/file already exists at `rel_path`."""

    @abstractmethod
    def read(self, *, rel_path: str) -> Optional[bytes]:
        """Return the bytes at `rel_path`, or None if it does not exist."""

    @abstractmethod
    def delete(self, *, rel_path: str) -> None:
        """Delete `rel_path`. Idempotent: a no-op if it does not exist."""

    @abstractmethod
    def mtime(self, *, rel_path: str) -> Optional[datetime]:
        """Last-modified time as a timezone-AWARE UTC datetime, or None if the
        object does not exist. Always tz-aware so callers can compare against
        datetime.now(timezone.utc) without a naive/aware mismatch."""

    @abstractmethod
    def iter_files(self, *, prefix: str = ""):
        """Yield the rel_path of every object under `prefix` (or the whole
        backend when prefix==""), in deterministic (lexicographic) order. Each
        yielded rel_path is directly usable with read()/mtime(). This is the
        READ-side counterpart of write(): Steps 20/30 iterate the raw mirror
        through it so an S3 raw layer is consumed the same way a local one is."""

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

    def write_fileobj(self, *, rel_path: str, fileobj) -> None:
        import shutil
        target = self._confined(rel_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        # Chunked copy (never materializes the whole payload), atomic via replace.
        tmp = Path(str(target) + ".tmp")
        with open(tmp, "wb") as f:
            shutil.copyfileobj(fileobj, f, length=1024 * 1024)
        os.replace(tmp, target)

    def read_fileobj(self, *, rel_path: str, fileobj) -> bool:
        import shutil
        src = self._abs(rel_path)
        if not src.exists():
            return False
        # Chunked copy from the source file into the caller's file object; never
        # materializes the whole payload (a mega-host shard can be multi-GB).
        with open(src, "rb") as f:
            shutil.copyfileobj(f, fileobj, length=1024 * 1024)
        return True

    def exists(self, *, rel_path: str) -> bool:
        return self._abs(rel_path).exists()

    def read(self, *, rel_path: str) -> Optional[bytes]:
        target = self._abs(rel_path)
        if not target.exists():
            return None
        return target.read_bytes()

    def delete(self, *, rel_path: str) -> None:
        # Confine deletes to the root too (a `..`-bearing rel_path must not remove
        # anything outside), and swallow a missing file (idempotent).
        target = self._confined(rel_path)
        try:
            target.unlink()
        except FileNotFoundError:
            pass

    def mtime(self, *, rel_path: str) -> Optional[datetime]:
        target = self._abs(rel_path)
        if not target.exists():
            return None
        return datetime.fromtimestamp(target.stat().st_mtime, tz=timezone.utc)

    def iter_files(self, *, prefix: str = ""):
        base = self._abs(prefix) if prefix else self._root
        if not base.exists():
            return
        for path in sorted(base.rglob("*")):
            if path.is_file():
                yield path.relative_to(self._root).as_posix()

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

    def __init__(self, *, bucket: str, prefix: str = "", client=None,
                 max_pool_connections: int = None):
        import boto3  # imported lazily so `local`-only runs need no boto3
        self._bucket = bucket
        # Normalize prefix to "" or "some/prefix" (no leading/trailing slash).
        self._prefix = prefix.strip("/")
        if client is not None:
            self._client = client
        else:
            # Size the HTTP connection pool to the write concurrency. Step 30 fans
            # per-entity PUTs across SPLIT_WRITE_WORKERS threads on this ONE client;
            # botocore's default pool is only 10, so a 64-worker run spends its time
            # blocked on "Connection pool is full, discarding connection" and churning
            # TLS handshakes instead of writing -- the real throughput ceiling (not
            # memory). Match the pool to the workers (min 10) so all threads write.
            from botocore.config import Config
            if max_pool_connections is None:
                try:
                    max_pool_connections = int(os.getenv("SPLIT_WRITE_WORKERS", "10"))
                except ValueError:
                    max_pool_connections = 10
            pool = max(10, max_pool_connections)
            self._client = boto3.client("s3", config=Config(max_pool_connections=pool))

    def _key(self, rel_path: str) -> str:
        rel = rel_path.lstrip("/")
        return f"{self._prefix}/{rel}" if self._prefix else rel

    def write(self, *, rel_path: str, data: bytes) -> None:
        self._client.put_object(Bucket=self._bucket, Key=self._key(rel_path), Body=data)

    def write_fileobj(self, *, rel_path: str, fileobj) -> None:
        # boto3 managed transfer: streams the file object to S3 in ~8 MiB parts
        # (automatic multipart above the threshold), so a multi-GB manifest is
        # never held fully in memory. Versioning makes the overwrite non-destructive.
        self._client.upload_fileobj(fileobj, self._bucket, self._key(rel_path))

    def read_fileobj(self, *, rel_path: str, fileobj) -> bool:
        # boto3 managed transfer: downloads the object into the file object in
        # parts, so a multi-GB shard is never held fully in memory. Returns False
        # for a missing key (mirrors read()'s None-on-404).
        from botocore.exceptions import ClientError
        try:
            self._client.download_fileobj(self._bucket, self._key(rel_path), fileobj)
            return True
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def exists(self, *, rel_path: str) -> bool:
        from botocore.exceptions import ClientError
        try:
            self._client.head_object(Bucket=self._bucket, Key=self._key(rel_path))
            return True
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def read(self, *, rel_path: str) -> Optional[bytes]:
        from botocore.exceptions import ClientError
        try:
            obj = self._client.get_object(Bucket=self._bucket, Key=self._key(rel_path))
            return obj["Body"].read()
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def delete(self, *, rel_path: str) -> None:
        # delete_object is idempotent on S3 (no error for a missing key).
        self._client.delete_object(Bucket=self._bucket, Key=self._key(rel_path))

    def mtime(self, *, rel_path: str) -> Optional[datetime]:
        from botocore.exceptions import ClientError
        try:
            head = self._client.head_object(Bucket=self._bucket, Key=self._key(rel_path))
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                return None
            raise
        lm = head.get("LastModified")
        if lm is None:
            return None
        # boto3 returns an aware datetime (tzutc); normalize to timezone.utc.
        return lm.astimezone(timezone.utc)

    def iter_files(self, *, prefix: str = ""):
        # list_objects_v2 returns keys in lexicographic order and paginates; we
        # strip our configured prefix so each yielded rel_path round-trips
        # through read()/mtime() unchanged. Any key with a segment == prefix
        # boundary is handled by _key()'s own join.
        key_prefix = self._key(prefix) if prefix else self._prefix
        if key_prefix and not key_prefix.endswith("/"):
            key_prefix = key_prefix + "/"
        paginator = self._client.get_paginator("list_objects_v2")
        strip = (self._prefix + "/") if self._prefix else ""
        for page in paginator.paginate(Bucket=self._bucket, Prefix=key_prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if key.endswith("/"):
                    continue  # skip zero-byte "directory" markers
                rel = key[len(strip):] if strip and key.startswith(strip) else key
                yield rel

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


def make_raw_backend(*, root: str, client=None) -> StorageBackend:
    """Build the RAW-layer backend from env (RAW_BACKEND / RAW_S3_BUCKET /
    RAW_S3_PREFIX), defaulting to a local dir rooted at `root`. This is the
    read-side mirror of step_10's raw-backend selection, so Steps 20/30 consume
    an S3 raw mirror when RAW_BACKEND=s3 and a local one otherwise -- config
    ALONE, no code branching in the steps."""
    return make_backend(
        kind=os.getenv("RAW_BACKEND", "local"),
        root=root,
        bucket=os.getenv("RAW_S3_BUCKET"),
        prefix=os.getenv("RAW_S3_PREFIX", ""),
        client=client,
    )
