"""C1/C2 -- path-traversal fail-closed proofs.

These are the fail-closed (not happy-path) tests for the two CRITICAL findings:

  C1  Step 10  a hostile Phase-2 URL whose path carries `..` (or an
      absolute/separator segment) must be REFUSED by url_to_filepath BEFORE any
      fetch/unlink/convert touches the path, and the download loop must skip it
      and CONTINUE (one bad URL never aborts the crawl).

  C2  Step 30  a hostile resourceType/source_host derived from a bundle must be
      collapsed to a single safe segment, and the write sink itself
      (LocalDirBackend.write) must REFUSE any `..`-bearing rel_path -- so a value
      like resourceType="../../../../tmp/evil" cannot escape the split root even
      if an upstream sanitizer were bypassed.
"""

import json

import pytest

from step_10_download import (
    FileSystemManager, UnsafePathError, DownloadOrchestrator,
)
from storage import LocalDirBackend, safe_path_segment
from step_30_split import SplitOrchestrator


# --------------------------------------------------------------------------- #
# C1 -- url_to_filepath rejects traversal / absolute / separator segments.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("hostile", [
    "https://attacker.com/../../../etc/passwd",
    "https://attacker.com/a/../../../../step_20_classify.py",
    "https://attacker.com/%2e%2e/x".replace("%2e%2e", ".."),  # literal .. segment
])
def test_url_to_filepath_rejects_traversal(tmp_path, hostile):
    with pytest.raises(UnsafePathError):
        FileSystemManager.url_to_filepath(url=hostile, output_dir=str(tmp_path))


def test_url_to_filepath_normal_url_is_confined(tmp_path):
    # Control: a benign URL still maps to the expected confined path.
    p = FileSystemManager.url_to_filepath(
        url="https://good.org/a/b.json", output_dir=str(tmp_path))
    assert p == tmp_path / "good.org" / "a" / "b.json"
    assert FileSystemManager._is_within(root=tmp_path, dest=p)


# --------------------------------------------------------------------------- #
# NAME_MAX -- a doc-crawl link whose path segment exceeds the filesystem's
# per-component limit is un-storable (OSError ENAMETOOLONG at write time). It
# must be REFUSED at composition time (regression: a real full-seed harvest
# aborted when alohacare.org served a full paragraph of prose as a path segment).
# --------------------------------------------------------------------------- #
def test_url_to_filepath_rejects_overlong_segment(tmp_path):
    # A ~300-char single segment > 255-byte NAME_MAX (real crash was ~1500 chars).
    prose = "For refills of your mail order prescriptions " * 8  # >255 bytes, no '/'
    hostile = f"https://www.alohacare.org/userfiles/{prose}"
    with pytest.raises(UnsafePathError):
        FileSystemManager.url_to_filepath(url=hostile, output_dir=str(tmp_path))
    # Boundary: exactly 255 bytes is allowed; 256 is refused.
    ok = "https://good.org/" + ("a" * 255)
    assert FileSystemManager.url_to_filepath(url=ok, output_dir=str(tmp_path))
    with pytest.raises(UnsafePathError):
        FileSystemManager.url_to_filepath(
            url="https://good.org/" + ("a" * 256), output_dir=str(tmp_path))


def test_phase1_skips_overlong_segment_and_continues(tmp_path):
    """NAME_MAX fail-closed: an un-storable over-long URL is skipped, the crawl
    CONTINUES, and the good URL after it is still fetched -- one bad doc-crawl
    link never aborts the whole multi-host harvest."""
    fetcher = _FakeFetcher()
    out = tmp_path / "mirror"
    prose = "For refills of your mail order prescriptions " * 8
    urls = [
        f"https://www.alohacare.org/userfiles/{prose}",  # un-storable -> skipped
        "https://good.org/a.json",                       # must still be fetched
    ]
    index_files = DownloadOrchestrator._download_phase_1(
        urls=urls, output_dir=str(out), freshness_days=0, fetcher=fetcher)

    assert fetcher.calls == ["https://good.org/a.json"]
    assert len(index_files) == 1
    assert index_files[0] == out / "good.org" / "a.json"


class _FakeFetcher:
    """Records fetch calls; writes nothing (path safety is what's under test)."""

    def __init__(self):
        self.calls = []

    def fetch_to_file(self, *, url, dest_path):
        self.calls.append(url)
        return None


def test_phase1_skips_traversal_url_and_continues(tmp_path):
    """C1 fail-closed: a traversal URL is skipped, the crawl CONTINUES, and the
    good URL after it is still fetched (never handed a hostile path)."""
    fetcher = _FakeFetcher()
    out = tmp_path / "mirror"
    urls = [
        "https://attacker.com/../../../etc/passwd",  # must be refused, not fetched
        "https://good.org/a.json",                   # must still be fetched
    ]
    index_files = DownloadOrchestrator._download_phase_1(
        urls=urls, output_dir=str(out), freshness_days=0, fetcher=fetcher)

    # The hostile URL never reached the fetcher; the good one did.
    assert fetcher.calls == ["https://good.org/a.json"]
    assert all("etc/passwd" not in u for u in fetcher.calls)
    # Only the good file is tracked; the run did not raise.
    assert len(index_files) == 1
    assert index_files[0] == out / "good.org" / "a.json"
    # Nothing was written outside the mirror root.
    assert not (tmp_path / "etc" / "passwd").exists()


# --------------------------------------------------------------------------- #
# C2 -- the write sink refuses a `..` rel_path; the sanitizer collapses hostile
# segments; the real Step-30 splitter keeps a hostile resourceType confined.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("rel", [
    "../evil.json",
    "../../etc/passwd",
    "a/../../../../tmp/evil.json",
])
def test_localdir_write_refuses_escape(tmp_path, rel):
    b = LocalDirBackend(root=str(tmp_path / "split"))
    with pytest.raises(ValueError):
        b.write(rel_path=rel, data=b"{}")
    # Proof it did not land outside the root.
    assert not (tmp_path / "evil.json").exists()
    assert not (tmp_path / "tmp" / "evil.json").exists()


def test_localdir_write_normal_rel_path_ok(tmp_path):
    # Control: an ordinary nested rel_path writes under the root.
    root = tmp_path / "split"
    b = LocalDirBackend(root=str(root))
    b.write(rel_path="pay.example.org/fhir-plannet/Organization/x.json", data=b"{}")
    assert (root / "pay.example.org" / "fhir-plannet" / "Organization" / "x.json").exists()


def test_safe_path_segment_collapses_traversal():
    # A traversal payload becomes a SINGLE harmless directory name (no separators,
    # not a bare dot/dotdot), so it cannot climb out of its parent.
    seg = safe_path_segment("../../../../tmp/evil")
    assert "/" not in seg and "\\" not in seg
    assert seg not in ("", ".", "..")
    assert safe_path_segment("..") == "_"
    assert safe_path_segment("") == "_"
    assert safe_path_segment("\x00/etc") == "_etc"
    # Legit values pass through unchanged.
    assert safe_path_segment("pay.example.org") == "pay.example.org"
    assert safe_path_segment("Practitioner") == "Practitioner"


def test_split_hostile_resourcetype_stays_confined(tmp_path):
    """C2 end-to-end: a Bundle whose entry resourceType is a traversal payload is
    still split (sanitized), NOT written outside the split root, and /tmp/evil is
    never created."""
    raw = tmp_path / "raw" / "pay.example.org"
    raw.mkdir(parents=True)
    # A legit Plan-Net entry makes the Bundle classify as fhir-plannet (so the
    # split path runs); the second entry carries the traversal payload as its
    # resourceType, which _split_fhir will feed to _write_entity -> the sanitizer.
    hostile = json.dumps({
        "resourceType": "Bundle", "type": "collection",
        "entry": [
            {"resource": {"resourceType": "Organization", "id": "o1",
                          "name": "Acme"}},
            {"resource": {"resourceType": "../../../../tmp/evil", "id": "x1"}},
        ],
    }).encode("utf-8")
    (raw / "bundle.json").write_bytes(hostile)

    split = tmp_path / "split"
    SplitOrchestrator.run(
        raw_root=str(tmp_path / "raw"),
        split_backend=LocalDirBackend(root=str(split)),
        lineage_rel_path="data_lineage.csv", sample_every_n=500)

    split_res = split.resolve()
    written = [p for p in split.rglob("*.json") if p.name != "data_lineage.csv"]
    # Both entities were split (the sanitized hostile one was NOT silently dropped).
    assert len(written) == 2, "both Bundle entries should be split (one sanitized)"
    for p in written:
        rp = p.resolve()
        assert rp == split_res or split_res in rp.parents, f"{p} escaped the split root"

    # The traversal target was NOT materialized anywhere outside the split root.
    assert not (tmp_path / "tmp" / "evil").exists()
    assert not (tmp_path / "raw" / "tmp").exists()

    # Every type segment under fhir-plannet is a single, separator-free dir name;
    # the hostile type is collapsed to one harmless component (cannot climb out).
    type_dirs = [d.name for d in
                 (split / "pay.example.org" / "fhir-plannet").iterdir()]
    assert "Organization" in type_dirs
    for n in type_dirs:
        assert "/" not in n and "\\" not in n and n not in ("..", ".")
    assert any(n != "Organization" for n in type_dirs), "hostile type dir present"
