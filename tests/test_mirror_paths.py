"""Backend-agnostic raw-mirror read helpers: URL reconstruction from a rel_path
string + content iteration/skip rules over a StorageBackend (Steps 20/30)."""

import os
from unittest import mock

from mirror_paths import (
    reconstruct_url_from_rel,
    reconstruct_url_from_path,
    iter_mirror_rel_paths,
    shard_config_from_env,
    only_hosts_from_env,
    sharded_report_rel_path,
    _is_content_rel,
    _host_of,
)
from storage import LocalDirBackend


# --- reconstruct_url_from_rel: inverse of Step-10's url->path -----------------
def test_reconstruct_url_plain_path():
    assert reconstruct_url_from_rel(rel_path="pay.example.org/fhir/Practitioner") \
        == "https://pay.example.org/fhir/Practitioner"


def test_reconstruct_url_index_json_becomes_trailing_slash():
    assert reconstruct_url_from_rel(rel_path="pay.example.org/fhir/index.json") \
        == "https://pay.example.org/fhir/"


def test_reconstruct_url_host_only():
    assert reconstruct_url_from_rel(rel_path="pay.example.org/index.json") \
        == "https://pay.example.org/"


def test_reconstruct_url_empty():
    assert reconstruct_url_from_rel(rel_path="") == ""


def test_path_wrapper_matches_rel(tmp_path):
    # The legacy Path-based wrapper delegates to the rel-based core.
    fp = tmp_path / "host" / "a" / "b.json"
    assert reconstruct_url_from_path(filepath=fp, raw_root=str(tmp_path)) \
        == reconstruct_url_from_rel(rel_path="host/a/b.json") \
        == "https://host/a/b.json"


# --- _is_content_rel: skip metadata CSVs + the reserved _harvest/ dir ---------
def test_is_content_rel_skips():
    assert _is_content_rel("host/fhir/Practitioner/x.json") is True
    assert _is_content_rel("classification.csv") is False
    assert _is_content_rel("data_lineage.csv") is False
    assert _is_content_rel("_harvest/_checkpoint/host.json") is False
    assert _is_content_rel("host/_harvest/manifest.json") is False
    assert _is_content_rel("") is False


# --- iter_mirror_rel_paths: content-only walk over a backend ------------------
def test_iter_mirror_rel_paths_filters_and_orders(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    for rel in [
        "host/fhir/Practitioner/2.json",
        "host/fhir/Practitioner/1.json",
        "classification.csv",             # metadata -> skipped
        "data_lineage.csv",               # metadata -> skipped
        "_harvest/_checkpoint/host.json",  # reserved -> skipped
    ]:
        b.write(rel_path=rel, data=b"{}")
    got = list(iter_mirror_rel_paths(backend=b))
    assert got == [
        "host/fhir/Practitioner/1.json",
        "host/fhir/Practitioner/2.json",
    ]


# --- shard_config_from_env: parse SHARD_COUNT + AWS_BATCH_JOB_ARRAY_INDEX -----
def _env(**kv):
    """Context manager: set exactly the given env vars, clearing the two shard
    keys first so ambient values never leak into a case."""
    base = {"SHARD_COUNT": None, "AWS_BATCH_JOB_ARRAY_INDEX": None}
    base.update(kv)
    clear = [k for k, v in base.items() if v is None]
    setvals = {k: v for k, v in base.items() if v is not None}
    cm = mock.patch.dict(os.environ, setvals, clear=False)

    class _CM:
        def __enter__(self):
            self._saved = {k: os.environ.get(k) for k in clear}
            for k in clear:
                os.environ.pop(k, None)
            cm.start()
            return self

        def __exit__(self, *a):
            cm.stop()
            for k, v in self._saved.items():
                if v is not None:
                    os.environ[k] = v
    return _CM()


def test_shard_config_unset_returns_none():
    with _env():
        assert shard_config_from_env() == (None, None)


def test_shard_config_count_without_index_returns_none():
    with _env(SHARD_COUNT="4"):
        assert shard_config_from_env() == (None, None)


def test_shard_config_valid():
    with _env(SHARD_COUNT="8", AWS_BATCH_JOB_ARRAY_INDEX="3"):
        assert shard_config_from_env() == (8, 3)


def test_shard_config_index_zero_valid():
    with _env(SHARD_COUNT="8", AWS_BATCH_JOB_ARRAY_INDEX="0"):
        assert shard_config_from_env() == (8, 0)


def test_shard_config_count_one_falls_back():
    # An array of size 1 is not a shard split -> unsharded.
    with _env(SHARD_COUNT="1", AWS_BATCH_JOB_ARRAY_INDEX="0"):
        assert shard_config_from_env() == (None, None)


def test_shard_config_index_out_of_range_falls_back():
    with _env(SHARD_COUNT="4", AWS_BATCH_JOB_ARRAY_INDEX="4"):
        assert shard_config_from_env() == (None, None)


def test_shard_config_non_integer_falls_back():
    with _env(SHARD_COUNT="abc", AWS_BATCH_JOB_ARRAY_INDEX="0"):
        assert shard_config_from_env() == (None, None)


# --- iter_mirror_rel_paths host-sharding: disjoint + total coverage -----------
def test_host_of():
    assert _host_of("a.example.org/fhir/x.json") == "a.example.org"
    assert _host_of("") == ""


def test_shards_are_host_disjoint_and_cover_everything(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    hosts = [f"h{i}.example.org" for i in range(10)]
    all_rels = []
    for h in hosts:
        for n in range(3):
            rel = f"{h}/fhir/Practitioner/{n}.json"
            b.write(rel_path=rel, data=b"{}")
            all_rels.append(rel)

    K = 4
    seen = []
    per_shard_hosts = []
    for idx in range(K):
        shard = list(iter_mirror_rel_paths(backend=b, shard_count=K, shard_index=idx))
        seen.extend(shard)
        per_shard_hosts.append({_host_of(r) for r in shard})

    # Union across shards == every content file, with no duplication.
    assert sorted(seen) == sorted(all_rels)
    assert len(seen) == len(all_rels)
    # Each host is owned by exactly one shard (host-disjoint => write-safe).
    for i in range(K):
        for j in range(i + 1, K):
            assert per_shard_hosts[i].isdisjoint(per_shard_hosts[j])


def test_unsharded_iter_returns_all(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    for h in ("a.org", "b.org"):
        b.write(rel_path=f"{h}/fhir/x.json", data=b"{}")
    # shard_count=None => no filtering.
    assert len(list(iter_mirror_rel_paths(backend=b))) == 2


# --- sharded_report_rel_path -------------------------------------------------
def test_sharded_report_rel_path():
    assert sharded_report_rel_path(report_rel_path="classification.csv", shard_index=3) \
        == "_shards/classification.3.csv"
    assert sharded_report_rel_path(report_rel_path="data_lineage.csv", shard_index=0) \
        == "_shards/data_lineage.0.csv"


# --- only_hosts_from_env + ONLY_HOSTS restriction ----------------------------
def _only_env(val):
    """Set/clear ONLY_HOSTS in isolation."""
    if val is None:
        return mock.patch.dict(os.environ, {}, clear=False)
    return mock.patch.dict(os.environ, {"ONLY_HOSTS": val}, clear=False)


def test_only_hosts_from_env_unset():
    saved = os.environ.pop("ONLY_HOSTS", None)
    try:
        assert only_hosts_from_env() is None
    finally:
        if saved is not None:
            os.environ["ONLY_HOSTS"] = saved


def test_only_hosts_from_env_parses_and_trims():
    with mock.patch.dict(os.environ, {"ONLY_HOSTS": " a.org , b.org ,"}, clear=False):
        assert only_hosts_from_env() == frozenset({"a.org", "b.org"})


def test_only_hosts_from_env_empty_is_none():
    with mock.patch.dict(os.environ, {"ONLY_HOSTS": " , "}, clear=False):
        assert only_hosts_from_env() is None


def test_iter_only_hosts_restricts(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    for h in ("a.org", "b.org", "c.org"):
        b.write(rel_path=f"{h}/fhir/Practitioner/0.json", data=b"{}")
    keep = frozenset({"a.org", "c.org"})
    rels = list(iter_mirror_rel_paths(backend=b, only_hosts=keep))
    assert {_host_of(r) for r in rels} == keep


def test_iter_only_hosts_one_host_per_shard(tmp_path):
    """only_hosts filters BEFORE sharding, so SHARD_COUNT == len(hosts) puts one
    host per child -- the mega-host re-run layout."""
    b = LocalDirBackend(root=str(tmp_path))
    hosts = ("big1.org", "big2.org", "small.org")
    for h in hosts:
        for n in range(2):
            b.write(rel_path=f"{h}/fhir/Practitioner/{n}.json", data=b"{}")
    keep = frozenset({"big1.org", "big2.org"})
    per_child = []
    for idx in range(2):
        shard = list(iter_mirror_rel_paths(
            backend=b, shard_count=2, shard_index=idx, only_hosts=keep))
        per_child.append({_host_of(r) for r in shard})
    # Each child owns exactly one of the two kept hosts; small.org excluded.
    assert per_child[0] | per_child[1] == keep
    assert per_child[0].isdisjoint(per_child[1])
    assert all(len(s) == 1 for s in per_child)
