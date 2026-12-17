#!/usr/bin/env python3
"""
Side step (prototype): .well-known service-discovery probe.

For each payer base URL in the seed CSV, issue ONE GET per candidate
.well-known path (no pagination, no resource crawl) and record what the payer
advertises about its API surface — auth endpoints, capabilities, and any
Da Vinci / SMART endpoint names.

This is the payer-LEVEL discovery layer (which Da Vinci workflows a payer offers
at all), distinct from the Plan-Net `Endpoint` RESOURCE the main harvest captures
(per-org/service technical contacts). See the model-map PDF.

Design notes
------------
- Path-agnostic: the exact Da Vinci HRex ".well-known" filename is not pinned, so
  we probe the DOCUMENTED discovery paths and log whatever returns 200 JSON. What
  a payer actually serves surfaces in the output; nothing is assumed.
- Endpoint-type version suffixes (e.g. "#1.0", "#1.1") are stripped when recording
  endpoint types — per current scope we don't distinguish versions.
- Polite + robust: short timeout, small inter-host delay, every host wrapped so one
  failure never aborts the run. Read-only GETs. No PII (discovery metadata only).
- stdlib only, so it can run alongside the main harvest without touching its venv.

Usage:
    python3 probe_wellknown.py payer_url_list.csv wellknown_probe_out [--limit N] [--delay 0.5]
Outputs (in the out dir):
    wellknown_results.csv    one row per (base, candidate path) probe
    wellknown_hits.json      full JSON bodies of the 200-JSON hits (pretty)
    wellknown_summary.txt     human-readable rollup
"""
from __future__ import annotations
import csv, json, sys, time, os, re, ssl
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

# --- reuse the harvester's exact base-derivation so bases match the main run ---
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    from step_10_download import FhirTarget
    def base_of(cell: str) -> str:
        urls = cell.split()                 # a cell may hold space-separated URLs
        return FhirTarget.derive(urls=urls).base_url.rstrip("/")
    _DERIVE = "FhirTarget.derive"
except Exception as e:                      # fallback: minimal, dependency-free
    _PN = {"insuranceplan","location","organization","organizationaffiliation",
           "practitioner","practitionerrole","healthcareservice","endpoint","metadata"}
    def base_of(cell: str) -> str:
        url = cell.split()[0]               # first URL of the cell
        p = urlsplit(url.strip())
        segs = [s for s in p.path.split("/") if s]
        if segs and segs[-1].lower() in _PN:
            segs = segs[:-1]
        return urlunsplit((p.scheme, p.netloc, "/" + "/".join(segs), "", "")).rstrip("/")
    _DERIVE = f"fallback ({e.__class__.__name__})"

# Candidate discovery paths, probed relative to BOTH the FHIR base and the origin
# root (RFC 8615 puts .well-known at the origin; FHIR SMART also allows it at the
# FHIR base). All are real, documented discovery surfaces.
CANDIDATE_PATHS = [
    ".well-known/smart-configuration",   # SMART on FHIR (auth + capabilities)
    ".well-known/udap",                  # UDAP discovery (some Da Vinci payers)
]

VERSION_SUFFIX = re.compile(r"#\d+(?:\.\d+)*$")   # strip "#1.0" / "#1.1" etc.

def strip_version(s: str) -> str:
    return VERSION_SUFFIX.sub("", s).strip()

# Keys in a discovery doc that name endpoints / capabilities worth recording.
ENDPOINT_KEYS = [
    "authorization_endpoint", "token_endpoint", "registration_endpoint",
    "introspection_endpoint", "management_endpoint", "revocation_endpoint",
    "userinfo_endpoint", "jwks_uri", "capabilities", "scopes_supported",
    "grant_types_supported", "code_challenge_methods_supported",
    # UDAP / Da Vinci flavoured
    "udap_versions_supported", "udap_certifications_supported",
]

def origin_of(base: str) -> str:
    p = urlsplit(base)
    return urlunsplit((p.scheme, p.netloc, "", "", ""))

def fetch(url: str, timeout: float = 12.0):
    """GET url -> (status, ctype, body_text or None, err). Never raises."""
    ctx = ssl.create_default_context()
    req = Request(url, method="GET", headers={
        "Accept": "application/json, application/fhir+json, */*",
        "User-Agent": "npd-slurp-wellknown-probe/0.1 (+CMS provider directory)",
    })
    try:
        with urlopen(req, timeout=timeout, context=ctx) as r:
            ctype = r.headers.get("Content-Type", "")
            body = r.read(1_000_000).decode("utf-8", "replace")  # 1 MB cap; these are tiny
            return r.status, ctype, body, ""
    except HTTPError as e:
        return e.code, e.headers.get("Content-Type", "") if e.headers else "", None, f"HTTP {e.code}"
    except (URLError, TimeoutError) as e:
        return None, "", None, f"{e.__class__.__name__}: {getattr(e,'reason',e)}"
    except Exception as e:
        return None, "", None, f"{e.__class__.__name__}: {e}"

# A real discovery doc must carry at least one of these. Guards against catch-all
# portals that return the SAME index/provider-list JSON for ANY path (they ignore
# the .well-known suffix) -> those are NOT discovery docs.
DISCOVERY_MARKERS = {
    "authorization_endpoint", "token_endpoint", "issuer", "jwks_uri",
    "capabilities", "udap_versions_supported", "registration_endpoint",
}

def summarize_json(body: str):
    """Return (parsed_ok, endpoint_names[], raw_obj) from a discovery body."""
    try:
        obj = json.loads(body)
    except Exception:
        return False, [], None
    names = []
    if isinstance(obj, dict):
        for k in ENDPOINT_KEYS:
            if k in obj:
                v = obj[k]
                if isinstance(v, list):
                    names.append(f"{k}=[{len(v)}]")
                else:
                    names.append(strip_version(k))
        # any *_endpoint key we didn't enumerate above
        for k in obj:
            if k.endswith("_endpoint") and k not in ENDPOINT_KEYS:
                names.append(strip_version(k))
    return True, sorted(set(names)), obj

def main():
    args = sys.argv[1:]
    csv_path = args[0] if args else "payer_url_list.csv"
    out_dir  = args[1] if len(args) > 1 else "wellknown_probe_out"
    limit = None
    delay = 0.5
    for i, a in enumerate(args):
        if a == "--limit" and i + 1 < len(args): limit = int(args[i+1])
        if a == "--delay" and i + 1 < len(args): delay = float(args[i+1])
    os.makedirs(out_dir, exist_ok=True)

    # unique bases (skip blank URL rows), preserve first-seen contract id for labeling
    bases = {}
    with open(csv_path, newline="") as f:
        for row in csv.DictReader(f):
            url = (row.get("URL") or "").strip()
            if not url:
                continue
            try:
                b = base_of(url)
            except Exception:
                b = url.rstrip("/")
            bases.setdefault(b, row.get("Contract ID", ""))
    ordered = list(bases.items())
    if limit:
        ordered = ordered[:limit]

    print(f"[probe] base-derivation = {_DERIVE}")
    print(f"[probe] {len(bases)} unique bases from {csv_path}; probing {len(ordered)}"
          f" (delay {delay}s, {len(CANDIDATE_PATHS)} paths x [base,origin])")

    rows, hits = [], {}
    for n, (base, cid) in enumerate(ordered, 1):
        roots = [("base", base)]
        og = origin_of(base)
        if og.rstrip("/") != base.rstrip("/"):
            roots.append(("origin", og))
        host_hit = 0
        for root_kind, root in roots:
            for path in CANDIDATE_PATHS:
                url = root.rstrip("/") + "/" + path
                status, ctype, body, err = fetch(url)
                is_json = bool(body) and ("json" in ctype.lower() or (body or "").lstrip()[:1] in "{[")
                parsed, names, obj = (False, [], None)
                if is_json:
                    parsed, names, obj = summarize_json(body)
                is_discovery = bool(parsed and isinstance(obj, dict)
                                    and (DISCOVERY_MARKERS & set(obj.keys())))
                if is_discovery:
                    host_hit += 1
                    hits[url] = obj
                rows.append({
                    "contract_id": cid, "base": base, "root_kind": root_kind,
                    "probe_url": url, "status": status if status is not None else "ERR",
                    "content_type": ctype, "json": "yes" if parsed else "no",
                    "discovery": "yes" if is_discovery else "no",
                    "endpoint_names": ";".join(names), "error": err,
                })
                time.sleep(delay)
        mark = f"{host_hit} hit(s)" if host_hit else "no discovery doc"
        print(f"  [{n}/{len(ordered)}] {base}  -> {mark}")

    # --- write outputs ---
    csv_out = os.path.join(out_dir, "wellknown_results.csv")
    with open(csv_out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()) if rows else
                           ["contract_id","base","root_kind","probe_url","status",
                            "content_type","json","discovery","endpoint_names","error"])
        w.writeheader(); w.writerows(rows)
    with open(os.path.join(out_dir, "wellknown_hits.json"), "w") as f:
        json.dump(hits, f, indent=2, sort_keys=True)

    # --- rollup ---
    n_bases = len(ordered)
    n_hit_bases = len({r["base"] for r in rows if r["discovery"] == "yes"})
    from collections import Counter
    name_ct = Counter()
    for r in rows:
        if r["discovery"] != "yes":
            continue
        for nm in r["endpoint_names"].split(";"):
            if nm: name_ct[nm] += 1
    lines = [
        "== .well-known probe summary ==",
        f"bases probed:            {n_bases}",
        f"bases with a discovery:  {n_hit_bases}",
        f"total probes:            {len(rows)}",
        f"200-JSON responses:      {sum(1 for r in rows if r['json']=='yes')}",
        f"real discovery docs:     {sum(1 for r in rows if r['discovery']=='yes')}",
        "",
        "discovery endpoint/capability keys seen (count of discovery docs):",
    ]
    for nm, c in name_ct.most_common():
        lines.append(f"  {c:4d}  {nm}")
    summ = "\n".join(lines)
    with open(os.path.join(out_dir, "wellknown_summary.txt"), "w") as f:
        f.write(summ + "\n")
    print("\n" + summ)
    print(f"\n[probe] wrote {csv_out}")

if __name__ == "__main__":
    main()
