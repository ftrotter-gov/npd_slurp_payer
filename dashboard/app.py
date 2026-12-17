"""Local interactive dashboard: browse payer -> raw -> split and the errored URLs.

    python -m dashboard.app            # serves http://127.0.0.1:8765
    DASHBOARD_PORT=9000 python -m dashboard.app
    SPLIT_BACKEND=s3 SPLIT_S3_BUCKET=... RAW_BACKEND=s3 RAW_S3_BUCKET=... \
        python -m dashboard.app        # live over the S3 corpus

Stdlib only (http.server) -- no web framework, keeping the CC0 footprint small.
The page is a single HTML shell that calls a small JSON API; every query streams
through DuckDB (dashboard.data) so it works over the full corpus, not a snapshot.
Binds to loopback only; read-only (no mutating endpoints).
"""

from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from dashboard import data as ddata
from dashboard import render as R

_SOURCES = None  # resolved once at startup


def _db() -> ddata.DashboardData:
    return ddata.DashboardData(_SOURCES)


# --------------------------------------------------------------------------- #
# The single-page shell. Drill-down + filtering happen client-side against the
# JSON API; server renders tables as HTML fragments (keeps the client tiny).
# --------------------------------------------------------------------------- #
SHELL = """
<div class=topbar><div class=wrap>
  <div class=brand><span class=dot></span><h1>Payer-slurp dashboard</h1></div>
  <p class=sub id=srcline>National Provider Directory &mdash; payer FHIR harvest, classification &amp; data quality</p>
</div></div>
<div class=wrap>

<div id=summary><div class=empty>loading summary&hellip;</div></div>

<div class=row2>
  <div>
    <h2>Payers / hosts <span id=p_hosts></span></h2>
    <div class=controls>
      <input id=hostsearch placeholder="filter host..." oninput="loadHosts()" size=24>
    </div>
    <div id=hosts></div>
  </div>
  <div>
    <h2 id=rawtitle>Raw objects <span id=p_raw></span></h2>
    <div id=raw><div class=empty>Pick a host on the left.</div></div>
    <h2 id=splittitle>Split entities <span id=p_split></span></h2>
    <div id=split><div class=empty>Pick a raw object above.</div></div>
  </div>
</div>

<h2>Errored / flagged URLs <span id=p_errors></span> <span class=muted id=errcount></span></h2>
<div class=controls>
  <select id=f_reason onchange=loadErrors()></select>
  <select id=f_status onchange=loadErrors()></select>
  <select id=f_host onchange=loadErrors()></select>
  <select id=f_contract onchange=loadErrors()></select>
  <a onclick="resetErrFilters()">reset</a>
  <span class=legend>filter by reason &middot; HTTP status &middot; host &middot; contract to chase a payer</span>
</div>
__LEGEND__
<div id=errors></div>
</div>

<script>
async function j(u){
  // tolerant JSON: never let an empty/non-JSON body reject and blank the page.
  try { const r = await fetch(u); const t = await r.text();
        return t ? JSON.parse(t) : null; } catch(e){ return null; }
}
async function frag(u){
  try { const r = await fetch(u); return await r.text(); }
  catch(e){ return '<div class="warn">error: '+e+'</div>'; }
}
function setpill(id, html){ const el=document.getElementById(id); if(el) el.innerHTML=html||''; }

// Each panel loads INDEPENDENTLY so a slow/stale endpoint can't blank the rest.
// The errored-URL report is small + fresh, so it renders first and immediately;
// the summary/hosts panels scan the large lineage CSV and may lag or, until the
// Step-50 merge lands this harvest's canonical CSVs, reflect the previous run.
async function boot(){
  // 0) Cheap readiness HEADs -> paint pills immediately so state is honest.
  loadStatus();
  // 1) Fresh + fast: filters + errored-URL table.
  const fac = await j('/api/facets');
  if (fac){
    fill('f_reason', fac.reason_code, 'reason_code');
    fill('f_status', fac.http_status, 'http_status');
    fill('f_host',   fac.source_host, 'host');
    fill('f_contract', fac.contract_id, 'contract_id');
  }
  loadErrors();
  // 2) Heavier / possibly-stale: summary + hosts, in the background.
  loadSummary();
  loadHosts();
}
async function loadStatus(){
  const st = await j('/api/status');
  if (!st) return;
  setpill('p_errors', st.dq);
  setpill('p_hosts',  st.lineage);
  setpill('p_raw',    st.classification);
  setpill('p_split',  st.lineage);
}
async function loadSummary(){
  const s = await j('/api/summary');
  if (!s){ document.getElementById('summary').innerHTML =
      '<div class=empty>summary unavailable (large lineage scan timed out or creds expired)</div>';
    return; }
  document.getElementById('summary').innerHTML = s.cards + s.breakdown;
}
function fill(id, vals, label){
  const el = document.getElementById(id);
  el.innerHTML = '<option value="">all '+label+'</option>' +
    vals.map(v=>'<option>'+v+'</option>').join('');
}
async function loadHosts(){
  const q = encodeURIComponent(document.getElementById('hostsearch').value||'');
  document.getElementById('hosts').innerHTML = await frag('/api/hosts?search='+q);
  wire('#hosts a', (a)=>selectHost(a.dataset.href));
}
async function selectHost(host){
  document.getElementById('rawtitle').textContent = 'Raw objects \\u2014 '+host;
  document.getElementById('raw').innerHTML = await frag('/api/raw?host='+encodeURIComponent(host));
  document.getElementById('split').innerHTML = '<div class=empty>Pick a raw object above.</div>';
  wire('#raw a', (a)=>selectRaw(a.dataset.href));
}
async function selectRaw(raw_path){
  document.getElementById('splittitle').textContent = 'Split entities \\u2014 '+raw_path;
  document.getElementById('split').innerHTML = await frag('/api/split?raw_path='+encodeURIComponent(raw_path));
}
async function loadErrors(){
  const p = new URLSearchParams({
    reason_code: v('f_reason'), http_status: v('f_status'),
    host: v('f_host'), contract_id: v('f_contract')});
  const html = await frag('/api/errors?'+p.toString());
  document.getElementById('errors').innerHTML = html;
}
function resetErrFilters(){
  ['f_reason','f_status','f_host','f_contract'].forEach(id=>document.getElementById(id).value='');
  loadErrors();
}
function v(id){ return document.getElementById(id).value; }
function wire(sel, fn){ document.querySelectorAll(sel).forEach(a=>a.onclick=()=>fn(a)); }
boot();
</script>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # quiet
        pass

    def _send(self, body: str, ctype="text/html; charset=utf-8", code=200):
        b = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def _json(self, obj):
        self._send(json.dumps(obj), ctype="application/json")

    def do_GET(self):  # noqa: N802
        u = urlparse(self.path)
        q = {k: (v[0] if v else "") for k, v in parse_qs(u.query).items()}
        try:
            if u.path == "/":
                shell = SHELL.replace("__LEGEND__", R.legend())
                return self._send(R.page("Payer-slurp dashboard", shell))
            if u.path == "/api/summary":
                return self._json(self._summary())
            if u.path == "/api/status":
                return self._json(self._status())
            if u.path == "/api/facets":
                db = _db()
                try:
                    return self._json(db.error_facets())
                finally:
                    db.close()
            if u.path == "/api/hosts":
                return self._send(self._hosts(q.get("search", "")))
            if u.path == "/api/raw":
                return self._send(self._raw(q.get("host", "")))
            if u.path == "/api/split":
                return self._send(self._split(q.get("raw_path", "")))
            if u.path == "/api/errors":
                return self._send(self._errors(q))
            return self._send("<h1>404</h1>", code=404)
        except Exception as e:  # surface query errors to the page, don't 500 silently
            return self._send(f'<div class="warn">error: {R.h(e)}</div>', code=200)

    # -- fragment builders -------------------------------------------------- #
    def _summary(self):
        db = _db()
        try:
            s = db.summary()
        finally:
            db.close()
        cards = R.cards([
            ("payers / hosts", int(s["hosts"])),
            ("raw objects", int(s["raw_objects"])),
            ("split entities", int(s["split_entities"])),
            ("errored URLs", int(s["errors"]))])
        breakdown = (
            '<div class=row2 style="margin-top:6px">'
            f'<div><h2>By format</h2>{R.chips(s["by_format"],"format","n")}</div>'
            f'<div><h2>Errors by reason</h2>{R.chips(s["by_reason"],"reason_code","n")}</div>'
            f'<div><h2>Errors by HTTP status</h2>{R.chips(s["by_status"],"http_status","n")}</div>'
            '</div>')
        src = self._srcline()
        return {"cards": cards, "breakdown": breakdown, "srcline": src}

    def _status(self):
        db = _db()
        try:
            st = db.source_status()
        finally:
            db.close()

        def pill_for(info, live_label="live"):
            state = info["state"]
            lm = info.get("last_modified")
            if state == "live":
                return R.pill(live_label + (f" · updated {lm}" if lm else ""), "live")
            if state == "pending":
                txt = "pending · renders after Step 50 merge"
                if lm:
                    txt += f" (showing prior run {lm})"
                return R.pill(txt, "pending")
            return R.pill("not available yet", "err")

        return {
            "dq": pill_for(st["dq"], "live"),
            "classification": pill_for(st["classification"]),
            "lineage": pill_for(st["lineage"]),
        }

    def _srcline(self):
        s = _SOURCES
        dq = s.dq_report or "(no errored-URL report found)"
        return f"classification: {s.classification}   |   lineage: {s.lineage}   |   errors: {dq}"

    def _hosts(self, search):
        db = _db()
        try:
            rows = db.list_hosts(search=search)
        finally:
            db.close()
        return R.table(
            rows, ["host", "raw_objects", "split_entities", "errors", "entries"],
            mono=["host"], links={"host": lambda r: r["host"]},
            empty="No hosts match.")

    def _raw(self, host):
        if not host:
            return '<div class=empty>Pick a host on the left.</div>'
        db = _db()
        try:
            rows = db.raw_objects(host=host)
        finally:
            db.close()
        return R.table(
            rows, ["raw_path", "classification", "resource_type",
                   "num_entries", "num_bytes", "split_entities"],
            mono=["raw_path"], links={"raw_path": lambda r: r["raw_path"]},
            empty="No raw objects for this host.")

    def _split(self, raw_path):
        if not raw_path:
            return '<div class=empty>Pick a raw object above.</div>'
        db = _db()
        try:
            rows = db.split_entities(raw_path=raw_path)
        finally:
            db.close()
        return R.table(
            rows, ["resource_type", "resource_id", "npi", "npi_valid",
                   "format", "split_path"],
            mono=["split_path", "npi"], empty="No split entities.")

    def _errors(self, q):
        db = _db()
        try:
            rows = db.errored_urls(
                host=q.get("host", ""), reason_code=q.get("reason_code", ""),
                http_status=q.get("http_status", ""),
                contract_id=q.get("contract_id", ""))
        finally:
            db.close()
        return R.table(
            rows, ["url", "reason_code", "http_status", "source_host",
                   "contract_id", "detail", "timestamp"],
            mono=["url"],
            titles={"reason_code":
                    lambda r: R.REASON_MEANINGS.get(r.get("reason_code", ""), "")},
            empty="No errored URLs match (clean run or filtered out).")


def main():
    global _SOURCES
    _SOURCES = ddata.resolve_sources()
    port = int(os.getenv("DASHBOARD_PORT", "8765"))
    httpd = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"Payer-slurp dashboard -> http://127.0.0.1:{port}")
    print(f"  classification: {_SOURCES.classification}")
    print(f"  lineage:        {_SOURCES.lineage}")
    print(f"  errored URLs:   {_SOURCES.dq_report or '(none found)'}")
    print("  Ctrl-C to stop.")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nbye.")


if __name__ == "__main__":
    main()
