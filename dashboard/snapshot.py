"""Static snapshot: a self-contained HTML report + a headless-Chrome PDF.

    python -m dashboard.snapshot                 # -> dashboard_snapshot.html (+ .pdf)
    python -m dashboard.snapshot --out report     # -> report.html (+ report.pdf)
    python -m dashboard.snapshot --no-pdf         # HTML only

The snapshot is for sharing / the record (Artifacts can't publish from here, so we
deliver standalone HTML and print it to PDF with headless Chrome). It contains:
  * summary stats (hosts, raw objects, split entities, error counts),
  * the FULL errored-URLs table (so a payer can be chased), and
  * a BOUNDED sample of raw->split mappings (per-host, capped) as evidence.

Everything is inlined (CSS in <style>, no external fetches) so it renders offline
and prints cleanly.
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

from dashboard import data as ddata
from dashboard import render as R

SAMPLE_HOSTS = 12          # raw->split evidence: cap hosts shown
SAMPLE_RAW_PER_HOST = 3    # ...and raw objects per host
SAMPLE_SPLIT_PER_RAW = 5   # ...and split entities per raw object


def _pill_for(info, live_label="live"):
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


def _filterable_errors(errors) -> str:
    """The errored-URL table with client-side filter dropdowns (no backend).

    Each row carries data-* attributes; a tiny inline script shows/hides rows so
    the hosted static page stays interactively filterable by the columns a
    payer-chase needs (reason, HTTP status, host, contract).
    """
    cols = ["url", "reason_code", "http_status", "source_host",
            "contract_id", "detail", "timestamp"]
    if not errors:
        return '<div class=empty>No errored URLs -- clean run.</div>'

    def _opts(key):
        vals = sorted({(r.get(key) or "") for r in errors if r.get(key)})
        label = key.replace("_", " ")
        return (f'<select data-col="{key}" onchange="efilter()">'
                f'<option value="">all {R.h(label)}</option>'
                + "".join(f"<option>{R.h(v)}</option>" for v in vals) + "</select>")

    head = "".join(f"<th>{R.h(c.replace('_',' '))}</th>" for c in cols)
    body = []
    for r in errors:
        attrs = (f'data-reason_code="{R.h(r.get("reason_code",""))}" '
                 f'data-http_status="{R.h(r.get("http_status",""))}" '
                 f'data-source_host="{R.h(r.get("source_host",""))}" '
                 f'data-contract_id="{R.h(r.get("contract_id",""))}"')
        cells = []
        for c in cols:
            cls = ' class="mono"' if c == "url" else ""
            tip = ""
            if c == "reason_code":
                meaning = R.REASON_MEANINGS.get(r.get("reason_code", ""), "")
                if meaning:
                    tip = f' title="{R.h(meaning)}"'
            cells.append(f"<td{cls}{tip}>{R.h(r.get(c,''))}</td>")
        body.append(f"<tr {attrs}>" + "".join(cells) + "</tr>")
    controls = ('<div class=controls>'
                + _opts("reason_code") + _opts("http_status")
                + _opts("source_host") + _opts("contract_id")
                + '<a onclick="ereset()">reset</a>'
                + '<span class=legend id=ecount></span></div>')
    table = (f'<div class="scroll"><table id=errtbl><thead><tr>{head}</tr></thead>'
             f'<tbody>{"".join(body)}</tbody></table></div>')
    script = """
<script>
function efilter(){
  var sels=document.querySelectorAll('#errtbl ~ *, .controls select'); // noop guard
  var f={}; document.querySelectorAll('.controls select').forEach(function(s){
    if(s.value) f[s.dataset.col]=s.value; });
  var rows=document.querySelectorAll('#errtbl tbody tr'), shown=0;
  rows.forEach(function(tr){
    var ok=true; for(var k in f){ if(tr.getAttribute('data-'+k)!==f[k]){ok=false;break;} }
    tr.style.display=ok?'':'none'; if(ok) shown++;
  });
  var c=document.getElementById('ecount'); if(c) c.textContent=shown+' shown';
}
function ereset(){ document.querySelectorAll('.controls select').forEach(function(s){s.value='';}); efilter(); }
efilter();
</script>"""
    return controls + table + script


def build_html(db: ddata.DashboardData, sources: ddata.Sources) -> str:
    status = db.source_status()
    lineage_live = status["lineage"]["state"] == "live"
    generated = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    # errored URLs: always fresh + cheap.
    errors = db.errored_urls(limit=100000)
    by_reason = db._rows("SELECT reason_code, count(*) n FROM dq "
                         "GROUP BY reason_code ORDER BY n DESC")
    by_status = db._rows("SELECT http_status, count(*) n FROM dq "
                         "WHERE http_status <> '' GROUP BY http_status ORDER BY n DESC")

    # lineage-dependent numbers only when the canonical CSVs are current; while
    # pending we DON'T scan the 6.7 GB stale file -- we show the readiness pill.
    if lineage_live:
        s = db.summary()
        cards = R.cards([
            ("payers / hosts", int(s["hosts"])),
            ("raw objects", int(s["raw_objects"])),
            ("split entities", int(s["split_entities"])),
            ("errored URLs", len(errors))])
        breakdown = (
            '<div class=row2>'
            f'<div><h2>By format</h2>{R.chips(s["by_format"],"format","n")}</div>'
            f'<div><h2>By resource type (top 25)</h2>{R.chips(s["by_type"],"resource_type","n")}</div>'
            '</div>')
    else:
        pend = _pill_for(status["lineage"])
        cards = R.cards([
            ("payers / hosts", "—", pend),
            ("raw objects", "—", pend),
            ("split entities", "—", pend),
            ("errored URLs", len(errors))])
        breakdown = ""

    breakdown += (
        '<div class=row2>'
        f'<div><h2>Errors by reason {_pill_for(status["dq"])}</h2>'
        f'{R.chips(by_reason,"reason_code","n")}</div>'
        f'<div><h2>Errors by HTTP status</h2>{R.chips(by_status,"http_status","n")}</div>'
        '</div>')

    err_section = (
        f'<h2>Errored / flagged URLs ({len(errors):,}) {_pill_for(status["dq"])}</h2>'
        + R.legend()
        + _filterable_errors(errors))

    # Bounded raw->split evidence sample -- only when lineage is current.
    if lineage_live:
        hosts = db.list_hosts()[:SAMPLE_HOSTS]
        blocks = []
        for hrow in hosts:
            host = hrow["host"]
            raws = db.raw_objects(host=host)[:SAMPLE_RAW_PER_HOST]
            rblocks = []
            for rr in raws:
                splits = db.split_entities(raw_path=rr["raw_path"],
                                           limit=SAMPLE_SPLIT_PER_RAW)
                rblocks.append(
                    f'<div style="margin:8px 0 14px">'
                    f'<div class=mono style="margin-bottom:4px">{R.h(rr["raw_path"])} '
                    f'<span class=muted>({R.h(rr["classification"])}, '
                    f'{R.h(rr["split_entities"])} entities)</span></div>'
                    + R.table(splits, ["resource_type", "resource_id", "npi",
                                       "npi_valid", "split_path"],
                              mono=["split_path", "npi"], empty="(no split entities)")
                    + '</div>')
            blocks.append(f"<h3 class=mono>{R.h(host)}</h3>" + "".join(rblocks))
        sample_note = (f'<p class=sub>Bounded evidence sample: up to {SAMPLE_HOSTS} hosts '
                       f'× {SAMPLE_RAW_PER_HOST} raw objects × '
                       f'{SAMPLE_SPLIT_PER_RAW} split entities.</p>')
        sample_block = "".join(blocks)
    else:
        sample_note = ('<p class=sub>Raw&rarr;split mappings populate once the '
                       'Step&nbsp;50 merge writes this harvest&rsquo;s canonical '
                       'lineage. The errored-URL report above is current.</p>')
        sample_block = ('<div class=empty>Pending Step&nbsp;50 merge &mdash; '
                        'this section renders after the split lineage is merged.</div>')

    dq = sources.dq_report or "(no errored-URL report found)"
    topbar = (
        "<div class=topbar><div class=wrap>"
        "<div class=brand><span class=dot></span>"
        "<h1>Payer-slurp snapshot</h1></div>"
        f"<p class=sub>Generated {generated} &mdash; National Provider Directory "
        "payer FHIR harvest</p></div></div>")
    body = (
        topbar
        + "<div class=wrap>"
        + cards + breakdown
        + err_section
        + f'<h2>Raw &rarr; split mappings (sample) {_pill_for(status["lineage"])}</h2>'
        + sample_note + sample_block
        + '<p class=sub style="margin-top:24px">Sources — classification: '
        f'<span class=mono>{R.h(sources.classification)}</span>; lineage: '
        f'<span class=mono>{R.h(sources.lineage)}</span>; errors: '
        f'<span class=mono>{R.h(dq)}</span></p>'
        + "</div>")
    return R.page("Payer-slurp snapshot", body)


def _find_chrome() -> str | None:
    candidates = [
        "google-chrome", "google-chrome-stable", "chromium", "chromium-browser",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
    ]
    for c in candidates:
        if Path(c).exists() or shutil.which(c):
            return c
    return None


def html_to_pdf(html_path: Path, pdf_path: Path) -> bool:
    chrome = _find_chrome()
    if not chrome:
        print("  (headless Chrome not found -- skipping PDF; HTML is complete)",
              file=sys.stderr)
        return False
    cmd = [chrome, "--headless", "--disable-gpu", "--no-sandbox",
           f"--print-to-pdf={pdf_path}", "--no-pdf-header-footer",
           html_path.resolve().as_uri()]
    try:
        subprocess.run(cmd, check=True, capture_output=True, timeout=180)
        return pdf_path.exists()
    except Exception as e:  # noqa: BLE001
        print(f"  (PDF render failed: {e}; HTML is complete)", file=sys.stderr)
        return False


def main(argv=None):
    ap = argparse.ArgumentParser(description="Payer-slurp static snapshot")
    ap.add_argument("--out", default="dashboard_snapshot",
                    help="output basename (default: dashboard_snapshot)")
    ap.add_argument("--split-root", default=None)
    ap.add_argument("--raw-root", default=None)
    ap.add_argument("--no-pdf", action="store_true")
    args = ap.parse_args(argv)

    sources = ddata.resolve_sources(split_root=args.split_root,
                                    raw_root=args.raw_root)
    db = ddata.DashboardData(sources)
    try:
        html = build_html(db, sources)
    finally:
        db.close()

    html_path = Path(f"{args.out}.html")
    html_path.write_text(html, encoding="utf-8")
    print(f"wrote {html_path} ({html_path.stat().st_size:,} bytes)")

    if not args.no_pdf:
        pdf_path = Path(f"{args.out}.pdf")
        if html_to_pdf(html_path, pdf_path):
            print(f"wrote {pdf_path} ({pdf_path.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
