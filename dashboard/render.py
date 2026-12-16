"""Tiny HTML rendering helpers shared by the live app and the static snapshot.

Self-contained: no template engine, no external CSS/JS fetches (the snapshot must
render offline and print to PDF via headless Chrome).
"""

from __future__ import annotations

from html import escape
from typing import List, Dict, Any, Sequence

# One stylesheet, inlined everywhere. Neutral, print-friendly, theme-light.
CSS = """
:root {
  --fg:#0f172a; --muted:#64748b; --faint:#94a3b8; --line:#e5e9f0;
  --accent:#1d4ed8; --accent-soft:#eff4ff; --bg:#f4f6fb; --card:#ffffff;
  --warn:#b42318; --shadow:0 1px 2px rgba(15,23,42,.06),0 1px 3px rgba(15,23,42,.05);
  --ok:#0f766e; --ok-bg:#ecfdf5; --ok-line:#a7f3d0;
  --pend:#b45309; --pend-bg:#fffbeb; --pend-line:#fde68a;
  --stale:#475569; --stale-bg:#f1f5f9; --stale-line:#cbd5e1;
  --err:#b42318; --err-bg:#fef2f2; --err-line:#fecaca;
}
* { box-sizing:border-box; }
html { -webkit-text-size-adjust:100%; }
body { margin:0; font:14px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",
       Roboto,Helvetica,Arial,sans-serif; color:var(--fg); background:var(--bg);
       -webkit-font-smoothing:antialiased; }
.topbar { background:linear-gradient(180deg,#0b2a6b,#123a8f); color:#fff;
          padding:18px 0 20px; box-shadow:var(--shadow); }
.topbar .wrap { padding-top:0; padding-bottom:0; }
.brand { display:flex; align-items:center; gap:10px; }
.brand .dot { width:10px; height:10px; border-radius:50%;
              background:#5eead4; box-shadow:0 0 0 4px rgba(94,234,212,.25); }
.topbar h1 { color:#fff; }
.topbar .sub { color:#c7d2fe; margin:2px 0 0; }
h1 { font-size:21px; margin:0; letter-spacing:-.01em; font-weight:650; }
h2 { font-size:14px; margin:24px 0 10px; color:var(--fg); font-weight:650;
     display:flex; align-items:center; gap:8px; letter-spacing:-.01em; }
h3 { font-size:13px; margin:16px 0 6px; }
.sub { color:var(--muted); font-size:12.5px; margin:0 0 16px; }
.wrap { max-width:1240px; margin:0 auto; padding:22px; }
.cards { display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr));
         gap:12px; margin:6px 0 4px; }
.card { background:var(--card); border:1px solid var(--line); border-radius:12px;
        padding:14px 16px; box-shadow:var(--shadow); position:relative;
        overflow:hidden; }
.card:before { content:""; position:absolute; left:0; top:0; bottom:0; width:3px;
               background:var(--accent); opacity:.85; }
.card .n { font-size:26px; font-weight:680; letter-spacing:-.02em;
           font-variant-numeric:tabular-nums; }
.card .l { color:var(--muted); font-size:11.5px; text-transform:uppercase;
           letter-spacing:.05em; margin-top:2px; }
.card .cardnote { margin-top:8px; }
.card .n:empty:before { content:"\\2014"; color:var(--faint); }
table { border-collapse:separate; border-spacing:0; width:100%;
        background:var(--card); border:1px solid var(--line); border-radius:10px;
        overflow:hidden; font-size:13px; box-shadow:var(--shadow); }
th,td { text-align:left; padding:8px 11px; border-bottom:1px solid var(--line);
        vertical-align:top; }
th { background:#f7f9fc; font-weight:620; color:#334155; position:sticky; top:0;
     z-index:1; font-size:11.5px; text-transform:uppercase; letter-spacing:.03em; }
tbody tr:nth-child(even) td { background:#fcfdff; }
tr:last-child td { border-bottom:none; }
tbody tr:hover td { background:var(--accent-soft); }
.mono { font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; }
.muted { color:var(--muted); }
.warn { color:var(--warn); font-weight:600; background:var(--err-bg);
        border:1px solid var(--err-line); border-radius:8px; padding:8px 11px; }
.chip { display:inline-flex; align-items:center; gap:5px; background:var(--accent-soft);
        color:#1e3a8a; border:1px solid #dbe6ff; border-radius:999px;
        padding:2px 10px; font-size:12px; margin:2px 4px 2px 0; }
.chip b { font-variant-numeric:tabular-nums; }
a { color:var(--accent); text-decoration:none; cursor:pointer; }
a:hover { text-decoration:underline; }
.scroll { max-height:none; overflow-x:auto; border-radius:10px; }
.row2 { display:flex; gap:22px; flex-wrap:wrap; align-items:flex-start; }
.row2 > div { flex:1 1 320px; min-width:320px; }
input,select { font:13px inherit; padding:7px 10px; border:1px solid var(--line);
               border-radius:8px; background:#fff; color:var(--fg);
               box-shadow:var(--shadow); }
input:focus,select:focus { outline:2px solid var(--accent-soft);
                           border-color:var(--accent); }
.controls { display:flex; gap:8px; flex-wrap:wrap; margin:8px 0 12px;
            align-items:center; }
.empty { color:var(--muted); font-style:italic; padding:14px 12px;
         background:var(--card); border:1px dashed var(--line); border-radius:10px; }
/* readiness pills */
.pill { display:inline-flex; align-items:center; gap:5px; font-size:11px;
        font-weight:600; padding:2px 9px; border-radius:999px; line-height:1.5;
        border:1px solid transparent; letter-spacing:.01em;
        text-transform:none; vertical-align:middle; }
.pill:before { content:""; width:6px; height:6px; border-radius:50%;
               background:currentColor; opacity:.85; }
.pill--live   { color:var(--ok);    background:var(--ok-bg);    border-color:var(--ok-line); }
.pill--pending{ color:var(--pend);  background:var(--pend-bg);  border-color:var(--pend-line); }
.pill--pending:before { animation:pulse 1.4s ease-in-out infinite; }
.pill--stale  { color:var(--stale); background:var(--stale-bg); border-color:var(--stale-line); }
.pill--err    { color:var(--err);   background:var(--err-bg);   border-color:var(--err-line); }
@keyframes pulse { 0%,100%{opacity:.35} 50%{opacity:1} }
.legend { color:var(--faint); font-size:11.5px; margin-left:auto; }
/* reason-code legend (collapsible; shared by app + snapshot) */
.legendbox { margin:4px 0 14px; background:var(--card); border:1px solid var(--line);
             border-radius:12px; box-shadow:var(--shadow); overflow:hidden; }
.legendbox > summary { cursor:pointer; padding:11px 14px; font-weight:620;
             font-size:12.5px; color:var(--accent); list-style:none; user-select:none; }
.legendbox > summary::-webkit-details-marker { display:none; }
.legendbox > summary:before { content:"\\25B8"; margin-right:8px; color:var(--faint);
             display:inline-block; transition:transform .15s; }
.legendbox[open] > summary:before { transform:rotate(90deg); }
.legendwrap { padding:0 14px 14px; }
.lgroup { margin-top:10px; }
.lgh { font-size:11px; text-transform:uppercase; letter-spacing:.04em;
       color:var(--muted); font-weight:650; margin:10px 0 4px; }
.legend-tbl { box-shadow:none; }
.legend-tbl td { padding:6px 10px; font-size:12.5px; vertical-align:top; }
.legend-tbl td:first-child { white-space:nowrap; width:1%; color:#1e3a8a;
       font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:12px; }
.tag-ok { display:inline-block; margin-left:6px; font-size:10px; font-weight:700;
          color:var(--ok); background:var(--ok-bg); border:1px solid var(--ok-line);
          border-radius:999px; padding:0 6px; text-transform:uppercase;
          letter-spacing:.03em; vertical-align:middle; }
td[title] { cursor:help; }
@media print { .topbar{background:#0b2a6b !important;-webkit-print-color-adjust:exact;
               print-color-adjust:exact;} .card,.pill,th{-webkit-print-color-adjust:exact;
               print-color-adjust:exact;} }
"""


# --------------------------------------------------------------------------- #
# Errored-URL reason-code legend. Single source of truth for both the live app
# and the static snapshot -- mirrors the codes emitted in step_10_download.py.
# Grouped by the harvest STAGE that raises each code so a reader can see where in
# the pipeline a URL fell out. Codes in BENIGN_CODES are flagged for the record
# but are NOT a payer problem (auto-recovered, or a correctly-classified
# non-directory) -- surfaced so a chase list isn't padded with false positives.
# --------------------------------------------------------------------------- #
REASON_LEGEND = [
    ("Metadata probe — before any provider record is fetched", [
        ("metadata-unreachable",
         "The /metadata probe couldn't be fetched at all — connection failure, "
         "redirect loop, or transient retries exhausted. No answer."),
        ("metadata-4xx",
         "/metadata returned 400/404 and the bare-base fallback didn't recover "
         "it — no capability document served there."),
        ("metadata-non-json",
         "/metadata answered but the body wasn't parseable JSON (includes "
         "hostile / over-nested bodies that break the parser)."),
        ("metadata-not-capabilitystatement",
         "Valid JSON, but resourceType is neither CapabilityStatement nor "
         "Bundle → not a FHIR directory endpoint."),
        ("metadata-oversize",
         "The /metadata document exceeded the byte cap."),
        ("auth-gated",
         "Endpoint needs authentication — probe returned 401/403, or the "
         "CapabilityStatement declares auth-required security. A public harvest "
         "can't read it."),
    ]),
    ("Plan-Net classification — a CapabilityStatement came back, but it isn't a public directory", [
        ("clinical",
         "A clinical / patient-data FHIR server (exposes clinical resource "
         "types), not a provider directory. Skipped — zero resource GETs."),
        ("not-plannet",
         "A CapabilityStatement that isn't a CARIN Plan-Net provider directory "
         "(doesn't declare the Plan-Net profile)."),
    ]),
    ("Target-safety guard", [
        ("non-443-port",
         "The FHIR base is on a non-:443 port; v1 policy flags + skips it "
         "(SSRF / safety guard)."),
    ]),
    ("Pagination — endpoint IS a valid directory; some data was usually still captured", [
        ("pagination-cap",
         "Hit the max-pages ceiling for a resource type and stopped. Pages up "
         "to the cap were kept — the directory is just bigger than the limit."),
        ("pagination-error",
         "A page fetch failed mid-walk (5xx / timeout, retries exhausted); "
         "stopped at that page. Earlier pages kept."),
        ("pagination-off-host",
         "The server's `next` link pointed at a different host; refused before "
         "fetching (provenance + SSRF guard)."),
        ("source-byte-budget",
         "The source hit its per-source byte budget and stopped. Partial data "
         "kept."),
        ("count-unsupported-fell-back",
         "Not a failure — the endpoint rejected the _count page-size hint "
         "(usually a 400); the harvester retried without it and continued. The "
         "data WAS harvested."),
    ]),
]

# Codes flagged for completeness but not indicative of a payer-side problem.
BENIGN_CODES = frozenset({"count-unsupported-fell-back", "clinical", "not-plannet"})

# Flat lookup incl. rarer sibling codes not surfaced in the grouped table above,
# so per-cell / per-option tooltips resolve for every code that can appear.
REASON_MEANINGS: Dict[str, str] = {c: d for _g, items in REASON_LEGEND for c, d in items}
REASON_MEANINGS.update({
    "pagination-off-host-redirect":
        "Like pagination-off-host, but caught after a redirect landed off-host; "
        "the page was discarded (wrong provenance).",
    "pagination-cycle":
        "The `next` links formed a cycle; stopped to avoid looping forever.",
    "malformed-url":
        "The URL or its port couldn't be parsed.",
    "unsafe-target":
        "Refused as an unsafe SSRF target (private / loopback / disallowed host).",
})


def h(s: Any) -> str:
    return escape("" if s is None else str(s))


def legend(*, open: bool = False) -> str:
    """The collapsible reason-code legend, shared by the app and the snapshot."""
    groups = []
    for title, items in REASON_LEGEND:
        rows = "".join(
            f'<tr><td class="mono">{h(code)}'
            + ('<span class="tag-ok">benign</span>' if code in BENIGN_CODES else "")
            + f'</td><td>{h(desc)}</td></tr>'
            for code, desc in items)
        groups.append(
            f'<div class="lgroup"><div class="lgh">{h(title)}</div>'
            f'<table class="legend-tbl"><tbody>{rows}</tbody></table></div>')
    op = " open" if open else ""
    return (
        f'<details class="legendbox"{op}>'
        "<summary>What do these codes mean?</summary>"
        f'<div class="legendwrap">{"".join(groups)}'
        '<p class="sub" style="margin:12px 0 0"><span class="tag-ok">benign</span> '
        "= flagged for the record but not a payer problem: auto-recovered, or a "
        "correctly-classified non-directory. Everything else is a URL worth "
        "chasing with the payer.</p></div></details>")


def pill(text: str, kind: str = "stale") -> str:
    """A small status pill. ``kind`` in {live, pending, stale, err}.

    Used to flag data readiness inline next to a heading -- e.g. a "pending -
    renders after Step 50 merge" pill beside the Split panel while the pipeline
    is still running, flipping to "live" once the canonical CSV is current.
    """
    k = kind if kind in ("live", "pending", "stale", "err") else "stale"
    return f'<span class="pill pill--{k}">{h(text)}</span>'


def table(rows: Sequence[Dict[str, Any]], columns: List[str],
          *, mono: Sequence[str] = (), links: Dict[str, Any] = None,
          titles: Dict[str, Any] = None,
          empty: str = "Nothing to show.") -> str:
    """Render a list of dict rows as an HTML table.

    ``columns`` are the dict keys to show (in order). ``mono`` names columns to
    render monospace. ``links[col]`` may be a callable ``(row)->href`` producing
    an anchor (used by the live app for drill-down). ``titles[col]`` may be a
    callable ``(row)->str`` producing a hover tooltip on that cell (used to hang
    the reason-code meaning on each errored-URL row).
    """
    if not rows:
        return f'<div class="empty">{h(empty)}</div>'
    links = links or {}
    titles = titles or {}
    head = "".join(f"<th>{h(c.replace('_',' '))}</th>" for c in columns)
    body_rows = []
    for r in rows:
        cells = []
        for c in columns:
            cls = ' class="mono"' if c in mono else ""
            val = r.get(c, "")
            if c in links:
                href = links[c](r)
                inner = f'<a data-href="{h(href)}">{h(val)}</a>' if href else h(val)
            else:
                inner = h(val)
            title_attr = ""
            if c in titles:
                t = titles[c](r)
                if t:
                    title_attr = f' title="{h(t)}"'
            cells.append(f"<td{cls}{title_attr}>{inner}</td>")
        body_rows.append("<tr>" + "".join(cells) + "</tr>")
    return (f'<div class="scroll"><table><thead><tr>{head}</tr></thead>'
            f'<tbody>{"".join(body_rows)}</tbody></table></div>')


def cards(pairs: List[tuple]) -> str:
    """Stat cards. Each tuple is ``(label, number)`` or ``(label, number, note)``.

    ``number`` that is an int is thousands-formatted; otherwise shown verbatim
    (use ``"—"`` for a not-yet-available metric). ``note`` is raw trusted
    HTML rendered small under the label -- used to hang a readiness pill on a
    pending metric.
    """
    out = []
    for p in pairs:
        l, n = p[0], p[1]
        note = p[2] if len(p) > 2 else ""
        num = f"{n:,}" if isinstance(n, int) else h(n)
        note_html = f'<div class="cardnote">{note}</div>' if note else ""
        out.append(f'<div class="card"><div class="n">{num}</div>'
                   f'<div class="l">{h(l)}</div>{note_html}</div>')
    return f'<div class="cards">{"".join(out)}</div>'


def chips(rows: Sequence[Dict[str, Any]], label_key: str, count_key: str) -> str:
    if not rows:
        return '<div class="empty">none</div>'
    return "".join(
        f'<span class="chip">{h(r[label_key] or "(blank)")} '
        f'<b>{h(f"{int(r[count_key]):,}")}</b></span>' for r in rows)


def page(title: str, body: str, *, extra_head: str = "") -> str:
    # body supplies its own layout (topbar / .wrap); page() only frames the doc.
    return (
        "<!doctype html><html lang=en><head><meta charset=utf-8>"
        '<meta name=viewport content="width=device-width,initial-scale=1">'
        f"<title>{h(title)}</title><style>{CSS}</style>{extra_head}"
        f"</head><body>{body}</body></html>")
