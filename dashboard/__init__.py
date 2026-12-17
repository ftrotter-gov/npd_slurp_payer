"""Payer-slurp dashboard: browse raw payer directories, their split entities, and
the errored URLs the harvest flagged (so a payer can be chased about a bad feed).

Two entry points share one DuckDB data layer (`dashboard.data`):

  * `python -m dashboard.app`      -- a local interactive web app (live queries
                                      over the full corpus; drill payer->raw->split
                                      and filter the errored-URL log).
  * `python -m dashboard.snapshot` -- a self-contained static HTML report plus a
                                      headless-Chrome PDF, for sharing / the record.

Data sources (all produced by the pipeline; no PII -- URLs + reason codes only):
  * classification.csv            (split root)  raw_path,source_url,classification,...
  * data_lineage.csv              (split root)  uuid5,...,bundle_source_file,split_path
  * _harvest/data_quality_report.csv (raw root) the errored/flagged URLs

Join key: data_lineage.bundle_source_file == classification.raw_path.
"""
