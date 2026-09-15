#!/bin/zsh
# ============================================================================
# Option-A parallel harvest, piece 2 of 2: run K shard workers concurrently.
#
# SAFETY MODEL (why this cannot get IP-banned / rate-limited):
#   make_shards.py guarantees every host lives in exactly ONE shard. Each shard
#   is run by ONE unchanged step_10 worker, which is polite-serial with the
#   existing PER_HOST_DELAY_SECONDS spacing. Therefore no host ever receives
#   more than one in-flight request, and its request cadence is identical to a
#   serial run. Parallelism happens ONLY across DIFFERENT hosts.
#
# ISOLATION: each shard writes to its OWN raw dir (payer_raw_shard_N). This
#   avoids the one shared-write collision in step_10 -- _harvest/
#   data_quality_report.csv -- which is NOT per-host. Per-host artifacts
#   (page dirs, checkpoints, probe scratch) are already namespaced by host, so
#   the final merge is collision-free.
#
# Usage:  ./run_parallel_harvest.sh [K] [seed.csv]
# Default: K=5  seed=payer_url_list_active.csv
# ============================================================================
set -u
# Run from the repo root regardless of where the script is invoked from.
cd "$(dirname "$0")"

K="${1:-5}"
SEED="${2:-payer_url_list_active.csv}"
SPLIT=payer_split_data
MERGED=payer_raw_data_cache
PY=.venv/bin/python

# harvest knobs (identical to the serial run; politeness preserved per worker)
export FHIR_PAGE_COUNT=1000
export FHIR_RESUME=true
export FHIR_CHECKPOINT_EVERY_PAGES=25
export MAX_FHIR_PAGES_PER_RESOURCE=20000
export MAX_FHIR_SOURCE_BYTES=17179869184
export FHIR_SAME_HOST_PAGINATION=true
export FHIR_METADATA_SUFFIX=/metadata
export PER_HOST_DELAY_SECONDS=0.5
export DOWNLOAD_FRESHNESS_DAYS=1
export MAX_FHIR_PAGE_BYTES=67108864

echo "==PARALLEL-START== K=$K seed=$SEED ($(date '+%H:%M:%S'))"

# --- 1. shard the seed by host ---------------------------------------------
$PY make_shards.py "$SEED" --shards "$K" --out-prefix payer_shard_ || exit 1

# --- 2. launch one resume-looping worker per shard, own raw dir -------------
pids=()
for s in $(seq 0 $((K-1))); do
  shard_csv="payer_shard_${s}.csv"
  raw="payer_raw_shard_${s}"
  [ -f "$shard_csv" ] || { echo "  (no $shard_csv, skipping)"; continue; }
  (
    attempt=1; MAX=12
    while [ $attempt -le $MAX ]; do
      echo "==SHARD $s ATTEMPT $attempt== ($(date '+%H:%M:%S'))"
      $PY step_10_download.py "$shard_csv" "$raw"
      rc=$?
      echo "==SHARD $s ATTEMPT $attempt EXIT=$rc=="
      [ $rc -eq 0 ] && { echo "==SHARD $s DONE=="; break; }
      attempt=$((attempt+1)); sleep 3
    done
    [ $attempt -gt $MAX ] && echo "==SHARD $s GAVE-UP=="
  ) > "/tmp/harvest_shard_${s}.log" 2>&1 &
  pids+=($!)
  echo "  shard $s -> $raw (pid $!, log /tmp/harvest_shard_${s}.log)"
done

# --- 3. wait for all shards -------------------------------------------------
echo "==WAITING== on ${#pids[@]} shard worker(s)"
for p in "${pids[@]}"; do wait "$p"; done
echo "==ALL-SHARDS-COMPLETE== ($(date '+%H:%M:%S'))"

# --- 4. merge shard raw dirs into one cache (host dirs are disjoint) --------
mkdir -p "$MERGED/_harvest/_checkpoint" "$MERGED/_harvest/_probe"
dq_merged="$MERGED/_harvest/data_quality_report.csv"
dq_wrote_header=0
for s in $(seq 0 $((K-1))); do
  raw="payer_raw_shard_${s}"
  [ -d "$raw" ] || continue
  # per-host page dirs at the cache root (disjoint across shards)
  for d in "$raw"/*/; do
    b=$(basename "$d")
    [ "$b" = "_harvest" ] && continue
    cp -R "$d" "$MERGED/" 2>/dev/null
  done
  # per-host checkpoints + probe scratch (host-namespaced, collision-free)
  cp -R "$raw/_harvest/_checkpoint/." "$MERGED/_harvest/_checkpoint/" 2>/dev/null
  cp -R "$raw/_harvest/_probe/."      "$MERGED/_harvest/_probe/"      2>/dev/null
  # concatenate the ONE non-per-host file, keeping a single header
  dq="$raw/_harvest/data_quality_report.csv"
  if [ -f "$dq" ]; then
    if [ $dq_wrote_header -eq 0 ]; then
      cat "$dq" > "$dq_merged"; dq_wrote_header=1
    else
      tail -n +2 "$dq" >> "$dq_merged"
    fi
  fi
done
echo "==MERGE-COMPLETE== -> $MERGED ($(date '+%H:%M:%S'))"

# --- 5. classify / split / validate ONCE on the merged cache ---------------
echo "==STEP20-START== ($(date '+%H:%M:%S'))"; $PY step_20_classify.py "$MERGED" "$SPLIT"; echo "==STEP20-DONE=="
echo "==STEP30-START== ($(date '+%H:%M:%S'))"; $PY step_30_split.py    "$MERGED" "$SPLIT"; echo "==STEP30-DONE=="
echo "==STEP40-START== ($(date '+%H:%M:%S'))"; set +e; $PY step_40_validate.py "$SPLIT"; echo "==STEP40-EXIT=$?=="
echo "==PIPELINE-COMPLETE== ($(date '+%H:%M:%S'))"
