#!/usr/bin/env python3
"""One-off recovery: restore the COMPLETE data_lineage.csv manifest.

The Step-50 merge overwrote the canonical data_lineage.csv with only the 6 old
partial shards (860,152 rows) after an ops bug (AWS Batch strips a manually-set
AWS_BATCH_JOB_ARRAY_INDEX from non-array jobs, so the two "parallel shard" jobs
each ran a full UNSHARDED split of the entire 13.5M-entity dataset and wrote the
complete manifest to the canonical key, not to _shards/). The complete manifest
is still in the versioned bucket's history; this restores it as the current
object via a SERVER-SIDE multipart copy (no bytes flow through the laptop).
"""
import boto3

BUCKET = "npd-payer-slurp-split-dev"
KEY = "data_lineage.csv"
# 2026-09-18T00:02:30Z version: 6,757,495,653 bytes = idx2's full 13.5M-row split,
# the most recent COMPLETE manifest before the merge clobbered the key.
VERSION_ID = "Q.5UV6wEZvOmnGHpHNxNG393OJIf5Zl7"


def main():
    s3 = boto3.client("s3")
    print(f"restoring {KEY} from version {VERSION_ID} (server-side multipart copy)...")
    s3.copy({"Bucket": BUCKET, "Key": KEY, "VersionId": VERSION_ID}, BUCKET, KEY)
    head = s3.head_object(Bucket=BUCKET, Key=KEY)
    print(f"done. new latest size bytes: {head['ContentLength']}")


if __name__ == "__main__":
    main()
