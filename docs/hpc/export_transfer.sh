#!/usr/bin/env bash
# Reference HPC-side transfer job for results staging (docs/results-staging.md).
# Runs as a SLURM job, submitted by the export script the dispatcher calls.
#
# Usage: export_transfer.sh <job_id> <output_dir>
#
# Streams <output_dir> as a tar archive to the af-binf backend in parts. The
# HPC can't reach the bucket; the backend passes each part straight into an S3
# multipart upload. Nothing is written to local disk, and each curl call holds
# one part in memory (so it can retry it).
#
# Needs: bash, tar, GNU split (--filter), curl, python3 (to read JSON).
# Configure with AF_BINF_API, AF_BINF_KEY_FILE (the HPC_PULL_API_KEY) and
# CHUNK_SIZE.
set -uo pipefail
job_id="$1"; out_dir="$2"
: "${AF_BINF_API:=https://af-binf-backend.example.internal}"
: "${AF_BINF_KEY_FILE:=$HOME/.af-binf/pull_api_key}"
: "${CHUNK_SIZE:=64M}"        # <= max_part_bytes; must arrive within Traefik's readTimeout
filename="results.tar"
upload_id=""
export base="$AF_BINF_API/api/hpc/jobs/$job_id/results" AF_BINF_KEY_FILE

api() {
  curl -fsS --retry 5 --retry-all-errors -H "Authorization: Bearer $(cat "$AF_BINF_KEY_FILE")" "$@"
}
fail() {
  # With the upload_id, a transfer replaced by a newer request can't fail the
  # newer export (the backend answers 409 instead).
  local body="{\"error\": \"$1\"${upload_id:+, \"upload_id\": \"$upload_id\"}}"
  api -X POST -H 'Content-Type: application/json' -d "$body" "$base/failed" >/dev/null
  echo "export failed: $1" >&2
  exit 1
}

upload_id=$(api -X POST -H 'Content-Type: application/json' -d "{\"filename\": \"$filename\"}" \
  "$base/uploads" | python3 -c 'import json, sys; print(json.load(sys.stdin)["upload_id"])') \
  || fail "could not start the upload"
export upload_id
export last_part_file; last_part_file=$(mktemp)

# split hands each chunk to the filter on stdin (no temp files); curl holds
# one chunk in memory (--data-binary @-), so it can retry it.
tar -C "$(dirname "$out_dir")" -cf - "$(basename "$out_dir")" \
  | split -b "$CHUNK_SIZE" -d -a 5 --numeric-suffixes=1 --filter='
      n=$((10#${FILE#x}))
      curl -fsS --retry 5 --retry-all-errors -X PUT \
        -H "Authorization: Bearer $(cat "$AF_BINF_KEY_FILE")" \
        -H "Content-Type: application/octet-stream" --data-binary @- \
        "$base/uploads/$upload_id/parts/$n" >/dev/null && echo "$n" > "$last_part_file"' - \
  || fail "uploading the archive failed"

parts=$(cat "$last_part_file"); rm -f "$last_part_file"
[ -n "$parts" ] || fail "nothing was uploaded"
api -X POST -H 'Content-Type: application/json' -d "{\"part_count\": $parts}" \
  "$base/uploads/$upload_id/complete" >/dev/null || fail "could not complete the upload"
echo "uploaded $parts parts"
