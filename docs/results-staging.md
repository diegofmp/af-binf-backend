# Results staging

How a user gets a completed job's output. The HPC keeps every job's output,
but users can't reach the cluster's output folders. On request, the HPC
uploads one archive of the output to an S3 bucket (SeaweedFS), and the user
downloads it from there. The bucket is a **temporary drop zone, not a
mirror**: each archive is deleted after `RESULTS_STAGING_TTL_HOURS` and can be
requested again afterwards.

The bucket is **only reachable from the backend**. Neither the HPC nor users'
browsers talk to it. So result bytes pass through the API in both directions,
streamed: the API never holds a whole file in memory or writes it to disk.

Code: [app/results.py](../app/results.py) (states, upload, links, expiry),
[app/storage.py](../app/storage.py) (S3),
[app/api/jobs.py](../app/api/jobs.py) (user endpoints),
[app/api/hpc.py](../app/api/hpc.py) (HPC upload),
[app/api/files.py](../app/api/files.py) (download links),
[app/dispatcher.py](../app/dispatcher.py) (`export_next`, sweep),
[docs/hpc/export_transfer.sh](hpc/export_transfer.sh) (reference HPC script).

## Overview

```mermaid
sequenceDiagram
    participant U as Browser
    participant API
    participant D as Dispatcher
    participant H as HPC
    participant S as SeaweedFS (internal)
    U->>API: POST /jobs/{id}/results
    API-->>U: 202 requested
    D->>H: SSH: export script <job_id>
    H-->>D: exit 0 (transfer job submitted)
    Note over D: exporting
    H->>API: POST .../uploads {"filename": "results.tar"}
    API->>S: create multipart upload
    loop each 64 MB part
        H->>API: PUT .../uploads/{upload_id}/parts/{n}
        API->>S: upload part n (streamed)
    end
    H->>API: POST .../uploads/{upload_id}/complete {"part_count": N}
    API->>S: complete upload, HEAD
    Note over API: ready, expires in 48h
    U->>API: GET /jobs/{id} (poll until results.status = ready)
    U->>API: GET /jobs/{id}/results/download
    API-->>U: link /api/results/{token}/{filename} (15 min)
    U->>API: GET link (Range passed through)
    API->>S: GET (streamed back)
    Note over D: after 48h: delete object, back to none
```

- The request to the HPC goes through the dispatcher, like a job dispatch: the
  same SSH connection and the same pacing, so it doesn't add logins on the
  shared service account.
- The export script only **starts** the export: an upload can take hours, much
  longer than the 60 s SSH command timeout. A SLURM transfer job does the
  upload and reports back on its own.
- Upload and download both use plain HTTPS to the API, which the HPC
  (`BACKEND_PUBLIC_BASE_URL`) and the users already reach. Nothing else needs
  to be exposed.

## States

`results.status` on `GET /jobs/{id}`. The job itself stays `completed`.

| Status | Meaning | Counts toward the per-user limit |
|---|---|---|
| `none` | Not staged: never asked for, or expired and deleted | no |
| `requested` | Waiting for the dispatcher to run the export script | yes |
| `exporting` | The HPC is uploading | yes |
| `ready` | Downloadable until `results.expires_at` | yes |
| `failed` | The export failed or timed out; `results.error` says why | no |

From `none` or `failed`, the user can ask again.

## User endpoints (session + CSRF)

| Endpoint | Does | Errors |
|---|---|---|
| `POST /api/jobs/{id}/results` | Request staging. 202 with `status: requested`. If already `requested`/`exporting`/`ready`: 200 with the current state, nothing changes | 404 not the user's job · 409 job not `completed` · 429 user at `RESULTS_MAX_STAGED_PER_USER` · 503 feature off |
| `GET /api/jobs/{id}` | `results` object: `status`, `requested_at`, `ready_at`, `expires_at`, `size_bytes`, `error` | |
| `GET /api/jobs` | each item has `results_status`, e.g. for a "ready to download" badge in the list | |
| `GET /api/jobs/{id}/results/download` | `{url, url_expires_at, filename, size_bytes}` | 409 not `ready` (or the object is gone: status goes back to `none`) · 503 feature off |

Frontend flow:

1. "Get results" → `POST /jobs/{id}/results`.
2. Poll `GET /jobs/{id}` until `results.status` is `ready` or `failed`. Large
   outputs can take a long time, so poll slowly (every 30–60 s is plenty).
3. "Download" → `GET /jobs/{id}/results/download`, then navigate to `url`
   (`window.location = url`, or an `<a href>`). Don't `fetch()` it: the
   browser's own download handles multi-GB files and resumes interrupted
   ones. Ask for a new link on every click.
4. Show `results.expires_at` ("available until …"). After that, the status
   goes back to `none` and the "Get results" button applies again.

## Download links

`GET /api/results/{token}/{filename}` (also `HEAD`). The link itself is the
credential: no session or cookie is needed, so it works as a plain browser
navigation and with `wget`/`curl -O` on a workstation, which saves it under
`filename`.

- The token is signed with `APP_SECRET_KEY` and names the job and the exact
  object. It's valid for `RESULTS_DOWNLOAD_URL_TTL_SECONDS` (15 min), never
  past the archive's own expiry. A download that has started isn't cut off
  when the link expires.
- The archive is streamed from S3 as it's sent. `Range` and `If-Range` are
  passed through, so interrupted downloads resume (206).
- The response carries `Content-Disposition: attachment;
  filename="<sample_id>_<job id prefix><ext>"` and `Cache-Control: private,
  no-store`.
- 403: tampered or expired link (get a new one). 410: the archive is gone
  (expired, or staged again since). 503 with `Retry-After`: this process is
  already streaming `RESULTS_MAX_CONCURRENT_DOWNLOADS` downloads.
- Anyone holding a valid link can download for those 15 minutes, as with any
  presigned URL. It's handed out only to the job's owner.

## HPC upload (bearer `HPC_PULL_API_KEY`, no CSRF)

The same shared key the HPC already uses for `GET /api/jobs/{id}/input.json`.
These endpoints are under `/api/hpc/`, which the CSRF middleware exempts: CSRF
protects cookie-authenticated requests, and these carry no cookie.

| Endpoint | Body | Does |
|---|---|---|
| `POST /api/hpc/jobs/{id}/results/uploads` | `{"filename": "results.tar"}` | Starts the upload (201): `{upload_id, max_part_bytes, max_parts}`. Aborts any upload already in progress for the job, so only the newest can complete |
| `PUT /api/hpc/jobs/{id}/results/uploads/{upload_id}/parts/{n}` | raw bytes, with `Content-Length` | Stores part `n` (1–10000), streamed into S3. Re-sending a part replaces it, so a failed part can just be retried |
| `POST /api/hpc/jobs/{id}/results/uploads/{upload_id}/complete` | `{"part_count": N}` | Assembles the parts and marks the results `ready`. 409 if fewer parts arrived (send them and complete again). Safe to repeat |
| `POST /api/hpc/jobs/{id}/results/failed` | `{"error": "…", "upload_id": "…"}` | The export failed; `error` is shown to the user. Aborts the upload in progress. Send `upload_id` once the transfer has one: if a newer request has replaced that upload, the call gets 409 and the newer export carries on (without it, any pending export is failed) |

- Every part but the last must be at least **5 MiB** (an S3 rule) and at most
  `RESULTS_UPLOAD_MAX_PART_BYTES` (default 512 MiB). With 64 MiB parts and the
  10,000-part limit, an archive can be up to 625 GiB; use bigger parts beyond
  that.
- `filename` must be a bare file name (`[A-Za-z0-9][A-Za-z0-9._-]*`, up to 200
  characters). Only its extension is used: the archive is stored as
  `<version>/<job_id><ext>` (e.g. `af2/<job_id>.tar.gz` for `results.tar.gz`), and
  the user's download is named `<sample_id>_<first 8 of job_id><ext>`.
- 409 if no export is pending for the job, or for an upload that isn't the
  current one (aborted, replaced, or timed out).
- An upload may also start from `failed`, because an export that looked failed
  to the dispatcher (the connection dropped after the command was sent) may
  still have gone through.
- The upload is never left half-done in the bucket: a failure, a timeout or a
  newer upload aborts it, and its parts are dropped.

## The dispatcher

`export_next` runs `bash <HPC_EXPORT_SCRIPT_AF2|AF3> <job_id>` for the oldest
`requested` job. Exports and dispatches **take turns**: after one kind, the
other goes first if any is waiting, so neither starves the other. An export
goes first after a restart, since a user is waiting for it. Pacing
(`HPC_DISPATCH_MIN_INTERVAL_SECONDS`) and backoff apply exactly as for
dispatches.

| What happened | Results become |
|---|---|
| Script exited 0 | `exporting` (unless the upload already finished: it stays `ready`) |
| HPC unreachable (nothing sent) | stays `requested`, retried after backoff |
| Script exited non-zero | `failed` with the script's stderr |
| Connection broke after the command was sent | `failed`; an upload the export did start is still accepted |
| Dispatcher died mid-call | stays `requested`, retried by the next active dispatcher (a second export only replaces the first one's upload) |

Every `RESULTS_SWEEP_INTERVAL_SECONDS`, `results.sweep` (no HPC call):

- deletes archives past `results_expires_at` and sets them back to `none`.
  If a delete fails, it's tried again at the next sweep.
- fails exports still `exporting` after `RESULTS_EXPORT_TIMEOUT_HOURS`, and
  aborts their upload.

## HPC side (to build)

1. **The export script** (`HPC_EXPORT_SCRIPT_AF2`/`_AF3`), run over SSH on the
   login node as `<script> <job_id>`. It must return within seconds. It finds
   the job's output directory and submits the transfer job:

   ```bash
   #!/usr/bin/env bash
   # Usage: export_results_af2.sh <job_id>
   set -euo pipefail
   job_id="$1"
   out_dir="$(/opt/af-binf/output_dir_for "$job_id")"   # site-specific lookup
   [ -d "$out_dir" ] || { echo "no output directory for job $job_id" >&2; exit 2; }
   sbatch --parsable --job-name="export-$job_id" --time=12:00:00 \
     --export=ALL,AF_BINF_API=https://af-binf-backend.example.internal \
     /opt/af-binf/export_transfer.sh "$job_id" "$out_dir"
   ```

2. **The transfer job**: [docs/hpc/export_transfer.sh](hpc/export_transfer.sh).
   It tars the output directory and pipes it through GNU `split --filter`,
   which hands each 64 MiB chunk to `curl` on stdin. So nothing is written to
   HPC disk, and `curl` holds one chunk in memory, which lets it retry the
   part. Then it completes the upload, or reports `/failed`. Tested end to
   end against the API with SeaweedFS (200 MB in 3 parts, then full, resumed
   and `wget` downloads, all with matching checksums).

   To leave out large intermediate files (e.g. AF2's `.pkl` files), add
   `--exclude='*.pkl'` to its `tar` call.

Check with the HPC admins which nodes can reach the backend's URL. The login
node can, since it already pulls `input.json` from there. If compute nodes
can't, submit the transfer job to a partition whose nodes can.

## Deployment

- **Traefik.** Out of the box it streams request and response bodies (no
  buffering) and has no body size limit, so large parts and multi-GB
  downloads pass straight through. Two things to check:
  - **Entrypoint `readTimeout`.** In Traefik v3 (and v2.11+) it defaults to
    60 s and covers reading the *whole* request, body included. So one part
    must arrive within it: 64 MiB in 60 s needs about 9 Mbit/s from the HPC.
    If the link can be slower, raise it on the entrypoint the API uses. It's
    static configuration, e.g. Helm values:

    ```yaml
    ports:
      websecure:
        transport:
          respondingTimeouts:
            readTimeout: 600s
    ```

    (CLI: `--entryPoints.websecure.transport.respondingTimeouts.readTimeout=600s`.)
    Alternatively, lower `CHUNK_SIZE` in the transfer script (at least 5
    MiB). 16 MiB parts allow archives up to about 156 GiB.
    `writeTimeout` defaults to 0 (none), so long downloads aren't cut off; keep
    it that way. Check your version's defaults (`traefik version`).
  - **No `buffering` middleware** on the API's routes. It would hold whole
    requests in memory or on disk, and its `maxRequestBodyBytes` would cap
    part size.
- **Bandwidth.** Every byte crosses the API pod twice (in from the HPC, out to
  the user). If that competes with normal API traffic, run the
  `/api/hpc/jobs/*/results/uploads` and `/api/results/` routes as a second
  deployment of the same image, with its own Traefik router (`PathPrefix`
  rules) in front. `RESULTS_MAX_CONCURRENT_DOWNLOADS` is per process.
- **SeaweedFS**: one private bucket per environment, `<env>-af-results`
  (`S3_RESULTS_BUCKET`, e.g. `dev-af-results`). Create it once: the backend
  never creates it, except in fake mode. Archives go under a folder per
  pipeline version, `af2/<job_id><ext>` and `af3/<job_id><ext>`
  (`object_key` in app/results.py). Give each environment's backend its own
  identity, with `Read`, `Write` and `List` on its bucket only. The S3 config
  (`-s3.config=/etc/s3.json`) looks like this:

  ```json
  {"identities": [
    {"name": "af-backend-dev",
     "credentials": [{"accessKey": "…", "secretKey": "…"}],
     "actions": ["Read:dev-af-results", "Write:dev-af-results", "List:dev-af-results"]}
  ]}
  ```

  Configure identities even though the bucket is internal. Without any,
  SeaweedFS accepts every request from anything that can reach it.
- **TLS with a private CA.** The cluster's SeaweedFS VIP
  (`https://10.46.60.30:8333`) has a certificate from a private CA. Mount
  that CA's PEM file into the API and dispatcher pods and point
  `S3_CA_BUNDLE` at it. Without it, every S3 call fails certificate
  verification. A missing file stops the app at startup.
- **Cleanup is the app's job.** The buckets (`stage-af-results`,
  `binf-af-results`, created by ansible-rdm-cluster) have no lifecycle rules
  and no versioning. The dispatcher's sweep deletes expired archives and
  aborts unfinished uploads, and nothing else does.
- **Quotas**: `stage-af-results` 100 GiB, `binf-af-results` 1 TiB. A bucket
  over its quota turns read-only (checked every minute): uploads fail (502 to
  the HPC, which then reports the export `failed`), while downloads and the
  sweep's deletes keep working. Keep (users × `RESULTS_MAX_STAGED_PER_USER` ×
  typical archive size) under it, and lower `RESULTS_STAGING_TTL_HOURS` if
  it's tight. Bucket size: `SeaweedFS_s3_bucket_size_bytes` on the S3
  gateways' metrics port (9327).

## Configuration

| Setting | Default | |
|---|---|---|
| `S3_ENDPOINT_URL` | unset | Internal S3 endpoint. Unset turns the feature off (endpoints 503, dispatcher skips exports) |
| `S3_CA_BUNDLE` | unset | PEM file of the CA behind the S3 endpoint's certificate (private CA); unset = system CAs |
| `S3_REGION` | `us-east-1` | Anything works for SeaweedFS, but it's part of the signature |
| `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | unset | The backend identity |
| `S3_RESULTS_BUCKET` | `af-results` | `<env>-af-results`, e.g. `dev-af-results`; archives go under `af2/` and `af3/` |
| `HPC_EXPORT_SCRIPT_AF2`, `_AF3` | `/opt/af-binf/export_results_af{2,3}.sh` | |
| `RESULTS_STAGING_TTL_HOURS` | 48 | How long an archive stays downloadable |
| `RESULTS_DOWNLOAD_BASE_URL` | `BACKEND_PUBLIC_BASE_URL` | This API as users' browsers reach it, for download links |
| `RESULTS_DOWNLOAD_URL_TTL_SECONDS` | 900 | Lifetime of one link, capped at the archive's own expiry |
| `RESULTS_MAX_CONCURRENT_DOWNLOADS` | 20 | Per API process; 0 = no limit |
| `RESULTS_UPLOAD_MAX_PART_BYTES` | 512 MiB | Largest part the HPC may send |
| `RESULTS_EXPORT_TIMEOUT_HOURS` | 24 | `exporting` longer than this → `failed` |
| `RESULTS_MAX_STAGED_PER_USER` | 2 | `requested` + `exporting` + `ready` per user; 0 = no limit |
| `RESULTS_SWEEP_INTERVAL_SECONDS` | 60 | |

## Trying it locally

`docker compose up` includes a `seaweedfs` service (anonymous, local only);
the api and dispatcher containers get `S3_ENDPOINT_URL=http://seaweedfs:8333`
from compose. With `HPC_DISPATCH_MODE=fake`, jobs stay `submitted`, so first
mark one completed by hand:

```sql
UPDATE jobs SET status = 'completed' WHERE id = '<job id>';
```

"Get results" then makes the dispatcher upload a tiny `.tar.gz` (a README)
itself, in place of the HPC, and mark it `ready`. The download link points
at `BACKEND_PUBLIC_BASE_URL` (`http://localhost:8000`).

To try the real upload path without the HPC, run the transfer script
against the local API, for a job whose results are `requested` or
`exporting`:

```bash
AF_BINF_API=http://localhost:8000 AF_BINF_KEY_FILE=<file with HPC_PULL_API_KEY> \
  docs/hpc/export_transfer.sh <job id> <some directory>
```
