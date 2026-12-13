# Fixed request formats

Use only research-cleared case lists. Do not put names, report text, credentials or other clinical free text in purpose or filenames. Case accession material remains private inside the root intake, never model-visible.

## Pooled DICOM requests

Use the installed research-pool command for a common case list when every selected source can serve every item. The prepare command computes a stable request ID from the immutable file. Submit that file to 211. One explicit human approval covers the list and selected sources, download, low-water refills, and at most one authorized change of source for a confirmed exhausted read with no delivery. Use status to verify signed counts and child IDs.

Use the fixed archive below if each source must keep its own list.

## DICOM registration archive

The registration archive contains a request and a matching cases file for each selected source.

| Field | Value |
|---|---|
| project_id | CT_YOLO, X-ray_YOLO, MR_YOLO, reportQC_v2, radiology-corpus-db, NLP, platform, breast_cancer. Actual source admission is also required. |
| source_id | dicom193, dicom136, or dicoma800, matching the filename |
| backend | legacy_http |
| profile | nifti-v1 or npz-v1 |
| selected_cases_sha256 | SHA256 of exact corresponding cases JSON bytes |
| case_count | Exact checks, 1..1000 per source |
| purpose | Brief research purpose; kept root private |
| not_before / expires_at | Integer Unix timestamps; requested_not_before/requested_expires_at also accepted |
| max_case_bytes | Integer maximum single case |
| max_source_bytes | Cumulative source bytes ceiling |
| max_published_bytes | Cumulative sanitized output ceiling |
| max_download_bytes | Cumulative transfer ceiling, including reserved retries |
| min_free_bytes | At least53687091200 (50GiB) |
| review_required | true: the trusted automated publication gate remains enabled |

A new ordinary selection from 217 requires an authenticated human decision on 211. A pre-approved plan is matched by the trusted controller against exact source and selection commitments. Project labels, byte limits and model decisions do not establish user authority. Use research-workbook for verified workbook omissions under an eligible parent cohort.

The original byte fields remain required under their schema limits. With the approved case-count policy active, source accounting uses 8*N*(B+4MiB), publication N*B and transfer N*(3*B+13MiB). Check the active budget_policy and delivery counters for this source. A recovery can reserve only unspent allowance and keeps the original expiry.

Before archiving, compute SHA from the actual JSON bytes, not a reformatted equivalent. Archive only regular small files, no symlinks or special entries. Total compressed<=4MiB, unpacked<=8MiB, per member<=1MiB, at most64 members. Example, from the parent of a directory named registration:

```bash
tar -czf "$HOME/outbox/211/project_registration.tar.gz" registration
inbox211 send "$HOME/outbox/211/project_registration.tar.gz"
```

The immutable archive SHA is the intake identity. Do not repack/reselect to bypass an earlier decision or duplicate-case detection. Receiving a signed registration receipt does not automatically admit data into training; the project still checks eligibility and partitions.

## Existing training / diagnostic requests

Create a regular file named `PROJECT.approval.json`:

```json
{"version":1,"kind":"a800_campaign","payload":{}}
```

`payload` is the exact already-created bounded backend proposal, not arbitrary shell commands. Supported types:

- a800_campaign / gpu188_campaign: version, backend_request_id, backend_request_sha256, project, days, gpu_uuids, gpu_hours, runtime_id, dataset_ids, cpus, memory_gib, output_gib, job_output_gib, job_seconds, max_jobs, pids, expires. Original request and registered runtime/datasets must exist; approved remote dataset-grant package digest must match. These require the human local approval path.
- ops_diagnose: version, backend_request_id, backend_request_sha256, project=dicom_download, profile=prod_diagnose, duration_seconds<=1800, expires. It permits only the existing fixed diagnostics, never production release/restart.

Use `inbox211 send "$HOME/outbox/211/PROJECT.approval.json"`. Unsupported or incomplete schemas are rejected with a finite reason; never invent missing grant IDs, treat synthetic registries as research authorization, or silently request more GPUs/disk. Current controllers may report no eligible real training dataset until a trusted administrator registers the actual one.

## Receipts and incidents

The 217 root receiver verifies211 signatures and installs fixed mappings, then signs the exact installed receipt acknowledgement back through the return drop. No normal operation depends on211 administrator SSH into217. Target registration retains up to 128 mapped cohorts and runs up to eight followers concurrently.

Check actual delivery with research-fetch cohort_status on 217. The 211 page shows installation receipts for direct cohorts. Continue unaffected work when a failed case is isolated and the scheduling window is released. Unknown publications require reconciliation.
