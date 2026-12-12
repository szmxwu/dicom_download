# Fixed approved case-set budget policy (2026-11-09)

This change is deployed on the193 research worker for the three previously approved fixed scopes. A root-approved fixed case set uses deterministic cumulative limits rather than the old internally chosen download cap. Real free-space protection, clinical-queue availability and the rolling cache remain separate limits; deployment does not mean a batch is complete or cannot pause.

The optional root configuration key `case_budget_policies` selects an absolute root-owned protected JSON file. Every parent is a real root-owned directory with no group/world write; the policy file is a single-link regular file with no group/world write. Runtime input cannot supply this setting. Root may create/update it only through its existing trusted registration hook or local preapproval process.

```json
{"version":1,"policies":[{"cohort_id":"32-lowercase-hex","spec_sha256":"64-lowercase-hex","project_id":"CT_YOLO","source_id":"dicom193","profile":"nifti-v1","case_count":240,"max_case_bytes":629145600,"not_before":1794150000,"expires_at":1794750000,"basis":"APPROVED_CASE_SET_V1"}]}
```

The example IDs are placeholders. Exact fields only; CID is unique. All entries are structurally validated, but only the selected CID's authorization time is checked, so an unrelated expired cohort cannot pause an active batch. The policy must match the original canonical spec SHA, project, fixed source alias, profile, case count, per-case bytes, and original time bounds. `N` is1–1000 and `B` is1–8GiB. It computes exactly:

- Source cumulative bytes: `8*N*(B + 4MiB)` for ZIP, expansion and bounded retries.
- Published cumulative bytes: `N*B`.
- Transfer reserved bytes: `N*(3*B + 3*4MiB + 1MiB)`.

These are independent `effective_limits` passed to the ledger. The original spec, registry hash, source-contract binding, case identities, authorization dates, existing grants and already accumulated charges remain unchanged. There is no refund when ACK-driven cleanup reclaims disk space. Missing config or a valid policy file without this CID retains original spec limits; a present matching entry that changes scope, expires, or fails file trust is rejected. Invalid policy is a finite public incident, with no clinical submit or new publication allowed under it.

`case_budget_policy.enroll_from_registered_spec(config, spec, root_owned=True)` requires the root UID and an existing approved registry plus identical root-protected stored spec. The config supplies the only path; there are no arbitrary scope/limit/path arguments. It appends the deterministic entry under a protected file lock and atomic replacement. Re-enrolling the exact same entry is idempotent; a different existing entry is rejected. It writes no spec, registry, ledger, clinical task, receipt, or grant. Root registration code should call it after its existing successful fixed-scope registration. No public/API operation enrolls policy. The `root_owned=False` test harness is not a production setting.

`CohortLedger.reserve_publication` validates both cumulative publication and transfer amounts in one SQLite transaction. `(cohort,caseID:exportID)` plus exact size/allowance is idempotent; changed amounts reject, and a second export for the same case rejects as reconciliation-required. A duplicate reservation returnsFalse and does not authorize replay. The worker checks the deterministic grant path (including dangling links) before charging; an existing path or prior reservation with a missing/unknown grant remains reconciliation-required. It never creates a second grant to repair uncertainty. Legacy pre-policy charges are retained; recovery of an unknown older publication still requires receipt/file reconciliation.

The finite `budget_policy` public projection reports `ACTIVE`, `LEGACY`, or `REJECTED`, its basis, bounded reason, approved count/per-case bound, effective totals, and `policy_sha256` for an active entry. It carries no patient identities or filesystem paths. Root file changes are read at each new charge/publication, and the worker hot-reloads this optional config key. Rolling-cache admission, actual32GiB usage, min-free-space checks, case retry bounds, short leases, clinical profiles and ACK cleanup are unchanged.

Validation uses synthetic files and fake sources only. The added tests cover root enrollment, registered-spec binding, ownership/write/link rejection, scope/count/size/time changes, unrelated expiry, client-field rejection, legacy limits, a preapproved240-case set crossing the old100GiB transfer cap without resetting counters, atomic two-amount reservation, concurrency/idempotency, unknown grant preservation and real synthetic publishing/ACK cleanup. The existing157 research-export/source-contract/heartbeat regressions are run with these tests. Actual filesystem capacity, upstream task availability and real malformed/oversized cases can still cause explicit operational incidents; this policy cannot create physical disk space or declare clinical/image QC success.

Local verification: `python -m pytest -q test/test_research_export.py test/test_research_cohorts.py test/test_cohort_delivery.py test/test_source_contract.py test/test_cohort_heartbeat.py test/test_case_budget_policy.py` passed198/198 in58.51s (157 existing +41 new). Python compilation of the three runtime modules also passed. Those tests used synthetic sources and did not operate clinical services; the separate real deployment is recorded below.

## Actual deployment and receipt closure (2026-11-09)

The trusted deployment record `~/pi_offline_approval_20261109/CASE_COUNT_BUDGET_DEPLOYMENT.json` records `CASE_COUNT_POLICY_ACTIVE`: the193 root config enables policy for the original heart240-case scope and the original two X-ray601-case scopes, one per fixed source. The installed three runtime file hashes match the exact198-test version:

| Runtime file | SHA256 |
|---|---|
| case_budget_policy.py | `4818a95a032adeaaa6441a372a84a42cd330e47837676441310ed5ba9b2518ff` |
| cohorts.py | `fa385646d148652d55d7f61b6e639066696ade663be5e0837a1615032f79170a` |
| cohort_worker.py | `638e78f0e6dc682ad925700462699a2205582cfeb19d6ad42503bb91b753953f` |

The deployment compared original specs, registry and source-contract hashes and the accumulated source/publication/transfer charges at policy enrollment: all were preserved. The research worker is active; the original clinical5005 service was not restarted. Existing grants and signed registration receipts were not rewritten to pretend their old embedded caps had changed.

Three signed policy notices were actually delivered to217 research-dev under `~/ops-status/dicom-budget-policies`, owned by UID1003 with mode0600. They supplement the original receipts using the same original spec SHA and the active policy digest; the active `source_status.budget_policy` reports effective cumulative limits. Signed registration receipts, late signed ACK reconciliation and the local approval status have completed their receipt closure. This confirms registration and policy delivery, not completion of image acquisition, project QC or permission to train.

At the recorded acceptance snapshot, X-ray from193 remained `CLINICAL_QUEUE_BUSY` and `NEEDS_RESOURCE_DECISION`. A user decision may approve bounded waiting within the existing scope, without preempting clinical work or deleting source data. It has not been silently approved by this documentation update. Physical space/backpressure, malformed or oversized cases, expiry, source failure and unknown outcomes remain explicit reasons to pause or reconcile. Normal approved cases do not need another fabricated per-file human review.

Approval control is independent of model availability. The current193:9997 endpoint is `NOT_CHAT_CAPABLE`, so it is not a working chat fallback; model catalog readiness alone does not prove successful inference. The authenticated local manual page at `http://127.0.0.1:8789/` remains the approval fallback when models cannot serve. This document exposes no authentication token or private case/task identifiers.
