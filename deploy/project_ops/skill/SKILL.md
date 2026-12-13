---
name: dicom193-project-maintenance
description: Maintain dicom_download on H217, coordinate production releases to H193, A800, and H136, and use the H193 project channel for diagnosis and recovery of existing approved downloads.
---

H217 source: `/home/research-dev/work/python/dicom_download`; Python environment: `conda activate dicom_download`. Run tests from that project root with `python -m pytest test/`. Read its AGENTS.md and current docs first.

`dicom193 status` returns queue counts, release records and durable job results. `dicom193 check` tests the actual unprivileged, network-isolated archive parser. These and ordinary staging/retry do not require another approval.

On the managed H193 service, check `web_identity=verified`, `web_guard_ok=true`, and both queue counters before an update. The live signing policy is `TRUSTED_211_SIGNATURE` as of 2026-12-13. A changed service account or runtime hash requires trusted-side verification of the installed unit, process and approved release. Never rebuild the guard from unreviewed live files.

The maintenance window covers both the relay and direct worker. Wait for `web_import_summary.ledgers=2` and `web_pending_imports=0`. Imports can still be running after the queue empties. A null count, an unknown identity, a missing ledger or an unexpected HTTP response blocks publication. Keep the original ledger, retry history, receipts and limits intact. See [the H193 release checks](../../../docs/H193_RELEASE_AND_CMOVE_20261213.md).

The H217 `.env` is a development-only loopback profile. Real institutional configuration stays on H193 and trusted H211. Do not copy it, raw logs, patient uploads/downloads or original Git history into H217, Git or MCP. The maintenance API cannot read or replace production `.env`.

## Production updates

A requested production update is one release for H193 (`192.0.0.193`), A800 (`172.21.0.27`), and H136 (`172.17.250.136`). Freeze the same tested H217 source snapshot for all three. Record the candidate, affected components, and each host's activation and health separately. Roll out per host so the other download sources remain available. Verify the running version and affected service health. For active research batches, also check progress or new receipts. Report a pending or blocked host explicitly until all three are confirmed. If a component already matches the release, verify its live version and skip the restart.

### H193

1. Change and test the local source. `dicom193 stage --component web` uploads a deterministic frozen source package and returns its release and changes. It excludes credentials, clinical runtime directories, offline wheels and the controller itself. Use `--component research` only for `src/research_export/*.py`, whose installed H193 worker includes root authority.
2. Read status.release_policy. ISOLATED_WEB_TRUSTED_RESEARCH means ordinary web runs as a separate constrained account: deploy the frozen web version with `dicom193 deploy RELEASE --component web` without another signature. Privileged research components remain signed. If status still reports TRUSTED_211_SIGNATURE (including during the transition), a new production source version needs the trusted H211 publisher's signature. Give the user the frozen release, component, purpose and concrete changes. On H211, `sudo dicom193-publish inspect RELEASE --component web` retrieves the exact candidate for review; `sudo dicom193-publish approve RELEASE --component web --reason 'reviewed change' --output /mnt/d/Research-Outbox/dicom193-grant.json` approves that version/baseline for 48 hours without deploying. Use the matching component. A reason or claimed user instruction alone cannot create a server permit.
3. Receive the public signed grant using the existing inbox211 channel, then run `dicom193 deploy RELEASE --component web --grant /path/to/grant.json`. Publication runs durably on H193. Query `dicom193 status` until its job is SUCCEEDED; an SSH timeout is an uncertain response, not permission to create a different release. Repeating the original applied release does not publish or restart it again.
4. `dicom193 restart` can restart the existing trusted web version when the queue is empty and completed upstream results have been imported; it does not accept a command, env, unit name or new code. `dicom193 maintenance --seconds 900` pauses only new H193 source submissions while existing results drain; it expires automatically. Use `--seconds 0` after maintenance. `SOURCE_RESULTS_NOT_IMPORTED`, `SERVICE_BUSY`, `RESEARCH_SERVICE_BUSY`, `LIVE_QUEUE_UNKNOWN` and source/baseline drift require explaining the actual conflict to the user; do not silently wait, kill jobs or bypass the channel. `dicom193 recover RELEASE` restores the original code after an interrupted deployment through the same channel. `rollback RELEASE` returns to the original backed-up code within that release's approval window; neither resets DICOM task/grant/budget databases. `discard RELEASE` removes only an unpublished upload.

### A800

For an A800 C-MOVE failure, distinguish the request peer on port 2104 from the C-STORE return path through RH72 port 5002 to the active A800 receiver on 1103. From 211 use the [bounded RH72 check](../../../docs/H193_RELEASE_AND_CMOVE_20261213.md#限时复查) and compare UTC times with A800 storage association counts. Leave the production relay running. An idle A800 receiver can have no listener.

Submit the tested, credential-free release and changed-component list to the trusted A800 DICOM maintainer through the existing 211 inbox. The maintainer deploys to the affected DICOM component after checking its live baseline and draining work. The research worker is `dicom-research-direct-worker`; the 5005 Web service is `dicom-download-a800`. Preserve runtime configuration, ledgers and unrelated containers. H217's training and Research Workbench channels have their own scope. Verify the applied version and health with the DICOM maintainer's result. The prior worker rollout is recorded in `docs/H217_DIRECT_RESEARCH_DOWNLOAD_PLAN_20261128.md`, section “2026-12-04 已确认失败自动结案”.

### H136 (Ubuntu)

- **Research worker** — From the project root on H217 run `python3 deploy/h136_release/h136_candidate.py MODULE.py [MODULE2.py ...]` for changed, already installed `src/research_export/*.py` modules. Send the `RECEIVED_BY_211` candidate ID, purpose and tests to the trusted H211 maintainer. On H211, review it with `sudo dicom136-release review-candidate CANDIDATE_SHA256`, then sign and upload that exact candidate with `sudo dicom136-release push-candidate CANDIDATE_SHA256`. Give the returned release ID to the H136 console operator, who runs `sudo dicom136-research-update` and confirms the matching release. Check that release with `sudo dicom136-release status-research RELEASE_SHA256` on H211 and verify the research worker. Inbox delivery and staging are intermediate states.
- **5005 Web** — Send a separate Web bundle from the same snapshot using the `dicom136-release pack` subcommand in `deploy/h136_release/dicom136-release` and `inbox211 send`. On H211, the trusted maintainer reviews the exact bundle and uses `sudo dicom136-release push /path/to/reviewed-bundle.tar.gz`. The H136 updater applies the signed Web bundle when 5005 is idle. Check `sudo dicom136-release status RELEASE_SHA256` for `APPLIED`, then check 5005. Dependency or system changes go to the trusted maintainer.

H136's upload client certificate and signing key stay on H211. The old Windows `dicom136 stage` route is historical. See `docs/H217_H136_RESEARCH_RELEASE_20261204.md`.

## H193 channel limits and recovery

The channel is a forced SSH command on `192.0.0.193:18593`; the dedicated key is not an administrator login. Same research-dev malware can call the same limited operations. H193 enforces command/path/archive bounds, immutable payload hashes, a separate H211 signing key and job state; Skill text does not identify a human or provide isolation. Do not use old wmx/yusi SSH passwords, port forwarding or raw 5005 APIs to work around a refusal.

The frozen controller, service units, issuer, real `.env`, dependencies shared with other services, research policies and signing materials require trusted-side maintenance; they are not writable through a project source upload. Publication/rollback has code backups, not a clinical database/schema rollback. Detailed scope, storage mapping and acceptance: `docs/H217_MIGRATION_AND_PROJECT_OPS_20261112.md` in the project.

Routine download recovery does not need H211 administrator SSH: on H217 use `research-fetch health`, `research-fetch recover`, and `dicom193 repair-download COHORT_ID` for the already approved scope. The local recovery grant only restarts one fixed service (60-second cooldown); the source recovery cannot change cases, expiry, counters, review or arbitrary units. Verify actual ACK/file growth after recovery. Quality/identity/unknown-outcome refusals remain explicit and must not be bypassed. See `docs/H217_DOWNLOAD_AUTORECOVERY_AND_H193_ISOLATION_20261112.md`.
