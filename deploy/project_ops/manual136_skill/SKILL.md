---
name: dicom136-manual-staging
description: Route current H136 Ubuntu DICOM updates to the three-server release workflow. Reference the former Windows SMB staging process only for historical receipts.
---

For current H136 Ubuntu updates, use the H136 section of `dicom193-project-maintenance` and `~/work/python/dicom_download/docs/H217_H136_RESEARCH_RELEASE_20261204.md`. H217 submits research modules to H211, H211 reviews and signs the candidate, and the H136 console operator activates it with `sudo dicom136-research-update`. Web updates use a separate signed upload through H211 and the idle-window updater. The old Windows SMB path below is historical.

## Former Windows workflow (reference only)

Run as research-dev on217:

```bash
dicom136 stage
dicom136 status RELEASE_SHA256
```

The default source is `~/work/python/dicom_download`. The client packs current src/static/templates/dicom_tags, selected root configuration/documentation and the Windows dcm2niix executable. It excludes `.env`, Git, runtime/download/result/log/input directories and private files; possible hardcoded credentials stop packaging. Review the intended source before sending. A rejected credential literal should be removed or replaced by a runtime setting, never bypassed by encoding it.

The existing inbox211 channel delivers the immutable package to211. A fixed ordinary-account staging service then copies it to:

`\\172.17.250.136\网络通信\dicom_download\from217\RELEASE_SHA256\project\`

The release folder includes `READY.json`, `MANIFEST.json` and English `READ_ME_FIRST.txt`. Success requires **STAGED_ONLY_MANUAL_COPY_REQUIRED**. `RECEIVED_BY_211_NOT_YET_STAGED` or `WAITING_FOR_STAGING_RECEIPT` only means delivery/staging is pending; query the same release rather than repeatedly creating packages. `WAITING_OR_REJECTED` includes a bounded error code; transport/share availability can recover automatically. Changed or conflicting staged bytes are not overwritten.

136's real execution directory is different. The human must review this exact release, copy its project files into that directory, preserve the real production `.env` and runtime data, and stop/start the application manually in a suitable maintenance window. Never report staging as deployed or running, copy credentials from the shared root, or use this channel to invoke Windows commands. New Windows dependencies/tools may need separate human installation.

217 receives no Windows credential or SMB mount and no new port445 exception. This relies on211's LAN services and the Windows SMB session, not Internet access. The same research-dev malware can submit source updates to this staging area; it cannot automatically modify/execute the real service, but a human copying a malicious update would still execute that code. The manual deployment boundary is therefore real and must be reported honestly.

The staging area keeps bounded versioned releases and never deletes existing source or server data. A retention-limit error needs cleanup of reviewed staging versions, not deletion of application results. Service and share mounts are enabled at WSL startup; cold boot availability of Windows authentication must be verified separately.
