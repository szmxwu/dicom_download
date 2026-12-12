"""Recover CT evidence for an already confirmed export, using its original approval."""

import argparse
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import stat
import time
from zipfile import ZipFile, BadZipFile

from . import case_budget_policy, ct_capture_bridge as bridge, source_contract
from .capture_delivery import RECIPE, publish_addendum
from .cohort_source import ZipMetadataReader
from .cohort_worker import CohortWorker
from .cohorts import CohortDenied, FP, atomic, canonical, identifier, read_json


def require(condition, error):
    if not condition:
        raise CohortDenied(error)


def original(worker, cohort_id, case_id):
    spec = worker.spec(identifier(cohort_id))
    registered = worker.ledger.state(cohort_id)
    require(not registered["cancelled"] and time.time() < registered["lease_until"], "CT_REPLAY_LEASE")
    matches = [case for case in registered["cases"] if case["case_id"] == identifier(case_id)]
    require(len(matches) == 1, "CT_REPLAY_CASE")
    row, = matches
    ack = row.get("delivery_ack")
    require(row["state"] == "PUBLISHED" and isinstance(ack, dict)
            and isinstance(row.get("manifest_sha256"), str) and FP.fullmatch(row["manifest_sha256"])
            and all(key in row and row[key] == ack.get(key) for key in ("grant_id", "export_id", "manifest_sha256")),
            "CT_REPLAY_DELIVERY")
    site = bridge.worker_site(worker.c, spec, row)
    require(site is not None and source_contract.select(worker, spec) is not None, "CT_REPLAY_SCOPE")
    accession, = (case["accession"] for case in spec["cases"] if case["case_id"] == case_id)
    evidence = {"scope": site[0], "export_id": identifier(row["export_id"]),
                "manifest_sha256": row["manifest_sha256"]}
    return spec, evidence, site, accession


def collect(source, version, scope, settings, charge):
    validated = {}
    key, _ = bridge._public_key(settings["evidence_public_key"])
    reader = ZipMetadataReader(source, version, charge=charge, max_requests=512)
    with ZipFile(reader) as archive:
        members = archive.infolist()
        entries = {item.filename: item for item in members}
        require(len(members) == len(entries) and 0 < len(entries) <= 20000, "CT_REPLAY_ARCHIVE")
        candidates = [item for item in members if item.filename.endswith(bridge.SIDECAR)]
        require(len(candidates) <= bridge.MAX_CASE_CAPTURES, "CT_REPLAY_ARCHIVE")
        for item in candidates:
            path = PurePosixPath(item.filename)
            native_name = item.filename.removesuffix(bridge.SIDECAR)
            native = entries.get(native_name)
            mode = item.external_attr >> 16
            if (path.is_absolute() or ".." in path.parts or "\\" in item.filename
                    or stat.S_IFMT(mode) not in (0, stat.S_IFREG) or native is None or native.is_dir()
                    or not native_name.endswith(bridge.NIFTI_SUFFIXES)
                    or not 0 < item.file_size <= bridge.MAX_RECEIPT):
                continue
            try:
                receipt = json.loads(archive.read(item))
            except (ValueError, BadZipFile):
                continue
            if not isinstance(receipt, dict):
                continue
            try:
                bridge.verify_receipt(receipt, scope, receipt.get("native_sha256"), key)
            except CohortDenied:
                continue
            # Keep only the signed statement. ZIP member names can carry clinical identifiers.
            validated[sha256(canonical(receipt)).hexdigest()] = receipt
    return [validated[key] for key in sorted(validated)]


def _summary(state, result=None):
    if result is None:
        return {"state": state}
    return {"state": state, "addendum_sha256": sha256(canonical(result)).hexdigest(),
            "verified_series": len(result["captures"])}


def step(worker, cohort_id, case_id, *, publish_only=False):
    spec, origin, site, accession = original(worker, cohort_id, case_id)
    deliver = worker.c.get("ct_capture_delivery") is True
    require(not publish_only or deliver, "CT_CAPTURE_DELIVERY_SCOPE")
    root = worker.root / "capture-addenda"
    directory = root / cohort_id / case_id
    for directory_path in (root, root / cohort_id, directory):
        directory_path.mkdir(mode=0o700, exist_ok=True)
        info = directory_path.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077,
                "CT_REPLAY_SCOPE")
    _flags = os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW
    fd = os.open(root / "source.lock", _flags, 0o600)
    with os.fdopen(fd, "ab") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return _summary("busy")
        result = _step(worker, spec, origin, site, accession, directory, publish_only=publish_only)
        if deliver and result["state"] == "completed":
            packet = read_json(directory / "capture-addendum.json", root_owned=worker.root_owned)
            _, current, _, _ = original(worker, cohort_id, case_id)
            require(current == origin, "CT_REPLAY_CHANGED")
            publish_addendum(worker, packet, origin, site[1])
        return result


def _step(worker, spec, origin, site, accession, directory, *, publish_only=False):
    ledger = directory / "state.json"
    output = directory / "capture-addendum.json"
    if output.exists():
        previous = read_json(output, root_owned=worker.root_owned)
        require(all(previous.get(name) == value for name, value in origin.items()), "CT_REPLAY_CHANGED")
        return _summary("completed" if previous["captures"] else "no_evidence", previous)
    if publish_only:
        return _summary("waiting_for_evidence")
    source = worker.source_for(spec)
    record = read_json(ledger, root_owned=worker.root_owned) if ledger.exists() else {"origin": origin, "state": "ready"}
    require(record.get("origin") == origin, "CT_REPLAY_CHANGED")
    state = record["state"]
    if state == "ready":
        if source.busy():
            return _summary("waiting_for_source")
        worker.capacity(spec)
        proof = bridge.worker_request(site, accession)
        atomic(ledger, {"origin": origin, "state": "submitting"})
        task = source.submit(accession, spec["profile"], capture_request=proof)
        atomic(ledger, {"origin": origin, "state": "submitted", "task": task})
        return _summary("submitted")
    if state == "submitting":
        return _summary("submission_unconfirmed")
    if state == "unavailable":
        return _summary(state)
    require(state == "submitted" and isinstance(record.get("task"), str), "CT_REPLAY_CHANGED")
    progress = source.status(record["task"])
    if progress in ("pending", "queued", "running"):
        return _summary("in_progress")
    if progress != "completed":
        atomic(ledger, {**record, "state": "unavailable"})
        return _summary("unavailable")
    version = source.describe(record["task"], spec["max_case_bytes"])
    if "version" in record:
        require(record["version"] == version, "CT_REPLAY_ARCHIVE")
    else:
        atomic(ledger, {**record, "version": version})
    limits = case_budget_policy.effective_limits(worker.c, spec, worker.root_owned)

    def charge(size):
        original(worker, spec["cohort_id"], origin["scope"]["case_id"])
        worker.ledger.reserve(spec, "source", size, effective_limits=limits)

    captures = collect(source, version, *site, charge)
    _, current, _, _ = original(worker, spec["cohort_id"], origin["scope"]["case_id"])
    require(current == origin, "CT_REPLAY_CHANGED")
    pack = {"recipe": RECIPE, **origin, "source_version_sha256": sha256(canonical(version)).hexdigest(),
            "captures": captures}
    atomic(output, pack)
    return _summary("completed" if captures else "no_evidence", pack)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--cohort-id", required=True)
    parser.add_argument("--case-id", required=True)
    parser.add_argument("--publish-only", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    try:
        config = read_json(args.config, root_owned=True)
        require((Path(config["state"]) / "cohorts.sqlite").is_file(), "CT_REPLAY_SCOPE")
        worker = CohortWorker(config, recover=False)
        result = step(worker, args.cohort_id, args.case_id, publish_only=args.publish_only)
    except (OSError, ValueError, TypeError, KeyError, CohortDenied) as error:
        print(json.dumps({"ok": False, "error": str(error) if isinstance(error, CohortDenied) else "CT_REPLAY_UNAVAILABLE"}))
        return 1
    print(json.dumps({"ok": True, "data": result}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
