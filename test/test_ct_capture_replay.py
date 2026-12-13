"""Recover only signed evidence from a completed cohort without publishing a second case."""

from hashlib import sha256
import io
import json
from pathlib import Path
import re
import time
import zipfile

import pytest

from src.research_export import ct_capture_bridge as bridge, ct_capture_replay as replay
from src.research_export.cohort_source import LegacySource
from src.research_export.cohort_worker import CohortWorker
from src.research_export.cohorts import CohortDenied, read_json
from test_ct_capture_bridge import OPTIONS, signed_fixture, site
from test_research_cohorts import cohort, start
from test_source_contract import install_contract


def test_legacy_source_submits_capture_only_to_loopback(monkeypatch):
    calls = []
    ticket = {"scope": {"source_id": "dicoma800"}}

    def reply(source, path, payload=None):
        if path == "/api/queue/status":
            return {"research_volume_version": 1}
        calls.append((source.BASE, path, payload))
        return {"task_id": "a" * 32}

    monkeypatch.setattr(LegacySource, "json", reply)
    local = LegacySource("dicoma800", local=True)
    assert local.submit("TEST_CASE", "nifti-v1", capture_request=ticket) == "a" * 32
    assert calls == [("http://127.0.0.1:5005", "/api/process/single",
                      {"accession_number": "TEST_CASE", "options": OPTIONS, "research_ct_capture": ticket})]
    with pytest.raises(CohortDenied, match="CT_CAPTURE_SCOPE"):
        LegacySource("dicoma800").submit("TEST_CASE", "nifti-v1", capture_request=ticket)
    assert len(calls) == 1


class EvidenceSource:
    def __init__(self, archive, *, lose_response=False):
        self.archive = archive
        self.lose_response = lose_response
        self.submissions = 0
        self.task = "1" * 32
        self.state = "running"
        self.is_busy = False
        self.BASE = "http://127.0.0.1:5005"
        self.opener = self
        self.served = 0

    def busy(self):
        return self.is_busy

    def submit(self, accession, profile, *, capture_request):
        assert profile == "nifti-v1"
        bridge.authorize_request(capture_request, accession, OPTIONS, "127.0.0.1")
        self.submissions += 1
        if self.lose_response:
            raise TimeoutError
        return self.task

    def status(self, task):
        assert task == self.task
        return self.state

    def describe(self, task, limit):
        assert task == self.task and len(self.archive) <= limit
        return {"task_id": task, "etag": '"evidence-fixture"', "bytes": len(self.archive)}

    def open(self, request, *, timeout):
        assert request.full_url == f"{self.BASE}/api/download/{self.task}/zip"
        assert request.get_header("If-match") == '"evidence-fixture"'
        match = re.fullmatch(r"bytes=(\d+)-(\d+)", request.get_header("Range"))
        lo, hi = map(int, match.groups())
        raw = self.archive[lo:hi + 1]
        self.served += len(raw)
        response = io.BytesIO(raw)
        response.status = 206
        response.headers = {"ETag": '"evidence-fixture"', "Content-Range": f"bytes {lo}-{hi}/{len(self.archive)}"}
        return response


def confirmed(cohort, site, *, lose_response=False, acknowledged=True):
    config, spec = cohort
    scope, options, signer, _ = site
    spec.update({key: value for key, value in scope.items() if key != "case_id"}, backend="legacy_http",
                cases=[{"case_id": scope["case_id"], "accession": "TEST_CASE"}])
    config.update(site_source_id=scope["source_id"], ct_capture=options)
    install_contract(config, spec, formats=[".nii.gz"])
    cohort_id, _ = start(config, spec)
    payload = io.BytesIO()
    native = b"fixture-original-volume" * 50000
    signed = signed_fixture(signer, scope, native)
    with zipfile.ZipFile(payload, "w") as bundle:
        bundle.writestr("private-path/series.nii.gz", native)
        bundle.writestr("private-path/series.nii.gz" + bridge.SIDECAR, json.dumps(signed))
        # A same-study-looking unsigned or altered sidecar cannot add evidence.
        bundle.writestr("private-path/second.nii.gz", native)
        bundle.writestr("private-path/second.nii.gz" + bridge.SIDECAR,
                        json.dumps({**signed, "numeric_sha256": "f" * 64}))
    source = EvidenceSource(payload.getvalue(), lose_response=lose_response)
    worker = CohortWorker(config, source=source, root_owned=False, recover=False)
    worker.ingest()
    case = {"case_id": scope["case_id"], "state": "PUBLISHED", "grant_id": "2" * 32,
            "export_id": "3" * 32, "manifest_sha256": "4" * 64}
    if acknowledged:
        case["delivery_ack"] = {k: case[k] for k in ("grant_id", "export_id", "manifest_sha256")}
    worker.ledger.update(cohort_id, case)
    return worker, source, scope, case, signed


def test_replay_only_reads_signed_sidecars_and_keeps_the_terminal_delivery(cohort, site):
    worker, source, scope, published, signed = confirmed(cohort, site)
    cohort_id, case_id = (scope[k] for k in ("cohort_id", "case_id"))
    source.is_busy = True
    assert replay.step(worker, cohort_id, case_id)["state"] == "waiting_for_source"
    assert source.submissions == 0
    source.is_busy = False
    assert replay.step(worker, cohort_id, case_id)["state"] == "submitted"
    assert replay.step(worker, cohort_id, case_id)["state"] == "in_progress"
    source.state = "completed"
    done = replay.step(worker, cohort_id, case_id)
    assert done["state"] == "completed" and done["verified_series"] == 1
    assert replay.step(worker, cohort_id, case_id) == done
    assert source.submissions == 1
    assert source.served < len(source.archive) // 10
    state = worker.ledger.state(cohort_id)
    assert state["cases"] == [published]
    assert state["source_bytes"] == source.served
    assert not list(Path(worker.c["grant_directory"]).glob("*.json"))
    receipt = worker.root / "capture-addenda" / cohort_id / case_id / "capture-addendum.json"
    addendum = read_json(receipt)
    assert addendum["captures"] == [signed]
    assert all(addendum[key] == published[key] for key in ("export_id", "manifest_sha256"))
    assert "private-path" not in receipt.read_text()
    assert "TEST_CASE" not in receipt.read_text()


def test_replay_rejects_unconfirmed_delivery_before_source_submission(cohort, site):
    worker, source, scope, *_ = confirmed(cohort, site, acknowledged=False)
    with pytest.raises(CohortDenied, match="CT_REPLAY_DELIVERY"):
        replay.step(worker, scope["cohort_id"], scope["case_id"])
    assert source.submissions == 0


def test_post_timeout_does_not_resubmit_the_same_evidence_request(cohort, site):
    worker, source, scope, *_ = confirmed(cohort, site, lose_response=True)
    with pytest.raises(TimeoutError):
        replay.step(worker, scope["cohort_id"], scope["case_id"])
    assert replay.step(worker, scope["cohort_id"], scope["case_id"])["state"] == "submission_unconfirmed"
    assert source.submissions == 1


def test_replay_requires_the_original_live_lease(cohort, site):
    worker, source, scope, *_ = confirmed(cohort, site)
    with worker.ledger.db() as db:
        db.execute("UPDATE cohorts SET lease=? WHERE id=?", (time.time() - 1, scope["cohort_id"]))
    with pytest.raises(CohortDenied, match="CT_REPLAY_LEASE"):
        replay.step(worker, scope["cohort_id"], scope["case_id"])
    assert source.submissions == 0
