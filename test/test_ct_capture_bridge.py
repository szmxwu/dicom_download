"""Source-side contract tests with generated CT series and no PACS connection."""

from pathlib import Path
import hashlib
import json
import os
import shutil
import subprocess
import sys
from types import SimpleNamespace
import zipfile

import nibabel as nib
import numpy as np
import pytest
from pydicom.dataset import FileMetaDataset
from pydicom.uid import CTImageStorage, ExplicitVRLittleEndian, generate_uid

from src.core import convert
from src.core.preview import generate_series_preview
from src.research_export import ct_capture_bridge as bridge
from src.research_export.cohort_source import extract_research_files
from src.research_export.cohort_worker import CohortWorker
from src.research_export.cohorts import CohortDenied, atomic, canonical, read_json
from src.utils.cache import get_cache_dir
from src.utils.packaging import create_result_zip
from test_cta_geometry_regression import datasets
from test_research_cohorts import cohort, start, FakeLegacy
from test_source_contract import install_contract


OPTIONS = {"output_format": "nifti", "auto_metadata": True, "auto_organize": True, "exclude_derived": True}


@pytest.fixture
def site(tmp_path, monkeypatch):
    scope = {"project_id": "research_agent", "source_id": "dicoma800", "cohort_id": "c" * 32, "case_id": "a" * 32}
    request_key = tmp_path / "request.key"
    request_key.write_bytes(b"k" * 32)
    request_key.chmod(0o600)
    uid_key = tmp_path / "uid.key"
    uid_key.write_bytes(b"q" * 32)
    uid_key.chmod(0o600)
    signing_key = tmp_path / "signing.key"
    subprocess.run(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(signing_key)], check=True)
    signing_key.chmod(0o600)
    public_key = tmp_path / "site.pub"
    subprocess.run(["openssl", "pkey", "-in", str(signing_key), "-pubout", "-out", str(public_key)], check=True)
    runner = tmp_path / "capture"
    capture_root = Path(os.environ.get("RESEARCH_AGENT_CAPTURE_ROOT", Path(__file__).resolve().parents[2] / "research_agent"))
    runner.write_text(f"#!{sys.executable}\nimport sys\nsys.path.insert(0,{str(capture_root / 'src')!r})\n"
                      "from research_agent.ct_capture import main\nraise SystemExit(main())\n")
    runner.chmod(0o700)
    settings = {"source_id": scope["source_id"], "request_key": str(request_key), "evidence_public_key": str(public_key),
                "uid_key": str(uid_key), "signing_key": str(signing_key), "runner": str(runner)}
    config = tmp_path / "site.json"
    atomic(config, settings)
    monkeypatch.setenv("RESEARCH_CT_CAPTURE_CONFIG", str(config))
    worker = {k: settings[k] for k in ("request_key", "evidence_public_key")}
    worker["cohorts"] = [scope["cohort_id"]]
    return scope, worker, signing_key, capture_root


def signed_fixture(signing_key, scope, native):
    statement = {"recipe": bridge.RECIPE, "scope": scope, "native_sha256": hashlib.sha256(native).hexdigest(),
                 "numeric_sha256": "d" * 64, "proof": {"series_ref": "1" * 64, "sample_list_sha256": "1" * 64,
                     "checked_planes": 3, "checked_voxels": 75, "total_planes": 5, "max_center_error_mm": 0, "max_hu_error": 0,
                     "whole_series_acquisition": {"members_sha256": "5" * 64, "verified_planes": 5,
                                                  "refs": {"IrradiationEventUID": "b" * 64}}}}
    document = signing_key.parent / "test-signing.json"
    document.write_bytes(bridge._json(statement))
    signature = subprocess.check_output(["openssl", "pkeyutl", "-sign", "-rawin", "-inkey", str(signing_key),
                                         "-in", str(document)])
    return {**statement, "signature": signature.hex()}


def test_submission_is_bound_to_one_loopback_case_and_separate_cache(site, tmp_path):
    scope, worker, _, _ = site
    ticket = bridge.worker_request((scope, worker), "TEST_CASE", clock=lambda: 1000)
    credentials = bridge.authorize_request(ticket, "TEST_CASE", OPTIONS, "127.0.0.1", clock=lambda: 1000)
    later = bridge.worker_request((scope, worker), "TEST_CASE", clock=lambda: 1010)
    assert credentials[:2] == bridge.authorize_request(later, "TEST_CASE", OPTIONS, "::1", clock=lambda: 1010)[:2]
    assert get_cache_dir(tmp_path, "TEST_CASE", OPTIONS) != get_cache_dir(
        tmp_path, "TEST_CASE", OPTIONS, capture_identity=credentials[:2])
    for value, accession, options, caller, clock in (
            (ticket, "OTHER", OPTIONS, "127.0.0.1", 1000),
            (ticket, "TEST_CASE", OPTIONS, "192.0.2.4", 1000),
            (ticket, "TEST_CASE", {**OPTIONS, "auto_organize": False}, "127.0.0.1", 1000),
            (ticket, "TEST_CASE", OPTIONS, "127.0.0.1", 1300),
            ({**ticket, "scope": {**scope, "case_id": "f" * 32}}, "TEST_CASE", OPTIONS, "127.0.0.1", 1000)):
        with pytest.raises(CohortDenied):
            bridge.authorize_request(value, accession, options, caller, clock=lambda: clock)


def test_worker_delivers_only_signed_capture_for_its_original_volume(cohort, site, tmp_path):
    config, spec = cohort
    scope, policy, signer, _ = site
    spec.update(scope)
    del spec["case_id"]
    spec["backend"] = "legacy_http"
    spec["cases"] = [{"case_id": scope["case_id"], "accession": "SYNTHETIC_CASE_0"}]
    config.update(site_source_id=scope["source_id"], ct_capture=policy)
    install_contract(config, spec, formats=[".nii.gz"])
    data_path = tmp_path / "input.nii.gz"
    nib.save(nib.Nifti1Image(np.arange(120, dtype=np.int16).reshape(4, 5, 6), np.eye(4)), data_path)
    native = data_path.read_bytes()
    receipt = signed_fixture(signer, scope, native)

    class Site(FakeLegacy):
        def submit(self, accession, profile, *, capture_request):
            self.capture = bridge.authorize_request(capture_request, accession, OPTIONS, "127.0.0.1")
            return super().submit(accession, profile)

        def download(self, task, path, limit, charge):
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("series/first.nii.gz", native)
                archive.writestr("series/first.nii.gz" + bridge.SIDECAR, json.dumps(receipt))
                archive.writestr("other/second.nii.gz", native)
                archive.writestr("other/second.nii.gz" + bridge.SIDECAR,
                                 json.dumps({**receipt, "scope": {**scope, "case_id": "f" * 32}}))
                archive.writestr("private.dcm", b"synthetic source identifier")
            raw = Path(path).read_bytes()
            charge(len(raw))
            atomic(Path(path).with_suffix(".version.json"),
                   {"task_id": task, "etag": '"' + hashlib.sha256(raw).hexdigest() + '"', "bytes": len(raw)})
            return len(raw)

    cid, control = start(config, spec)
    source = Site()
    worker = CohortWorker(config, source, root_owned=False)
    for _ in range(3):
        worker.tick()
    row = worker.ledger.state(cid)["cases"][0]
    assert row["state"] == "PUBLISHED", row
    assert len(source.submissions) == 1 and source.capture[0] == scope
    export = Path(config["exports"]) / "published" / row["export_id"]
    manifest = read_json(export / "manifest.json")
    assert len(manifest["artifacts"]) == 2
    assert [a["ct_capture"] for a in manifest["artifacts"] if "ct_capture" in a] == [receipt]
    assert all(a["format"] == ".nii.gz" for a in manifest["artifacts"])
    assert "private.dcm" not in (export / "manifest.json").read_text()
    assert control.public(cid, spec["certificate_sha256"])["state"] == "COMPLETE"
    assert len(list((export / "artifacts").iterdir())) == 2


@pytest.mark.parametrize("method", ["dcm2niix", "python_libs"])
def test_converter_captures_real_series_before_deleting_dicom(method, site, cohort, tmp_path):
    scope, worker, _, capture_root = site
    if not (capture_root / "src/research_agent/ct_capture.py").is_file():
        pytest.skip("Research Agent capture component is not installed in this isolated checkout")
    ticket = bridge.worker_request((scope, worker), "TEST_CASE")
    session = bridge.authorize_request(ticket, "TEST_CASE", OPTIONS, "127.0.0.1")
    parent = tmp_path / "originals"
    folder = parent / "ct"
    folder.mkdir(parents=True)
    study, series, event, frame = (generate_uid() for _ in range(4))
    originals = []
    for index, item in enumerate(datasets(7)):
        pixels = np.repeat(np.repeat(item.pixel_array, 8, axis=0), 8, axis=1)
        item.Rows, item.Columns = pixels.shape
        item.PixelData = pixels.tobytes()
        item.StudyInstanceUID, item.SeriesInstanceUID = study, series
        item.IrradiationEventUID, item.FrameOfReferenceUID = event, frame
        item.SOPClassUID, item.SOPInstanceUID = CTImageStorage, generate_uid()
        item.ImageType = ["ORIGINAL", "PRIMARY", "AXIAL"]
        item.RescaleType, item.RescaleIntercept, item.RescaleSlope = "HU", -1024, 1
        item.Manufacturer, item.ManufacturerModelName = "UIH", "uCT 760"
        item.ConvolutionKernel, item.SliceThickness = "B_SOFT_B", "1.0"
        item.SeriesNumber, item.InstanceNumber = 3, index + 1
        meta = FileMetaDataset()
        meta.TransferSyntaxUID = ExplicitVRLittleEndian
        meta.MediaStorageSOPClassUID, meta.MediaStorageSOPInstanceUID = item.SOPClassUID, item.SOPInstanceUID
        item.file_meta = meta
        path = folder / f"slice{index}.dcm"
        item.save_as(path, enforce_file_format=True)
        originals.append(str(path))
    client = SimpleNamespace(research_ct_capture=session, _sanitize_folder_name=lambda name: name,
                             _ensure_metadata_cache=lambda *args: None, _record_orientation_check=lambda *args: None)
    run = getattr(convert, "convert_with_" + method)
    result = run(client, str(folder), "ct", dicom_files=originals, modality="CT")
    assert result["success"], result
    assert not list(folder.glob("*.dcm"))
    candidates = [p for p in folder.iterdir() if p.name.endswith(bridge.NIFTI_SUFFIXES)]
    assert len(candidates) == 1
    proof = read_json(folder / (candidates[0].name + bridge.SIDECAR))
    assert proof["proof"]["whole_series_acquisition"]["verified_planes"] == 7
    assert proof["recipe"] == bridge.RECONSTRUCTION_RECIPE
    assert proof["reconstruction"] == {"manufacturer": "UIH", "scanner_model": "uCT 760", "kernel": "B_SOFT_B",
                                       "slice_thickness_mm": 1.0}
    assert event not in json.dumps(proof)
    preview = generate_series_preview(str(folder), "ct", result, item, "CT", lambda name: name,
                                      on_ct_preview=lambda volume, png: bridge.record_preview(client, volume, png))
    assert preview is not None
    preview_path = Path(preview)
    preview_proof = read_json(preview_path.with_name(preview_path.name + bridge.PREVIEW_SIDECAR))
    assert preview_proof["volume_sha256"] == hashlib.sha256(candidates[0].read_bytes()).hexdigest()
    key, _ = bridge._public_key(worker["evidence_public_key"])
    with pytest.raises(CohortDenied, match="CT_PREVIEW_RECEIPT"):
        bridge.verify_preview(preview_proof, scope, "0" * 64, key)
    companion = folder / "companion.nii.gz"
    primary = nib.load(candidates[0])
    nib.save(nib.Nifti1Image(np.asarray(primary.dataobj, dtype=np.int16) + 1, primary.affine), companion)
    archive = create_result_zip(str(parent), "proof", str(tmp_path))
    extracted = extract_research_files(archive, tmp_path / "extracted", 4 * 1024**2, capture_site=(scope, worker))
    assert len(extracted) == 3
    assert [row["ct_capture"] for row in extracted if "ct_capture" in row] == [proof]
    assert [row["ct_preview"] for row in extracted if "ct_preview" in row] == [preview_proof]

    config, spec = cohort
    spec.update({k: value for k, value in scope.items() if k != "case_id"}, backend="legacy_http",
                cases=[{"case_id": scope["case_id"], "accession": "TEST_CASE"}])
    config.update(site_source_id=scope["source_id"], ct_capture=worker)
    install_contract(config, spec, formats=[".nii", ".nii.gz", ".png"])
    case_id, _ = start(config, spec)

    class ConvertedSource(FakeLegacy):
        def submit(self, accession, profile, *, capture_request):
            assert bridge.authorize_request(capture_request, accession, OPTIONS, "127.0.0.1")[:2] == session[:2]
            return super().submit(accession, profile)

        def download(self, task, path, limit, charge):
            data = Path(archive).read_bytes()
            charge(len(data))
            Path(path).write_bytes(data)
            atomic(Path(path).with_suffix(".version.json"),
                   {"task_id": task, "etag": '"fixture-zip"', "bytes": len(data)})
            return len(data)

    executor = CohortWorker(config, ConvertedSource(), root_owned=False)
    for _ in range(3):
        executor.tick()
    delivery, = executor.ledger.state(case_id)["cases"]
    assert delivery["state"] == "PUBLISHED", delivery
    exported = Path(config["exports"]) / "published" / delivery["export_id"]
    manifest = read_json(exported / "manifest.json")
    artifact, = [a for a in manifest["artifacts"] if "ct_capture" in a]
    assert artifact["ct_capture"] == proof
    thumb, = [a for a in manifest["artifacts"] if a["format"] == ".png"]
    assert thumb["source_artifact_id"] == artifact["artifact_id"]
    assert len(thumb["preview_evidence_sha256"]) == 64 and preview_path.name not in json.dumps(thumb)

    # Arrange the exact files and manifest as received by research-fetch on 217.
    workspace, downloads = tmp_path / "receiver", tmp_path / "downloads"
    workspace.mkdir(mode=0o700)
    target = downloads / manifest["export_id"] / artifact["file"]
    target.parent.mkdir(parents=True)
    for a in manifest["artifacts"]:
        shutil.copyfile(exported / "artifacts" / a["file"], target.parent / a["file"])
    shutil.copyfile(exported / "manifest.json", workspace / ("dicom-manifest-" + delivery["manifest_sha256"] + ".json"))
    verified = subprocess.check_output([sys.executable, "-B", "-c", """
import json, sys
from pathlib import Path
from research_agent.dicom_worker import bind_previews, cached_manifest, verified_files
workspace, downloads = map(Path, sys.argv[1:3])
export = json.loads(sys.argv[3])
manifest = cached_manifest(workspace, export)
assets, truncated = verified_files(downloads, export, manifest)
assert not truncated
preview, = [row for row in bind_previews(assets) if row['role'] == 'preview']
assert preview['preview_binding'] == 'bound'
print(preview['source_artifact_id'])
""", str(workspace), str(downloads), json.dumps({k: delivery[k] for k in ("export_id", "manifest_sha256")}
                                                 | {k: scope[k] for k in ("project_id", "cohort_id")})],
        env={**os.environ, "PYTHONPATH": str(capture_root / "src")}, text=True)
    assert verified.strip() == artifact["artifact_id"]
    inventory = {"partial": False, "exports": [{k: delivery[k] for k in ("export_id", "manifest_sha256")}
                  | {k: scope[k] for k in ("project_id", "cohort_id")}]}
    inventory_ref = "dicom-images-" + hashlib.sha256(canonical(inventory)).hexdigest()[:32]
    atomic(workspace / (inventory_ref + ".json"), inventory)
    image_set = {"files": [{**artifact, "role": "source_image", "path": str(target),
                            "export_id": manifest["export_id"], "cohort_id": scope["cohort_id"]}],
                 "partial": False, "image_inventory_ref": inventory_ref}
    image_ref = "image-set-" + hashlib.sha256(canonical(image_set)).hexdigest()[:32]
    atomic(workspace / (image_ref + ".json"), image_set)
    admitted = subprocess.check_output([sys.executable, "-B", "-m", "research_agent.ct_capture", "accept",
        "--workspace", str(workspace), "--export-id", manifest["export_id"], "--image-set-ref", image_ref,
        "--source-public-key", worker["evidence_public_key"], "--source-key-sha256", session[1],
        "--hu-output", str(workspace / "hu.json"), "--download-root", str(downloads)],
        env={**os.environ, "PYTHONPATH": str(capture_root / "src")})
    assert json.loads(admitted)["data"]["verified_series"] == 1
