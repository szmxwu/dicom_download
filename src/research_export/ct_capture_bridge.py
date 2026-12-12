"""Carry CT source evidence through the approved, source-local NIfTI workflow."""

import hashlib
import hmac
import json
import logging
import math
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from zipfile import BadZipFile

from .cohorts import CohortDenied, SOURCES


logger = logging.getLogger("DICOMApp")
SCOPE_FIELDS = {"project_id", "source_id", "cohort_id", "case_id"}
RECIPE = "ct-source-capture-v1"
RECONSTRUCTION_RECIPE = "ct-source-capture-v2"
SIDECAR = ".ct-capture.json"
PREVIEW_RECIPE = "ct-source-preview-v1"
PREVIEW_SIDECAR = ".ct-preview.json"
MAX_RECEIPT = 4096
MAX_CASE_CAPTURES = 128
REQUEST_LIFETIME = 300
IDENTIFIER = re.compile(r"[a-f0-9]{32}\Z")
HASH = re.compile(r"[a-f0-9]{64}\Z")
SIGNATURE = re.compile(r"[a-f0-9]{128}\Z")
ACQUISITION_TAGS = {"AcquisitionUID", "IrradiationEventUID"}
NIFTI_SUFFIXES = (".nii", ".nii.gz")
ED25519_PUBLIC_DER = bytes.fromhex("302a300506032b6570032100")
FORCE_MODEL = ("SIEMENS", "SOMATOM Force")
RECONSTRUCTION_KERNELS = {("UIH", "uCT 760"): {"B_SOFT_B", "B_VSHARP_C"},
                          ("GE MEDICAL SYSTEMS", "Optima CT680 Series"): {"STANDARD", "LUNG"},
                          FORCE_MODEL: {"Br40d", "Bl57d"},
                          ("Siemens Healthineers", "SOMATOM go.Fit"): {"Br40f", "Bl56f"}}


def _require(condition, error):
    if not condition:
        raise CohortDenied(error)


def _matches(value, pattern):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def _protected_bytes(value, limit, *, secret=False):
    _require(isinstance(value, (str, Path)) and Path(value).is_absolute(), "CT_CAPTURE_CONFIG")
    try:
        fd = os.open(value, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            _require(stat.S_ISREG(info.st_mode) and not info.st_mode & 0o022
                     and (not secret or not info.st_mode & 0o007) and 0 < info.st_size <= limit, "CT_CAPTURE_CONFIG")
            return stream.read(limit + 1)
    except OSError as exc:
        raise CohortDenied("CT_CAPTURE_CONFIG") from exc


def _control_key(path):
    key = _protected_bytes(path, 32, secret=True)
    _require(len(key) == 32, "CT_CAPTURE_CONFIG")
    return key


def _public_key(path):
    pem = _protected_bytes(path, MAX_RECEIPT)
    key = _openssl(["pkey", "-pubin", "-outform", "DER"], pem, "CT_CAPTURE_CONFIG")
    _require(len(key) == len(ED25519_PUBLIC_DER) + 32 and key.startswith(ED25519_PUBLIC_DER), "CT_CAPTURE_CONFIG")
    return key, hashlib.sha256(key).hexdigest()


def _scope(value):
    _require(isinstance(value, dict) and set(value) == SCOPE_FIELDS and value["project_id"] == "research_agent"
             and isinstance(value["source_id"], str) and value["source_id"] in SOURCES
             and all(_matches(value[name], IDENTIFIER) for name in ("cohort_id", "case_id")), "CT_CAPTURE_SCOPE")
    return value


def _signature(scope, accession, expires, key):
    return hmac.new(key, _json([RECIPE, scope, accession, expires]), hashlib.sha256).hexdigest()


def worker_site(config, spec, row):
    """Select only opted-in cohorts on their already-approved direct source."""
    settings = config.get("ct_capture")
    if settings is None or spec.get("project_id") != "research_agent" or spec.get("profile") != "nifti-v1":
        return None
    _require(isinstance(settings, dict) and set(settings) == {"cohorts", "request_key", "evidence_public_key"}
             and isinstance(settings["cohorts"], list) and all(_matches(key, IDENTIFIER) for key in settings["cohorts"]),
             "CT_CAPTURE_CONFIG")
    source_id = spec.get("source_id")
    if (spec.get("backend") != "legacy_http" or spec["cohort_id"] not in settings["cohorts"]
            or source_id != config.get("site_source_id") or row.get("acquisition_source_id", source_id) != source_id):
        return None
    scope = _scope({"project_id": spec["project_id"], "source_id": source_id,
                    "cohort_id": spec["cohort_id"], "case_id": row["case_id"]})
    return scope, settings


def worker_request(site, accession, *, clock=time.time):
    if site is None:
        return None
    scope, settings = site
    expires = int(clock()) + REQUEST_LIFETIME
    return {"scope": scope, "expires_at": expires,
            "signature": _signature(scope, accession, expires, _control_key(settings["request_key"]))}


def authorize_request(request, accession, options, remote_addr, *, clock=time.time):
    _require(remote_addr in ("127.0.0.1", "::1") and isinstance(request, dict)
             and set(request) == {"scope", "expires_at", "signature"} and _matches(request["signature"], HASH)
             and isinstance(accession, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,80}", accession)
             and options == {"output_format": "nifti", "auto_metadata": True, "auto_organize": True, "exclude_derived": True},
             "CT_CAPTURE_REQUEST")
    try:
        settings = json.loads(_protected_bytes(os.environ.get("RESEARCH_CT_CAPTURE_CONFIG"), MAX_RECEIPT))
    except (UnicodeError, ValueError) as exc:
        raise CohortDenied("CT_CAPTURE_CONFIG") from exc
    required = {"source_id", "request_key", "evidence_public_key", "uid_key", "signing_key", "runner"}
    _require(isinstance(settings, dict) and set(settings) == required
             and all(isinstance(settings[key], str) and Path(settings[key]).is_absolute()
                     for key in required - {"source_id"}), "CT_CAPTURE_CONFIG")
    scope = _scope(request["scope"])
    expires = request["expires_at"]
    instant = int(clock())
    _require(scope["source_id"] == settings["source_id"] and type(expires) is int
             and instant < expires <= instant + REQUEST_LIFETIME, "CT_CAPTURE_REQUEST")
    expected = _signature(scope, accession, expires, _control_key(settings["request_key"]))
    _require(hmac.compare_digest(expected, request["signature"]), "CT_CAPTURE_REQUEST")
    _, fingerprint = _public_key(settings["evidence_public_key"])
    return scope, fingerprint, settings


def verify_receipt(receipt, scope, native_sha, key):
    fields = {"recipe", "scope", "native_sha256", "numeric_sha256", "proof", "signature"}
    if isinstance(receipt, dict) and receipt.get("recipe") == RECONSTRUCTION_RECIPE:
        fields.add("reconstruction")
        tags = receipt.get("reconstruction")
        required = {"manufacturer", "scanner_model", "kernel", "slice_thickness_mm"}
        _require(isinstance(tags, dict) and set(tags) in (required, required | {"iterative_strength"}), "CT_CAPTURE_RECEIPT")
        model = tags["manufacturer"], tags["scanner_model"]
        kernel, thickness = tags["kernel"], tags["slice_thickness_mm"]
        _require(all(isinstance(part, str) for part in (*model, kernel)) and kernel in RECONSTRUCTION_KERNELS.get(model, ())
                 and type(thickness) in (int, float) and 0 < thickness <= 100 and math.isfinite(thickness), "CT_CAPTURE_RECEIPT")
        if "iterative_strength" in tags:
            strength = tags["iterative_strength"]
            _require(model == FORCE_MODEL and type(strength) is int and 1 <= strength <= 5, "CT_CAPTURE_RECEIPT")
    _require(isinstance(receipt, dict) and set(receipt) == fields
        and receipt["recipe"] in (RECIPE, RECONSTRUCTION_RECIPE) and _scope(receipt["scope"]) == scope
        and _matches(receipt["native_sha256"], HASH) and receipt["native_sha256"] == native_sha
        and _matches(receipt["numeric_sha256"], HASH) and _matches(receipt["signature"], SIGNATURE),
        "CT_CAPTURE_RECEIPT")
    proof = receipt["proof"]
    counts = ("checked_planes", "total_planes", "checked_voxels")
    errors = ("max_center_error_mm", "max_hu_error")
    identity = ("series_ref", "sample_list_sha256")
    _require(isinstance(proof, dict) and set(proof) == {*counts, *errors, *identity, "whole_series_acquisition"}
             and all(type(proof[k]) is int for k in counts)
             and 3 <= proof["checked_planes"] <= min(proof["total_planes"], 16) and proof["total_planes"] <= 2048
             and 9 * proof["checked_planes"] <= proof["checked_voxels"] <= 25 * proof["checked_planes"]
             and all(type(proof[k]) in (int, float) and math.isfinite(proof[k]) and 0 <= proof[k] <= 0.05 for k in errors)
             and all(_matches(proof[k], HASH) for k in identity), "CT_CAPTURE_RECEIPT")
    whole = proof["whole_series_acquisition"]
    _require(isinstance(whole, dict) and set(whole) == {"members_sha256", "verified_planes", "refs"}
             and _matches(whole["members_sha256"], HASH) and type(whole["verified_planes"]) is int
             and whole["verified_planes"] == proof["total_planes"] and isinstance(whole["refs"], dict)
             and whole["refs"].keys() <= ACQUISITION_TAGS and all(_matches(v, HASH) for v in whole["refs"].values()),
             "CT_CAPTURE_RECEIPT")
    with TemporaryDirectory(prefix="ct-capture-verify-") as name:
        temp = Path(name)
        (temp / "key.der").write_bytes(key)
        (temp / "signature").write_bytes(bytes.fromhex(receipt["signature"]))
        (temp / "document").write_bytes(_json({k: v for k, v in receipt.items() if k != "signature"}))
        _openssl(["pkeyutl", "-verify", "-rawin", "-pubin", "-keyform", "DER", "-inkey", str(temp / "key.der"),
                  "-in", str(temp / "document"), "-sigfile", str(temp / "signature")], b"", "CT_CAPTURE_RECEIPT")
    return receipt


def archive_receipt(archive, entries, member, native_sha, scope, key):
    if not member.filename.endswith(NIFTI_SUFFIXES):
        return None
    receipt = entries.get(member.filename + SIDECAR)
    if receipt is None or not 0 < receipt.file_size <= MAX_RECEIPT:
        return None
    try:
        return verify_receipt(json.loads(archive.read(receipt)), scope, native_sha, key)
    except (CohortDenied, ValueError, BadZipFile, RuntimeError):
        logger.warning("CT_CAPTURE_RECEIPT_OMITTED")
        return None


def verify_preview(receipt, scope, preview_sha, key):
    fields = {"recipe", "scope", "volume_sha256", "preview_sha256", "signature"}
    _require(isinstance(receipt, dict) and set(receipt) == fields and receipt["recipe"] == PREVIEW_RECIPE
             and receipt["scope"] == _scope(scope) and receipt["preview_sha256"] == preview_sha
             and all(_matches(receipt[k], HASH) for k in ("volume_sha256", "preview_sha256"))
             and _matches(receipt["signature"], SIGNATURE), "CT_PREVIEW_RECEIPT")
    with TemporaryDirectory(prefix="ct-preview-verify-") as name:
        temp = Path(name)
        (temp / "key").write_bytes(key)
        (temp / "sig").write_bytes(bytes.fromhex(receipt["signature"]))
        (temp / "body").write_bytes(_json({k: v for k, v in receipt.items() if k != "signature"}))
        _openssl(["pkeyutl", "-verify", "-rawin", "-pubin", "-keyform", "DER", "-inkey", str(temp / "key"),
                  "-in", str(temp / "body"), "-sigfile", str(temp / "sig")], b"", "CT_PREVIEW_RECEIPT")
    return receipt


def archive_preview(archive, entries, member, preview_sha, scope, key):
    if not member.filename.endswith('.png'):
        return None
    witness = entries.get(member.filename + PREVIEW_SIDECAR)
    if witness is None or not 0 < witness.file_size <= MAX_RECEIPT:
        return None
    try:
        return verify_preview(json.loads(archive.read(witness)), scope, preview_sha, key)
    except (CohortDenied, ValueError, BadZipFile, RuntimeError):
        logger.warning("CT_PREVIEW_RECEIPT_OMITTED")
        return None


def record_preview(client, volume_path, preview_path):
    """Sign only the actual volume passed to the successful research CT renderer."""
    from .publish import digest

    try:
        scope, fingerprint, settings = client.research_ct_capture
        volume, preview = Path(volume_path).resolve(strict=True), Path(preview_path).resolve(strict=True)
        _require(volume.name.endswith(NIFTI_SUFFIXES) and preview.suffix == ".png"
                 and volume.parent == preview.parent, "CT_PREVIEW_RECEIPT")
        key, current = _public_key(settings["evidence_public_key"])
        _require(current == fingerprint, "CT_CAPTURE_CONFIG")
        body = {"recipe": PREVIEW_RECIPE, "scope": _scope(scope), "volume_sha256": digest(volume),
                "preview_sha256": digest(preview)}
        with TemporaryDirectory(prefix=".ct-preview-", dir=preview.parent) as name:
            directory = Path(name)
            payload = directory / "body"
            payload.write_bytes(_json(body))
            signature = _openssl(["pkeyutl", "-sign", "-rawin", "-inkey", settings["signing_key"],
                                  "-in", str(payload)], b"", "CT_PREVIEW_RECEIPT")
            envelope = body | {"signature": signature.hex()}
            verify_preview(envelope, scope, body["preview_sha256"], key)
            payload.write_bytes(_json(envelope))
            os.replace(payload, preview.with_name(preview.name + PREVIEW_SIDECAR))
    except (CohortDenied, OSError, ValueError, TypeError, KeyError):
        logger.warning("CT_PREVIEW_RECEIPT_OMITTED")


def _native_subprocess():
    try:
        from eventlet.patcher import is_monkey_patched, original
        if is_monkey_patched("subprocess"):
            return original("subprocess")
    except ImportError:
        pass
    return subprocess


def _openssl(args, payload, error):
    sub = _native_subprocess()
    try:
        return sub.run(["openssl", *args], input=payload, capture_output=True, check=True, timeout=5).stdout
    except (OSError, sub.SubprocessError) as exc:
        raise CohortDenied(error) from exc


def capture_before_cleanup(client, modality, volume_path, filenames):
    session = getattr(client, "research_ct_capture", None)
    if modality != "CT" or not session:
        return
    scope, fingerprint, settings = session
    sub = _native_subprocess()
    try:
        volume = Path(volume_path).resolve(strict=True)
        directory = volume.parent
        key, current = _public_key(settings["evidence_public_key"])
        _require(current == fingerprint, "CT_CAPTURE_CONFIG")
        paths = [str(Path(filename).resolve(strict=True).relative_to(directory)) for filename in filenames]
        with TemporaryDirectory(prefix=".ct-capture-", dir=directory) as name:
            scratch = Path(name)
            (scratch / "scope.json").write_bytes(_json(scope))
            (scratch / "files.json").write_bytes(_json({"files": paths}))
            sub.run([sys.executable, "-I", "-B", settings["runner"], "capture", "--native-volume", str(volume),
                     "--dicom-root", str(directory), "--instances-file", str(scratch / "files.json"),
                     "--scope-file", str(scratch / "scope.json"), "--uid-key", settings["uid_key"],
                     "--signing-key", settings["signing_key"], "--output", str(scratch / "receipt.json")],
                    stdin=sub.DEVNULL, stdout=sub.DEVNULL, stderr=sub.DEVNULL, timeout=180, check=True)
            data = _protected_bytes(scratch / "receipt.json", MAX_RECEIPT)
            native = hashlib.sha256()
            with volume.open("rb") as stream:
                while chunk := stream.read(1024**2):
                    native.update(chunk)
            verify_receipt(json.loads(data), scope, native.hexdigest(), key)
            os.replace(scratch / "receipt.json", directory / (volume.name + SIDECAR))
    except (CohortDenied, OSError, ValueError, sub.SubprocessError):
        logger.warning("CT_CAPTURE_UNAVAILABLE")
