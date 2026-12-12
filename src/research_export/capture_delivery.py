"""Deliver CT capture evidence over the registered direct cohort connection."""

import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import stat
import time
from types import SimpleNamespace
import urllib.error

from . import ct_capture_bridge as bridge
from .cohorts import FP, SOURCES, CohortDenied, atomic, canonical, identifier, read_json


RECIPE = "ct-source-capture-addendum-v1"
DIRECTORY = "ct-capture-addenda"
RECEIVED = ".ct-capture-addenda"
PACKET_LIMIT = bridge.MAX_CASE_CAPTURES * bridge.MAX_RECEIPT + 4096
TARGET_LIMIT = 240
TARGET_FIELDS = {"source_id", "cohort_id", "case_id", "export_id", "manifest_sha256"}


def require(condition):
    if not condition:
        raise CohortDenied("CT_CAPTURE_DELIVERY_SCOPE")


def protected_directory(path, *, owner):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == owner and not info.st_mode & 0o022)


def packet_identity(packet, target):
    require(type(packet) is dict and set(packet) == {
        "recipe", "scope", "export_id", "manifest_sha256", "source_version_sha256", "captures",
    })
    scope = bridge._scope(packet["scope"])
    require(packet["recipe"] == RECIPE and packet["export_id"] == target["export_id"]
            and type(packet["manifest_sha256"]) is str and FP.fullmatch(packet["manifest_sha256"])
            and type(packet["source_version_sha256"]) is str and FP.fullmatch(packet["source_version_sha256"])
            and type(packet["captures"]) is list and 0 < len(packet["captures"]) <= bridge.MAX_CASE_CAPTURES
            and len(canonical(packet)) + 1 <= PACKET_LIMIT
            and all(scope[name] == target[name] for name in ("source_id", "cohort_id"))
            and ("case_id" not in target or scope["case_id"] == target["case_id"])
            and ("manifest_sha256" not in target or packet["manifest_sha256"] == target["manifest_sha256"]))
    return scope


def verify_packet(packet, target, key):
    scope = packet_identity(packet, target)
    signatures = set()
    for receipt in packet["captures"]:
        require(type(receipt) is dict)
        bridge.verify_receipt(receipt, scope, receipt.get("native_sha256"), key)
        require(receipt["signature"] not in signatures)
        signatures.add(receipt["signature"])


def publish_addendum(worker, packet, origin, settings):
    """Place a verified root-owned projection beside public cohort status."""
    target = {**origin["scope"], "export_id": origin["export_id"], "manifest_sha256": origin["manifest_sha256"]}
    key, _ = bridge._public_key(settings["evidence_public_key"])
    verify_packet(packet, target, key)
    directory = Path(worker.c["status"]) / DIRECTORY
    protected_directory(directory, owner=os.geteuid())
    path = directory / (identifier(packet["export_id"]) + ".json")
    if path.exists():
        require(read_json(path, PACKET_LIMIT, root_owned=worker.root_owned) == packet)
        return
    atomic(path, packet, mode=0o640, gid=worker.c.get("export_gid"))


def delivery_identity(status, cohort_id, source_id, export_id):
    require(status.get("cohort_id") == cohort_id and status.get("source_id") == source_id
            and status.get("project_id") == "research_agent"
            and status.get("state") not in ("CANCELLED", "EXPIRED"))
    candidates = [item for item in status.get("published", []) if item.get("export_id") == export_id]
    require(len(candidates) == 1)
    published, = candidates
    require(published.get("grant_id") in status.get("delivery", {}).get("acknowledged_grants", []))
    return {"source_id": source_id, "cohort_id": cohort_id, "export_id": export_id,
            "manifest_sha256": published["manifest_sha256"]}


def lease_until(status):
    value = status.get("lease_until", 0)
    require(type(value) in (int, float) and math.isfinite(value))
    return value


def gateway_document(control, cohort_id, export_id, peer):
    site = control.site_source
    require(site in SOURCES)
    status = control.public(cohort_id, peer)
    target = delivery_identity(status, cohort_id, site, export_id)
    require(lease_until(status) > time.time())
    directory = control.status / DIRECTORY
    if control.root_owned:
        protected_directory(directory, owner=0)
    packet = read_json(directory / (identifier(export_id) + ".json"), PACKET_LIMIT, root_owned=control.root_owned)
    packet_identity(packet, target)
    return canonical(packet) + b"\n"


def _receive_packet(opener, server, target, key, output):
    route = f"/v1/cohorts/{target['cohort_id']}/capture-addenda/{target['export_id']}"
    try:
        with opener.open(server + route, timeout=12) as response:
            require(response.status == 200)
            raw = response.read(PACKET_LIMIT + 1)
    except urllib.error.HTTPError as error:
        error.close()
        if error.code == 404:
            return False
        raise
    require(0 < len(raw) <= PACKET_LIMIT)
    packet = json.loads(raw)
    verify_packet(packet, target, key)
    atomic(output, packet, mode=0o640)
    return True


def receive(config, scope_file):
    from .cohort_fetch import CohortFollower

    fetch_config = read_json(config, 2 * 1024**2, root_owned=True)
    scope = read_json(scope_file, 256 * 1024, root_owned=True)
    targets, source_keys = scope["targets"], scope["source_keys"]
    require(set(scope) == {"targets", "source_keys"} and type(targets) is list and 1 <= len(targets) <= TARGET_LIMIT
            and type(source_keys) is dict and 1 <= len(source_keys) <= len(SOURCES))
    grouped = {}
    exports = set()
    for target in targets:
        require(type(target) is dict and set(target) == TARGET_FIELDS)
        cid, export = identifier(target["cohort_id"]), identifier(target["export_id"])
        identifier(target["case_id"])
        require(export not in exports and type(target["manifest_sha256"]) is str and FP.fullmatch(target["manifest_sha256"]))
        registered = fetch_config["cohorts"][cid]
        require(registered["project_id"] == "research_agent" and registered.get("transport") == "direct-v1"
                and registered.get("source_id") == target["source_id"] and target["source_id"] in SOURCES)
        exports.add(export)
        grouped.setdefault(cid, []).append(target)
    keys = {}
    for source, pin in source_keys.items():
        require(source in SOURCES and type(pin) is str and FP.fullmatch(pin))
        key, actual = bridge._public_key(scope_file.parent / f"{source}-{pin}.pub")
        require(actual == pin)
        keys[source] = key
    require({target["source_id"] for target in targets} <= keys.keys())
    output = Path(fetch_config["downloads"]) / RECEIVED
    protected_directory(output, owner=os.geteuid())
    follower = CohortFollower(SimpleNamespace(config=config))
    result = {"targets": len(targets), "present": 0, "received": 0, "waiting": 0, "deferred": 0}
    with (output / ".receive.lock").open("ab") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for cid, rows in grouped.items():
            pending = []
            for target in rows:
                path = output / (target["export_id"] + ".json")
                try:
                    packet_identity(read_json(path, PACKET_LIMIT), target)
                    result["present"] += 1
                except FileNotFoundError:
                    pending.append((target, path))
                except (OSError, ValueError, KeyError, TypeError):
                    result["deferred"] += 1
            if not pending:
                continue
            try:
                status = follower.request(cid)
                connection, opener = follower.settings(cid)
                if lease_until(status) <= time.time() + 120:
                    follower.renew_lease(cid)
            except (OSError, ValueError, KeyError, TypeError):
                result["deferred"] += len(pending)
                continue
            if lease_until(status) <= time.time():
                result["waiting"] += len(pending)
                continue
            for index, (target, path) in enumerate(pending):
                try:
                    expected = delivery_identity(status, cid, target["source_id"], target["export_id"])
                    require(expected["manifest_sha256"] == target["manifest_sha256"])
                    received = _receive_packet(opener, connection["server"], target, keys[target["source_id"]], path)
                    result["received" if received else "waiting"] += 1
                except OSError:
                    result["deferred"] += len(pending) - index
                    break
                except (ValueError, KeyError, TypeError):
                    result["deferred"] += 1
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--scope", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o027)
    try:
        print(json.dumps(receive(args.config, args.scope)))
    except (OSError, ValueError, KeyError, TypeError):
        print(json.dumps({"state": "CT_CAPTURE_DELIVERY_UNAVAILABLE"}))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
