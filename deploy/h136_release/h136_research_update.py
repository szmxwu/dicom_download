"""Console-only activation of a signed update to the H136 research worker."""
import gzip
import hashlib
import fcntl
import io
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time

if __package__:
    from . import h136_release as release
else:
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import h136_release as release

APP = Path('/opt/dicom136-research')
VERSIONS = APP / 'worker-releases'
ACTIVE = APP / 'worker-active'
WORKER = 'dicom136-research-worker.service'
WORKER_LOCK = Path('/srv/dicom136-research/private/worker.lock')
PACKAGE = 'research_export'
MODULE = re.compile(r'[A-Za-z_][A-Za-z_0-9]*\.py')
VERSION = re.compile(r'(?:original|[a-f0-9]{64})')
MAX_EXPANSION = 4 * 1024**2


def version(name):
    if not isinstance(name, str) or not VERSION.fullmatch(name):
        raise release.Refused('RESEARCH_VERSION_SCOPE')
    path = VERSIONS / name
    if not path.is_dir() or path.is_symlink() or path.stat().st_uid != 0:
        raise release.Refused('RESEARCH_VERSION_SCOPE')
    return path


def current_version():
    path = ACTIVE.resolve(strict=True)
    if path.parent != VERSIONS or not ACTIVE.is_symlink():
        raise release.Refused('RESEARCH_POINTER_SCOPE')
    return version(path.name)


def module_hashes(tree):
    out = {}
    folder = tree / PACKAGE
    if folder.is_symlink() or not folder.is_dir():
        raise release.Refused('RESEARCH_MODULE_SCOPE')
    for path in sorted(folder.iterdir()):
        if not MODULE.fullmatch(path.name):
            continue
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022
                or info.st_nlink != 1 or not 0 < info.st_size <= MAX_EXPANSION):
            raise release.Refused('RESEARCH_MODULE_SCOPE')
        out[path.name] = release.sha_file(path)
    if '__init__.py' not in out or 'cohort_worker.py' not in out or len(out) > 128:
        raise release.Refused('RESEARCH_CODE_INCOMPLETE')
    return out


def decode_bundle(bundle, baseline):
    with gzip.open(bundle, 'rb') as stream:
        raw = stream.read(MAX_EXPANSION + 1)
    if len(raw) > MAX_EXPANSION:
        raise release.Refused('RESEARCH_ARCHIVE_LIMIT')
    members = {}
    with tarfile.open(fileobj=io.BytesIO(raw), mode='r:') as archive:
        for member in archive:
            if (len(members) > len(baseline) or not member.isfile() or member.name in members
                    or (member.name != 'manifest.json' and member.name not in baseline)):
                raise release.Refused('RESEARCH_ARCHIVE_SCOPE')
            with archive.extractfile(member) as stream:
                members[member.name] = stream.read()
    manifest = json.loads(members.pop('manifest.json', b'null'))
    if (type(manifest) is not dict or set(manifest) != {'version', 'base'} or manifest['version'] != 1
            or type(manifest['base']) is not dict or not members or set(members) != set(manifest['base'])):
        raise release.Refused('RESEARCH_MANIFEST_INVALID')
    if any(manifest['base'][name] != baseline[name] for name in members):
        raise release.Refused('RESEARCH_BASELINE_CHANGED')
    for name, content in members.items():
        compile(content, name, 'exec')
    return members


def build_version(job, previous, updates):
    with tempfile.TemporaryDirectory(dir=VERSIONS, prefix='.worker-stage-') as temp:
        stage = Path(temp)
        stage.chmod(0o755)
        (stage / PACKAGE).mkdir(mode=0o755)
        for name in module_hashes(previous):
            dst = stage / PACKAGE / name
            data = updates[name] if name in updates else (previous / PACKAGE / name).read_bytes()
            release.atomic(dst, data)
            dst.chmod(0o644)
        destination = VERSIONS / job.name
        if destination.exists():
            if module_hashes(version(job.name)) != module_hashes(stage):
                raise release.Refused('RESEARCH_VERSION_CHANGED')
        else:
            stage.rename(destination)
            release.sync_dir(VERSIONS)
        return destination


def switch(destination):
    if version(destination.name) != destination:
        raise release.Refused('RESEARCH_POINTER_SCOPE')
    with tempfile.TemporaryDirectory(dir=APP, prefix='.worker-pointer-') as directory:
        pointer = Path(directory) / 'pointer'
        pointer.symlink_to(destination)
        pointer.replace(ACTIVE)
        release.sync_dir(APP)


def worker_pid():
    return int(subprocess.check_output(['/usr/bin/systemctl', 'show', WORKER, '-p', 'MainPID', '--value'],
                                       text=True, timeout=5).strip())


def worker_initialized():
    with WORKER_LOCK.open('rb') as guard:
        try:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


def healthy(tree, attempts=12):
    target = tree / PACKAGE
    last = None
    for _ in range(attempts):
        current = None
        try:
            pid = worker_pid()
            if (pid and target.samefile(Path(f'/proc/{pid}/root') / APP.relative_to('/') / PACKAGE)
                    and worker_initialized()):
                current = pid
                if current == last or attempts == 1:
                    return True
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        last = current
        time.sleep(0.5)
    return False


def recover(spool):
    journal = spool / 'activation.json'
    if not journal.exists():
        return None
    data = json.loads(journal.read_bytes())
    if not release.DIGEST.fullmatch(data['candidate']):
        raise release.Refused('RESEARCH_JOURNAL_INVALID')
    job = spool / data['candidate']
    previous = version(data['previous'])
    if release.status(job)['state'] == 'APPLIED':
        outcome = release.status(job)
    else:
        if current_version() != previous:
            if not release.systemctl('stop', WORKER, timeout=100) or worker_pid():
                raise release.Refused('RESEARCH_ROLLBACK_STOP_FAILED')
            switch(previous)
        if not healthy(previous, attempts=1):
            if not release.systemctl('restart', WORKER, timeout=115) or not healthy(previous):
                raise release.Refused('RESEARCH_ROLLBACK_HEALTH_FAILED')
        outcome = release.set_status(job, 'ROLLED_BACK', data.get('error', 'INTERRUPTED_ACTIVATION'))
    journal.unlink()
    release.sync_dir(spool)
    return outcome


def activate(spool, job):
    with tempfile.TemporaryDirectory(dir=spool, prefix='.research-verify-') as directory:
        signed = release.check_authorization(json.loads((job / 'authorization.json').read_bytes()),
                                             int(time.time()), Path(directory), release.RESEARCH_KIND)
    bundle = job / 'bundle.tar.gz'
    if release.sha_file(bundle) != job.name or signed['sha256'] != job.name or bundle.stat().st_size != signed['bytes']:
        raise release.Refused('RELEASE_DIGEST_MISMATCH')
    previous = current_version()
    baseline = module_hashes(previous)
    updates = decode_bundle(bundle, baseline)
    if all(baseline[name] == hashlib.sha256(data).hexdigest() for name, data in updates.items()):
        return release.set_status(job, 'APPLIED', 'ALREADY_CURRENT')
    destination = build_version(job, previous, updates)
    journal = spool / 'activation.json'
    event = {'candidate': job.name, 'previous': previous.name}
    release.atomic(journal, release.canonical(event))
    release.set_status(job, 'ACTIVATING')
    try:
        if not release.systemctl('stop', WORKER, timeout=100) or worker_pid():
            raise release.Refused('RESEARCH_WORKER_STOP_FAILED')
        switch(destination)
        if not release.systemctl('start', WORKER) or not healthy(destination):
            raise release.Refused('RESEARCH_WORKER_HEALTH_FAILED')
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        event['error'] = str(error) if isinstance(error, release.Refused) else 'RESEARCH_ACTIVATION_ERROR'
        release.atomic(journal, release.canonical(event))
        return recover(spool)
    out = release.set_status(job, 'APPLIED')
    journal.unlink()
    release.sync_dir(spool)
    return out


def apply(spool):
    with release.lock(spool / 'upload.lock'):
        restored = recover(spool)
        if restored:
            return restored
        pending = [job for job in spool.iterdir() if release.DIGEST.fullmatch(job.name)
                   and release.status(job)['state'] == 'STAGED']
        if not pending:
            return {'state': 'NO_PENDING_RELEASE'}
        if len(pending) != 1:
            raise release.Refused('RESEARCH_QUEUE_AMBIGUOUS')
        job = pending[0]
        try:
            return activate(spool, job)
        except (OSError, ValueError, SyntaxError, tarfile.TarError, EOFError, subprocess.SubprocessError) as error:
            if (spool / 'activation.json').exists():
                raise
            reason = str(error) if isinstance(error, release.Refused) else 'RESEARCH_PRECHECK_FAILED'
            return release.set_status(job, 'EXPIRED' if reason == 'RELEASE_EXPIRED' else 'REJECTED', reason)


def main():
    if os.geteuid() != 0 or sys.argv[1:] not in (['apply'], ['report']):
        raise SystemExit(2)
    os.umask(0o077)
    spool = release.research_spool()
    report = spool / 'console-result.json'
    if sys.argv[1] == 'apply':
        release.atomic(report, release.canonical({'state': 'IN_PROGRESS'}))
        try:
            outcome = apply(spool)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            outcome = {'state': 'FAILED', 'detail': str(error) if isinstance(error, release.Refused)
                       else 'RESEARCH_UPDATE_FAILED'}
        release.atomic(report, release.canonical(outcome))
        return
    outcome = json.loads(report.read_bytes()) if report.exists() else {'state': 'NO_RESULT'}
    ok = outcome['state'] in {'APPLIED', 'NO_PENDING_RELEASE'}
    print('RESULT=' + ('OK' if ok else 'FAIL'))
    print('STATE=' + outcome['state'])
    if outcome.get('detail'):
        print('DETAIL=' + outcome['detail'])
    raise SystemExit(0 if ok else 1)


if __name__ == '__main__':
    main()
