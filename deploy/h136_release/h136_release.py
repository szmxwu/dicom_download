"""Authenticated H136 release staging and local web-service activation."""
from contextlib import contextmanager
import base64
import fcntl
import gzip
import hashlib
import http.client
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

BASE = Path('/var/lib/dicom136-web')
APP = BASE / 'app'
VERSIONS = BASE / 'release-versions'
ACTIVE = BASE / 'release-active'
SPOOL = Path('/srv/dicom136-research/release-spool')
PUBLIC_KEY = Path('/etc/dicom136-research/release-issuer.pem')
WEB = 'dicom136-web.service'
PATH = '/v1/dicom-download/releases'
WEB_KIND = 'dicom-download-web-release-v1'
RESEARCH_KIND = 'dicom-download-research-release-v1'
RESEARCH_LIMIT = 1024**2
MAX_BUNDLE = 16 * 1024**2
MAX_EXPANDED = 64 * 1024**2
DIRS = ('src', 'static', 'templates', 'dicom_tags')
FILES = ('keywords.json', 'mr_clean_config.json', 'requirements.txt')
BINDS = (*DIRS, *FILES[:2])
TYPES = {'src': {'.py', '.json'}, 'static': {'.css', '.js', '.png', '.svg', '.ico', '.ttf', '.woff2'},
         'templates': {'.html'}, 'dicom_tags': {'.json'}}
DIGEST = re.compile(r'[a-f0-9]{64}')
TERMINAL = {'APPLIED', 'ROLLED_BACK', 'REJECTED', 'EXPIRED'}


class Refused(ValueError):
    pass


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(',', ':')).encode()


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic(path, data):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            os.replace(tmp, path)
            sync_dir(path.parent)
        finally:
            tmp.unlink(missing_ok=True)


@contextmanager
def lock(path):
    with path.open('a') as fd:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def sha_file(path):
    digest = hashlib.sha256()
    with path.open('rb') as fd:
        while block := fd.read(1024**2):
            digest.update(block)
    return digest.hexdigest()


def check_authorization(envelope, now, scratch, kind=WEB_KIND):
    if type(envelope) is not dict or set(envelope) != {'release', 'signature'}:
        raise Refused('SIGNATURE_INVALID')
    value = envelope['release']
    keys = {'kind', 'target', 'sha256', 'bytes', 'issued_at', 'expires_at'}
    if (type(value) is not dict or set(value) != keys or value['kind'] != kind
            or value['target'] != 'dicom136' or type(value['sha256']) is not str or not DIGEST.fullmatch(value['sha256'])
            or any(type(value[k]) is not int for k in ('bytes', 'issued_at', 'expires_at'))
            or not 0 < value['bytes'] <= (RESEARCH_LIMIT if kind == RESEARCH_KIND else MAX_BUNDLE)
            or not 0 < value['expires_at'] - value['issued_at'] <= 86400):
        raise Refused('RELEASE_METADATA_INVALID')
    try:
        signature = base64.b64decode(envelope['signature'], validate=True)
    except (TypeError, ValueError) as error:
        raise Refused('SIGNATURE_INVALID') from error
    if len(signature) != 64:
        raise Refused('SIGNATURE_INVALID')
    (scratch / 'signed.json').write_bytes(canonical(value))
    (scratch / 'signature').write_bytes(signature)
    result = subprocess.run(['/usr/bin/openssl', 'pkeyutl', '-verify', '-pubin', '-inkey', str(PUBLIC_KEY),
                             '-rawin', '-in', str(scratch / 'signed.json'), '-sigfile', str(scratch / 'signature')],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=8, check=False)
    if result.returncode:
        raise Refused('SIGNATURE_INVALID')
    if now < value['issued_at'] - 120 or now >= value['expires_at']:
        raise Refused('RELEASE_EXPIRED')
    return value


def set_status(job, state, detail=None):
    value = {'ok': True, 'release': job.name, 'state': state, 'updated_at': int(time.time())}
    if detail:
        value['detail'] = detail
    atomic(job / 'status.json', canonical(value))
    return value


def status(job):
    return json.loads((job / 'status.json').read_bytes())


def research_spool():
    path = SPOOL / 'research'
    if not path.is_dir() or path.is_symlink():
        raise Refused('RESEARCH_RELEASE_ENDPOINT_NOT_INSTALLED')
    return path


def upload(handler):
    lengths = handler.headers.get_all('Content-Length', [])
    auth = handler.headers.get_all('X-Release-Authorization', [])
    if (len(lengths) != 1 or not re.fullmatch(r'[0-9]{1,8}', lengths[0])
            or handler.headers.get('Transfer-Encoding') or len(auth) != 1 or len(auth[0]) > 2048):
        raise Refused('RELEASE_REQUEST_INVALID')
    try:
        envelope = json.loads(base64.b64decode(auth[0], validate=True))
    except (ValueError, UnicodeError) as error:
        raise Refused('RELEASE_REQUEST_INVALID') from error
    research = (isinstance(envelope, dict) and isinstance(envelope.get('release'), dict)
                and envelope['release'].get('kind') == RESEARCH_KIND)
    spool = research_spool() if research else SPOOL
    with lock(spool / 'upload.lock'):
        with tempfile.TemporaryDirectory(dir=spool, prefix='.receiving-') as directory:
            temp = Path(directory)
            now = int(time.time())
            value = check_authorization(envelope, now, temp, RESEARCH_KIND if research else WEB_KIND)
            if int(lengths[0]) != value['bytes']:
                raise Refused('RELEASE_LENGTH_MISMATCH')
            job = spool / value['sha256']
            if job.exists():
                return status(job)
            existing = [q for q in spool.iterdir() if DIGEST.fullmatch(q.name)]
            if research:
                for queued in existing:
                    if status(queued)['state'] == 'STAGED':
                        signed = json.loads((queued / 'authorization.json').read_bytes())['release']
                        if signed['expires_at'] <= now:
                            set_status(queued, 'EXPIRED', 'RELEASE_EXPIRED')
            if len(existing) >= 128 or any(status(q)['state'] not in TERMINAL for q in existing):
                raise Refused('RELEASE_QUEUE_BUSY')
            digest = hashlib.sha256()
            remaining = value['bytes']
            deadline = time.monotonic() + 25
            with (temp / 'bundle.tar.gz').open('xb') as target:
                while remaining:
                    if time.monotonic() >= deadline:
                        raise Refused('RELEASE_UPLOAD_TIMEOUT')
                    block = handler.rfile.read1(min(65536, remaining))
                    if not block:
                        raise Refused('RELEASE_LENGTH_MISMATCH')
                    remaining -= len(block)
                    digest.update(block)
                    target.write(block)
                target.flush()
                os.fsync(target.fileno())
            if digest.hexdigest() != value['sha256']:
                raise Refused('RELEASE_DIGEST_MISMATCH')
            for name in ('signed.json', 'signature'):
                (temp / name).unlink()
            atomic(temp / 'authorization.json', canonical(envelope))
            atomic(temp / 'status.json', canonical({'ok': True, 'release': job.name, 'state': 'STAGED',
                                                    'updated_at': int(time.time())}))
            temp.rename(job)
            sync_dir(spool)
            return status(job)


def handle_http(handler, *, get=False):
    if get:
        if handler.path == PATH:
            handler.reply(200, {'ok': True, 'state': 'READY', 'max_bundle_bytes': MAX_BUNDLE})
            return
        if handler.path == PATH + '/research' or handler.path.startswith(PATH + '/research/'):
            try:
                spool = research_spool()
                if handler.path == PATH + '/research':
                    if __package__:
                        from .h136_research_update import module_hashes, current_version
                    else:
                        from h136_research_update import module_hashes, current_version
                    handler.reply(200, {'ok': True, 'state': 'READY', 'activation': 'CONSOLE',
                                        'modules': module_hashes(current_version())})
                    return
                name = handler.path.removeprefix(PATH + '/research/')
                if not DIGEST.fullmatch(name) or not (spool / name / 'status.json').is_file():
                    raise Refused('RELEASE_UNKNOWN')
                handler.reply(200, status(spool / name))
            except Refused as error:
                handler.reply(404, {'ok': False, 'error': str(error)})
            except (OSError, ValueError):
                handler.reply(503, {'ok': False, 'error': 'RELEASE_STAGE_UNAVAILABLE'})
            return
        name = handler.path.removeprefix(PATH + '/')
        if not DIGEST.fullmatch(name) or not (SPOOL / name / 'status.json').is_file():
            handler.reply(404, {'ok': False, 'error': 'RELEASE_UNKNOWN'})
            return
        handler.reply(200, status(SPOOL / name))
        return
    try:
        value = upload(handler)
    except BlockingIOError:
        handler.reply(409, {'ok': False, 'error': 'RELEASE_UPLOAD_BUSY'})
    except Refused as error:
        handler.reply(400, {'ok': False, 'error': str(error)})
    except (OSError, subprocess.SubprocessError, ValueError):
        handler.reply(503, {'ok': False, 'error': 'RELEASE_STAGE_UNAVAILABLE'})
    else:
        handler.reply(202, value)


def allowed(name):
    path = PurePosixPath(name)
    if str(path) != name or any(not re.fullmatch('[a-zA-Z0-9_][a-zA-Z0-9_.-]*', part)
                                or part == '__pycache__' for part in path.parts):
        return False
    if len(path.parts) == 1:
        return name in FILES
    return path.suffix in TYPES.get(path.parts[0], ())


def extract(bundle, destination, requirements):
    with tempfile.TemporaryFile() as raw, gzip.open(bundle, 'rb') as source:
        total = 0
        while block := source.read(1024**2):
            total += len(block)
            if total > MAX_EXPANDED:
                raise Refused('RELEASE_EXPANDED_LIMIT')
            raw.write(block)
        raw.seek(0)
        seen = set()
        with tarfile.open(fileobj=raw, mode='r:') as archive:
            for entry in archive:
                name = entry.name
                if len(seen) >= 2000 or not entry.isfile() or not allowed(name) or name in seen:
                    raise Refused('RELEASE_ARCHIVE_SCOPE')
                seen.add(name)
                path = destination / name
                path.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
                with archive.extractfile(entry) as fd, path.open('xb') as out:
                    shutil.copyfileobj(fd, out)
                    os.fchmod(out.fileno(), 0o644)
                    out.flush()
                    os.fsync(out.fileno())
        if any(not (destination / item).exists() for item in (*DIRS, *FILES, 'src/web/app.py')):
            raise Refused('RELEASE_INCOMPLETE')
        if sha_file(destination / 'requirements.txt') != sha_file(requirements):
            raise Refused('RELEASE_DEPENDENCIES_CHANGED')
        for path in destination.rglob('*.py'):
            compile(path.read_bytes(), path.relative_to(destination).as_posix(), 'exec')
        for folder, _, _ in os.walk(destination, topdown=False):
            sync_dir(Path(folder))


def systemctl(action, unit=WEB, timeout=35):
    return subprocess.run(['/usr/bin/systemctl', action, unit], check=False, timeout=timeout,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0


def queue_status():
    connection = http.client.HTTPConnection('127.0.0.1', 5005, timeout=3)
    try:
        connection.request('GET', '/api/queue/status')
        response = connection.getresponse()
        if response.status != 200:
            return None
        value = json.loads(response.read(256 * 1024))
        fields = ('running', 'pending')
        if isinstance(value, dict) and all(type(value.get(k)) is int and value[k] >= 0 for k in fields):
            return tuple(value[k] for k in fields)
        return None
    except (OSError, ValueError, http.client.HTTPException):
        return None
    finally:
        connection.close()


def queue_idle():
    return queue_status() == (0, 0)


def switch(destination):
    if destination.parent != VERSIONS or not destination.is_dir() or destination.is_symlink():
        raise Refused('RELEASE_POINTER_SCOPE')
    with tempfile.TemporaryDirectory(dir=BASE, prefix='.release-pointer-') as directory:
        pointer = Path(directory) / 'pointer'
        pointer.symlink_to(destination)
        pointer.replace(ACTIVE)
        sync_dir(BASE)


def recover(boot=False):
    journal = SPOOL / 'transaction.json'
    if not journal.exists():
        return
    data = json.loads(journal.read_bytes())
    job = SPOOL / data['release']
    if status(job)['state'] == 'APPLIED':
        journal.unlink()
        sync_dir(SPOOL)
        return
    previous = VERSIONS / data['previous']
    switch(previous)
    if not boot:
        if not wait_healthy(previous, attempts=1) and (not systemctl('restart') or not wait_healthy(previous)):
            set_status(job, 'RECOVERY_PENDING', 'PREVIOUS_VERSION_HEALTH_PENDING')
            return
    set_status(job, 'ROLLED_BACK', data.get('error', 'UNFINISHED_ACTIVATION'))
    journal.unlink()
    sync_dir(SPOOL)


def wait_healthy(version, attempts=15):
    expected = version / 'src'
    for _ in range(attempts):
        try:
            pid = subprocess.check_output(['/usr/bin/systemctl', 'show', WEB, '-p', 'MainPID', '--value'],
                                          timeout=5, text=True).strip()
            if int(pid) > 0 and expected.samefile(Path(f'/proc/{pid}/root') / APP.relative_to('/') / 'src'):
                if queue_status() is not None:
                    return True
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
        time.sleep(1)
    return False


def activate(job):
    envelope = json.loads((job / 'authorization.json').read_bytes())
    with tempfile.TemporaryDirectory(dir=SPOOL, prefix='.verify-') as directory:
        value = check_authorization(envelope, int(time.time()), Path(directory))
    bundle = job / 'bundle.tar.gz'
    if sha_file(bundle) != job.name or bundle.stat().st_size != value['bytes']:
        raise Refused('RELEASE_DIGEST_MISMATCH')
    if not queue_idle():
        set_status(job, 'WAITING_FOR_IDLE')
        return
    previous = ACTIVE.resolve(strict=True)
    if previous.parent != VERSIONS:
        raise Refused('RELEASE_POINTER_SCOPE')
    with tempfile.TemporaryDirectory(dir=VERSIONS, prefix='.version-') as directory:
        stage = Path(directory)
        stage.chmod(0o755)
        extract(bundle, stage, APP / 'requirements.txt')
        destination = VERSIONS / job.name
        if not destination.exists():
            stage.rename(destination)
            sync_dir(VERSIONS)
    time.sleep(5)
    if not queue_idle():
        set_status(job, 'WAITING_FOR_IDLE')
        return

    journal = SPOOL / 'transaction.json'
    transaction = {'release': job.name, 'previous': previous.name}
    atomic(journal, canonical(transaction))
    set_status(job, 'ACTIVATING')
    try:
        if not systemctl('stop'):
            raise Refused('WEB_STOP_FAILED')
        switch(destination)
        if not systemctl('start') or not wait_healthy(destination):
            raise Refused('RELEASE_HEALTH_FAILED')
    except (OSError, Refused, subprocess.SubprocessError) as error:
        transaction['error'] = str(error) if isinstance(error, Refused) else 'ACTIVATION_ERROR'
        atomic(journal, canonical(transaction))
        recover()
        return
    set_status(job, 'APPLIED')
    journal.unlink()
    sync_dir(SPOOL)


def main():
    if os.geteuid() != 0 or sys.argv[1:] not in (['tick'], ['boot-recover']):
        raise SystemExit(2)
    os.umask(0o022)
    with lock(SPOOL / 'activate.lock'):
        recover(boot=sys.argv[1] == 'boot-recover')
        if sys.argv[1] != 'tick' or (SPOOL / 'transaction.json').exists():
            return
        for job in sorted(SPOOL.iterdir()):
            if DIGEST.fullmatch(job.name) and status(job)['state'] not in TERMINAL:
                try:
                    activate(job)
                except Refused as error:
                    set_status(job, 'EXPIRED' if str(error) == 'RELEASE_EXPIRED' else 'REJECTED', str(error))
                except (OSError, ValueError, SyntaxError, tarfile.TarError, EOFError, subprocess.SubprocessError):
                    if not (SPOOL / 'transaction.json').exists():
                        set_status(job, 'REJECTED', 'RELEASE_PRECHECK_FAILED')
                    else:
                        raise
                break


if __name__ == '__main__':
    main()
