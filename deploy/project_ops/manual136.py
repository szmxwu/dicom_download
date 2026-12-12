"""Fixed H136 source staging; never operates the Windows execution directory."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import socket
import subprocess
import tempfile
import time
import zipfile

MAX_ZIP = 8 * 1024**2
MAX_TOTAL = 32 * 1024**2
MAX_FILE = 4 * 1024**2
ROOT_FILES = {'README.md', 'README_CN.md', 'requirements.txt', 'keywords.json',
              'mr_clean_config.json', 'run_on_windows.bat', 'dcm2niix.exe'}
FOLDERS = {'src', 'static', 'templates', 'dicom_tags'}
EXTENSIONS = {'.py', '.js', '.css', '.html', '.json', '.txt', '.yaml', '.yml', '.svg', '.ico', '.png', '.jpg', '.jpeg', '.woff', '.woff2'}
PREFIX = 'dicom136-'
STATE = 'STAGED_ONLY_MANUAL_COPY_REQUIRED'
UNC = r'\\172.17.250.136\网络通信\dicom_download\from217'


def require(ok, error):
    if not ok:
        raise ValueError(error)


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(',', ':'), allow_nan=False).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def allowed(name):
    if type(name) is not str or not 1 <= len(name) <= 160 or '\\' in name:
        return False
    p = PurePosixPath(name)
    if p.is_absolute() or p.as_posix() != name:
        return False
    for part in p.parts:
        if part in {'.', '..'} or part.startswith('.') or part.endswith((' ', '.')):
            return False
        if any(ord(c) < 32 or c in '<>:"|?*' for c in part):
            return False
        if part.split('.')[0].upper() in {'CON', 'PRN', 'AUX', 'NUL', *('COM'+str(i) for i in range(1, 10)), *('LPT'+str(i) for i in range(1, 10))}:
            return False
    if len(p.parts) == 1:
        return name in ROOT_FILES
    return (p.parts[0] in FOLDERS and p.suffix.lower() in EXTENSIONS
            and not any(x in {'__pycache__', 'output', 'uploads', 'download', 'results', 'logs', 'temp', 'test', 'tests'} for x in p.parts))


def validate_content(name, data):
    if Path(name).suffix.lower() not in {'.py', '.js', '.css', '.html', '.json', '.txt', '.yaml', '.yml', '.md', '.bat'}:
        return
    require(b'PRIVATE KEY-----' not in data, 'PRIVATE_KEY_DENIED')
    pattern = rb'''(?i)(?:password|passwd|SSHPASS|api_key|secret_key)["']?\s*[:=]\s*["']([^"'\r\n]{1,128})["']'''
    for value in re.findall(pattern, data):
        v = value.strip().lower()
        require(v in {b'', b'password', b'redacted', b'***', b'********', b'none', b'null'}
                or v.startswith((b'<', b'${', b'your_', b'{')),
                'POSSIBLE_CREDENTIAL_LITERAL_DENIED')


def pack(project):
    project = Path(project).resolve()
    files = {}
    for folder in FOLDERS:
        for base, dirs, names in os.walk(project/folder, followlinks=False):
            dirs[:] = sorted(x for x in dirs if not x.startswith('.') and x not in {'__pycache__', 'test', 'tests', 'output'} and not (Path(base)/x).is_symlink())
            for n in sorted(names):
                p = Path(base)/n
                name = p.relative_to(project).as_posix()
                if not allowed(name):
                    continue
                require(not p.is_symlink(), 'SOURCE_SYMLINK_DENIED')
                before = p.stat();data = p.read_bytes();after = p.stat()
                require((before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                        (after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns), 'SOURCE_CHANGED')
                files[name] = data
    for n in sorted(ROOT_FILES):
        p = project/n
        if p.exists():
            require(not p.is_symlink() and p.is_file(), 'SOURCE_TYPE_DENIED')
            files[n] = p.read_bytes()
    require('src/main.py' in files or 'src/app.py' in files or 'src/web/app.py' in files,
            'PROJECT_ENTRY_MISSING')
    manifest = {}
    total = 0
    for name, data in sorted(files.items()):
        total += len(data)
        require(len(data) <= MAX_FILE and total <= MAX_TOTAL and len(files) <= 1000, 'PACKAGE_LIMIT')
        validate_content(name, data)
        manifest[name] = {'bytes': len(data), 'sha256': digest(data)}
    meta = {'version': 1, 'project': 'dicom_download', 'target': '136_MANUAL_STAGING_ONLY', 'files': manifest}
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', compression=zipfile.ZIP_DEFLATED) as z:
        for name, data in [('RELEASE.json', canonical(meta)), *sorted(files.items())]:
            info = zipfile.ZipInfo(name);info.external_attr = (stat.S_IFREG | 0o644) << 16
            info.compress_type = zipfile.ZIP_DEFLATED;z.writestr(info, data)
    raw = buffer.getvalue();require(len(raw) <= MAX_ZIP, 'PACKAGE_LIMIT')
    inspect(raw)
    return raw


def inspect(raw):
    require(len(raw) <= MAX_ZIP, 'PACKAGE_LIMIT')
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        items = z.infolist();require(1 <= len(items) <= 1001, 'PACKAGE_COUNT')
        seen = set();files = {};total = 0
        for item in items:
            name = item.filename;fold = name.casefold()
            require(fold not in seen and not item.is_dir() and not item.flag_bits & 1, 'ZIP_MEMBER_DENIED');seen.add(fold)
            mode = item.external_attr >> 16
            require(stat.S_IFMT(mode) in {0, stat.S_IFREG}, 'ZIP_LINK_DENIED')
            require(name == 'RELEASE.json' or allowed(name), 'PATH_OR_FILE_DENIED')
            total += item.file_size
            require(0 <= item.file_size <= MAX_FILE and total <= MAX_TOTAL, 'PACKAGE_LIMIT')
            with z.open(item) as f:
                data = f.read(item.file_size + 1)
            require(len(data) == item.file_size, 'ZIP_SIZE_MISMATCH')
            if name != 'RELEASE.json':
                validate_content(name, data)
            files[name] = data
    meta = json.loads(files.pop('RELEASE.json'))
    require(type(meta) is dict and set(meta) == {'version', 'project', 'target', 'files'}
            and type(meta['version']) is int and meta['version'] == 1
            and meta['project'] == 'dicom_download' and meta['target'] == '136_MANUAL_STAGING_ONLY', 'MANIFEST_DENIED')
    require(meta['files'] == {n: {'bytes': len(v), 'sha256': digest(v)} for n, v in files.items()}, 'MANIFEST_MISMATCH')
    return files, meta


def atomic(path, value, mode=0o600):
    path = Path(path);fd, temp = tempfile.mkstemp(dir=path.parent, prefix='.staging-')
    try:
        with os.fdopen(fd, 'wb') as f:
            os.fchmod(f.fileno(), mode)
            f.write(canonical(value));f.flush();os.fsync(f.fileno())
        os.replace(temp, path)
    finally:
        Path(temp).unlink(missing_ok=True)


def publish(raw, target, *, handoff=False):
    files, meta = inspect(raw);release = digest(raw);target = Path(target)
    final = target/release
    if final.exists():
        require(not final.is_symlink(), 'TARGET_LINK_DENIED')
        prior = json.loads((final/'READY.json').read_text())
        require(prior['release'] == release and prior['state'] == STATE, 'TARGET_CONFLICT')
        for name, data in files.items():
            p = final/'project'/name
            require(not p.is_symlink() and p.read_bytes() == data, 'TARGET_CHANGED')
        return prior
    require(len(list(target.iterdir())) < 256, 'STAGING_RETENTION_LIMIT')
    partial = target/('.partial-'+release)
    if partial.exists():
        require(not partial.is_symlink() and partial.is_dir(), 'PARTIAL_DENIED')
    else:
        partial.mkdir()
    for name, data in files.items():
        p = partial/'project'/name
        for parent in reversed(p.parents):
            if parent == partial or partial in parent.parents:
                require(not parent.is_symlink(), 'TARGET_LINK_DENIED')
                parent.mkdir(exist_ok=True)
        if p.exists():
            require(not p.is_symlink() and p.read_bytes() == data, 'PARTIAL_CHANGED')
        else:
            fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            with os.fdopen(fd, 'wb') as f:
                f.write(data);f.flush();os.fsync(f.fileno())
    receipt = {'version': 1, 'release': release, 'state': STATE, 'files': len(files),
               'bytes': sum(map(len, files.values())), 'shared_path': UNC+'\\'+release,
               'execution_directory_modified': False, 'service_restarted': False,
               'updated_at': int(time.time())}
    atomic(partial/'MANIFEST.json', meta, 0o644 if handoff else 0o600)
    note = ('STAGED ONLY. NOTHING WAS DEPLOYED OR STARTED.\r\n'
            'Manually review MANIFEST.json and copy the project directory to the REAL execution directory.\r\n'
            'Keep the existing production .env, runtime data and Windows tools.\r\n'
            'Stop/start the real service manually in your normal maintenance window.\r\n')
    (partial/'READ_ME_FIRST.txt').write_text(note, encoding='ascii')
    atomic(partial/'READY.json', receipt, 0o644 if handoff else 0o600)
    if handoff:
        for folder, dirs, names in os.walk(partial):
            for name in names:
                (Path(folder)/name).chmod(0o644)
        for folder, dirs, names in os.walk(partial, topdown=False):
            Path(folder).chmod(0o755)
    os.rename(partial, final)
    return receipt


def tick(inbox, target, receipts, *, handoff=False, delivered=None):
    for source in sorted(Path(inbox).glob('*__dicom136-*.zip'))[-256:]:
        match = re.fullmatch(r'[0-9a-f]{32}__dicom136-([0-9a-f]{64})\.zip', source.name)
        if not match:
            continue
        release = match[1];result_path = Path(receipts)/(PREFIX+release+'.status.json')
        known_receipts = [result_path]
        if delivered is not None:
            known_receipts.append(Path(delivered)/result_path.name)
        for prior in known_receipts:
            try:
                value = json.loads(prior.read_text())
                if value.get('state') == STATE and value.get('release') == release:
                    break
            except (OSError, ValueError):
                pass
        else:
            prior = None
        if prior is not None:
            continue
        try:
            fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, 'rb') as f:
                before = os.fstat(f.fileno())
                require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_size <= MAX_ZIP, 'INPUT_DENIED')
                raw = f.read(MAX_ZIP + 1);after = os.fstat(f.fileno())
                require((before.st_size, before.st_mtime_ns, before.st_ino) == (after.st_size, after.st_mtime_ns, after.st_ino), 'INPUT_CHANGED')
            require(digest(raw) == release, 'PACKAGE_SHA_MISMATCH')
            result = publish(raw, target, handoff=handoff)
        except Exception as error:
            code = str(error) if isinstance(error, ValueError) and re.fullmatch('[A-Z_]+', str(error)) else 'SHARE_OR_INPUT_UNAVAILABLE'
            result = {'version': 1, 'release': release, 'state': 'WAITING_OR_REJECTED', 'error': code,
                      'execution_directory_modified': False, 'service_restarted': False}
        if not result_path.exists() or json.loads(result_path.read_text()) != result:
            atomic(result_path, result, 0o644 if handoff else 0o600)


def status(release):
    require(re.fullmatch('[0-9a-f]{64}', release) is not None, 'INVALID_RELEASE')
    name = 'dicom136/'+PREFIX+release+'.status.json'
    result = subprocess.run(['inbox211', 'get', name], capture_output=True, text=True, timeout=45)
    if result.returncode:
        return {'release': release, 'state': 'WAITING_FOR_STAGING_RECEIPT'}
    entry = json.loads(result.stdout);value = json.loads(Path(entry['path']).read_text())
    require(value.get('release') == release, 'RECEIPT_MISMATCH')
    return value


def service_check():
    proof = {'uid': os.geteuid(), 'groups': os.getgroups(), 'protected_paths_denied': True,
             'network_socket_denied': False, 'updated_at': int(time.time())}
    for path in ['/srv/dicom136-stage-share/dicom_download/.env', '/etc/research-approval/core.json', '/home/ubuntu/.ssh']:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW);os.close(fd)
            proof['protected_paths_denied'] = False
        except OSError:
            pass
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM);sock.close()
    except OSError:
        proof['network_socket_denied'] = True
    require(proof['uid'] != 0 and proof['protected_paths_denied'] and proof['network_socket_denied'], 'SERVICE_BOUNDARY_FAILED')
    atomic('/var/lib/dicom136-staging/HEALTH.json', proof)
    return proof


def main():
    parser = argparse.ArgumentParser(description=__doc__);sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('stage');p.add_argument('--project', type=Path, default=Path.home()/'work/python/dicom_download');p.add_argument('--wait', type=int, default=120)
    p = sub.add_parser('status');p.add_argument('release')
    service = sub.add_parser('serve')
    service.add_argument('--windows-handoff', action='store_true')
    args = parser.parse_args()
    if args.command == 'serve':
        service_check()
        while True:
            try:
                if args.windows_handoff:
                    tick('/srv/dicom136-inbox', '/var/lib/dicom136-handoff/ready',
                         '/var/lib/dicom136-handoff/status', handoff=True, delivered='/srv/dicom136-receipts')
                else:
                    tick('/srv/dicom136-inbox', '/srv/dicom136-publish', '/srv/dicom136-receipts')
            except Exception:pass
            time.sleep(10)
    if args.command == 'status':
        value = status(args.release)
    else:
        raw = pack(args.project);release = digest(raw)
        cache = Path.home()/'.cache/dicom136-staging';cache.mkdir(parents=True, exist_ok=True)
        path = cache/(PREFIX+release+'.zip');path.write_bytes(raw);path.chmod(0o600)
        sent = subprocess.run(['inbox211', 'send', str(path)], capture_output=True, text=True, timeout=180)
        require(sent.returncode == 0, 'DELIVERY_PENDING_RETRY_SAME_PACKAGE')
        delivery = json.loads(sent.stdout);require(delivery['state'] == 'RECEIVED' and delivery['sha256'] == release, 'INBOX_RECEIPT_MISMATCH')
        value = {'release': release, 'state': 'RECEIVED_BY_211_NOT_YET_STAGED'};end = time.monotonic()+max(0, min(args.wait, 600))
        while time.monotonic() < end:
            value = status(release)
            if value['state'] in {STATE, 'WAITING_OR_REJECTED'}:break
            time.sleep(3)
    print(json.dumps(value, ensure_ascii=True))


if __name__ == '__main__':
    try:main()
    except Exception as error:
        print(json.dumps({'ok': False, 'error': str(error) if isinstance(error, ValueError) else type(error).__name__}));raise SystemExit(1)
