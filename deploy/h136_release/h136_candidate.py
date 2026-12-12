"""Transfer selected H136 worker source as an inert, unsigned review candidate."""
import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile

KIND = 'dicom136-research-candidate-v1'
MODULE = re.compile(r'[A-Za-z_][A-Za-z_0-9]{0,70}\.py')
DIGEST = re.compile(r'[0-9a-f]{64}')
MAX_FILES = 64
MAX_SOURCE = 2 * 1024**2
MAX_CANDIDATE = 3 * 1024**2
CREDENTIAL = re.compile(rb'''(?i)(?:password|passwd|SSHPASS|api_key|secret_key)["']?\s*[:=]\s*["']([^"'\r\n]{1,128})["']''')


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(',', ':')).encode()


def validate_modules(files):
    if (not 0 < len(files) <= MAX_FILES or not all(MODULE.fullmatch(k) for k in files)
            or sum(map(len, files.values())) > MAX_SOURCE):
        raise ValueError('CANDIDATE_SCOPE')
    for name, raw in files.items():
        if not raw or len(raw) > 512 * 1024 or b'PRIVATE KEY-----' in raw:
            raise ValueError('CANDIDATE_SOURCE_DENIED')
        for match in CREDENTIAL.findall(raw):
            value = match.strip().lower()
            if (value not in {b'', b'password', b'redacted', b'***', b'********', b'none', b'null'}
                    and not value.startswith((b'<', b'${', b'your_', b'{'))):
                raise ValueError('POSSIBLE_CREDENTIAL_LITERAL_DENIED')
        compile(raw, name, 'exec')


def read_regular(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= limit:
            raise ValueError('SOURCE_FILE_TYPE_OR_SIZE')
        raw = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
        if (len(raw) != info.st_size or (info.st_mtime_ns, info.st_ctime_ns, info.st_size)
                != (after.st_mtime_ns, after.st_ctime_ns, after.st_size)):
            raise ValueError('SOURCE_CHANGED_DURING_READ')
        return raw


def pack(project, names):
    root = project.resolve(strict=True) / 'src' / 'research_export'
    if (root.resolve() != root or not 0 < len(names) <= MAX_FILES or len(set(names)) != len(names)
            or not all(MODULE.fullmatch(name) for name in names)):
        raise ValueError('CANDIDATE_SCOPE')
    files = {name: read_regular(root / name, 512 * 1024) for name in names}
    validate_modules(files)
    return canonical({'kind': KIND, 'files': {k: base64.b64encode(v).decode() for k, v in files.items()}})


def decode(raw):
    if not 0 < len(raw) <= MAX_CANDIDATE:
        raise ValueError('CANDIDATE_SIZE_LIMIT')
    value = json.loads(raw)
    if (type(value) is not dict or set(value) != {'kind', 'files'} or value['kind'] != KIND
            or type(value['files']) is not dict or not 0 < len(value['files']) <= MAX_FILES
            or any(type(v) is not str for v in value['files'].values()) or canonical(value) != raw):
        raise ValueError('CANDIDATE_INVALID')
    files = {k: base64.b64decode(v, validate=True) for k, v in value['files'].items()}
    validate_modules(files)
    return files


def received(inbox, digest):
    if not DIGEST.fullmatch(digest):
        raise ValueError('CANDIDATE_SHA256_INVALID')
    suffix = '__dicom136-research-' + digest + '.json'
    pattern = re.compile(r'[0-9a-f]{32}' + re.escape(suffix))
    candidates = [p for p in inbox.glob('*' + suffix) if pattern.fullmatch(p.name)]
    if not candidates:
        raise ValueError('CANDIDATE_NOT_RECEIVED')
    for path in candidates:
        raw = read_regular(path, MAX_CANDIDATE)
        if sha(raw) == digest:
            return decode(raw)
    raise ValueError('CANDIDATE_DIGEST_MISMATCH')


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--project', type=Path, default=Path(__file__).resolve().parents[2])
    cli.add_argument('modules', nargs='+')
    args = cli.parse_args()
    raw = pack(args.project, args.modules)
    digest = sha(raw)
    with tempfile.TemporaryDirectory(prefix='dicom136-candidate-') as directory:
        path = Path(directory) / ('dicom136-research-' + digest + '.json')
        path.write_bytes(raw)
        result = subprocess.run(['/usr/local/bin/inbox211', 'send', str(path)], check=True,
                                capture_output=True, timeout=120, text=True)
    receipt = json.loads(result.stdout)
    if receipt.get('state') != 'RECEIVED' or receipt.get('sha256') != digest:
        raise ValueError('CANDIDATE_RECEIPT_INVALID')
    print(json.dumps({'state': 'RECEIVED_BY_211', 'sha256': digest,
                      'modules': sorted(args.modules), 'received_name': receipt['received_name']}))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, SyntaxError, subprocess.SubprocessError) as error:
        print('ERROR=' + (str(error) if isinstance(error, ValueError) else type(error).__name__), file=sys.stderr)
        raise SystemExit(1)
