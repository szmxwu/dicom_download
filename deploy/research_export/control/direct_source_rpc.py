"""Fixed SSH command for enrollment on one commissioned research source."""
import json
import os
import sys
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key

sys.path.insert(0, str(Path(__file__).resolve().parent))
from research_export.cohort_admin import install_approved
from research_export.cohorts import read_json
from research_export.direct_site import site_source


def handle(config, request, issuer):
    source = site_source(config)
    if source not in {'dicom193', 'dicom136', 'dicoma800'} or type(request) is not dict:
        raise ValueError('DIRECT_ENROLLMENT_SCOPE')
    if request == {'operation': 'health'}:
        return {'ok': True, 'source_id': source, 'state': 'READY'}
    if set(request) != {'operation', 'approval'} or request['operation'] != 'enroll':
        raise ValueError('DIRECT_ENROLLMENT_OPERATION')
    return {'ok': True, **install_approved(config, request['approval'], issuer)}


def load_context(config_path):
    config = read_json(config_path, root_owned=True)
    key = Path(config['direct_approval_public_key'])
    fd = os.open(key, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, 'rb') as stream:
        info = os.fstat(stream.fileno())
        if info.st_uid != 0 or info.st_mode & 0o022 or not 1 <= info.st_size <= 8192:
            raise ValueError('DIRECT_ISSUER_KEY')
        issuer = load_pem_public_key(stream.read(8193))
    if not isinstance(issuer, Ed25519PublicKey):
        raise ValueError('DIRECT_ISSUER_KEY')
    return config, issuer


def main():
    if os.geteuid() != 0 or len(sys.argv) != 2:
        raise ValueError('DIRECT_ENROLLMENT_EXECUTION_SCOPE')
    config, issuer = load_context(sys.argv[1])
    raw = sys.stdin.buffer.read(256 * 1024 + 1)
    if len(raw) > 256 * 1024:
        raise ValueError('DIRECT_ENROLLMENT_LIMIT')
    print(json.dumps(handle(config, json.loads(raw), issuer)))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        code = str(error)
        if not (code.isascii() and code.replace('_', '').isalnum() and code.isupper() and len(code) <= 80):
            code = 'DIRECT_ENROLLMENT_REFUSED'
        print(json.dumps({'ok': False, 'error': code}))
        raise SystemExit(1)
