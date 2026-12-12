"""Enable console-only research releases on an existing H136 installation."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import h136_release as release
import h136_research_update as worker
from install_update import ENROLL, MODULE, UNITDIR, ctl, match_or_absent, pid, put, run, wait_for_enrollment_listener

CONSOLE_UNIT = 'dicom136-research-update.service'
CONSOLE = Path('/usr/local/sbin/dicom136-research-update')
WORKER_DROP = UNITDIR / (worker.WORKER + '.d') / '70-console-code-releases.conf'
RESEARCH_MODULE = worker.APP / 'h136_research_update.py'
PROTECTED = (release.WEB, worker.WORKER, 'dicom136-research-gateway.service')
FILES = {'h136_release.py', 'h136_research_update.py', 'install_update.py', 'install_research_console.py', 'BASELINE'}


def verify_package():
    expected = dict((name, sha) for sha, name in (line.split() for line in (HERE / 'SHA256SUMS').read_text().splitlines()))
    if set(expected) != FILES or any(release.sha_file(HERE / name) != sha for name, sha in expected.items()):
        raise ValueError('PACKAGE_CHECKSUM_FAILED')
    for name in FILES - {'BASELINE'}:
        compile((HERE / name).read_bytes(), name, 'exec')


def directory(path):
    path.mkdir(mode=0o755, exist_ok=True)
    if path.is_symlink() or path.stat().st_uid or path.stat().st_mode & 0o022:
        raise ValueError('UNTRUSTED_INSTALL_PATH')


def seed_original():
    if worker.ACTIVE.is_symlink():
        worker.module_hashes(worker.current_version())
        return
    if worker.ACTIVE.exists():
        raise ValueError('UNTRUSTED_WORKER_POINTER')
    original = worker.VERSIONS / 'original'
    with tempfile.TemporaryDirectory(dir=worker.VERSIONS, prefix='.original-') as name:
        stage = Path(name)
        stage.chmod(0o755)
        (stage / worker.PACKAGE).mkdir(mode=0o755)
        actual = worker.module_hashes(worker.APP)
        for module in actual:
            put(stage / worker.PACKAGE / module, (worker.APP / worker.PACKAGE / module).read_bytes())
        if worker.module_hashes(stage) != actual:
            raise ValueError('WORKER_BASELINE_CHANGED')
        if original.exists():
            if worker.module_hashes(worker.version('original')) != actual:
                raise ValueError('WORKER_BASELINE_CHANGED')
        else:
            stage.rename(original)
            release.sync_dir(worker.VERSIONS)
    worker.switch(original)


def config(spool):
    handler = f'/usr/bin/python3 -I {RESEARCH_MODULE}'
    return {
        RESEARCH_MODULE: (HERE / RESEARCH_MODULE.name).read_bytes(),
        WORKER_DROP: (f'[Service]\nBindReadOnlyPaths={worker.ACTIVE}/{worker.PACKAGE}:'
                      f'{worker.APP}/{worker.PACKAGE}\n').encode(),
        UNITDIR / CONSOLE_UNIT: f'''[Unit]
Description=Apply one signed DICOM research worker update at the console
RequiresMountsFor={spool} {worker.APP}
[Service]
Type=oneshot
ExecStart={handler} apply
TimeoutStartSec=245
NoNewPrivileges=yes
ProtectHome=yes
ProtectSystem=strict
PrivateTmp=yes
RestrictAddressFamilies=AF_UNIX
ReadWritePaths={worker.APP} {spool}
'''.encode(),
        CONSOLE: f'''#!/bin/sh
set -eu
if [ "$(id -u)" -ne 0 ] || [ "$#" -ne 0 ]; then
    printf 'RESULT=FAIL\\nERROR=RUN_SUDO_DICOM136_RESEARCH_UPDATE\\n'
    exit 1
fi
if ! /usr/bin/systemctl start {CONSOLE_UNIT}; then
    printf 'RESULT=FAIL\\nERROR=CONSOLE_UNIT_FAILED\\n'
    exit 1
fi
exec {handler} report
'''.encode(),
    }


def install():
    if '172.17.250.136/' not in run('/usr/sbin/ip', '-o', '-4', 'addr', 'show'):
        raise ValueError('WRONG_HOST')
    current = MODULE.read_bytes()
    candidate = (HERE / MODULE.name).read_bytes()
    baseline = json.loads((HERE / 'BASELINE').read_bytes())
    trusted = (MODULE, release.PUBLIC_KEY, worker.APP, release.SPOOL)
    if any(path.is_symlink() or path.stat().st_uid or path.stat().st_mode & 0o022 for path in trusted):
        raise ValueError('UNTRUSTED_EXISTING_INSTALL')
    if current != candidate and hashlib.sha256(current).hexdigest() != baseline['web_module_sha256']:
        raise ValueError('RELEASE_BASELINE_MISMATCH')
    if hashlib.sha256(release.PUBLIC_KEY.read_bytes()).hexdigest() != baseline['issuer_sha256']:
        raise ValueError('RELEASE_ISSUER_MISMATCH')
    preserved = {unit: pid(unit) for unit in PROTECTED}
    if not pid(ENROLL) or any(number <= 0 for number in preserved.values()):
        raise ValueError('SERVICES_NOT_READY')

    with release.lock(release.SPOOL / 'activate.lock'):
        spool = release.SPOOL / 'research'
        for path in (spool, worker.VERSIONS, WORKER_DROP.parent):
            directory(path)
        files = config(spool)
        previous_handler = None
        for path, data in files.items():
            if (path == RESEARCH_MODULE and path.is_file() and not path.is_symlink()
                    and path.stat().st_uid == 0 and not path.stat().st_mode & 0o022
                    and release.sha_file(path) == baseline['prior_console_sha256']):
                previous_handler = path.read_bytes()
                continue
            match_or_absent(path, data)
        seed_original()
        created = []
        replaced = False
        backup_path = None
        try:
            for path, data in files.items():
                if not path.exists():
                    put(path, data, 0o755 if path == CONSOLE else 0o644)
                    created.append(path)
                elif path == RESEARCH_MODULE and previous_handler is not None:
                    put(path, data)
            run('/usr/bin/systemd-analyze', 'verify', str(UNITDIR / CONSOLE_UNIT))
            ctl('daemon-reload')
            if current != candidate:
                backup_path = Path(tempfile.mkdtemp(prefix='dicom136-research-console-', dir='/var/backups')) / MODULE.name
                put(backup_path, current, 0o600)
                put(MODULE, candidate)
                replaced = True
                ctl('restart', ENROLL)
            wait_for_enrollment_listener()
            if any(pid(unit) != number for unit, number in preserved.items()):
                raise ValueError('PROTECTED_SERVICE_PID_CHANGED')
        except BaseException:
            if previous_handler is not None:
                put(RESEARCH_MODULE, previous_handler)
            if replaced:
                put(MODULE, current)
                ctl('restart', ENROLL)
                wait_for_enrollment_listener()
            for path in reversed(created):
                path.unlink()
            ctl('daemon-reload')
            raise
    print('RESULT=OK')
    print('UPDATE_COMMAND=sudo dicom136-research-update')
    print('WEB_GATEWAY_WORKER_PRESERVED=yes')
    if backup_path:
        print('BACKUP=' + str(backup_path))


def main():
    verify_package()
    if sys.argv[1:] == ['--check']:
        print('RESULT=PACKAGE_VERIFIED')
        return
    if sys.argv[1:] or os.geteuid() != 0:
        raise ValueError('ROOT_REQUIRED')
    os.umask(0o022)
    install()


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print('RESULT=FAIL')
        print('ERROR=' + str(error).splitlines()[0])
        sys.exit(1)
