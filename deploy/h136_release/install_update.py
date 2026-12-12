"""One-time bootstrap for the H136 signed release channel."""
import hashlib
from pathlib import Path
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import h136_release as release

RESEARCH = Path('/opt/dicom136-research')
HTTP = RESEARCH / 'direct_enrollment_https.py'
MODULE = RESEARCH / 'h136_release.py'
ENROLL = 'dicom136-research-enrollment.service'
UNITDIR = Path('/etc/systemd/system')
DROP = UNITDIR / (release.WEB + '.d') / '70-signed-releases.conf'
BOOT = 'dicom136-release-boot.service'
WORK = 'dicom136-release.service'
TIMER = 'dicom136-release.timer'
ORIGINAL = 'aa3f08e2161f6d232b2649b7e0274f491768407db877497d778fc73c46c5f845'
FILES = {'h136_release.py', 'install_update.py', 'direct_enrollment_https.py', 'release-issuer.pem'}


def run(*args, timeout=45):
    p = subprocess.run(args, check=True, text=True, capture_output=True, timeout=timeout)
    return p.stdout.strip()


def ctl(*args):
    return run('/usr/bin/systemctl', *args)


def pid(name):
    return int(ctl('show', name, '-p', 'MainPID', '--value'))


def enrollment_listener_ready():
    service_pid = pid(ENROLL)
    if service_pid <= 0:
        return False
    listeners = run('/usr/bin/ss', '-H', '-lntp4', 'sport = :8445', timeout=4)
    for line in listeners.splitlines():
        fields = line.split(maxsplit=5)
        if (len(fields) == 6 and fields[0] == 'LISTEN' and fields[3] == '172.17.250.136:8445'
                and re.search(r'\bpid=' + str(service_pid) + r'\b', fields[5])):
            return True
    return False


def wait_for_enrollment_listener():
    # The production listener only permits 211. A connect() issued on 136
    # tests neither the socket ownership nor that authorized network path.
    for _ in range(20):
        if enrollment_listener_ready():
            ctl('is-active', ENROLL)
            return
        time.sleep(0.5)
    raise ValueError('ENROLLMENT_SOCKET_NOT_LISTENING')


def verified_package():
    listed = dict((name, digest) for digest, name in (
        line.split() for line in (HERE / 'SHA256SUMS').read_text().splitlines()))
    if set(listed) != FILES or any(release.sha_file(HERE / name) != digest for name, digest in listed.items()):
        raise ValueError('PACKAGE_CHECKSUM_FAILED')


def put(path, contents, mode=0o644):
    release.atomic(path, contents)
    path.chmod(mode)
    release.sync_dir(path.parent)


def match_or_absent(path, contents):
    if path.is_symlink() or path.exists() and (path.read_bytes() != contents or path.stat().st_uid != 0):
        raise ValueError('EXISTING_CONFIGURATION_DIFFERS ' + str(path))


def initial_tree():
    seed = release.VERSIONS / 'original'
    if seed.is_dir():
        return seed
    with tempfile.TemporaryDirectory(dir=release.VERSIONS, prefix='.baseline-') as folder:
        root = Path(folder)
        root.chmod(0o755)
        for group in (*release.DIRS, *release.FILES):
            source = release.APP / group
            files = [source] if source.is_file() else list(source.rglob('*'))
            for entry in files:
                part = entry.relative_to(release.APP)
                if '__pycache__' in part.parts or entry.suffix == '.pyc':
                    continue
                if entry.is_symlink():
                    raise ValueError('BASELINE_SYMLINK')
                if entry.is_dir():
                    continue
                if not entry.is_file() or not release.allowed(part.as_posix()):
                    raise ValueError('BASELINE_FILE_SCOPE ' + str(part))
                target = root / part
                target.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
                with entry.open('rb') as input_file, target.open('xb') as output:
                    shutil.copyfileobj(input_file, output)
                    os.fchmod(output.fileno(), 0o644)
                    output.flush()
                    os.fsync(output.fileno())
        if any(not (root / name).exists() for name in (*release.DIRS, *release.FILES)):
            raise ValueError('BASELINE_INCOMPLETE')
        for folder_name, _, _ in os.walk(root, topdown=False):
            release.sync_dir(Path(folder_name))
        root.rename(seed)
        release.sync_dir(release.VERSIONS)
    return seed


def units():
    command = '/usr/bin/python3 -I ' + str(MODULE)
    common = f"""[Service]
Type=oneshot
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
RestrictAddressFamilies=AF_INET AF_UNIX
IPAddressDeny=any
IPAddressAllow=127.0.0.1/32
ReadWritePaths={release.BASE} {release.SPOOL}
"""
    return {
        UNITDIR / BOOT: f"""[Unit]
Description=Recover interrupted H136 DICOM release
Before={release.WEB}
RequiresMountsFor={release.BASE} {release.SPOOL}
{common}RemainAfterExit=yes
ExecStart={command} boot-recover
""".encode(),
        UNITDIR / WORK: f"""[Unit]
Description=Activate signed H136 DICOM web release
After={BOOT}
Requires={BOOT}
RequiresMountsFor={release.BASE} {release.SPOOL}
{common}TimeoutStartSec=240
ExecStart={command} tick
""".encode(),
        UNITDIR / TIMER: f"""[Unit]
Description=Check signed H136 DICOM web releases
[Timer]
OnBootSec=90
OnUnitInactiveSec=30
AccuracySec=2
Unit={WORK}
[Install]
WantedBy=timers.target
""".encode(),
        DROP: (f'[Unit]\nRequires={BOOT}\nAfter={BOOT}\n[Service]\n' +
               ''.join(f'BindReadOnlyPaths={release.ACTIVE}/{name}:{release.APP}/{name}\n'
                       for name in release.BINDS)).encode(),
    }


def main():
    verified_package()
    for name in ('h136_release.py', 'direct_enrollment_https.py'):
        compile((HERE / name).read_bytes(), name, 'exec')
    run('/usr/bin/openssl', 'pkey', '-pubin', '-in', str(HERE / 'release-issuer.pem'), '-noout')
    if sys.argv[1:] == ['--check']:
        print('RESULT=PACKAGE_VERIFIED')
        return
    if sys.argv[1:] or os.geteuid() != 0:
        raise ValueError('ROOT_REQUIRED')
    os.umask(0o022)
    if '172.17.250.136/' not in run('/usr/sbin/ip', '-o', '-4', 'addr', 'show'):
        raise ValueError('WRONG_HOST')
    if (release.BASE.is_symlink() or release.BASE.stat().st_uid or release.BASE.stat().st_mode & 0o022
            or ctl('show', release.WEB, '-p', 'WorkingDirectory', '--value') != str(release.APP)
            or ctl('show', release.WEB, '-p', 'User', '--value') != 'dicom136-web'):
        raise ValueError('WEB_LAYOUT_CHANGED')
    if not release.APP.is_dir() or not pid(release.WEB) or not pid(ENROLL):
        raise ValueError('SERVICES_NOT_READY')
    old = HTTP.read_bytes()
    candidate = (HERE / 'direct_enrollment_https.py').read_bytes()
    if HTTP.is_symlink() or HTTP.stat().st_uid or (old != candidate and hashlib.sha256(old).hexdigest() != ORIGINAL):
        raise ValueError('ENROLLMENT_BASELINE_MISMATCH')
    config = units()
    config[MODULE] = (HERE / MODULE.name).read_bytes()
    config[release.PUBLIC_KEY] = (HERE / release.PUBLIC_KEY.name).read_bytes()
    for path, contents in config.items():
        match_or_absent(path, contents)
    for directory, mode in ((release.SPOOL, 0o700), (release.VERSIONS, 0o755), (DROP.parent, 0o755)):
        directory.mkdir(mode=mode, exist_ok=True)
        if directory.is_symlink() or directory.stat().st_uid or directory.stat().st_mode & 0o022:
            raise ValueError('UNTRUSTED_INSTALL_PATH')

    web_pid = pid(release.WEB)
    if not release.ACTIVE.is_symlink():
        release.switch(initial_tree())
    elif release.ACTIVE.resolve(strict=True).parent != release.VERSIONS:
        raise ValueError('RELEASE_POINTER_SCOPE')
    backup = release.SPOOL / 'enrollment.original.py'
    if old != candidate:
        match_or_absent(backup, old)
        put(backup, old, 0o600)
    for path, contents in config.items():
        if not path.exists():
            put(path, contents)
    run('/usr/bin/systemd-analyze', 'verify', str(UNITDIR / BOOT), str(UNITDIR / WORK), str(UNITDIR / TIMER))
    ctl('daemon-reload')
    ctl('start', BOOT)

    if old != candidate:
        put(HTTP, candidate)
        try:
            ctl('restart', ENROLL)
            wait_for_enrollment_listener()
        except BaseException:
            put(HTTP, old)
            ctl('restart', ENROLL)
            raise
    else:
        wait_for_enrollment_listener()
    ctl('enable', '--now', TIMER)
    if pid(release.WEB) != web_pid:
        raise ValueError('WEB_PID_CHANGED_DURING_INSTALL')
    print('RESULT=OK')
    print('UPLOAD=https://172.17.250.136:8445/v1/dicom-download/releases')
    print('WEB_PID_PRESERVED=yes')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        print('RESULT=FAIL')
        print('ERROR=' + str(error).splitlines()[0])
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            print(error.stderr.splitlines()[0])
        sys.exit(1)
