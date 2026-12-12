#!/usr/bin/python3 -I
"""Fixed H193 project operations; isolated web releases and signed privileged components."""
import base64
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import pwd
import re
import resource
import secrets
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request

CONFIG = Path('/etc/dicom193-project-ops/config.json')
MAX_ARCHIVE = 64 * 1024**2
MAX_MEMBER = 16 * 1024**2
MAX_FILES = 2048
MAX_CHUNK = 512 * 1024
MAX_REQUEST = 800 * 1024
HEX = re.compile(r'^[a-f0-9]{64}$')
ROOT_FILES = {'README.md', 'README_CN.md', 'AGENTS.md', 'requirements.txt',
              'keywords.json', 'mr_clean_config.json', 'dcm2niix', 'dcm2niix.exe'}
COMPONENTS = {'web', 'research'}


class Denied(Exception):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def retry_known_failed_case(row, marker, no_payload, now):
    """Retry only a recorded failed read, not an unknown submit or data review."""
    require(row.get('state')=='HOLD' and row.get('reason')=='SOURCE_TASK_FAILED'
            and row.get('source_terminal_failed_no_payload') is True
            and not row.get('quarantined_by_operator') and no_payload, 'CASE_NOT_RETRYABLE')
    require(marker.get('source_status') in {'failed','missing'} and marker.get('source_task_id')==row.get('source_task_id')
            and marker.get('case_id')==row.get('case_id') and marker.get('local_payload_absent') is True,
            'FAILURE_NOT_CONFIRMED')
    require(not any(row.get(k) for k in ['source_manifest_sha256','export_id','grant_id','delivery_ack','cache_reclaimed']), 'CASE_HAS_PAYLOAD')
    count=row.get('channel_retries',0)
    require(type(count) is int and 0<=count<3, 'CASE_RETRY_LIMIT')
    result=dict(row);history=list(row.get('source_attempt_history',[]));require(len(history)<8,'CASE_RETRY_LIMIT')
    history.append({'task_id':row['source_task_id'],'status':marker['source_status'],'recovered_at':int(now),'basis':'APPROVED_CASE_KNOWN_FAILED_NO_PAYLOAD'})
    for key in ['source_task_id','submitted_at','source_queue_only','source_terminal_failed_no_payload','source_input_version','source_input_expanded_bytes','reason','resume_state']:result.pop(key,None)
    result.update(state='PENDING',channel_retries=count+1,source_attempt_history=history)
    return result


def require(condition, code):
    if not condition:
        raise Denied(code)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()


def valid_path(name, component):
    require(isinstance(name, str) and 0 < len(name) <= 240, 'BAD_PATH')
    q = PurePosixPath(name)
    require(not q.is_absolute() and '\\' not in name and str(q) == name
            and '..' not in q.parts and all(x not in {'.', ''} for x in q.parts), 'BAD_PATH')
    require(all(not x.startswith('.') for x in q.parts), 'PROTECTED_PATH')
    require(q.suffix.lower() not in {'.env', '.pem', '.key', '.p12', '.pfx', '.sqlite', '.db'}, 'PROTECTED_PATH')
    require(component in COMPONENTS, 'BAD_COMPONENT')
    if component == 'research':
        require(len(q.parts) == 3 and q.parts[:2] == ('src', 'research_export')
                and q.suffix == '.py', 'OUTSIDE_COMPONENT')
    else:
        require(name in ROOT_FILES or q.parts[0] in {'src', 'static', 'templates', 'dicom_tags', 'docs', 'test'},
                'OUTSIDE_COMPONENT')
        require(not (len(q.parts) > 1 and q.parts[0] == 'test' and q.parts[1] == 'output'), 'PROTECTED_PATH')
    return q


def inspect_archive(raw, component):
    require(len(raw) <= MAX_ARCHIVE, 'ARCHIVE_TOO_LARGE')
    rows = []
    names = set()
    total = 0
    # Streaming, bounded file count and decoded size. This function runs in an unprivileged child on H193.
    with tarfile.open(fileobj=io.BytesIO(raw), mode='r|gz') as archive:
        for member in archive:
            require(member.isfile(), 'NON_REGULAR_MEMBER')
            valid_path(member.name, component)
            require(member.name not in names, 'DUPLICATE_MEMBER')
            require(0 <= member.size <= MAX_MEMBER, 'MEMBER_TOO_LARGE')
            total += member.size
            require(total <= MAX_ARCHIVE and len(rows) < MAX_FILES, 'ARCHIVE_BUDGET')
            data = archive.extractfile(member).read(MAX_MEMBER + 1)
            require(len(data) == member.size, 'TRUNCATED_MEMBER')
            if member.name.endswith('.py'):
                compile(data, member.name, 'exec')  # compile only; never execute submitted Python
            names.add(member.name)
            rows.append({'path': member.name, 'bytes': len(data), 'sha256': digest(data),
                         'mode': 0o755 if member.name == 'dcm2niix' else 0o644,
                         'data': base64.b64encode(data).decode()})
    require(rows, 'EMPTY_ARCHIVE')
    return rows


def parser_limits():
    resource.setrlimit(resource.RLIMIT_AS, (512 * 1024**2, 512 * 1024**2))
    resource.setrlimit(resource.RLIMIT_CPU, (12, 12))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_FSIZE, (0, 0))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    import ctypes
    if ctypes.CDLL(None, use_errno=True).prctl(38, 1, 0, 0, 0) != 0:
        raise RuntimeError('NO_NEW_PRIVILEGES_FAILED')


def sandbox_child(user):
    u = pwd.getpwnam(user)
    def child():
        import ctypes
        # No host PACS/API/network access even if an archive parser is compromised.
        require(ctypes.CDLL(None,use_errno=True).unshare(0x40000000)==0,'PRIVATE_NETWORK_FAILED')
        os.setgroups([]);os.setgid(u.pw_gid);os.setuid(u.pw_uid)
        parser_limits()
    return u, child


def run_sandbox(raw, args, user):
    u, child = sandbox_child(user)
    result = subprocess.run(['/usr/bin/python3', '-I', '-B', str(Path(__file__).resolve()),
                             *args], input=raw, capture_output=True,timeout=25,
                            env={'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}, preexec_fn=child)
    require(result.returncode == 0, 'ARCHIVE_REJECTED')
    value = json.loads(result.stdout)
    require(value.get('ok') is True, value.get('error', 'ARCHIVE_REJECTED'))
    require(value.get('uid')==u.pw_uid and value.get('groups')==[],'PARSER_IDENTITY_FAILED')
    return value


def parse_unprivileged(raw, component, user):
    value = run_sandbox(raw,['--inspect-archive',component],user)
    return value['files']


def atomic_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name('.' + path.name + '.' + secrets.token_hex(8))
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(canonical(value)); stream.flush(); os.fsync(stream.fileno())
        os.replace(temp, path)
        parent = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        temp.unlink(missing_ok=True)


def open_absolute_dir(path):
    path = Path(path)
    require(path.is_absolute(), 'BAD_SERVER_ROOT')
    fd = os.open('/', os.O_DIRECTORY)
    try:
        for part in path.parts[1:]:
            next_fd = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd); fd = next_fd
        return fd
    except BaseException:
        os.close(fd)
        raise


def open_parent(root, name, create=False):
    parts = PurePosixPath(name).parts
    fd = open_absolute_dir(root)
    try:
        for part in parts[:-1]:
            if create:
                try:
                    os.mkdir(part, 0o755, dir_fd=fd)
                except FileExistsError:
                    pass
            next_fd = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd); fd = next_fd
        return fd, parts[-1]
    except BaseException:
        os.close(fd)
        raise


def read_target(root, name, attributes=None):
    try:
        fd, leaf = open_parent(root, name)
    except FileNotFoundError:
        return None
    try:
        try:
            f = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        except FileNotFoundError:
            return None
        with os.fdopen(f, 'rb') as stream:
            st = os.fstat(stream.fileno())
            require(stat.S_ISREG(st.st_mode), 'NON_REGULAR_TARGET')
            require(st.st_size <= MAX_MEMBER, 'TARGET_TOO_LARGE')
            if attributes is not None:
                attributes.update(mode=st.st_mode&0o777, owner=[st.st_uid,st.st_gid])
            return stream.read(MAX_MEMBER + 1)
    finally:
        os.close(fd)


def write_target(root, name, data, mode, owner):
    fd, leaf = open_parent(root, name, create=data is not None)
    tmp = '.dicom193-' + secrets.token_hex(12)
    try:
        if data is None:
            os.unlink(leaf, dir_fd=fd); os.fsync(fd); return
        out = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=fd)
        with os.fdopen(out, 'wb') as stream:
            stream.write(data); stream.flush(); os.fsync(stream.fileno())
            if owner is not None:
                os.fchown(stream.fileno(), *owner)
            os.fchmod(stream.fileno(), mode)
        os.rename(tmp, leaf, src_dir_fd=fd, dst_dir_fd=fd); os.fsync(fd)
    finally:
        try:
            os.unlink(tmp, dir_fd=fd)
        except FileNotFoundError:
            pass
        os.close(fd)


class Controller:
    def __init__(self, config, parser=None, now=time.time):
        self.config = config
        self.state = Path(config['state'])
        self.state.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.parser = parser or (lambda raw, comp: parse_unprivileged(raw, comp, config['parser_user']))
        self.now = now

    def isolated_web(self):
        return self.config.get('web_release_policy') == 'ISOLATED_SERVICE'

    def assert_web_boundary(self):
        require(self.isolated_web(), 'WEB_ISOLATION_NOT_CONFIGURED')
        uid = self.config['web_owner'][0]
        account = pwd.getpwuid(uid)
        require(uid not in {0, 1000, 1001} and account.pw_shell in {'/usr/sbin/nologin', '/bin/false'}, 'WEB_IDENTITY_UNSAFE')
        require(os.getgrouplist(account.pw_name, account.pw_gid) == [account.pw_gid], 'WEB_GROUPS_UNSAFE')
        names = ['User','Group','SupplementaryGroups','NoNewPrivileges','ProtectSystem','ProtectHome',
                 'PrivateTmp','PrivateDevices','CapabilityBoundingSet','RestrictSUIDSGID']
        command = ['/usr/bin/systemctl','show','dicom193-managed.service']
        for name in names:command += ['-p', name]
        result = subprocess.run(command,check=True,capture_output=True,text=True,timeout=10)
        props = dict(line.split('=',1) for line in result.stdout.splitlines() if '=' in line)
        expected = {'User':account.pw_name,'Group':account.pw_name,'SupplementaryGroups':'',
                    'NoNewPrivileges':'yes','ProtectSystem':'strict','ProtectHome':'yes',
                    'PrivateTmp':'yes','PrivateDevices':'yes','CapabilityBoundingSet':'','RestrictSUIDSGID':'yes'}
        require(all(props.get(k)==value for k,value in expected.items()), 'WEB_SANDBOX_DRIFT')
        unit = Path('/etc/systemd/system/dicom193-managed.service')
        require(digest(unit.read_bytes()) == self.config.get('web_unit_sha256'), 'WEB_UNIT_CHANGED')
        root = Path(self.config['web_root'])
        require(root == Path('/opt/dicom193-app') and root.stat().st_uid == 0
                and not root.stat().st_mode & 0o022, 'WEB_ROOT_UNSAFE')

    def authorize_release(self, grant, sha, component):
        if component == 'web' and self.isolated_web():
            self.assert_web_boundary()
            descriptor = self.descriptor(sha, component)
            return {**descriptor, 'expires_at':int(self.now())+7*86400}
        return self.verify_grant(grant, sha, component)

    def maintenance(self, seconds):
        require(type(seconds) is int and 0 <= seconds <= 900, 'BAD_MAINTENANCE_DURATION')
        path=Path(self.config['cohort_db']).parent/'project-web-maintenance.json'
        until=int(self.now())+seconds if seconds else 0
        atomic_json(path, {'schema':1,'expires_at':until})
        return {'state':'ADMISSIONS_PAUSED' if seconds else 'ADMISSIONS_RESUMED',
                'source':'dicom193','expires_at':until,'existing_tasks_continue':True}

    def pending_web_imports(self):
        import sqlite3
        root=Path(self.config['cohort_db']).parent
        with sqlite3.connect('file:'+self.config['cohort_db']+'?mode=ro',uri=True,timeout=3) as db:
            rows=db.execute("SELECT cohort,body FROM cases WHERE state IN ('SUBMITTING','ACQUIRING','HOLD')").fetchall()
        total=0
        for cid,raw in rows:
            spec=json.loads((root/'specs'/(cid+'.json')).read_text())
            if spec.get('source_id','dicom193')!='dicom193':continue
            row=json.loads(raw)
            if row.get('quarantined_by_operator') or row.get('source_terminal_failed_no_payload') is True:continue
            if row['state'] in {'SUBMITTING','ACQUIRING'} or row.get('source_task_id') and row.get('resume_state') in {'SUBMITTING','ACQUIRING'}:
                total+=1
        return total

    def repair_download(self, cid):
        import sqlite3
        require(isinstance(cid,str) and re.fullmatch('[0-9a-f]{32}',cid), 'BAD_COHORT_ID')
        cfg=json.loads(Path('/etc/research-cohort/config.json').read_text());root=Path(cfg['state'])
        registry=json.loads(Path(cfg['registry']).read_text())['cohorts'];grant=registry.get(cid,{})
        spec=json.loads((root/'specs'/(cid+'.json')).read_text())
        require(grant.get('status')=='APPROVED' and grant.get('not_before',float('inf'))<=self.now()<grant.get('expires_at',0)
                and spec.get('not_before',float('inf'))<=self.now()<spec.get('expires_at',0), 'COHORT_NOT_APPROVED')
        require(digest(canonical(spec))==grant.get('spec_sha256') and spec.get('certificate_sha256')==grant.get('certificate_sha256')
                ==self.config.get('recovery_certificate_sha256'), 'COHORT_SCOPE_DENIED')
        database=root/'cohorts.sqlite';retried=0
        with sqlite3.connect(database,timeout=20) as db:
            db.execute('BEGIN IMMEDIATE')
            state=db.execute('SELECT cancelled,source_bytes,published_bytes,transfer_bytes FROM cohorts WHERE id=?',(cid,)).fetchone()
            require(state is not None and not state[0], 'COHORT_CANCELLED')
            rows=db.execute("SELECT id,body FROM cases WHERE cohort=? AND state='HOLD'",(cid,)).fetchall()
            for case_id,raw in rows:
                row=json.loads(raw);require(re.fullmatch('[0-9a-f]{32}',case_id), 'BAD_CASE_ID')
                path=root/'work'/cid/case_id;marker=path/'terminal-source-failure.json'
                if not marker.is_file():continue
                absent=not any(os.path.lexists(path/name) for name in ['source','source.zip','source.partial','source-manifest.json','published-manifest.json'])
                evidence=json.loads(marker.read_text())
                if evidence.get('cohort_id')!=cid:continue
                try:new=retry_known_failed_case(row,evidence,absent,self.now())
                except Denied:continue
                changed=db.execute("UPDATE cases SET state='PENDING',body=? WHERE cohort=? AND id=? AND state='HOLD' AND body=?",
                                   (json.dumps(new),cid,case_id,raw)).rowcount;retried+=changed
            require(db.execute('SELECT cancelled,source_bytes,published_bytes,transfer_bytes FROM cohorts WHERE id=?',(cid,)).fetchone()==state,
                    'COHORT_ACCOUNTING_CHANGED')
        # Fixed root-owned controller modules; no candidate application code is imported.
        sys.path[:0]=['/opt/research-export/vendor','/opt/research-export']
        from research_export.cohorts import CohortControl
        control=CohortControl(cfg['registry'],cfg['ingress'],cfg['status'],rate_limit=120)
        control.submit(cid,spec['certificate_sha256'],'lease',{'request_id':secrets.token_hex(16)})
        for unit in ['research-export.service','research-cohort-worker.service']:
            subprocess.run(['/usr/bin/systemctl','start',unit],check=True,capture_output=True,timeout=30)
        return {'state':'RECOVERY_REQUESTED','retried_known_failed_cases':retried,'cohort_scope_and_accounting_preserved':True,
                'data_review_or_unknown_outcomes_unchanged':True,'requires_211':False}

    def guard(self):
        path = self.state / 'web-guard.json'
        return json.loads(path.read_text()) if path.exists() else dict(self.config.get('web_guard', {}))

    def update_guard(self, changes):
        guard = self.guard()
        for name, value in changes.items():
            if name.startswith(('docs/', 'test/')) or not (name.endswith(('.py','.so'))
                    or name.startswith('templates/') or name=='dcm2niix'):
                continue
            if value is None:
                guard.pop(name, None)
            else:
                guard[name] = value
        atomic_json(self.state / 'web-guard.json', guard)

    def restart_web(self):
        if self.isolated_web():self.assert_web_boundary()
        guard = self.guard()
        require(guard, 'TRUSTED_BASELINE_MISSING')
        require(all(read_target(Path(self.config['web_root']), name) is not None
                    and digest(read_target(Path(self.config['web_root']), name)) == value
                    for name, value in guard.items()), 'UNREVIEWED_RUNTIME_CHANGE')
        # A dead, absent process can be restarted; an unresponsive live instance is not killed blindly.
        try:
            self.check_idle('web')
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            require(not self.web_pids(), 'LIVE_QUEUE_UNKNOWN')
        else:
            self.stop('web')
        self.start('web')
        return {'state': 'RESTARTED', 'component': 'web', 'new_code_published': False}

    def paths(self, sha):
        require(isinstance(sha, str) and HEX.fullmatch(sha), 'BAD_RELEASE_ID')
        root = self.state / 'releases' / sha
        return root, root / 'payload.tar.gz', root / 'record.json'

    def prune(self):
        roots = list((self.state / 'releases').glob('*'))
        records = []
        for root in roots:
            p = root / 'record.json'
            record = json.loads(p.read_text()) if p.exists() else {}
            records.append((root, record))
        retained = {r.name for r, v in sorted(records, key=lambda x:x[1].get('applied_at',0), reverse=True)[:2]
                    if v.get('state') == 'APPLIED'}
        for root, record in records:
            if root.name in retained or record.get('state') == 'DEPLOYING':
                continue
            if self.now() - root.stat().st_mtime > 7*86400 and record.get('state') in {None,'STAGED','ROLLED_BACK','APPLIED'}:
                shutil.rmtree(root)  # private root-owned opaque artifacts only, never clinical paths

    def used_bytes(self):
        return sum(p.stat().st_size for p in self.state.rglob('*') if p.is_file())

    def target(self, component, name):
        valid_path(name, component)
        if component == 'web':
            return Path(self.config['web_root']), name
        return Path(self.config['research_root']), PurePosixPath(name).name

    def rows(self, sha, component):
        _, blob, _ = self.paths(sha)
        raw = blob.read_bytes()
        require(digest(raw) == sha, 'PAYLOAD_CHANGED')
        return self.parser(raw, component)

    def descriptor(self, sha, component, include_baseline=False):
        files = self.rows(sha, component)
        # A late human review refreshes retention without issuing or extending any approval.
        root, _, _ = self.paths(sha)
        os.utime(root, None)
        baseline = {}
        changes = []
        for row in files:
            root, name = self.target(component, row['path'])
            old = read_target(root, name)
            baseline[row['path']] = digest(old) if old is not None else None
            if baseline[row['path']] != row['sha256']:
                changes.append({k: row[k] for k in ['path', 'bytes', 'sha256']})
        result = {'server_id': self.config['server_id'], 'project': 'dicom_download',
                'component': component, 'archive_sha256': sha,
                'baseline_sha256': digest(canonical(baseline)),
                'manifest_sha256': digest(canonical([{k: r[k] for k in ['path', 'bytes', 'sha256', 'mode']} for r in files])),
                'files': len(files), 'changed_files': changes,
                'requires_restart': any(not x['path'].startswith('docs/') for x in changes)}
        if include_baseline:result['_baseline']=baseline
        return result

    def queue(self):
        # Deliberately no health/monitoring/PACS probes or raw task/log export.
        request = urllib.request.Request('http://127.0.0.1:5005/api/queue/status')
        with urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect()).open(request, timeout=5) as response:
            value = json.loads(response.read(256 * 1024))
        require(all(type(value.get(k)) is int and 0<=value[k]<=10000
                    for k in ['running','pending','max_concurrent']),'QUEUE_UNKNOWN')
        return {k:value[k] for k in ['running','pending','max_concurrent']}

    def check_idle(self, component):
        q = self.queue()
        require(type(q.get('running')) is int and type(q.get('pending')) is int, 'QUEUE_UNKNOWN')
        require(q['running'] == q['pending'] == 0, 'SERVICE_BUSY')
        if component == 'web' and self.config.get('cohort_db'):
            require(self.pending_web_imports()==0, 'SOURCE_RESULTS_NOT_IMPORTED')
        if component == 'research':
            states = self.research_counts().items()
            require(all(state in {'PENDING','HOLD','PUBLISHED', 'ACKED', 'DELIVERED', 'COMPLETE', 'COMPLETED', 'CANCELLED', 'FAILED'}
                        or count == 0 for state, count in states), 'RESEARCH_SERVICE_BUSY')
        return q

    def research_counts(self):
        import sqlite3
        connection=sqlite3.connect('file:'+self.config['cohort_db']+'?mode=ro',uri=True,timeout=3)
        try:rows=connection.execute('SELECT state,COUNT(*) FROM cases GROUP BY state').fetchall()
        finally:connection.close()
        allowed={'PENDING','HOLD','SUBMITTING','ACQUIRING','RECEIVING','VERIFYING','PUBLISHING',
                 'PUBLISHED','ACKED','DELIVERED','COMPLETE','COMPLETED','CANCELLED','FAILED','REVOKED'}
        out={}
        for state,count in rows:
            key=state if state in allowed else 'OTHER';out[key]=out.get(key,0)+int(count)
        return out

    def verify_grant(self, grant, sha, component):
        require(isinstance(grant, dict) and set(grant) == {'payload', 'signature'}, 'BAD_GRANT')
        payload = grant['payload']
        require(isinstance(payload, dict) and set(payload) == {
            'schema', 'server_id', 'project', 'component', 'archive_sha256', 'baseline_sha256',
            'manifest_sha256', 'issued_at', 'expires_at', 'reason'}, 'BAD_GRANT')
        require(payload['schema'] == 1 and payload['server_id'] == self.config['server_id']
                and payload['project'] == 'dicom_download' and payload['component'] == component
                and payload['archive_sha256'] == sha, 'GRANT_SCOPE')
        require(type(payload['issued_at']) is int and type(payload['expires_at']) is int,
                'BAD_GRANT_TIME')
        require(payload['issued_at'] - 60 <= self.now() < payload['expires_at']
                <= payload['issued_at'] + 48 * 3600, 'GRANT_EXPIRED')
        signature = base64.b64decode(grant['signature'], validate=True)
        require(len(signature) == 64, 'BAD_SIGNATURE')
        with tempfile.TemporaryDirectory(prefix='dicom193-signature-') as tmp:
            data = Path(tmp) / 'data'; data.write_bytes(canonical(payload))
            sig = Path(tmp) / 'signature'; sig.write_bytes(signature)
            result = subprocess.run(['/usr/bin/openssl', 'pkeyutl', '-verify', '-pubin',
                                     '-inkey', self.config['publisher_public_key'], '-rawin',
                                     '-in', str(data), '-sigfile', str(sig)],
                                    capture_output=True, timeout=10)
        require(result.returncode == 0, 'BAD_SIGNATURE')
        return payload

    def apply(self, sha, component, grant):
        root, _, record_path = self.paths(sha)
        record = json.loads(record_path.read_text())
        require(record['component'] == component, 'COMPONENT_CONFLICT')
        if record.get('state') == 'APPLIED':
            require(not self.descriptor(sha,component)['changed_files'],'DEPLOYED_VERSION_DRIFT')
            return {'state': 'ALREADY_APPLIED', 'release': sha, 'business_restarted': False}
        require(record.get('state') in {'STAGED', 'ROLLED_BACK'}, 'RECONCILE_REQUIRED')
        payload = self.authorize_release(grant, sha, component)
        descriptor = self.descriptor(sha, component, include_baseline=True)
        baseline = descriptor.pop('_baseline')
        require(all(payload[k] == descriptor[k] for k in ['baseline_sha256', 'manifest_sha256']),
                'BASELINE_OR_MANIFEST_CHANGED')
        files = self.rows(sha, component)
        changed = {r['path'] for r in descriptor['changed_files']}
        files = [r for r in files if r['path'] in changed]
        old = []; old_bytes = 0
        for row in files:
            target, name = self.target(component, row['path'])
            attributes = {}
            previous = read_target(target, name, attributes)
            require((digest(previous) if previous is not None else None)==baseline[row['path']],
                    'EXTERNAL_TARGET_CHANGE')
            old_bytes += len(previous) if previous is not None else 0
            require(old_bytes <= MAX_ARCHIVE, 'BACKUP_BUDGET')
            old.append({'path': row['path'], 'data': base64.b64encode(previous).decode() if previous is not None else None,
                        'sha256': digest(previous) if previous is not None else None, **attributes})
        require(self.used_bytes()+len(canonical(old))<=512*1024**2,'STORAGE_BUDGET')
        restart = descriptor['requires_restart']
        atomic_json(root / 'backup.json', old)
        atomic_json(record_path, {**record, 'state': 'DEPLOYING', 'component': component,
                                  'descriptor': descriptor, 'approved_until': payload['expires_at']})
        stopped = False
        stop_attempted = False
        try:
            if restart:
                self.check_idle(component)
                stop_attempted = True
                self.stop(component)
                stopped = True
            for row in files:
                target, name = self.target(component, row['path'])
                previous = next(x for x in old if x['path']==row['path'])
                current = read_target(target,name)
                require((digest(current) if current is not None else None)==previous['sha256'],'EXTERNAL_TARGET_CHANGE')
                owner = tuple(previous.get('owner',self.config.get('web_file_owner',self.config['web_owner']) if component=='web' else [0,0]))
                write_target(target, name, base64.b64decode(row['data']), previous.get('mode',row['mode']), owner)
            if restart:
                self.start(component)
            if component == 'web':
                self.update_guard({r['path']:r['sha256'] for r in files})
            atomic_json(record_path, {**record, 'state': 'APPLIED', 'component': component,
                                      'descriptor': descriptor, 'approved_until': payload['expires_at'],
                                      'applied_at': int(self.now())})
            return {'state': 'APPLIED', 'release': sha, 'changed_files': len(descriptor['changed_files']),
                    'business_restarted': restart}
        except Exception as error:
            # Expected failures restore only the original changed files. Unknown external edits
            # are never overwritten; a killed controller leaves its durable DEPLOYING journal.
            try:
                for row in old:
                    target, name = self.target(component, row['path'])
                    current = read_target(target, name)
                    current_hash = digest(current) if current is not None else None
                    new_hash = next(r['sha256'] for r in files if r['path'] == row['path'])
                    require(current_hash in {row['sha256'], new_hash}, 'TARGET_CHANGED')
                    if current_hash != row['sha256']:
                        original = base64.b64decode(row['data']) if row['data'] is not None else None
                        write_target(target, name, original, row.get('mode',0o755 if row['path']=='dcm2niix' else 0o644),
                                     tuple(row.get('owner',self.config['web_owner'] if component=='web' else [0,0])))
                if stopped or (stop_attempted and (component=='research' or not self.web_pids())):
                    self.start(component)
                atomic_json(record_path, {**record, 'state': 'ROLLED_BACK', 'component': component,
                                          'last_error': str(error) if isinstance(error, Denied) else 'DEPLOY_FAILED'})
            except Exception:
                raise Denied('RECONCILE_REQUIRED') from None
            raise error

    def rollback(self, sha):
        root, _, record_path = self.paths(sha)
        record = json.loads(record_path.read_text())
        require(record.get('state') == 'APPLIED' and (record.get('component')=='web' and self.isolated_web()
                or self.now() < record.get('approved_until', 0)), 'ROLLBACK_NOT_APPROVED')
        if record.get('component')=='web' and self.isolated_web():self.assert_web_boundary()
        component = record['component'];files = self.rows(sha, component)
        changed = {r['path'] for r in record['descriptor']['changed_files']}
        files = [r for r in files if r['path'] in changed]
        for row in files:
            target, name = self.target(component, row['path'])
            data = read_target(target, name)
            require(data is not None and digest(data) == row['sha256'], 'TARGET_CHANGED')
        old = json.loads((root / 'backup.json').read_text())
        restart = record['descriptor']['requires_restart']
        if restart:
            self.check_idle(component);self.stop(component)
        for row in old:
            target, name = self.target(component, row['path'])
            data = base64.b64decode(row['data']) if row['data'] is not None else None
            write_target(target, name, data, row.get('mode',0o755 if row['path']=='dcm2niix' else 0o644),
                         tuple(row.get('owner',self.config['web_owner'] if component=='web' else [0,0])))
        if restart:
            self.start(component)
        if component == 'web':
            self.update_guard({r['path']:r['sha256'] for r in old})
        atomic_json(record_path, {**record, 'state': 'ROLLED_BACK', 'rolled_back_at': int(self.now())})
        return {'state': 'ROLLED_BACK', 'release': sha, 'business_restarted': restart}

    def recover(self, sha):
        root, _, record_path = self.paths(sha)
        record = json.loads(record_path.read_text())
        require(record.get('state') == 'DEPLOYING', 'NO_INTERRUPTED_DEPLOYMENT')
        component = record['component']
        old = json.loads((root/'backup.json').read_text())
        files = {r['path']:r for r in self.rows(sha, component)}
        for row in old:
            target, name = self.target(component, row['path'])
            current = read_target(target, name)
            require((digest(current) if current is not None else None) in {row['sha256'], files[row['path']]['sha256']},
                    'EXTERNAL_TARGET_CHANGE')
        restart = record['descriptor']['requires_restart']
        if restart:
            if component == 'web' and not self.web_pids():
                pass
            else:
                self.check_idle(component);self.stop(component)
        for row in old:
            target, name = self.target(component, row['path'])
            current = read_target(target, name)
            if (digest(current) if current is not None else None) == row['sha256']:
                continue
            write_target(target, name, base64.b64decode(row['data']) if row['data'] is not None else None,
                         row.get('mode',0o755 if row['path']=='dcm2niix' else 0o644),
                         tuple(row.get('owner',self.config['web_owner'] if component=='web' else [0,0])))
        if component == 'web':self.update_guard({r['path']:r['sha256'] for r in old})
        if restart:self.start(component)
        atomic_json(record_path, {**record,'state':'ROLLED_BACK','recovered_at':int(self.now())})
        return {'state':'RECOVERED_ORIGINAL_VERSION','release':sha,'new_approval_required':False}

    def web_pids(self):
        pids = []
        for p in Path('/proc').iterdir():
            if not p.name.isdigit():
                continue
            try:
                args = (p / 'cmdline').read_bytes().split(b'\0')
                if [x.decode() for x in args if x] == self.config['web_argv'] \
                        and (p / 'cwd').resolve() == Path(self.config['web_root']) \
                        and p.stat().st_uid == self.config['web_owner'][0]:
                    pids.append(int(p.name))
            except (OSError, ProcessLookupError):
                continue
        return pids

    def stop(self, component):
        if component == 'research':
            subprocess.run(['/usr/bin/systemctl', 'stop', 'research-cohort-worker.service',
                            'research-export.service'], check=True, capture_output=True, timeout=45)
            return
        pids = self.web_pids()
        require(len(pids) == 1, 'PROCESS_IDENTITY_UNCERTAIN')
        pid = pids[0]
        os.kill(pid, signal.SIGTERM)
        for _ in range(150):
            if not Path('/proc', str(pid)).exists():
                return
            time.sleep(.2)
        raise Denied('PROCESS_DID_NOT_EXIT')

    def start(self, component):
        if component == 'research':
            subprocess.run(['/usr/bin/systemctl', 'start', 'research-export.service',
                            'research-cohort-worker.service'], check=True, capture_output=True, timeout=60)
            return
        # Fixed trusted launcher, never a caller-supplied command, interpreter, env or unit.
        if self.isolated_web():self.assert_web_boundary()
        subprocess.run(['/usr/bin/systemctl', 'start', 'dicom193-managed.service'],
                       check=True, capture_output=True, timeout=45)
        for _ in range(120):
            try:
                self.queue()
                subprocess.run(['/usr/bin/systemctl','enable','dicom193-managed.service'],
                               check=True,capture_output=True,timeout=15)
                return
            except Exception:
                time.sleep(.5)
        raise Denied('WEB_START_HEALTH_FAILED')

    def handle(self, request):
        require(isinstance(request, dict), 'BAD_REQUEST')
        action = request.get('action')
        schemas = {'status': {'action'}, 'check': {'action'},'maintenance':{'action','seconds'},'repair_download':{'action','cohort_id'},'upload': {'action','release','offset','data'},
                   'upload-info': {'action','release'},
                   'restart': {'action'},
                   'seal': {'action','release','component'}, 'inspect': {'action','release','component'},
                   'artifact': {'action','release','offset'}, 'deploy': {'action','release','component','grant'},
                   'rollback': {'action','release'}, 'recover': {'action','release'}, 'discard': {'action','release'}}
        require(action in schemas and set(request) == schemas[action], 'ACTION_OR_FIELDS_DENIED')
        if action=='maintenance':return self.maintenance(request['seconds'])
        if action=='repair_download':return self.repair_download(request['cohort_id'])
        if action=='check':
            probe=run_sandbox(b'',['--sandbox-probe'],self.config['parser_user'])
            require(probe['host_queue_access'] is False,'PARSER_NETWORK_NOT_ISOLATED')
            return {'state':'CHECKED','archive_parser':probe,'production_env_exported':False,
                    'publisher_key_on193':'public-only','root_code_requires_signature':True}
        if action == 'restart':
            return self.restart_web()
        if action == 'status':
            try:q=self.queue()
            except Exception:q={'available':False}
            try:research=self.research_counts()
            except Exception:research={'available':False}
            try:imports=self.pending_web_imports()
            except Exception:imports=None
            releases=[]
            for p in sorted((self.state/'releases').glob('*/record.json')):
                record=json.loads(p.read_text());releases.append({k:record[k] for k in ['release','state','component','last_error'] if k in record})
            return {'project':'dicom_download','server_id':self.config['server_id'],'queue':q,
                    'release_policy':'ISOLATED_WEB_TRUSTED_RESEARCH' if self.isolated_web() else 'TRUSTED_211_SIGNATURE','releases':releases,'credentials_exported':False,
                    'web_pending_imports':imports,
                    'research_case_counts':research,
                    'jobs':[json.loads(p.read_text()) for p in (self.state/'jobs').glob('*.status.json')]}
        sha=request['release'];root,blob,record_path=self.paths(sha)
        if action == 'upload-info':
            return {'state': json.loads(record_path.read_text())['state'] if record_path.exists() else 'UPLOADING',
                    'offset': blob.stat().st_size if blob.exists() else 0}
        if action == 'discard':
            record=json.loads(record_path.read_text()) if record_path.exists() else {}
            require(record.get('state') in {None,'STAGED'},'RELEASE_HISTORY_PROTECTED')
            if root.exists():shutil.rmtree(root)
            return {'state':'UNPUBLISHED_STAGE_DISCARDED','release':sha}
        if action == 'upload':
            require(type(request['offset']) is int and 0<=request['offset']<=MAX_ARCHIVE, 'BAD_OFFSET')
            data=base64.b64decode(request['data'],validate=True);require(0<len(data)<=MAX_CHUNK,'CHUNK_BUDGET')
            require(request['offset']+len(data)<=MAX_ARCHIVE,'ARCHIVE_TOO_LARGE')
            root.parent.mkdir(mode=0o700,exist_ok=True)
            self.prune()
            require(root.exists() or len(list(root.parent.iterdir()))<64,'STORAGE_BUDGET')
            require(self.used_bytes()+len(data)<=512*1024**2,'STORAGE_BUDGET')
            root.mkdir(mode=0o700,exist_ok=True)
            if record_path.exists():return {'state':json.loads(record_path.read_text())['state'],'offset':blob.stat().st_size}
            if not blob.exists():blob.touch(mode=0o600)
            require(blob.stat().st_size==request['offset'],'OFFSET_CONFLICT')
            with blob.open('ab') as stream:stream.write(data);stream.flush();os.fsync(stream.fileno())
            return {'state':'UPLOADING','offset':blob.stat().st_size}
        if action=='seal':
            component=request['component'];require(component in COMPONENTS,'BAD_COMPONENT')
            descriptor=self.descriptor(sha,component)
            if not record_path.exists():atomic_json(record_path,{'release':sha,'state':'STAGED','component':component,'created_at':int(self.now())})
            else:require(json.loads(record_path.read_text())['component']==component,'COMPONENT_CONFLICT')
            return {'state':json.loads(record_path.read_text())['state'],'descriptor':descriptor}
        if action=='inspect':return {'state':'INSPECTED','descriptor':self.descriptor(sha,request['component'])}
        if action=='artifact':
            require(record_path.exists(),'NOT_SEALED');offset=request['offset'];require(type(offset)is int and 0<=offset<=blob.stat().st_size,'BAD_OFFSET')
            with blob.open('rb') as stream:stream.seek(offset);data=stream.read(MAX_CHUNK)
            return {'state':'ARTIFACT','offset':offset,'bytes':len(data),'total':blob.stat().st_size,'data':base64.b64encode(data).decode()}
        if action=='deploy':return self.apply(sha,request['component'],request['grant'])
        if action=='recover':return self.recover(sha)
        return self.rollback(sha)


def job_alive(job):
    try:
        p=Path('/proc')/str(job['pid']);args=(p/'cmdline').read_bytes().split(b'\0')
        return p.stat().st_uid==0 and b'--run-job' in args and job['key'].encode() in args
    except (KeyError,OSError):return False


def submit_job(controller,request):
    action=request['action'];key=request.get('release','restart')
    require(key=='restart' or HEX.fullmatch(key),'BAD_RELEASE_ID')
    if key!='restart':
        _,_,record_path=controller.paths(key)
        require(record_path.exists(),'RELEASE_NOT_STAGED')
        record=json.loads(record_path.read_text())
        if action=='rollback':
            require(record.get('state')=='APPLIED' and (record.get('component')=='web' and controller.isolated_web()
                    or controller.now()<record.get('approved_until',0)),
                    'ROLLBACK_NOT_APPROVED')
        if action=='recover':require(record.get('state')=='DEPLOYING','NO_INTERRUPTED_DEPLOYMENT')
    jobs=controller.state/'jobs';jobs.mkdir(mode=0o700,exist_ok=True)
    status_file=jobs/(key+'.status.json')
    if status_file.exists():
        previous=json.loads(status_file.read_text())
        if previous.get('state') in {'QUEUED','RUNNING'} and job_alive(previous):
            return {'state':previous['state'],'job':key,'original_job_preserved':True}
    if action=='deploy':
        root,_,record_path=controller.paths(key);record=json.loads(record_path.read_text())
        require(record.get('component')==request['component'],'COMPONENT_CONFLICT')
        if record.get('state')=='APPLIED':
            require(not controller.descriptor(key,request['component'])['changed_files'],'DEPLOYED_VERSION_DRIFT')
            return {'state':'ALREADY_APPLIED','release':key,'business_restarted':False}
        require(record.get('state') in {'STAGED','ROLLED_BACK'},'USE_RECOVER_FOR_INTERRUPTED_DEPLOYMENT')
        payload=controller.authorize_release(request['grant'],key,request['component'])
        desc=controller.descriptor(key,request['component'])
        require(all(payload[k]==desc[k] for k in ['baseline_sha256','manifest_sha256']),'BASELINE_OR_MANIFEST_CHANGED')
        if desc['requires_restart']:controller.check_idle(request['component'])
    elif action=='restart':
        if status_file.exists():require(time.time()-previous.get('submitted_at',0)>=60,'RESTART_COOLDOWN')
    else:
        require(action in {'rollback','recover'},'ACTION_DENIED')
        # Validate fields now as well as in the worker, without changing service state.
        require(set(request)=={'action','release'},'ACTION_OR_FIELDS_DENIED')
    atomic_json(jobs/(key+'.request.json'),request)
    process=subprocess.Popen(['/usr/bin/python3','-I',str(Path(__file__).resolve()),'--run-job',key],
                             stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                             start_new_session=True,close_fds=True,env={'PATH':'/usr/bin:/bin','LANG':'C.UTF-8'})
    atomic_json(status_file,{'key':key,'pid':process.pid,'action':action,'state':'QUEUED','submitted_at':int(time.time())})
    return {'state':'QUEUED','job':key,'survives_client_disconnect':True}


def run_job(key):
    require(os.geteuid()==0 and (key=='restart' or HEX.fullmatch(key)),'JOB_CALLER_DENIED')
    controller=Controller(json.loads(CONFIG.read_text()));jobs=controller.state/'jobs'
    with (controller.state/'operations.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        request=json.loads((jobs/(key+'.request.json')).read_text())
        status_path=jobs/(key+'.status.json');status=json.loads(status_path.read_text())
        require(status['pid']==os.getpid(),'JOB_REPLACED')
        atomic_json(status_path,{**status,'state':'RUNNING'})
        try:
            result=controller.handle(request);out={**status,'state':'SUCCEEDED','result':result}
        except Exception as error:
            out={**status,'state':'FAILED','error':str(error) if isinstance(error,Denied) else 'OPERATION_FAILED'}
        atomic_json(status_path,{**out,'finished_at':int(time.time())})


def main():
    if sys.argv[1:]==['--sandbox-probe']:
        import socket
        require(os.geteuid()!=0,'PARSER_MUST_BE_UNPRIVILEGED')
        try:
            with socket.create_connection(('127.0.0.1',5005),timeout=.2):reachable=True
        except OSError:reachable=False
        print(json.dumps({'ok':True,'uid':os.getuid(),'groups':os.getgroups(),
                          'host_queue_access':reachable,'netns':os.readlink('/proc/self/ns/net'),
                          'no_new_privileges':next(x.split(':')[1].strip() for x in Path('/proc/self/status').read_text().splitlines() if x.startswith('NoNewPrivs:'))}));return
    if len(sys.argv)==3 and sys.argv[1]=='--inspect-archive':
        try:
            require(os.geteuid()!=0,'PARSER_MUST_BE_UNPRIVILEGED')
            raw=sys.stdin.buffer.read(MAX_ARCHIVE+1);files=inspect_archive(raw,sys.argv[2]);print(json.dumps({'ok':True,'files':files,'uid':os.getuid(),'groups':os.getgroups()}))
        except Exception as error:print(json.dumps({'ok':False,'error':str(error) if isinstance(error,Denied) else 'ARCHIVE_INVALID'}))
        return
    if len(sys.argv)==3 and sys.argv[1]=='--run-job':
        signal.alarm(300);run_job(sys.argv[2]);return
    signal.alarm(15)
    require(len(sys.argv)==1 and os.geteuid()==0 and os.environ.get('SUDO_USER')=='ops-dicom-project','CALLER_DENIED')
    raw=sys.stdin.buffer.read(MAX_REQUEST+1);require(len(raw)<=MAX_REQUEST,'REQUEST_TOO_LARGE')
    signal.alarm(300)
    config=json.loads(CONFIG.read_text());controller=Controller(config)
    request=json.loads(raw)
    if request=={'action':'status'}:
        print(json.dumps({'ok':True,**controller.handle(request)}));return
    with (controller.state/'operations.lock').open('a') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise Denied('OPERATIONS_BUSY')
        if request.get('action') in {'deploy','rollback','recover','restart'}:
            # Reject extra fields before bypassing the synchronous dispatcher.
            allowed={'deploy':{'action','release','component','grant'},'rollback':{'action','release'},
                     'recover':{'action','release'},'restart':{'action'}}
            require(set(request)==allowed[request['action']],'ACTION_OR_FIELDS_DENIED')
            result=submit_job(controller,request)
        else:result=controller.handle(request)
        audit={'at':int(time.time()),'action':request.get('action'),'release':request.get('release'),'state':result.get('state')}
        audit_file=controller.state/'audit.jsonl'
        if audit_file.exists() and audit_file.stat().st_size>2*1024**2:
            older=controller.state/'audit.previous.jsonl';older.unlink(missing_ok=True);os.replace(audit_file,older)
        with audit_file.open('a') as stream:stream.write(json.dumps(audit)+'\n')
        print(json.dumps({'ok':True,**result}))


if __name__=='__main__':
    try:main()
    except Exception as error:
        print(json.dumps({'ok':False,'error':str(error) if isinstance(error,Denied) else 'OPERATION_FAILED'}))
        sys.exit(1)
