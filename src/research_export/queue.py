"""Durable artifact queue; opaque registered cohorts use a separate scoped control path."""
import json
import os
import pwd
import re
import secrets
import sqlite3
import threading
import time
from pathlib import Path
from .fetch import Fetch, ID, error_code

ACTIVE = ('QUEUED', 'RUNNING', 'RETRY_WAIT')
RETRYABLE = {'SERVICE_UNAVAILABLE', 'UPSTREAM_UNAVAILABLE', 'RETRY_LATER', 'DISK_PRESSURE', 'REQUEST_FAILED'}


class DurableFetch(Fetch):
    def __init__(self, config):
        super().__init__(config)
        c = json.loads(self.config.read_text())
        self.database = Path(c['state']) / 'queue.sqlite'
        self.wake = threading.Event()
        self.shutdown = threading.Event()
        self.worker = None
        self.workers = []
        # Only the daemon's protected grant bindings determine the turns.
        # Job state, leases and ACKs stay durable. A restart only resets order.
        self._turn = 0
        self._served = {}
        self._grant_snapshot = None
        self._cohort_by_grant = {}
        # SQLite permits one writer. Coordinate our writer connections before
        # BEGIN IMMEDIATE so busy workers cannot starve a progress commit until
        # SQLite's timeout kills the daemon and interrupts every data stream.
        # Network transfers and read-only WAL observers do not hold this lock.
        self.write_lock = threading.RLock()
        self.worker_count = c.get("workers", 1)
        if type(self.worker_count) is not int or not 1 <= self.worker_count <= 8:
            raise ValueError("worker_limit")
        # Keep WAL/SHM owned and open for the daemon lifetime. Closing the last
        # connection after every progress commit would checkpoint/unlink them
        # repeatedly and let an external status reader recreate the sidecars.
        self.wal_anchor = sqlite3.connect(self.database, timeout=30, check_same_thread=False)
        self.wal_anchor.execute('PRAGMA synchronous=FULL')
        if self.wal_anchor.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
            self.wal_anchor.close()
            raise ValueError('queue_journal_mode')
        with self.write_db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS jobs (job_id TEXT PRIMARY KEY, '
                       'grant_id TEXT, artifact_id TEXT, kind TEXT, batch_id TEXT, state TEXT, '
                       'next_at REAL, created_at REAL, payload TEXT)')
            db.execute('CREATE INDEX IF NOT EXISTS pending_jobs ON jobs(state,next_at)')
            db.execute('CREATE INDEX IF NOT EXISTS batch_jobs ON jobs(batch_id,state)')
            db.execute('CREATE INDEX IF NOT EXISTS stream_jobs ON jobs(grant_id,kind,state)')
            for (raw,) in db.execute("SELECT payload FROM jobs WHERE state='RUNNING' OR (state='SUCCEEDED' AND payload LIKE ?)", ('%"error"%',)).fetchall():
                job = json.loads(raw)
                if job['state']=='SUCCEEDED':
                    # A nested historical diagnostic may also contain "error".
                    # Opening the queue must not make it look newly delivered.
                    if 'error' not in job:
                        continue
                    job.pop('error',None)
                    db.execute('UPDATE jobs SET payload=? WHERE job_id=?',
                               (json.dumps(job), job['job_id']))
                elif job['kind']=='artifact' or not job.get('expanded'):
                    job.update(state='QUEUED', next_at=0)
                    self.save(db, job)
        os.chmod(self.database, 0o600)
        from .cohort_fetch import CohortFollower
        self.cohorts=CohortFollower(self)

    def db(self, writer=False):
        db = sqlite3.connect(self.database, timeout=30)
        db.execute('PRAGMA synchronous=FULL')
        # sqlite connection contexts do not close connections on their own.
        return _Database(db, self.write_lock if writer else None)

    def write_db(self):
        return self.db(writer=True)

    @staticmethod
    def save(db, job):
        job['updated_at'] = time.time()
        db.execute('INSERT OR REPLACE INTO jobs VALUES (?,?,?,?,?,?,?,?,?)',
                   (job['job_id'], job['grant_id'], job.get('artifact_id'), job['kind'],
                    job.get('batch_id'), job['state'], job.get('next_at', 0), job['created_at'], json.dumps(job)))

    def persist(self, jid):
        with self.write_db() as db:
            job = self.jobs[jid]
            if job.get('state') == 'FAILED' and job.get('error') in RETRYABLE:
                # Other workers/followers must not observe a terminal failure
                # between Fetch.download() and this queue's retry decision.
                job = dict(job, state='RUNNING')
                job.pop('error', None)
            self.save(db, job)

    @staticmethod
    def new_job(gid, aid=None, batch_id=None):
        return dict(job_id=secrets.token_hex(16), grant_id=gid, artifact_id=aid,
                    kind='artifact' if aid else 'batch', batch_id=batch_id,
                    state='QUEUED', attempts=0, next_at=0, created_at=time.time())

    def call(self, request, uid):
        c = json.loads(self.config.read_text())
        if uid not in {pwd.getpwnam(n).pw_uid for n in c['clients']}:
            raise ValueError('caller_denied')
        if request.get('operation')=='health':
            if set(request)!={'operation'}:raise ValueError('operation_denied')
            return self.cohorts.health()
        if str(request.get('operation','')).startswith('cohort_'):
            return self.cohorts.call(request)
        gid = request.get('grant_id', '')
        if not re.fullmatch(ID, gid):
            raise ValueError('invalid_grant')
        # Local configured identity only. Offline enqueue must not require a TLS connection.
        from .cohort_fetch import configured_grants
        if gid not in configured_grants(c):
            raise ValueError('unknown_grant')
        op = request.get('operation')
        if op == 'manifest' and set(request) == {'operation', 'grant_id'}:
            return self.manifest(gid)
        if op in ('job', 'resume') and set(request) == {'operation', 'grant_id', 'job_id'}:
            jid = request['job_id']
            if not re.fullmatch(ID, jid):
                raise ValueError('invalid_job')
            with self.lock, (self.write_db() if op == 'resume' else self.db()) as db:
                row = db.execute('SELECT payload FROM jobs WHERE job_id=? AND grant_id=?', (jid, gid)).fetchone()
                if not row:
                    if op == 'job':
                        return super().call(request, uid)  # Stage1 status, no blind restart.
                    raise ValueError('unknown_job')
                job = json.loads(row[0])
                if op == 'resume' and job['state'] in ('BLOCKED', 'FAILED'):
                    # Reusing the same grant never changes server scope or quota.
                    job.update(state='QUEUED', next_at=0, attempts=0)
                    job.pop('error', None)
                    self.save(db, job)
                    if job['kind'] == 'batch' and job.get('expanded'):
                        for (raw,) in db.execute("SELECT payload FROM jobs WHERE batch_id=? AND state IN ('FAILED','BLOCKED')", (jid,)).fetchall():
                            child = json.loads(raw)
                            if child.get('batch_id') == jid and child['state'] in ('BLOCKED', 'FAILED'):
                                child.update(state='QUEUED', next_at=0, attempts=0)
                                self.save(db, child)
                        job['state'] = 'RUNNING'
                        self.save(db, job)
                self.wake.set()
                return job
        fields = {'operation', 'grant_id'} | ({'artifact_id'} if op == 'download' else set())
        if op not in ('download', 'batch') or set(request) != fields:
            raise ValueError('operation_denied')
        aid = request.get('artifact_id')
        if op == 'download' and not re.fullmatch(ID, aid or ''):
            raise ValueError('invalid_artifact')
        with self.lock, self.write_db() as db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT payload FROM jobs WHERE grant_id=? AND '
                             'artifact_id IS ? AND state IN (?,?,?) LIMIT 1', (gid, aid, *ACTIVE)).fetchone()
            if row:
                return json.loads(row[0])
            now = time.monotonic()
            self.started = [t for t in self.started if now-t < 60]
            if len(self.started) >= 30 or db.execute('SELECT COUNT(*) FROM jobs WHERE state IN ("QUEUED","RUNNING","RETRY_WAIT")').fetchone()[0] >= 50000:
                raise ValueError('job_limit')
            self.started.append(now)
            job = self.new_job(gid, aid)
            self.save(db, job)
        self.wake.set()
        return job

    def expand(self, job):
        manifest = self.manifest(job['grant_id'])
        artifacts = manifest['artifacts']
        if not artifacts or len(artifacts) > 10000:
            raise ValueError('manifest_limit')
        ids = [a['artifact_id'] for a in artifacts]
        if len(ids) != len(set(ids)) or any(not re.fullmatch(ID, aid) for aid in ids):
            raise ValueError('invalid_artifact')
        with self.lock, self.write_db() as db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT COUNT(*) FROM jobs WHERE state IN ("QUEUED","RUNNING","RETRY_WAIT")').fetchone()[0]+len(ids) > 50000:
                raise ValueError('job_limit')
            for aid in ids:
                child = self.new_job(job['grant_id'], aid, job['job_id'])
                child['approval_until'] = self.leases.get(job['grant_id'], {}).get('approval_until', job['created_at']+14*86400)
                self.save(db, child)
            job.update(expanded=True, state='RUNNING', total=len(ids), completed=0)
            job['approval_until']=self.leases.get(job['grant_id'],{}).get('approval_until',job['created_at']+14*86400)
            self.save(db, job)

    def aggregate(self):
        with self.write_db() as db:
            db.execute('BEGIN IMMEDIATE')
            parents = db.execute("SELECT payload FROM jobs WHERE kind='batch' AND state='RUNNING'").fetchall()
            for (raw,) in parents:
                job = json.loads(raw)
                counts = dict(db.execute('SELECT state,COUNT(*) FROM jobs WHERE batch_id=? GROUP BY state', (job['job_id'],)))
                job['completed'] = counts.get('SUCCEEDED', 0)
                job['failed'] = counts.get('FAILED', 0)
                job['blocked'] = counts.get('BLOCKED', 0)
                if counts and not any(counts.get(state, 0) for state in ACTIVE):
                    job['state'] = 'FAILED' if job['failed'] else 'BLOCKED' if job['blocked'] else 'SUCCEEDED'
                self.save(db, job)

    def _turn_groups(self):
        """Scheduling hints only. Every manifest and transfer still checks its grant."""
        from .cohort_fetch import GRANT_STATE_LIMIT, read_client_snapshot
        path = self.database.parent / 'cohort-grants.json'
        try:
            info = path.lstat()
            stamp = (info.st_ino, info.st_mtime_ns, info.st_size)
            if stamp != self._grant_snapshot:
                grants = read_client_snapshot(path, GRANT_STATE_LIMIT)
                if type(grants) is not dict or len(grants) > 128000:
                    return {}
                self._cohort_by_grant = {
                    gid: entry['cohort_id'] for gid, entry in grants.items()
                    if type(entry) is dict and type(entry.get('cohort_id')) is str
                    and re.fullmatch(ID, entry['cohort_id'])
                }
                self._grant_snapshot = stamp
            return self._cohort_by_grant
        except (OSError, ValueError):
            # Legacy grants, including sites without cohorts, share one turn.
            return {}

    def _next_job(self, db, now):
        # Called under the queue writer lock and BEGIN IMMEDIATE. Do not
        # truncate to a FIFO prefix: an old batch can contain 10,000 files.
        ready = db.execute(
            "SELECT grant_id,MAX(batch_id IS NOT NULL),MIN(created_at) FROM jobs "
            "WHERE state IN ('QUEUED','RETRY_WAIT') AND next_at<=? "
            "AND grant_id NOT IN (SELECT grant_id FROM jobs WHERE kind='artifact' "
            "AND state='RUNNING' AND grant_id IS NOT NULL) GROUP BY grant_id", (now,)
        ).fetchall()
        if not ready:
            return None
        groups = self._turn_groups()
        # Rotate across cohorts, and inside each one finish an expanded
        # delivery first so the source can reclaim its bounded cache.
        def priority(item):
            gid, expanded, oldest = item
            return (self._served.get(groups.get(gid), 0), -expanded, oldest, gid)

        gid = min(ready, key=priority)[0]
        row = db.execute(
            "SELECT payload FROM jobs WHERE grant_id=? AND state IN ('QUEUED','RETRY_WAIT') "
            "AND next_at<=? ORDER BY batch_id IS NULL,created_at,job_id LIMIT 1", (gid, now)
        ).fetchone()
        self._turn += 1
        self._served[groups.get(gid)] = self._turn
        return row

    def run_once(self):
        self.aggregate()
        with self.write_db() as db:
            db.execute('BEGIN IMMEDIATE')
            row = self._next_job(db, time.time())
            if not row:
                return False
            job = json.loads(row[0])
            job.update(state='RUNNING', attempts=job['attempts']+1)
            job.pop('error',None)
            self.save(db, job)
        try:
            if time.time() >= job.get('approval_until', job['created_at']+14*86400):
                job.update(state='BLOCKED', error='APPROVAL_EXPIRED')
                with self.write_db() as db:
                    self.save(db, job)
                return True
            if job['kind'] == 'batch':
                self.expand(job)
                return True
            self.jobs[job['job_id']] = job
            self.download(job['grant_id'], job['artifact_id'], job['job_id'])
        except Exception as error:
            job.update(state='FAILED', error=error_code(error))
        finally:
            self.jobs.pop(job['job_id'], None)
        if job['state'] == 'FAILED':
            deadline = self.leases.get(job['grant_id'], {}).get('approval_until', job.get('approval_until', job['created_at']+14*86400))
            job['approval_until'] = deadline
            if job.get('error') in RETRYABLE:
                delay = 300 if job['error'] == 'DISK_PRESSURE' else min(3600, 5*2**min(job['attempts']-1, 10))
                job.update(state='RETRY_WAIT', next_at=min(deadline, time.time()+delay))
            elif job.get('error') in ('ACCESS_DENIED_OR_NOT_READY', 'UNKNOWN_GRANT', 'TLS_CERTIFICATE_ERROR'):
                job['state'] = 'BLOCKED'
            with self.write_db() as db:
                self.save(db, job)
                if job['state'] == 'BLOCKED':
                    # Denied batch authority must not fan out into thousands of retries.
                    for (raw,) in db.execute('SELECT payload FROM jobs WHERE grant_id=? AND state IN (?,?,?)',
                                             (job['grant_id'], *ACTIVE)).fetchall():
                        other = json.loads(raw)
                        if other['kind'] == 'artifact' or not other.get('expanded'):
                            other.update(state='BLOCKED', error=job['error'])
                            self.save(db, other)
        self.aggregate()
        return True

    def start(self):
        def loop():
            while not self.shutdown.is_set():
                try:
                    if not self.run_once():
                        self.wake.wait(2)
                        self.wake.clear()
                except Exception as error:
                    import logging,traceback
                    frames=[(Path(f.filename).name,f.name,f.lineno) for f in traceback.extract_tb(error.__traceback__)[-5:]]
                    logging.getLogger('DICOMApp').error('RESEARCH_QUEUE_WORKER_FAILED type=%s code=%s sqlite=%s frames=%s',type(error).__name__,error_code(error),getattr(error,'sqlite_errorname','NONE'),frames)
                    os._exit(1)  # systemd restarts and recovers persisted jobs.
        self.workers = [threading.Thread(target=loop, name='research-download-'+str(i), daemon=True)
                        for i in range(self.worker_count)]
        for worker in self.workers:
            worker.start()
        self.worker = self.workers[0]
        self.cohorts.start()

    def stop(self):
        self.shutdown.set()
        self.wake.set()
        self.wal_anchor.close()


class _Database:
    def __init__(self, db, write_lock=None):
        self.db = db
        self.write_lock = write_lock

    def __enter__(self):
        if self.write_lock is not None:
            self.write_lock.acquire()
        return self.db

    def __exit__(self, kind, value, traceback):
        try:
            self.db.rollback() if kind else self.db.commit()
        finally:
            try:
                self.db.close()
            finally:
                if self.write_lock is not None:
                    self.write_lock.release()
