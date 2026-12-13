"""Test local delivery order with opaque synthetic IDs and the real durable queue."""
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor
import pytest

from src.research_export.queue import DurableFetch
from src.research_export.cohorts import atomic


@pytest.fixture
def queue(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'state': str(tmp_path), 'grants': {}, 'workers': 4}))
    q = DurableFetch(config)
    try:
        yield q
    finally:
        q.stop()


def link(queue, mapping):
    atomic(queue.database.parent / 'cohort-grants.json',
           {g * 32: {'cohort_id': c * 32} for g, c in mapping.items()})


def add(q, db, g, created, **changes):
    item = q.new_job(g * 32)
    item.update(created_at=created, **changes)
    q.save(db, item)
    return item


def pick(q, db):
    row = q._next_job(db, time.time())
    return None if row is None else json.loads(row[0])['grant_id'][0]


def test_large_archive_cannot_hide_new_scope_or_multiply_turns(queue):
    q = queue
    link(q, {'a': '1', 'b': '1', 'c': '2', 'd': '3'})
    with q.write_db() as db:
        for i in range(1200):
            add(q, db, 'a', i, kind='artifact', batch_id='f' * 32)
        add(q, db, 'b', 1201)
        add(q, db, 'c', 1202)
        add(q, db, 'd', 1203)
        assert [pick(q, db) for _ in range(6)] == list('acdacd')
        link(q, {'a': '1', 'b': '1', 'c': '2', 'd': '3', 'e': '4'})
        add(q, db, 'e', 1400)
        assert pick(q, db) == 'e'


def test_finish_expanded_when_due_never_skip_retry_or_parallel_guard(queue):
    q = queue
    link(q, {'a': '1', 'b': '1', 'c': '2'})
    with q.write_db() as db:
        add(q, db, 'a', 1)
        add(q, db, 'b', 2, kind='artifact', batch_id='f' * 32)
        add(q, db, 'c', 3, state='RETRY_WAIT', next_at=time.time() + 600)
        assert pick(q, db) == 'b'
        add(q, db, 'b', 3, kind='artifact', state='RUNNING')
        assert pick(q, db) == 'a'
        add(q, db, 'a', 4, kind='artifact', state='RUNNING')
        assert pick(q, db) is None
        db.execute("UPDATE jobs SET next_at=0 WHERE state='RETRY_WAIT'")
        assert pick(q, db) == 'c'


def test_registered_ids_not_caller_payload_and_legacy_single_group(queue):
    q = queue
    with q.write_db() as db:
        add(q, db, 'a', 1, cohort_id='1' * 32)
        add(q, db, 'b', 2, cohort_id='2' * 32)
        add(q, db, 'c', 3, cohort_id='3' * 32)
        assert [pick(q, db) for _ in range(3)] == ['a'] * 3
        link(q, {'c': '7'})
        assert [pick(q, db) for _ in range(4)] == list('caca')
        (q.database.parent / 'cohort-grants.json').unlink()
        assert pick(q, db) == 'a'


def test_real_workers_rotate_and_do_not_double_claim(queue, monkeypatch):
    q = queue
    link(q, dict(zip('abcde', '11234')))
    now = time.time()
    with q.write_db() as db:
        for i, gid in enumerate('aabcde'):
            add(q, db, gid, now + i, kind='artifact', artifact_id='c' * 32)
    claimed = []
    barrier = threading.Barrier(4, timeout=10)

    def fake(gid, aid, jid):
        claimed.append(gid[0])
        barrier.wait()
        q.jobs[jid]['state'] = 'SUCCEEDED'
        q.persist(jid)

    monkeypatch.setattr(q, 'download', fake)
    with ThreadPoolExecutor(4) as pool:
        assert all(pool.map(lambda _: q.run_once(), range(4)))
    assert sorted(claimed) == list('acde')
    with q.db() as db:
        assert db.execute("SELECT COUNT(*) FROM jobs WHERE state='SUCCEEDED'").fetchone()[0] == 4
        assert db.execute("SELECT COUNT(*) FROM jobs WHERE state='QUEUED'").fetchone()[0] == 2


def test_restart_recovers_partial_and_expiry_still_blocks(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'state': str(tmp_path), 'grants': {}}))
    q = DurableFetch(config)
    link(q, {'a': '1'})
    with q.write_db() as db:
        job = add(q, db, 'a', 1, kind='artifact', artifact_id='d' * 32, state='RUNNING',
                  received_bytes=123, approval_until=time.time() - 10)
    q.stop()
    q = DurableFetch(config)
    try:
        assert q.run_once()
        with q.db() as db:
            restored = json.loads(db.execute('SELECT payload FROM jobs WHERE job_id=?', (job['job_id'],)).fetchone()[0])
        assert (restored['state'], restored['error'], restored['received_bytes']) == ('BLOCKED', 'APPROVAL_EXPIRED', 123)
    finally:
        q.stop()


def test_restart_never_recounts_historical_diagnostics(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text(json.dumps({'state': str(tmp_path), 'grants': {}}))
    q = DurableFetch(config)
    with q.write_db() as db:
        for gid, flags in [('a', {'error': 'PAST_ERROR'}), ('b', {})]:
            job = add(q, db, gid, 12, state='SUCCEEDED', failure_diagnostic={'error': 'OLD'}, **flags)
            job['updated_at'] = 123
            db.execute('UPDATE jobs SET payload=? WHERE job_id=?', (json.dumps(job), job['job_id']))
    q.stop()
    q = DurableFetch(config)
    try:
        with q.db() as db:
            for (info,) in db.execute('SELECT payload FROM jobs'):
                row = json.loads(info)
                assert 'error' not in row and row['failure_diagnostic']['error'] == 'OLD'
                assert row['updated_at'] == 123
    finally:
        q.stop()


def bindings(tmp_path):
    cid, gid = 'a' * 32, 'b' * 32
    cfg = dict(server='https://192.0.0.193:8443', state=str(tmp_path), grants={},
               cohorts={cid: dict(project_id='X', source_id='dicom136', transport='direct-v1')})
    file = tmp_path / 'cohort-grants.json'
    data = {gid: dict(cohort_id=cid, project_id='X', export_id='e' * 32)}
    atomic(file, data)
    return cfg, cid, gid, file, data


def test_index_isolation_and_revocation_after_cache_hit(tmp_path, monkeypatch):
    from src.research_export import cohort_fetch as cf
    cfg, cid, gid, file, data = bindings(tmp_path)
    actual = cf.read_client_snapshot
    calls = []
    monkeypatch.setattr(cf, 'read_client_snapshot', lambda *args: calls.append(1) or actual(*args))
    routes = {}
    answer = cf.configured_grants(cfg, routes)
    assert answer[gid] == 'e' * 32 and routes[gid] == 'https://172.17.250.136:8444'
    answer[gid] = 'f' * 32
    routes[gid] = 'https://invalid.invalid'
    assert cf.configured_grants(cfg, routes)[gid] == 'e' * 32
    assert routes[gid] == 'https://172.17.250.136:8444' and len(calls) == 1
    cfg['cohorts'][cid]['project_id'] = 'Y'
    with pytest.raises(ValueError, match='invalid_grant'):
        cf.configured_grants(cfg, {})
    cfg['cohorts'][cid]['project_id'] = 'X'
    cfg['cohorts'][cid]['source_id'] = 'bad'
    with pytest.raises(ValueError, match='SOURCE_SCOPE'):
        cf.configured_grants(cfg, {})
    cfg['cohorts'][cid]['source_id'] = 'dicom136'
    file.chmod(0o666)
    with pytest.raises(ValueError, match='UNTRUSTED_FILE'):
        cf.configured_grants(cfg, {})
    file.chmod(0o600)
    atomic(file, {})
    assert gid not in cf.configured_grants(cfg, {})
    atomic(file, data)
    assert gid in cf.configured_grants(cfg, {})
    file.unlink()
    assert gid not in cf.configured_grants(cfg, {})


def test_no_stale_binding_even_if_replaced_during_lookup(tmp_path, monkeypatch):
    from src.research_export import cohort_fetch as cf
    cfg, cid, gid, file, data = bindings(tmp_path)
    actual = cf.read_client_snapshot

    def replace(*args):
        snapshot = actual(*args)
        if snapshot:
            atomic(file, {})
        return snapshot

    monkeypatch.setattr(cf, 'read_client_snapshot', replace)
    assert gid not in cf.configured_grants(cfg, {})


def test_index_rejects_hardlink_and_symlink_on_cache_hit(tmp_path):
    from src.research_export import cohort_fetch as cf
    cfg, cid, gid, file, data = bindings(tmp_path)
    assert gid in cf.configured_grants(cfg)
    alt = tmp_path / 'alias'
    alt.hardlink_to(file)
    with pytest.raises(ValueError, match='UNTRUSTED_FILE'):
        cf.configured_grants(cfg)
    file.unlink()
    file.symlink_to(alt)
    with pytest.raises(ValueError, match='UNTRUSTED_FILE'):
        cf.configured_grants(cfg)
