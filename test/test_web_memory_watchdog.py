import io
import errno
import json
import os
from types import SimpleNamespace

from deploy.project_ops import web_memory_watchdog as watchdog


def test_watchdog_recovers_only_repeated_unresponsive_reclaim():
    state = {}
    for i in range(2):
        state, restart = watchdog.update(state, 30, False, True, 30*i)
        assert not restart
    state, restart = watchdog.update(state, 30, True, True, 60)
    assert not restart and state['failures'] == 0
    state, restart = watchdog.update(state, 30, False, False, 90)
    assert not restart and state['failures'] == 0
    for i in range(3):
        state, restart = watchdog.update(state, 30, False, True, 120+30*i)
    assert restart and state['last_restart'] == 180
    state, restart = watchdog.update(state, 31, False, True, 210)
    assert not restart and state['failures'] == 1
    for now in (240,270,1020):
        state, restart = watchdog.update(state, 31, False, True, now)
        assert not restart
    _, restart = watchdog.update(state, 31, False, True, 1080)
    assert restart


def test_queue_diagnostics_exclude_task_ids_and_free_text(monkeypatch):
    raw = {'running': 2, 'pending': 0, 'active_tasks': [
        {'task_id': 'PRIVATE_ID', 'current_step': 'NIfTI Conversion'},
        {'task_id': 'PRIVATE_ID', 'current_step': 'Processing PRIVATE_ACCESSION (1/2)'},
    ]}
    reply = io.BytesIO(json.dumps(raw).encode())
    reply.status = 200
    monkeypatch.setattr(watchdog.urllib.request, 'build_opener', lambda *_: SimpleNamespace(open=lambda *_a, **_k: reply))
    assert watchdog.queue_snapshot() == {'running': 2, 'pending': 0, 'stages': {'convert': 1, 'batch': 1}}


def test_memory_sample_observes_pressure_and_oom_events(tmp_path, monkeypatch):
    monkeypatch.setattr(watchdog, 'CGROUP', tmp_path)
    for file, value in {
        'memory.current': '4194304', 'memory.high': '10485760',
        'memory.stat': 'anon 2097152\nfile 1048576\nslab 1000\n',
        'memory.events': 'high 2\noom 1\noom_kill 1\n',
        'memory.pressure': 'some avg10=0.00\nfull avg10=0.00\n',
    }.items():
        (tmp_path / file).write_text(value)
    pid = os.getpid()
    sample = watchdog.memory_snapshot(pid)
    assert sample['service_bytes'] == {'current': 4194304, 'high': 10485760}
    assert sample['memory_events']['oom_kill'] == 1
    assert sample['memory_stat_bytes']['anon'] == 2097152
    assert sample['main_process_kib']['VmRSS'] > 0
    old = {'pid': pid, 'memory_log_at': 60, 'memory_events': {'high': 2}}
    assert watchdog.should_log_memory(sample, old, pid, True, 90)
    old['memory_events'] = sample['memory_events']
    assert not watchdog.should_log_memory(sample, old, pid, True, 90)
    sample['service_bytes']['current'] = 9 * 1024**2
    assert watchdog.should_log_memory(sample, old, pid, True, 90)


def test_cache_reclaim_recovers_measured_active_cache_without_relaxing_budget():
    gib = watchdog.GIB
    sample = {
        'service_bytes': {'current': 10 * gib, 'high': 10 * gib, 'max': 12 * gib},
        'memory_stat_bytes': {'file': int(9.26 * gib), 'active_file': int(8.39 * gib),
                              'inactive_file': int(.87 * gib), 'file_dirty': int(.09 * gib),
                              'file_mapped': 0, 'file_writeback': 0, 'shmem': 0},
        'psi_avg10': {'full': 0},
    }
    queue = {'running': 3, 'pending': 0}
    assert watchdog.reclaim_budget(sample, queue) == 2 * gib
    assert watchdog.reclaim_budget(sample, None) == 0
    assert watchdog.reclaim_budget(sample, {'running': 0, 'pending': 0}) == 0
    sample['memory_stat_bytes']['inactive_file'] = 8 * gib
    assert watchdog.reclaim_budget(sample, queue) == 0
    sample['memory_stat_bytes']['inactive_file'] = 0
    sample['service_bytes'].update(high=24 * gib, max=28 * gib)
    assert watchdog.reclaim_budget(sample, queue) == 0
    sample['service_bytes']['current'] = 24 * gib
    sample['memory_stat_bytes']['file'] = 0
    assert watchdog.reclaim_budget(sample, queue) == 0
    sample['memory_stat_bytes']['file'] = 22 * gib
    sample['memory_stat_bytes']['file_dirty'] = 2 * gib
    assert watchdog.reclaim_budget(sample, queue) == 0
    sample['memory_stat_bytes']['file_dirty'] = 0
    sample['psi_avg10']['full'] = 25
    assert watchdog.reclaim_budget(sample, queue) == 0
    sample['psi_avg10'].clear()
    assert watchdog.reclaim_budget(sample, queue) == 0


def test_reclaim_is_scoped_to_file_pages_and_accounts_for_partial_recovery(tmp_path, monkeypatch):
    monkeypatch.setattr(watchdog, 'CGROUP', tmp_path)
    assert watchdog.reclaim_file_cache(1024) == 'ok'
    assert (tmp_path / 'memory.reclaim').read_text() == '1024 swappiness=0\n'

    def partial(path, content, encoding):
        raise OSError(errno.EAGAIN, 'partially reclaimed')

    monkeypatch.setattr(watchdog.Path, 'write_text', partial)
    assert watchdog.reclaim_file_cache(1024) == 'partial'
