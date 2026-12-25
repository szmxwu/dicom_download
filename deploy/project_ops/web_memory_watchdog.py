"""Recover the 193 web process after repeated local failures under memory pressure."""

from collections import Counter
import errno
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.request


UNIT = 'dicom193-managed.service'
CGROUP = Path('/sys/fs/cgroup/system.slice') / UNIT
STATE = Path('/var/lib/dicom193-memory-watchdog/state.json')
MAINTENANCE = Path('/srv/research-cohort/project-web-maintenance.json')
MIN_FAILURES = 3
COOLDOWN_SECONDS = 900
MEMORY_LOG_SECONDS = 120
GIB = 2 ** 30
CACHE_HEADROOM_BYTES = 7 * GIB
MAX_RECLAIM_BYTES = 2 * GIB
RECLAIM_INTERVAL_SECONDS = 30
MEMORY_STAT_KEYS = {'anon', 'file', 'active_file', 'inactive_file', 'file_dirty',
                    'file_writeback', 'file_mapped', 'kernel', 'shmem', 'sock', 'slab',
                    'kernel_stack', 'pagetables'}
MEMORY_EVENT_KEYS = {'high', 'max', 'oom', 'oom_kill', 'oom_group_kill'}
PROCESS_KEYS = {'VmRSS', 'VmHWM', 'RssAnon', 'RssFile', 'VmSwap'}
QUEUE_STAGE_TERMS = (
    ('connect', ('connect', 'logging in', 'checking pacs')),
    ('query', ('query',)),
    ('receive', ('download',)),
    ('organize', ('organize', 'organizing')),
    ('convert', ('conversion', 'convert', 'nifti')),
    ('metadata', ('metadata',)),
    ('results', ('results', 'result files')),
    ('cache', ('cache',)),
    ('batch', ('processing ',)),
)


def systemctl(*args, timeout=10):
    return subprocess.check_output(['/usr/bin/systemctl', *args], text=True, timeout=timeout)


def active_pid():
    response = systemctl('show', UNIT, '-p', 'ActiveState', '-p', 'MainPID')
    props = dict(line.split('=', 1) for line in response.splitlines())
    return int(props['MainPID']) if props['ActiveState'] == 'active' else 0


def queue_stage(step):
    step = step.lower() if isinstance(step, str) else ''
    return next((stage for stage, terms in QUEUE_STAGE_TERMS if any(term in step for term in terms)), 'other')


def queue_snapshot():
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open('http://127.0.0.1:5005/api/queue/status', timeout=5) as response:
            payload = json.loads(response.read(512 * 1024))
            if (response.status == 200 and type(payload.get('running')) is int
                    and type(payload.get('pending')) is int):
                tasks = payload.get('active_tasks')
                if not isinstance(tasks, list):
                    tasks = []
                stages = Counter(queue_stage(task.get('current_step')) for task in tasks
                                 if isinstance(task, dict))
                return {'running': payload['running'], 'pending': payload['pending'], 'stages': dict(stages)}
    except (OSError, ValueError, AttributeError):
        pass
    return None


def healthy():
    return queue_snapshot() is not None


def read_text(path):
    try:
        return path.read_text(encoding='ascii')
    except (OSError, UnicodeError):
        return ''


def counters(path, selected):
    result = {}
    for line in read_text(path).splitlines():
        fields = line.split()
        if len(fields) >= 2 and fields[1].isdecimal():
            key = fields[0].rstrip(':')
            if key in selected:
                result[key] = int(fields[1])
    return result


def memory_snapshot(pid):
    limits = {}
    for field in ('current', 'peak', 'high', 'max', 'swap.current'):
        value = read_text(CGROUP / ('memory.' + field)).strip()
        if value.isdecimal():
            limits[field] = int(value)
    psi = {}
    for line in read_text(CGROUP / 'memory.pressure').splitlines():
        fields = line.split()
        if len(fields) > 1 and fields[0] in {'full', 'some'} and fields[1].startswith('avg10='):
            try:
                psi[fields[0]] = float(fields[1].partition('=')[2])
            except ValueError:
                pass
    proc = Path('/proc')
    main = counters(proc / str(pid) / 'status', PROCESS_KEYS)
    other = [p for p in read_text(CGROUP / 'cgroup.procs').split() if p.isdecimal() and int(p) != pid]
    other_rss = []
    for child in other[:64]:
        status = counters(proc / child / 'status', {'VmRSS'})
        if 'VmRSS' in status:
            other_rss.append(status['VmRSS'])
    return {
        'service_bytes': limits,
        'memory_stat_bytes': counters(CGROUP / 'memory.stat', MEMORY_STAT_KEYS),
        'memory_events': counters(CGROUP / 'memory.events', MEMORY_EVENT_KEYS),
        'psi_avg10': psi,
        'main_process_kib': main,
        'other_process_rss_kib': {'total_count': len(other), 'sampled_count': len(other_rss),
                                  'sum': sum(other_rss), 'max': max(other_rss, default=0)},
        'host_memory_kib': counters(proc / 'meminfo', {'MemAvailable', 'SwapFree'}),
        'host_counters': counters(proc / 'vmstat', {'pswpin', 'pswpout', 'oom_kill'}),
    }


def should_log_memory(snapshot, previous, pid, responsive, now):
    if not responsive or previous.get('pid') != pid or now - previous.get('memory_log_at', 0) >= MEMORY_LOG_SECONDS:
        return True
    stats = snapshot['service_bytes']
    limit = stats.get('high', stats.get('max'))
    if limit and stats.get('current', 0) >= limit * 0.8:
        return True
    if snapshot['psi_avg10'].get('full', 0) > 0:
        return True
    return any(v > previous.get('memory_events', {}).get(k, 0) for k, v in snapshot['memory_events'].items())


def reclaim_budget(snapshot, queue):
    """Restore conversion headroom when clean file cache is charging the Web cgroup."""
    if not queue or queue['running'] <= 0:
        return 0
    usage = snapshot['service_bytes']
    if not all(usage.get(k, 0) > 0 for k in ('current', 'high', 'max')):
        return 0
    stat = snapshot['memory_stat_bytes']
    required = {'file', 'inactive_file', 'file_dirty', 'file_writeback', 'file_mapped', 'shmem'}
    if required - stat.keys() or snapshot['psi_avg10'].get('full', 100) >= 1:
        return 0
    dirty = stat['file_dirty'] + stat['file_writeback']
    if dirty >= GIB // 2:
        return 0
    protected = dirty + stat['file_mapped'] + stat['shmem']
    clean_file = max(0, stat['file'] - protected)
    cold_credit = max(0, min(stat['file'], stat['inactive_file']) - protected)
    limit = min(usage['high'], usage['max'])
    headroom = limit - usage['current'] + cold_credit
    target = min(CACHE_HEADROOM_BYTES, limit // 2 + 2 * GIB)
    # Require a material contribution from file cache. Let the existing
    # memory gate handle sustained anonymous allocations or missing evidence.
    if clean_file < 2 * GIB or target - headroom < GIB // 2:
        return 0
    return min(target - headroom, clean_file, MAX_RECLAIM_BYTES)


def reclaim_file_cache(request_bytes):
    """Ask the kernel for bounded file reclaim in this unit only."""
    try:
        (CGROUP / 'memory.reclaim').write_text(f'{request_bytes} swappiness=0\n', encoding='ascii')
    except OSError as exc:
        # EAGAIN can follow a partial reclaim. The next sample uses actual usage.
        return 'partial' if exc.errno == errno.EAGAIN else f'error_{exc.errno}'
    return 'ok'


def stalled_in_reclaim():
    try:
        current = int((CGROUP / 'memory.current').read_text())
        high = int((CGROUP / 'memory.high').read_text())
        full = next(line for line in (CGROUP / 'memory.pressure').read_text().splitlines()
                    if line.startswith('full '))
        avg10 = float(full.split()[1].split('=', 1)[1])
        return current >= high and avg10 >= 20
    except (OSError, ValueError, IndexError, StopIteration):
        return False


def maintenance_active():
    try:
        draft = json.loads(MAINTENANCE.read_text())
        return draft.get('schema') == 1 and draft.get('expires_at', 0) > time.time()
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def update(state, pid, responsive, pressured, now):
    failures = 0 if responsive or not pressured else (
        state.get('failures', 0) + 1 if state.get('pid') == pid else 1)
    last = state.get('last_restart')
    elapsed = now - last if last is not None else COOLDOWN_SECONDS
    restart = failures >= MIN_FAILURES and elapsed >= COOLDOWN_SECONDS
    return {'pid': pid, 'failures': failures, 'last_restart': now if restart else last}, restart


def save(value):
    with tempfile.NamedTemporaryFile(dir=STATE.parent, mode='w', delete=False) as handle:
        pending = Path(handle.name)
        try:
            json.dump(value, handle)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(pending, STATE)
        finally:
            pending.unlink(missing_ok=True)


def main():
    if maintenance_active():
        return
    try:
        state = json.loads(STATE.read_text())
    except (OSError, ValueError):
        state = {}
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if state.get('boot') != boot:
        state = {}
    pid = active_pid()
    queue = queue_snapshot() if pid else None
    responsive = queue is not None
    pressured = bool(pid) and not responsive and stalled_in_reclaim()
    now = time.monotonic()
    value, restart = update(state, pid, responsive, pressured, now)
    last_queue = state.get('last_queue') if state.get('pid') == pid else None
    if queue is not None:
        last_queue = {'at': now, **queue}
    snapshot = memory_snapshot(pid)
    value.update(last_queue=last_queue, memory_log_at=state.get('memory_log_at', 0), memory_events=snapshot['memory_events'])
    last_reclaim = state.get('last_reclaim_at')
    value['last_reclaim_at'] = last_reclaim
    if pid and (last_reclaim is None or now - last_reclaim >= RECLAIM_INTERVAL_SECONDS):
        requested = reclaim_budget(snapshot, queue)
        if requested and active_pid() == pid and not maintenance_active():
            result = reclaim_file_cache(requested)
            value['last_reclaim_at'] = time.monotonic()
            after = memory_snapshot(pid)
            print('WEB_FILE_CACHE_RECLAIM ' + json.dumps({
                'pid': pid, 'requested_bytes': requested, 'result': result,
                'current_before': snapshot['service_bytes']['current'],
                'current_after': after['service_bytes'].get('current'),
                'file_before': snapshot['memory_stat_bytes']['file'],
                'file_after': after['memory_stat_bytes'].get('file'),
            }, separators=(',', ':')), flush=True)
    if pid or state.get('pid') or 'memory_log_at' not in state or now - value['memory_log_at'] >= MEMORY_LOG_SECONDS:
        if should_log_memory(snapshot, state, pid, responsive, now):
            queue_age = None
            if last_queue is not None:
                queue_age = round(now - last_queue['at'], 1)
            print('WEB_MEMORY_SAMPLE ' + json.dumps({
                'pid': pid, 'web_responds': responsive, 'reclaim': pressured, 'restart_planned': restart,
                'last_queue_age_s': queue_age, 'queue': {k: v for k, v in last_queue.items() if k != 'at'} if last_queue else None,
                **snapshot,
            }, separators=(',', ':')), flush=True)
            value['memory_log_at'] = now
    save({**value, 'boot': boot})
    if pid and not responsive:
        print(f'WEB_HEALTH_FAILED pid={pid} reclaim={pressured} samples={value["failures"]}', flush=True)
    if restart and active_pid() == pid and not maintenance_active() and not healthy() and stalled_in_reclaim():
        print(f'WEB_MEMORY_RECOVERY pid={pid}', flush=True)
        systemctl('stop', UNIT, timeout=75)
        if active_pid() or Path(f'/proc/{pid}').exists():
            raise RuntimeError('Old web process did not exit')
        systemctl('start', UNIT, timeout=20)


if __name__ == '__main__':
    main()
