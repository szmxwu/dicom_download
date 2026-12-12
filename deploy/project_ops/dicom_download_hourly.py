#!/usr/bin/python3
"""Keep hourly, aggregate-only observations of the DICOM pipeline."""

import argparse
import collections
import concurrent.futures
import json
import os
import pwd
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path


STATE = Path('/var/lib/dicom-download-hourly')
SOURCES = {'dicom193': '192.0.0.193', 'dicom136': '172.17.250.136', 'dicoma800': '172.21.0.27'}
LIVE_CASES = {'PENDING', 'SUBMITTING', 'ACQUIRING', 'VERIFYING', 'PUBLISHING'}
BACKUP = Path('/srv/dicom-relay/recovery/nvme-20261202')
GIB = 1024 ** 3


def text(path):
    return Path(path).read_text().strip()


def document(path, limit=128 * 1024**2):
    with Path(path).open('rb') as source:
        raw = source.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('DOCUMENT_SIZE_LIMIT')
    return json.loads(raw)


def command(*args, timeout=5):
    return subprocess.check_output(args, text=True, stderr=subprocess.PIPE, timeout=timeout).strip()


def atomically(path, value):
    with tempfile.NamedTemporaryFile(mode='w', dir=path.parent, delete=False) as output:
        name = Path(output.name)
        try:
            os.fchmod(output.fileno(), 0o600)
            json.dump(value, output, ensure_ascii=True, separators=(',', ':'))
            output.write('\n')
            output.flush()
            os.fsync(output.fileno())
            os.replace(name, path)
        finally:
            name.unlink(missing_ok=True)


def token(value):
    return value if isinstance(value, str) and re.fullmatch('[A-Z0-9_]{1,90}', value) else 'OTHER'


def http_queue(host):
    begin = time.monotonic()
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f'http://{host}:5005/api/queue/status', timeout=6) as response:
            value = json.loads(response.read(1024**2))
            return {'http': response.status, 'ms': round((time.monotonic() - begin) * 1000),
                    **{k: int(value[k]) for k in ('running', 'pending', 'max_concurrent')}}
    except (OSError, ValueError, KeyError, TypeError) as error:
        return {'error': type(error).__name__, 'ms': round((time.monotonic() - begin) * 1000)}


def queues(hosts):
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futures = {name: pool.submit(http_queue, ip) for name, ip in hosts.items()}
        return {name: job.result() for name, job in futures.items()}


def pressure(path):
    return {line.split()[0]: float(line.split()[2].split('=', 1)[1])
            for line in text(path).splitlines() if len(line.split()) >= 3}


def service(unit):
    fields = 'ActiveState,MainPID,Result,ControlGroup,MemoryCurrent,MemoryHigh,MemoryMax,NRestarts'
    data = dict(raw.split('=', 1) for raw in command('systemctl', 'show', unit, '-p', fields).splitlines() if '=' in raw)
    control = data.pop('ControlGroup', '')
    if control and data.get('ActiveState') == 'active':
        folder = Path('/sys/fs/cgroup') / control.lstrip('/')
        for kind in ('memory', 'io', 'cpu'):
            if (folder / f'{kind}.pressure').exists():
                data[f'{kind}_psi_avg60'] = pressure(folder / f'{kind}.pressure')
        if (folder / 'memory.events').exists():
            data['memory_events'] = {k: int(v) for k, v in (s.split() for s in text(folder / 'memory.events').splitlines())}
        if (folder / 'memory.stat').exists():
            data['memory_bytes'] = {k: int(v) for k, v in (s.split() for s in text(folder / 'memory.stat').splitlines())
                                    if k in {'anon', 'file', 'kernel'}}
    return data


def disk_sample():
    def counters():
        out = {}
        for raw in text('/proc/diskstats').splitlines():
            fields = raw.split()
            if fields[2] in ('nvme0n1', 'sda'):
                out[fields[2]] = [int(v) for v in fields[3:14]]
        return out

    old = counters()
    begin = time.monotonic()
    time.sleep(4)
    new = counters()
    elapsed = time.monotonic() - begin
    result = {}
    for device, previous in old.items():
        if device not in new:
            continue
        delta = [b - a for a, b in zip(previous, new[device])]
        # In-flight I/O is a gauge, so completed requests can make it fall.
        if any(n < 0 for index, n in enumerate(delta) if index != 8):
            continue
        result[device] = {'busy_pct': round(min(100, delta[9] / elapsed / 10), 1),
                          'in_flight': new[device][8],
                          'read_mib_s': round(delta[2] / 2048 / elapsed, 2),
                          'write_mib_s': round(delta[6] / 2048 / elapsed, 2),
                          'read_wait_ms': round(delta[3] / delta[0], 1) if delta[0] else 0,
                          'write_wait_ms': round(delta[7] / delta[4], 1) if delta[4] else 0}
    return result


def database(path, seconds=5):
    connection = sqlite3.connect(Path(path).as_uri() + '?mode=ro', uri=True, timeout=2)
    deadline = time.monotonic() + seconds
    connection.set_progress_handler(lambda: time.monotonic() > deadline, 15000)
    return connection


def fresh_counts():
    return {'cohorts': 0, 'states': collections.Counter(), 'reasons': collections.Counter(), 'confirmed_last_hour': 0}


def source_cohorts(path, now):
    config = document(path, 1024**2)
    registry = document(config['registry'], 2 * 1024**2)['cohorts']
    out = collections.defaultdict(fresh_counts)
    with database(Path(config['state']) / 'cohorts.sqlite') as connection:
        for cid, metadata in registry.items():
            lifecycle = connection.execute('SELECT lease,cancelled FROM cohorts WHERE id=?', (cid,)).fetchone()
            if not lifecycle or lifecycle[1] or lifecycle[0] <= now:
                continue
            name = metadata.get('source_id', 'dicom193')
            if name not in SOURCES:
                continue
            counts = out[name]
            counts['cohorts'] += 1
            for raw, in connection.execute('SELECT body FROM cases WHERE cohort=?', (cid,)):
                row = json.loads(raw)
                counts['states'][token(row.get('state'))] += 1
                if row.get('reason'):
                    counts['reasons'][token(row['reason'])] += 1
                if (row.get('delivery_ack') or {}).get('accepted_at', 0) >= now - 3600:
                    counts['confirmed_last_hour'] += 1
    return dict(out)


def receiver(now):
    config = document('/etc/research-fetch/config.json', 16 * 1024**2)
    path = Path(config['state'])
    grants = document(path / 'cohort-grants.json', 32 * 1024**2)
    following = document(path / 'cohort-following.json')
    out = collections.defaultdict(lambda: {'artifacts_last_hour': 0, 'bytes_last_hour': 0, 'last_artifact_at': 0,
                                          'following': 0, 'longest_slot_wait_seconds': 0,
                                          'states': collections.Counter(), 'reasons': collections.Counter(),
                                          'source_waits': collections.Counter(),
                                          'remote_cases': collections.Counter()})

    def lane(cid):
        scope = config['cohorts'].get(cid, {})
        identity = scope.get('source_id', 'dicom193')
        if not scope or identity not in SOURCES:
            return None
        return out[f"{identity}:{scope.get('transport', 'relay')}"]

    for cid, row in following.items():
        state = token(row.get('state'))
        if not row.get('follow') and state not in {'WAITING_FOR_SLOT', 'FETCHING', 'BLOCKED', 'FAILED'}:
            continue
        result = lane(cid)
        if result is None:
            continue
        result['following'] += bool(row.get('follow'))
        result['states'][state] += 1
        queued_at = row.get('follow_queued_at')
        if state == 'WAITING_FOR_SLOT' and type(queued_at) in {int, float}:
            result['longest_slot_wait_seconds'] = max(result['longest_slot_wait_seconds'], int(now - queued_at))
        for key in ('error', 'delivery_error', 'follow_pause'):
            if row.get(key):
                result['reasons'][token(row[key])] += 1
        source = row.get('source_status') or {}
        if row.get('follow') and source.get('reason'):
            result['source_waits'][token(source['reason'])] += 1
        for key, value in (source.get('counts') or {}).items():
            if type(value) is int and value >= 0:
                result['remote_cases'][token(key)] += value
    for cid, scope in config['cohorts'].items():
        if cid in following or scope.get('project_id') in {'commissioning', 'platform'}:
            continue
        if scope.get('transport') == 'direct-v1' and scope.get('source_id') in SOURCES:
            lane(cid)['states']['REGISTERED_WITHOUT_FOLLOWER'] += 1
    with database(path / 'queue.sqlite') as connection:
        # Recovery can rewrite a successful job's updated_at without touching
        # the file. Use the identity captured after durable publication.
        sql = ("SELECT grant_id,json_extract(payload,'$.verified_file.ctime_ns'),json_extract(payload,'$.total_bytes') "
               "FROM jobs WHERE kind='artifact' AND state='SUCCEEDED' "
               "AND json_extract(payload,'$.verified_file.ctime_ns')>=?")
        for grant, accepted_ns, size in connection.execute(sql, ((now - 36 * 3600) * 10**9,)):
            result = lane(grants.get(grant, {}).get('cohort_id'))
            if result is None or type(accepted_ns) is not int:
                continue
            at = accepted_ns // 10**9
            result['last_artifact_at'] = max(result['last_artifact_at'], at)
            if at >= now - 3600:
                result['artifacts_last_hour'] += 1
                result['bytes_last_hour'] += int(size or 0)
    return dict(out)


def receiver_health(now):
    config = document('/etc/research-fetch/config.json', 16 * 1024**2)
    data = document(Path(config['state']) / 'cohort-health.json', 16 * 1024)
    health = {key: data[key] for key in ('active_following', 'waiting_for_slot', 'retrying', 'blocked', 'updated_at')
              if type(data.get(key)) is int}
    health['state'] = token(data.get('state'))
    health['age_seconds'] = max(0, now - health.get('updated_at', 0))
    return health


def receiver_endpoints():
    config = document('/etc/research-fetch/config.json', 16 * 1024**2)
    account = pwd.getpwnam('research-fetch')
    endpoints = {'relay': (SOURCES['dicom193'], 8443, config['ca'])}
    endpoints.update({source + ':direct-v1': (SOURCES[source], 8444, ca)
                      for source, ca in config.get('direct_ca', {}).items() if source in SOURCES})

    def probe(endpoint):
        host, port, ca = endpoint
        url = f'https://{host}:{port}/v1/cohorts/' + '0' * 32
        begin = time.monotonic()
        try:
            completed = subprocess.run([
                '/usr/bin/curl', '--disable', '--silent', '--output', '/dev/null', '--noproxy', '*',
                '--proto', '=https', '--connect-timeout', '4', '--max-time', '6', '--write-out', '%{http_code}',
                '--cacert', ca, '--cert', config['certificate'], '--key', config['key'], url],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=7, check=False,
                user=account.pw_uid, group=account.pw_gid, extra_groups=[])
            return {'http': int(completed.stdout), 'client_rc': completed.returncode,
                    'ms': round((time.monotonic() - begin) * 1000)}
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            return {'error': type(error).__name__, 'ms': round((time.monotonic() - begin) * 1000)}

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = {name: pool.submit(probe, endpoint) for name, endpoint in endpoints.items()}
        return {name: job.result() for name, job in futures.items()}


def safe_section(errors, name, source):
    try:
        return source()
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error, subprocess.SubprocessError) as error:
        errors[name] = type(error).__name__
        return {}


def collect(role, now):
    errors = {}
    result = {'role': role, 'at': now, 'errors': errors}
    if role == '211':
        result['queues'] = queues(SOURCES)
    elif role == '193':
        names = {'clinical': 'dicom193-managed.service', 'relay': 'research-cohort-worker.service',
                 'direct': 'dicom-research-direct-worker.service', 'memory_watchdog': 'dicom193-memory-watchdog.timer'}
        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            q = pool.submit(queues, {**SOURCES, 'dicom193': '127.0.0.1'})
            disk = pool.submit(disk_sample)
            result['services'] = {key: safe_section(errors, key, lambda n=unit: service(n)) for key, unit in names.items()}
            result['disk'] = safe_section(errors, 'disk', disk.result)
            result['queues'] = q.result()
        result['free_gib'] = {key: round(shutil.disk_usage(path).free / GIB, 2)
                              for key, path in {'nvme': '/', 'hdd': '/srv/dicom-relay'}.items()}
        result['host_io_psi_avg60'] = safe_section(errors, 'host_io', lambda: pressure('/proc/pressure/io'))
        result['backup'] = {'verified': (BACKUP / 'BACKUP_VERIFIED.json').is_file()}
        for key in ('ragflow', 'elasticsearch', 'system'):
            file = BACKUP / key / 'progress.json'
            if file.is_file():
                value = safe_section(errors, f'backup_{key}', lambda: document(file, 128 * 1024))
                result['backup'][key] = value.get('state', 'UNKNOWN')
        result['cohorts'] = {name: safe_section(errors, name + '_ledger', lambda p=path: source_cohorts(p, now))
                             for name, path in (('relay', '/etc/research-cohort/config.json'),
                                                ('direct', '/etc/dicom-research-direct/worker.json'))}
    elif role == '217':
        result['services'] = {'download': safe_section(errors, 'download', lambda: service('research-fetch.service'))}
        result['free_gib'] = {'research': round(shutil.disk_usage('/srv/research').free / GIB, 2)}
        result['download'] = safe_section(errors, 'receiver', lambda: receiver(now))
        result['follower'] = safe_section(errors, 'follower', lambda: receiver_health(now))
        result['endpoints'] = safe_section(errors, 'endpoints', receiver_endpoints)
    return result


def signals(sample, previous):
    findings = []
    for host, result in sample.get('queues', {}).items():
        if result.get('http') != 200 or result.get('ms', 0) >= 2000:
            findings.append({'scope': host, 'code': 'QUEUE_SLOW_OR_UNREACHABLE', 'detail': result})
    for scope, result in sample.get('endpoints', {}).items():
        if result.get('http') != 404 or result.get('client_rc') != 0:
            findings.append({'scope': scope, 'code': 'RESEARCH_GATEWAY_UNREACHABLE_OR_INVALID', 'detail': result})
    for unit, service in sample.get('services', {}).items():
        if service.get('ActiveState') not in {None, 'active'}:
            findings.append({'scope': unit, 'code': 'SERVICE_INACTIVE'})
        if service.get('io_psi_avg60', {}).get('full', 0) >= 20:
            findings.append({'scope': unit, 'code': 'IO_WAIT_HIGH', 'value': service['io_psi_avg60']['full']})
        if service.get('memory_psi_avg60', {}).get('full', 0) >= 10:
            findings.append({'scope': unit, 'code': 'MEMORY_PRESSURE_HIGH', 'value': service['memory_psi_avg60']['full']})
        old = previous.get('services', {}).get(unit, {})
        if service.get('MainPID') and service['MainPID'] == old.get('MainPID'):
            before = old.get('memory_events', {})
            after = service.get('memory_events', {})
            for event, code, threshold in (('max', 'MEMORY_LIMIT_RECLAIM', 1000), ('oom', 'NEW_OOM', 1)):
                if event in before and after.get(event, 0) - before[event] >= threshold:
                    findings.append({'scope': unit, 'code': code, 'count': after[event] - before[event]})
    for group, lanes in sample.get('cohorts', {}).items():
        for source, row in lanes.items():
            backlog = sum(row['states'].get(key, 0) for key in LIVE_CASES)
            if backlog and not row['confirmed_last_hour']:
                findings.append({'scope': f'{group}:{source}', 'code': 'BACKLOG_WITHOUT_SOURCE_ACK_1H', 'pending': backlog})
    for scope, result in sample.get('download', {}).items():
        backlog = sum(result['remote_cases'].get(key, 0) for key in LIVE_CASES)
        if result['following'] and backlog and not result['artifacts_last_hour']:
            findings.append({'scope': scope, 'code': 'BACKLOG_WITHOUT_RECEIVER_ARTIFACT_1H', 'pending': backlog,
                             'source_waits': dict(result.get('source_waits', {}))})
        if result['longest_slot_wait_seconds'] >= 3600:
            findings.append({'scope': scope, 'code': 'WAITING_FOR_FOLLOW_SLOT_1H',
                             'pending': result['states']['WAITING_FOR_SLOT']})
        unstarted = result.get('states', {}).get('REGISTERED_WITHOUT_FOLLOWER', 0)
        if unstarted:
            findings.append({'scope': scope, 'code': 'REGISTERED_WITHOUT_FOLLOWER', 'cohorts': unstarted})
    if sample.get('follower', {}).get('age_seconds', 0) >= 600:
        findings.append({'scope': 'receiver', 'code': 'FOLLOWER_STATUS_STALE'})
    for key, value in sample.get('backup', {}).items():
        if value == 'FAILED':
            findings.append({'scope': 'backup:' + key, 'code': 'BACKUP_FAILED'})
    for name, error in sample['errors'].items():
        findings.append({'scope': name, 'code': 'COLLECTOR_PARTIAL', 'detail': error})
    return findings


def summarize(state, now):
    rows = []
    for path in sorted(state.glob('hour-*.json')):
        part = path.stem.removeprefix('hour-')
        if not part.isdecimal():
            continue
        age = now - int(part)
        if age > 14 * 86400:
            path.unlink()
        elif age <= 12 * 3600:
            value = document(path, 1024**2)
            rows.append({key: value[key] for key in ('at', 'signals', 'queues', 'free_gib', 'disk',
                                                      'download', 'cohorts', 'backup', 'follower', 'endpoints') if key in value})
    flags = collections.Counter(f"{item['scope']}:{item['code']}" for row in rows for item in row['signals'])
    return {'since': now - 12 * 3600, 'through': now, 'samples': len(rows),
            'signals_by_scope': dict(flags), 'timeline': rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('role', choices=('211', '193', '217'))
    args = parser.parse_args()
    os.umask(0o077)
    now = int(time.time())
    latest = STATE / 'latest.json'
    previous = document(latest, 1024**2) if latest.is_file() else {}
    sample = collect(args.role, now)
    sample['signals'] = signals(sample, previous)
    # Use the wall-clock hour as the slot. Manual recaptures replace only the current hour.
    slot = (now // 3600) * 3600
    atomically(STATE / f'hour-{slot}.json', sample)
    atomically(latest, sample)
    atomically(STATE / 'last-12h.json', summarize(STATE, now))
    print(json.dumps({'role': args.role, 'observed': now, 'signals': len(sample['signals']), 'errors': sample['errors']}))


if __name__ == '__main__':
    main()
