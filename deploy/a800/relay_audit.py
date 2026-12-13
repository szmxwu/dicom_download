"""Bounded, passive RH72 DICOM return-path check. Output contains no DICOM content."""
import argparse
import bisect
import collections
import datetime
import json
import re
import subprocess
import time

# Only empty IPv4 control segments for these two legs. No trace file or name lookups.
PACS = '172.17.250.192'
RELAY = '172.20.0.72'
A800 = '172.21.0.27'
FILTER = (
    'ip and tcp and ('
    f'((src host {PACS} and dst host {RELAY} and dst port 5002) or '
    f'(src host {RELAY} and src port 5002 and dst host {PACS})) or '
    f'((src host {RELAY} and dst host {A800} and dst port 1103) or '
    f'(src host {A800} and src port 1103 and dst host {RELAY}))) '
    'and (tcp[13] & 7 != 0) and (ip[2:2] = ((ip[0] & 15) << 2) + ((tcp[12] & 240) >> 2))'
)
EVENT = re.compile(
    r'^(\d+\.\d+) IP ([\d.]+) > ([\d.]+): Flags \[([.FSRPEW]+)\], '
    r'(?:seq (\d+), )?.*length 0$'
)


def leg(source, dest):
    """Return the ephemeral endpoint in memory only."""
    if source.startswith(PACS + '.') and dest == RELAY + '.5002':
        return 'in', source, 'client'
    if source == RELAY + '.5002' and dest.startswith(PACS + '.'):
        return 'in', dest, 'server'
    if source.startswith(RELAY + '.') and dest == A800 + '.1103':
        return 'out', source, 'client'
    if source == A800 + '.1103' and dest.startswith(RELAY + '.'):
        return 'out', dest, 'server'


def utc(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).isoformat(timespec='milliseconds')


class Capture:
    def __init__(self):
        self.active = {}
        self.flows = []
        self.resets = []
        self.counts = collections.Counter()

    def feed(self, line):
        if not line.strip():
            return
        m = EVENT.fullmatch(line.strip())
        if not m:
            self.counts['unparsed'] += 1
            return
        ts, src, dst, flags, seq = m.groups()
        side = leg(src, dst)
        if not side:
            self.counts['unexpected'] += 1
            return
        self.record(float(ts), *side, flags, int(seq) if seq else None)

    def record(self, t, link, key, sender, flags, seq):
        flow = self.active.get((link, key))
        if sender == 'client' and 'S' in flags and '.' not in flags:
            if flow and flow['base'].get(sender) == seq:
                self.counts[link + '_repeat_syn'] += 1
                return
            flow = {'link': link, 'start': t, 'base': {}, 'fin': {}, 'reset': None, 'replies': 0}
            self.flows.append(flow)
            self.active[link, key] = flow
            self.counts[link + '_syn'] += 1
        if 'R' in flags:
            self.counts[link + '_reset_' + sender] += 1
            # Preserve the leg and time even if the SYN predates the sample or
            # overlapping sessions prevent an unambiguous relay pairing.
            self.resets.append({'utc': utc(t), 'leg': link, 'sender': sender})
            if flow and flow['reset'] is None:
                flow['reset'] = t
                flow['reset_sender'] = sender
        if not flow:
            self.counts[link + '_edge_events'] += 1
            return
        if 'S' in flags and seq is not None:
            if sender == 'server':
                if sender not in flow['base']:
                    self.counts[link + '_syn_ack'] += 1
                    flow['ack'] = t
                else:
                    self.counts[link + '_repeat_syn_ack'] += 1
                flow['replies'] += 1
            flow['base'].setdefault(sender, seq)
        if 'F' in flags and seq is not None and sender in flow['base']:
            # SYN consumes one sequence number. Equality is modulo 2**32.
            flow['fin'][sender] = (seq - flow['base'][sender] - 1) % 2**32
            flow['end'] = t

    def summary(self, details=False):
        counts = self.counts.copy()
        pairs = []
        outbound = [f for f in self.flows if f['link'] == 'out']
        # Timing cannot uniquely identify overlapping connections. Never match by order.
        outbound.sort(key=lambda x: x['start'])
        starts = [f['start'] for f in outbound]
        inbound = [f for f in self.flows if f['link'] == 'in']
        intervals = []
        delta = collections.Counter()
        for first in inbound:
            begin = first['start']
            end = first['reset'] if first['reset'] is not None else first.get('end', begin + 2)
            left = bisect.bisect_left(starts, begin)
            right = bisect.bisect_right(starts, min(begin + 2, end))
            intervals.append((left, right))
            delta[left] += 1
            delta[right] -= 1
        matches = []
        active = 0
        for i in range(len(starts)):
            active += delta[i]
            matches.append(active)
        paired = 0
        for first, (left, right) in zip(inbound, intervals):
            begin = first['start']
            item = {'utc': utc(begin)}
            if first['replies'] > 1:
                item['in_syn_ack_count'] = first['replies']
            if first['reset'] is not None:
                item['in_reset_utc'] = utc(first['reset'])
                item['in_reset_sender'] = first['reset_sender']
            elif 'end' in first:
                item['last_in_fin_utc'] = utc(first['end'])
            if 'ack' not in first:
                result = 'in_reset' if first['reset'] is not None else 'no_in_syn_ack'
            elif left == right:
                result = 'in_reset' if first['reset'] is not None else 'no_out_syn_in_window'
            elif right != left + 1 or matches[left] != 1:
                result = 'ambiguous'
            else:
                other = outbound[left]
                paired += 1
                item['until_out_syn_ms'] = round((other['start'] - begin) * 1000, 2)
                if other['replies'] > 1:
                    item['out_syn_ack_count'] = other['replies']
                if 'ack' in other:
                    item['out_syn_ack_ms'] = round((other['ack'] - other['start']) * 1000, 2)
                if other['reset'] is not None:
                    item['out_reset_utc'] = utc(other['reset'])
                    item['out_reset_sender'] = other['reset_sender']
                if first['reset'] is not None and other['reset'] is not None:
                    # The relay can propagate a reset. Preserve both observations
                    # and their relative timing without inferring a root cause.
                    item['out_minus_in_reset_ms'] = round((other['reset'] - first['reset']) * 1000, 3)
                    result = 'both_reset'
                elif first['reset'] is not None:
                    result = 'in_reset'
                elif other['reset'] is not None:
                    result = 'out_reset'
                elif 'ack' not in other:
                    result = 'no_out_syn_ack'
                elif len(first['fin']) != 2 or len(other['fin']) != 2:
                    result = 'unfinished'
                elif first['fin'] != other['fin']:
                    result = 'length_difference'
                else:
                    result = 'equal'
                    counts['forward_bytes_mod32_sum'] += first['fin']['client']
                    counts['return_bytes_mod32_sum'] += first['fin']['server']
                    item['relay_setup_ms'] = round((other['ack'] - begin) * 1000, 2)
            counts[result] += 1
            if (details or result != 'equal' or item.get('relay_setup_ms', 0) >= 100
                    or 'in_syn_ack_count' in item or 'out_syn_ack_count' in item):
                pairs.append(dict(item, result=result))
        counts['unpaired_out'] = len(outbound) - paired
        return {'counts': dict(counts), 'observations': pairs, 'resets': list(self.resets)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=int, default=120)
    parser.add_argument('--details', action='store_true', help='Include UTC times of equal pairs')
    args = parser.parse_args()
    if not 5 <= args.seconds <= 1800:
        parser.error('choose a duration from 5 to 1800 seconds')
    cmd = ['/usr/bin/timeout', '-k', '5', '-s', 'INT', str(args.seconds),
           '/usr/sbin/tcpdump', '-Z', 'tcpdump', '-p', '-nn', '-tt', '-S', '-l',
           '-i', 'ens192', '-s', '132', '-c', '50000', FILTER]
    started = time.time()
    result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                            env={'LC_ALL': 'C'}, timeout=args.seconds + 15)
    ended = time.time()
    dropped = re.search(r'(\d+) packets dropped by kernel', result.stderr)
    packets = re.search(r'(\d+) packets captured', result.stderr)
    if result.returncode not in (0, 124) or not dropped or not packets:
        raise SystemExit('Capture failed or missing kernel statistics')
    cap = Capture()
    lines = [line for line in result.stdout.splitlines() if line.strip()]
    for line in lines:
        cap.feed(line)
    out = cap.summary(args.details)
    out.update(start_utc=utc(started), stop_utc=utc(ended), captured=int(packets[1]))
    out['kernel_dropped'] = int(dropped[1])
    out['packet_limit'] = result.returncode == 0
    print(json.dumps(out, sort_keys=True))
    if (out['kernel_dropped'] or cap.counts['unparsed'] or cap.counts['unexpected']
            or out['packet_limit'] or out['captured'] != len(lines)):
        raise SystemExit(2)


if __name__ == '__main__':
    main()
