"""Synthetic TCP control segments only. No capture privileges or network required."""
import json
import sys
from types import SimpleNamespace

import pytest

from deploy.a800 import relay_audit as audit


def packet(capture, at, endpoints, flags, seq):
    src, dst = endpoints
    capture.feed(f'{at:.6f} IP {src} > {dst}: Flags [{flags}], seq {seq}, win 120, length 0')


IN = (audit.PACS + '.52628', audit.RELAY + '.5002')
OUT = (audit.RELAY + '.60088', audit.A800 + '.1103')


def open_leg(cap, endpoints, t, seq=100):
    packet(cap, t, endpoints, 'SEW', seq)
    packet(cap, t + .001, endpoints[::-1], 'S.', 500)


def close_leg(cap, endpoints, t, seq=100, payload=8192):
    packet(cap, t, endpoints, 'F.', (seq + payload + 1) % 2**32)
    packet(cap, t + .001, endpoints[::-1], 'F.', 500 + 128 + 1)


def test_pair_directions_wrap_port_reuse_and_repeated_syn():
    cap = audit.Capture()
    for t in (5, 7):
        open_leg(cap, IN, t, 2**32 - t)
        packet(cap, t + .002, IN, 'S', 2**32 - t)
        open_leg(cap, OUT, t + .020, t)
        close_leg(cap, OUT, t + .39, t)
        close_leg(cap, IN, t + .40, 2**32 - t)
    result = cap.summary(details=True)
    c = result['counts']
    assert c['in_repeat_syn'] == c['equal'] == 2
    assert c['forward_bytes_mod32_sum'] == 16384
    assert c['return_bytes_mod32_sum'] == 256
    assert result['observations'][0]['relay_setup_ms'] == 21
    assert not cap.summary()['observations']
    assert all(host not in json.dumps(result) for host in IN + OUT)


def test_slow_handshake_retransmission_does_not_imply_a_truncated_transfer():
    cap = audit.Capture()
    open_leg(cap, IN, 1)
    packet(cap, 2.202, IN[::-1], 'S.', 500)
    open_leg(cap, OUT, 2.215)
    close_leg(cap, OUT, 4.88)
    close_leg(cap, IN, 4.89)
    report = cap.summary()
    assert report['counts']['in_repeat_syn_ack'] == 1
    assert 'out_repeat_syn_ack' not in report['counts']
    event, = report['observations']
    assert event['result'] == 'equal' and event['in_syn_ack_count'] == 2
    assert event['until_out_syn_ms'] == 1215 and event['out_syn_ack_ms'] == 1
    assert event['relay_setup_ms'] == 1216


@pytest.mark.parametrize('result', [
    'no_in_syn_ack', 'no_out_syn_in_window', 'out_reset', 'no_out_syn_ack',
    'unfinished', 'length_difference', 'in_reset'
])
def test_missing_or_reset_leg_never_certifies_a_pair(result):
    cap = audit.Capture()
    if result == 'no_in_syn_ack':
        packet(cap, 1, IN, 'S', 100)
    else:
        open_leg(cap, IN, 1)
    if result == 'in_reset':
        packet(cap, 1.1, IN, 'R.', 110)
    if result == 'no_out_syn_in_window':
        open_leg(cap, OUT, 4)
    elif result in ('no_out_syn_ack', 'out_reset'):
        packet(cap, 1.1, OUT, 'S', 12)
        if result == 'out_reset':
            packet(cap, 1.2, OUT[::-1], 'R.', 0)
    else:
        open_leg(cap, OUT, 1.01)
        if result == 'length_difference':
            close_leg(cap, OUT, 1.3, payload=8191)
            close_leg(cap, IN, 1.31)
    out = cap.summary()
    assert out['observations'][0]['result'] == result
    assert 'equal' not in out['counts']


@pytest.mark.parametrize('delay', [-.025, 0, .025])
def test_reset_on_both_legs_reports_first_sender_and_order(delay):
    cap = audit.Capture()
    open_leg(cap, IN, 1)
    packet(cap, 1.010, OUT, 'S', 12)
    for at, endpoints in sorted([(1.1, IN[::-1]), (1.1 + delay, OUT[::-1])]):
        packet(cap, at, endpoints, 'R.', 0)
    # Later resets must not change the time or direction of the first one.
    packet(cap, 1.2, IN, 'R', 42)
    report = cap.summary()
    event, = report['observations']
    assert event['result'] == 'both_reset'
    assert event['out_reset_sender'] == event['in_reset_sender'] == 'server'
    assert event['out_minus_in_reset_ms'] == delay * 1000
    assert report['counts']['unpaired_out'] == 0
    assert report['counts']['in_reset_client'] == 1
    assert 'equal' not in report['counts']


@pytest.mark.parametrize('extra', ['in', 'out'])
def test_overlapping_connections_are_ambiguous_in_either_direction(extra):
    cap = audit.Capture()
    open_leg(cap, IN, 1)
    if extra == 'in':
        open_leg(cap, (audit.PACS + '.52629', IN[1]), 1.01)
    open_leg(cap, OUT, 1.02)
    if extra == 'out':
        open_leg(cap, (audit.RELAY + '.60089', OUT[1]), 1.03)
    close_leg(cap, IN, 1.5)
    close_leg(cap, OUT, 1.51)
    assert cap.summary()['counts']['ambiguous'] == (2 if extra == 'in' else 1)


def test_downstream_reset_visible_with_overlapping_or_unobserved_syn():
    cap = audit.Capture()
    packet(cap, .5, IN, 'R', 999)
    open_leg(cap, IN, 1)
    open_leg(cap, (audit.PACS + '.52629', IN[1]), 1.01)
    packet(cap, 1.02, OUT, 'S', 123)
    packet(cap, 1.03, OUT[::-1], 'R.', 0)
    report = cap.summary()
    assert report['counts']['ambiguous'] == 2
    assert report['counts']['unpaired_out'] == 1
    assert report['resets'] == [
        {'utc': audit.utc(.5), 'leg': 'in', 'sender': 'client'},
        {'utc': audit.utc(1.03), 'leg': 'out', 'sender': 'server'},
    ]
    assert all(endpoint not in json.dumps(report) for endpoint in IN + OUT)


@pytest.mark.parametrize('problem', ['drops', 'parse', 'stats', 'limit', 'count', 'unrelated', 'none'])
def test_capture_has_fixed_scope_and_reports_bad_evidence(monkeypatch, capsys, problem):
    def simulate(cmd, **kwargs):
        assert '-w' not in cmd and '-p' in cmd and cmd[-1] == audit.FILTER
        assert 'tcp[13] & 7' in cmd[-1] and 'ip[2:2] =' in cmd[-1]
        assert cmd[:2] == ['/usr/bin/timeout', '-k'] and kwargs['timeout'] == 20
        line = 'unrecognized private input' if problem == 'parse' else ''
        if problem == 'unrelated':
            line = '10.000 IP 127.0.0.1.5 > 127.0.0.2.6: Flags [S], seq 1, length 0'
        n = int(bool(line) or problem == 'count')
        stats = f'{n} packets captured\n{int(problem == "drops")} packets dropped by kernel\n'
        return SimpleNamespace(returncode=0 if problem == 'limit' else 124,
                               stdout=line + '\n\n', stderr='' if problem == 'stats' else stats)
    monkeypatch.setattr(sys, 'argv', ['relay_audit.py', '--seconds', '5'])
    monkeypatch.setattr(audit.subprocess, 'run', simulate)
    if problem == 'none':
        audit.main()
        report = json.loads(capsys.readouterr().out)
        assert report['captured'] == 0 and 'equal' not in report['counts']
    else:
        with pytest.raises(SystemExit) as exc:
            audit.main()
        assert exc.value.code != 0
        assert 'private input' not in capsys.readouterr().out
