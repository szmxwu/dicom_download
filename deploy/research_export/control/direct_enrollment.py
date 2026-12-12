"""Approval broker routes for direct research sources."""
import base64
import hashlib
import http.client
import json
import re
import ssl
import subprocess


ENDPOINTS = {'dicom193': 'wmx@192.0.0.193', 'dicoma800': 'srmyy@172.21.0.27'}
IDENTITY = '/etc/research-approval/dicom-direct-enrollment'
KNOWN_HOSTS = '/etc/research-approval/dicom-direct-known-hosts'
A800_ENROLLMENT = ('172.21.0.27', 8445)
A800_TLS = '/etc/research-approval/a800-direct-enrollment'
H136_ENROLLMENT = ('172.17.250.136', 8445)
H136_TLS = '/etc/research-approval/h136-direct-enrollment'


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def exchange_a800(body):
    return exchange_https(A800_ENROLLMENT, A800_TLS, body)


def exchange_https(endpoint, tls_path, body):
    context = ssl.create_default_context(cafile=tls_path + '/server.pem')
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(tls_path + '/client.pem', tls_path + '/client.key')
    for _ in range(3):
        connection = http.client.HTTPSConnection(*endpoint, timeout=12, context=context)
        try:
            connection.request('POST', '/v1/enrollment', body, {'Content-Type': 'application/json'})
            response = connection.getresponse()
            raw = response.read(8193)
            if len(raw) > 8192:
                raise ValueError('DIRECT_ENROLLMENT_RESPONSE_LIMIT')
            return validate_response(json.loads(raw), response.status == 200)
        except ssl.SSLCertVerificationError as error:
            raise ValueError('DIRECT_ENROLLMENT_TLS_IDENTITY') from error
        except (OSError, http.client.HTTPException, json.JSONDecodeError):
            continue
        finally:
            connection.close()
    raise ValueError('DIRECT_ENROLLMENT_UNCERTAIN_RETRY_SAME_REQUEST')


def validate_response(result, success):
    if not success or type(result) is not dict or result.get('ok') is not True:
        error = result.get('error', '') if type(result) is dict else ''
        if type(error) is str and re.fullmatch('[A-Z0-9_]{1,80}', error):
            raise ValueError(error)
        raise ValueError('DIRECT_ENROLLMENT_REFUSED')
    return result


def exchange(site, request):
    if site not in ENDPOINTS and site != 'dicom136':
        raise ValueError('DIRECT_SITE_NOT_COMMISSIONED')
    body = canonical(request)
    if len(body) > 256 * 1024:
        raise ValueError('DIRECT_ENROLLMENT_LIMIT')
    if site == 'dicoma800':
        return exchange_a800(body)
    if site == 'dicom136':
        return exchange_https(H136_ENROLLMENT, H136_TLS, body)
    args = ['/usr/bin/ssh', '-T', '-F', '/dev/null', '-i', IDENTITY, '-o', 'IdentitiesOnly=yes',
            '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes', '-o', 'UserKnownHostsFile=' + KNOWN_HOSTS,
            '-o', 'ClearAllForwardings=yes', '-o', 'ConnectTimeout=7', '-o', 'ServerAliveInterval=5',
            '-o', 'ServerAliveCountMax=2', ENDPOINTS[site], 'dicom-direct-enroll']
    # Enrollment is idempotent on the exact signed specification. A lost SSH
    # reply can retry the same bytes without selecting a different route.
    for _ in range(3):
        try:
            output = subprocess.run(args, input=body, capture_output=True, timeout=16)
            if len(output.stdout) > 8192:
                raise ValueError('DIRECT_ENROLLMENT_RESPONSE_LIMIT')
            result = json.loads(output.stdout)
            break
        except (OSError, ValueError, subprocess.TimeoutExpired):
            continue
    else:
        raise ValueError('DIRECT_ENROLLMENT_UNCERTAIN_RETRY_SAME_REQUEST')
    return validate_response(result, output.returncode == 0)


def enroll(signer, request_id, spec, selection_digest, transport=exchange):
    body = {'version': 1, 'kind': 'direct-research-cohort', 'spec': spec}
    approval = {**body, 'signature': base64.b64encode(signer.sign(canonical(body))).decode()}
    source = spec['source_id']
    expected = {'ok': True, 'transport': 'direct-v1', 'source_id': source,
                'cohort_id': spec['cohort_id'], 'project_id': spec['project_id'],
                'cases': len(spec['cases']), 'expires_at': spec['expires_at'],
                'spec_sha256': hashlib.sha256(canonical(spec)).hexdigest()}
    if transport(source, {'operation': 'enroll', 'approval': approval}) != expected:
        raise ValueError('DIRECT_SOURCE_RECEIPT_IDENTITY')
    return {**{k: v for k, v in expected.items() if k != 'ok'}, 'version': 1,
            'request_id': request_id, 'selected_cases_sha256': selection_digest,
            'review_required': True,
            'rolling_cache': {'enabled': True, 'max_bytes': 96 * 1024**3, 'max_pending_cases': 8},
            **{k: spec[k] for k in ('profile', 'not_before', 'max_case_bytes', 'max_source_bytes',
                                    'max_published_bytes', 'max_download_bytes', 'min_free_bytes')}}
