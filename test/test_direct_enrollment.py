import base64
import hashlib

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from deploy.research_export.control import direct_enrollment as routing


@pytest.mark.parametrize('site', ['dicom193', 'dicom136', 'dicoma800'])
def test_source_binding_and_receipt_do_not_expose_case_members(site):
    signer = Ed25519PrivateKey.generate()
    spec = dict(cohort_id='a' * 32, project_id='radiology-corpus-db', source_id=site,
                cases=[{'case_id': 'b' * 32, 'accession': 'SYNTHETIC_CASE_0'}],
                expires_at=120, not_before=1, profile='nifti-v1', max_case_bytes=20,
                max_source_bytes=40, max_published_bytes=60, max_download_bytes=100,
                min_free_bytes=50 * 1024**3)

    def exchange(source, request):
        assert source == site and request['operation'] == 'enroll'
        approval = request['approval']
        signature = base64.b64decode(approval['signature'], validate=True)
        signer.public_key().verify(signature, routing.canonical({k: v for k, v in approval.items() if k != 'signature'}))
        assert approval['spec'] == spec
        return dict(ok=True, transport='direct-v1', source_id=source, cases=1,
                    cohort_id=spec['cohort_id'], project_id=spec['project_id'], expires_at=120,
                    spec_sha256=hashlib.sha256(routing.canonical(spec)).hexdigest())

    receipt = routing.enroll(signer, 'c' * 32, spec, 'd' * 64, exchange)
    assert receipt['transport'] == 'direct-v1' and receipt['source_id'] == site
    assert receipt['cases'] == 1 and receipt['request_id'] == 'c' * 32
    assert b'SYNTHETIC_CASE' not in routing.canonical(receipt)

    def wrong_source(source, request):
        return {**exchange(source, request), 'source_id': 'dicom193' if source == 'dicom136' else 'dicom136'}

    with pytest.raises(ValueError, match='DIRECT_SOURCE_RECEIPT_IDENTITY'):
        routing.enroll(signer, 'c' * 32, spec, 'd' * 64, wrong_source)


def test_uncommissioned_source_has_no_direct_transport():
    with pytest.raises(ValueError, match='DIRECT_SITE_NOT_COMMISSIONED'):
        routing.exchange('uncommissioned', {'operation': 'health'})


def test_193_enrollment_keeps_fixed_ssh_endpoint(monkeypatch):
    from subprocess import CompletedProcess

    def run(args, *, input, capture_output, timeout):
        assert args[-2:] == [routing.ENDPOINTS['dicom193'], 'dicom-direct-enroll']
        assert 'StrictHostKeyChecking=yes' in args
        assert input == b'{"operation":"health"}'
        return CompletedProcess(args, 0, stdout=b'{"ok":true}')

    monkeypatch.setattr(routing.subprocess, 'run', run)
    assert routing.exchange('dicom193', {'operation': 'health'}) == {'ok': True}


@pytest.mark.parametrize(('site', 'endpoint', 'tls'), [
    ('dicoma800', ('172.21.0.27', 8445), routing.A800_TLS),
    ('dicom136', ('172.17.250.136', 8445), routing.H136_TLS),
])
def test_https_retries_the_same_body_on_the_pinned_endpoint(monkeypatch, site, endpoint, tls):
    from types import SimpleNamespace

    requests = []
    closed = []
    ctx = SimpleNamespace(load_cert_chain=lambda cert, key: loaded.append((cert, key)))
    loaded = []

    def ssl_context(*, cafile):
        assert cafile == tls + '/server.pem'
        return ctx

    class Connection:
        def __init__(self, host, port, *, timeout, context):
            assert (host, port) == endpoint
            assert context is ctx and timeout > 0

        def request(self, method, path, body, headers):
            assert (method, path) == ('POST', '/v1/enrollment')
            requests.append(body)
            if len(requests) == 1:
                raise TimeoutError()

        def getresponse(self):
            return SimpleNamespace(status=200, read=lambda size: b'{"ok":true}')

        def close(self):
            closed.append(self)

    monkeypatch.setattr(routing.ssl, 'create_default_context', ssl_context)
    monkeypatch.setattr(routing.http.client, 'HTTPSConnection', Connection)
    assert routing.exchange(site, {'operation': 'health'}) == {'ok': True}
    assert requests == [b'{"operation":"health"}'] * 2
    assert len(closed) == 2 and len(loaded) == 1
