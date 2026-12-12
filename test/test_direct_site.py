import base64
import secrets

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from src.research_export import direct_site
from src.research_export.cohort_admin import install_approved, register
from src.research_export.cohort_fetch import configured_grants
from src.research_export.cohort_worker import CohortWorker
from src.research_export.cohorts import CohortControl, CohortDenied, atomic, canonical
from test_research_cohorts import cohort


def signed_authorization(spec, key):
    body={'version':1,'kind':'direct-research-cohort','spec':spec}
    return {**body,'signature':base64.b64encode(key.sign(canonical(body))).decode()}


def test_approval_is_site_and_certificate_bound_and_idempotent(cohort):
    config,spec=cohort
    spec=dict(spec,source_id='dicoma800')
    config.update(site_source_id='dicoma800',direct_research_peer_sha256=spec['certificate_sha256'])
    private=Ed25519PrivateKey.generate()
    issuer=private.public_key()
    original=signed_authorization(spec,private)
    result=install_approved(config,original,issuer,root_owned=False)
    assert result==install_approved(config,original,issuer,root_owned=False)
    assert result['transport']=='direct-v1' and result['source_id']=='dicoma800'
    changed=dict(spec,max_case_bytes=spec['max_case_bytes']+1)
    with pytest.raises(CohortDenied,match='SIGNATURE'):
        install_approved(config,dict(original,spec=changed),issuer,root_owned=False)
    with pytest.raises(CohortDenied,match='CONFLICT'):
        install_approved(config,signed_authorization(changed,private),issuer,root_owned=False)
    with pytest.raises(CohortDenied,match='PEER'):
        install_approved(config,signed_authorization(dict(spec,certificate_sha256='b'*64),private),issuer,root_owned=False)
    with pytest.raises(CohortDenied,match='SITE_SOURCE_SCOPE'):
        install_approved(config,signed_authorization(dict(spec,source_id='dicom136'),private),issuer,root_owned=False)


def test_direct_worker_and_gateway_cannot_cross_source(cohort):
    config,spec=cohort
    cid=register(config,dict(spec,source_id='dicom136'))
    config['site_source_id']='dicoma800'
    worker=CohortWorker(config,root_owned=False)
    assert worker.source_for(dict(spec,source_id='dicoma800')).BASE=='http://127.0.0.1:5005'
    with pytest.raises(CohortDenied,match='SITE_SOURCE_SCOPE'):
        worker.spec(cid)
    control=CohortControl(config['registry'],config['ingress'],config['status'],root_owned=False,site_source_id='dicoma800')
    with pytest.raises(CohortDenied,match='NOT_APPROVED'):
        control.submit(cid,spec['certificate_sha256'],'start',{'request_id':secrets.token_hex(16)})


def test_old_and_direct_artifact_grants_keep_distinct_routes(tmp_path):
    legacy,direct='1'*32,'2'*32
    legacy_grant,direct_grant='a'*32,'b'*32
    config={'server':direct_site.RELAY,'state':str(tmp_path),'grants':{},'cohorts':{
        legacy:{'project_id':'project','source_id':'dicoma800'},
        direct:{'project_id':'project','source_id':'dicoma800','transport':'direct-v1'},
    }}
    grants={gid:{'cohort_id':cid,'project_id':'project','export_id':eid}
            for gid,cid,eid in [(legacy_grant,legacy,'c'*32),(direct_grant,direct,'d'*32)]}
    atomic(tmp_path/'cohort-grants.json',grants)
    endpoints={}
    assert configured_grants(config,endpoints)=={k:v['export_id'] for k,v in grants.items()}
    assert endpoints=={legacy_grant:direct_site.RELAY,direct_grant:'https://172.21.0.27:8444'}
    config['grants'][direct_grant]='d'*32
    with pytest.raises(ValueError,match='invalid_grant'):
        configured_grants(config,{})


def test_user_cannot_supply_an_arbitrary_research_host():
    config={'server':direct_site.RELAY}
    with pytest.raises(CohortDenied,match='TRANSPORT_SCOPE'):
        direct_site.cohort_endpoint(config,{'source_id':'dicoma800','transport':'https://example.org'})
    with pytest.raises(CohortDenied,match='SOURCE_SCOPE'):
        direct_site.cohort_endpoint(config,{'source_id':'https://example.org','transport':'direct-v1'})
