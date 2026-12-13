"""Install one issuer-signed direct route into the protected H217 fetch config."""
import argparse
import base64
import fcntl
import json
import os
import stat
import time
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key

from src.research_export.cohort_fetch import COHORT_LIMIT
from src.research_export.cohorts import FP, atomic, canonical, identifier, read_json
from src.research_export.direct_site import cohort_endpoint


CONFIG = Path('/etc/research-fetch/config.json')
RECEIVER = Path('/etc/research-approval-receiver/config.json')
STATE = Path('/var/lib/pi-approval-rpc217')
FIELDS = {'cohort_id','project_id','source_id','transport','cases','spec_sha256','expires_at'}


def _add_route(cohorts, cid, scope):
    if type(cohorts) is not dict or len(cohorts) > COHORT_LIMIT:
        raise ValueError('COHORT_REGISTRY_LIMIT')
    if cid in cohorts:
        if cohorts[cid] != scope:
            raise ValueError('EXISTING_ROUTE_IMMUTABLE')
        return False
    if len(cohorts) >= COHORT_LIMIT:
        raise ValueError('COHORT_REGISTRY_LIMIT')
    cohorts[cid] = scope
    return True


def install(config_path, envelope, issuer, now=None, *, state=STATE):
    if type(envelope) is not dict or set(envelope) != {'version','kind','route','signature'}:
        raise ValueError('DIRECT_ROUTE_ENVELOPE')
    body={k:envelope[k] for k in ('version','kind','route')}
    if type(body['version']) is not int or body['version']!=1 or body['kind']!='direct-research-route':
        raise ValueError('DIRECT_ROUTE_ENVELOPE')
    issuer.verify(base64.b64decode(envelope['signature'],validate=True),canonical(body))
    route=body['route']
    now=time.time() if now is None else now
    if (type(route) is not dict or set(route)!=FIELDS or route['transport']!='direct-v1'
            or type(route['cases']) is not int or not 1<=route['cases']<=1000
            or type(route['expires_at']) is not int or not 0<route['expires_at']-now<=14*86400
            or type(route['spec_sha256']) is not str or not FP.fullmatch(route['spec_sha256'])
            or type(route['project_id']) is not str or not 1<=len(route['project_id'])<=64
            or not all(c.isascii() and (c.isalnum() or c in '-_') for c in route['project_id'])):
        raise ValueError('DIRECT_ROUTE_SCOPE')
    cid=identifier(route['cohort_id'])
    config_path=Path(config_path)
    # Serialize with the existing legacy receipt installer on H217.
    state_info=Path(state).lstat()
    if not stat.S_ISDIR(state_info.st_mode) or state_info.st_uid!=0 or state_info.st_mode&0o077:
        raise ValueError('DIRECT_ROUTE_REGISTRY_LOCK_DIRECTORY')
    fd=os.open(Path(state)/'.lock',os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,'rb') as lock:
        info=os.fstat(lock.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid!=0 or info.st_nlink!=1 or info.st_mode&0o077:
            raise ValueError('DIRECT_ROUTE_REGISTRY_LOCK_FILE')
        fcntl.flock(lock,fcntl.LOCK_EX)
        cfg=read_json(config_path,root_owned=True)
        scope={k:route[k] for k in ('project_id','source_id','transport','spec_sha256')}
        endpoint=cohort_endpoint(cfg,scope)
        cohorts=cfg.setdefault('cohorts',{})
        if _add_route(cohorts, cid, scope):
            original=config_path.stat()
            atomic(config_path,cfg,original.st_mode & 0o777,original.st_gid)
    return {'cohort_id':cid,'state':'REGISTERED_NOT_STARTED','endpoint':endpoint}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('signed_route',type=Path)
    args=parser.parse_args()
    if os.geteuid()!=0:
        parser.error('Trusted installer required')
    config=read_json(RECEIVER,root_owned=True)
    issuer=load_pem_public_key(Path(config['issuer_public_key']).read_bytes())
    if not isinstance(issuer,Ed25519PublicKey):
        parser.error('Expected the existing issuer public key')
    print(json.dumps(install(CONFIG,read_json(args.signed_route,16384),issuer)))


if __name__=='__main__':
    main()
