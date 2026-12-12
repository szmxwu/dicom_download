"""Start a scoped A800 research gateway and worker alongside existing port 5005."""
import argparse
import json
import shutil
import subprocess
import urllib.request
from pathlib import Path

HOST='172.21.0.27'
SITE='dicoma800'
LEGACY='dicom-download-a800'
GATEWAY='dicom-research-direct-gateway'
WORKER='dicom-research-direct-worker'
PYTHON='/opt/dicom-venv/bin/python'


def run(*args, **kwargs):
    return subprocess.run(args,check=True,capture_output=True,text=True,timeout=40,**kwargs).stdout.strip()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--client-sha256',required=True)
    args=p.parse_args()
    release=args.release.resolve()
    base=Path.home()/'dicom_download'/'research-direct'
    # The code and public trust material come from the reviewed release.
    if base.exists() or len(args.client_sha256)!=64 or any(c not in '0123456789abcdef' for c in args.client_sha256):
        raise SystemExit('DIRECT_ALREADY_INSTALLED_OR_BAD_CERTIFICATE')
    current=json.loads(run('docker','inspect',LEGACY))[0]
    if current['State']['Running'] is not True or current['HostConfig']['NetworkMode']!='host':
        raise SystemExit('UNEXPECTED_LEGACY_SOURCE')
    if run('ss','-lntH','sport','=','8444'):
        raise SystemExit('DIRECT_LISTENER_BUSY')
    base.mkdir(mode=0o700)
    code=base/'code';data=base/'data';ingress=base/'ingress';gateway_state=base/'gateway-state';tls=base/'tls'
    for path in (code,data,ingress,gateway_state,tls):path.mkdir(mode=0o700)
    package=code/'research_export'
    shutil.copytree(release/'src/research_export',package,ignore=shutil.ignore_patterns('__pycache__'))
    cert=tls/'server.pem';key=tls/'server.key'
    run('/usr/bin/openssl','req','-x509','-newkey','rsa:3072','-sha256','-nodes','-days','365',
        '-subj','/CN=Dicom-A800-research','-addext',f'subjectAltName=IP:{HOST}',
        '-addext','extendedKeyUsage=serverAuth','-keyout',str(key),'-out',str(cert))
    key.chmod(0o600)
    shutil.copyfile(release/'client-ca.pem',tls/'client-ca.pem')
    shutil.copyfile(release/'approval-issuer.pem',code/'approval-issuer.pem')
    config={'site_source_id':SITE,'state':'/research/private','registry':'/research/registry.json',
            'ingress':'/ingress','status':'/research/status','exports':'/research/exports',
            'grant_directory':'/research/grants','mapping_key':'/research/private/mapping.key',
            'export_gid':1002,'direct_approval_public_key':'/code/approval-issuer.pem',
            'direct_research_peer_sha256':args.client_sha256,
            'direct_source_policy':'/research/private/source-policy.json',
            'source_contracts':'/research/private/source-contracts.json',
            'case_budget_policies':'/research/private/case-budgets.json',
            'rolling_cache':{'version':1,'cohorts':[],'max_bytes':96*1024**3,'max_pending_cases':8},
            'batch_pipeline':{'version':1,'per_source_inflight':3,'steps_per_cohort':8,
                              'steps_per_tick':24,'tick_seconds':1,'rate_bytes_s':52428800,
                              'processing_workers':3,'nifti_compresslevel':3}}
    gateway={'site_source_id':SITE,'host':HOST,'port':8444,'state':'/gateway-state',
        'certificate':'/tls/server.pem','key':'/tls/server.key','ca':'/tls/client-ca.pem',
        'policy':'/research/gateway-policy.json','published':'/research/exports/published',
        'cohort_registry':config['registry'],'cohort_ingress':config['ingress'],
        'cohort_status':config['status'],'cohort_grants':config['grant_directory'],'cohort_control_rate':120}
    (code/'worker.json').write_text(json.dumps(config))
    (code/'gateway.json').write_text(json.dumps(gateway))
    # No imported grant or patient material exists in this new deployment.
    init=r'''
from pathlib import Path
import json,os,secrets,stat,time
p=Path("/research");os.chown(p,0,1002);p.chmod(0o755)
code=Path('/code')
for item in [code,*code.rglob('*')]:
 if not (item.is_file() or item.is_dir()) or item.is_symlink():raise ValueError('DIRECT_CODE_TREE')
 os.chown(item,0,0);item.chmod(0o755 if item.is_dir() else 0o644)
for directory in ["private","private/work","private/specs","private/reviews","private/budgets","grants","status","exports","exports/published","exports/staging","exports/quarantine"]:
 q=p/directory;q.mkdir(exist_ok=True,mode=0o700)
 q.chmod(0o750 if directory in {"grants","status","exports","exports/published"} else 0o700)
 if directory in {"grants","status","exports","exports/published"}:os.chown(q,0,1002)
for name,value,mode in [("registry.json",{"cohorts":{}},0o640),("gateway-policy.json",{"grants":{}},0o640),("private/source-contracts.json",{"version":1,"contracts":[]},0o600)]:
 x=p/name;x.write_text(json.dumps(value));x.chmod(mode)
 if mode==0o640:os.chown(x,0,1002)
x=p/"private/mapping.key";x.write_bytes(secrets.token_bytes(32));x.chmod(0o600)
now=int(time.time())
x=p/"private/source-policy.json"
x.write_text(json.dumps(dict(version=1,basis='USER_DECLARED_DEIDENTIFIED_UPSTREAM',sources=['dicoma800'],
 projects=['CT_YOLO','X-ray_YOLO','MR_YOLO','reportQC_v2','radiology-corpus-db','NLP','platform'],
 profiles=['nifti-v1','npz-v1'],not_before=now,expires_at=now+90*86400,formats=['.nii','.nii.gz','.npz','.png','.xlsx'])))
x.chmod(0o600)
'''
    docker=['/usr/bin/docker','run','--pull=never','--read-only','--cap-drop','ALL',
            '--security-opt','no-new-privileges:true','--pids-limit','40']
    image=current['Image']
    run(*docker,'--rm','--network','none','--user','0:1002','--cap-add','CHOWN','--cap-add','DAC_OVERRIDE','--cap-add','FOWNER','--entrypoint',PYTHON,
        '--mount',f'type=bind,src={data},dst=/research','--mount',f'type=bind,src={code},dst=/code',image,'-B','-c',init)
    start=[*docker,'-d','--network','host','--restart','unless-stopped','--entrypoint',PYTHON,
           '-w','/code','-e','PYTHONDONTWRITEBYTECODE=1',
           '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1',
           '--mount',f'type=bind,src={code},dst=/code,readonly',
           '--mount',f'type=bind,src={ingress},dst=/ingress']
    started=[]
    try:
        run(*start,'--name',GATEWAY,'--user','1001:1002','--memory','512m',
            '--mount',f'type=bind,src={data},dst=/research,readonly',
            '--mount',f'type=bind,src={tls},dst=/tls,readonly',
            '--mount',f'type=bind,src={gateway_state},dst=/gateway-state',
            image,'-B','-m','research_export.gateway','--config','/code/gateway.json')
        started.append(GATEWAY)
        run(*start,'--name',WORKER,'--user','0:1002','--cap-add','CHOWN','--cap-add','DAC_OVERRIDE','--cap-add','FOWNER',
            '--cpus','4','--memory','4g','--tmpfs','/tmp:rw,noexec,nosuid,nodev,size=256m,mode=1777',
            '--mount',f'type=bind,src={data},dst=/research',
            image,'-B','-m','research_export.cohort_worker','--config','/code/worker.json')
        started.append(WORKER)
        after=json.loads(run('docker','inspect',LEGACY))[0]
        if after['Id']!=current['Id'] or after['State']['StartedAt']!=current['State']['StartedAt']:
            raise RuntimeError('LEGACY_SOURCE_CHANGED')
        print(json.dumps({'listener':f'{HOST}:8444','private_state':str(base),
                          'public_tls_certificate':str(cert),'containers':started,'legacy_5005_unchanged':True}))
    except BaseException:
        for name in reversed(started):run('docker','rm','-f',name)
        raise


if __name__=='__main__':
    main()
