"""Provision the independent 193 research listener without changing the relay."""
import argparse
import json
import os
import pwd
import secrets
import shutil
import socket
import subprocess
from pathlib import Path

HOST='192.0.0.193'
SITE='dicom193'
APP=Path('/opt/dicom-research-direct')
ROOT=Path('/srv/dicom-research-direct')
ETC=Path('/etc/dicom-research-direct')
GATE='dicom-research-direct-gateway.service'
WORK='dicom-research-direct-worker.service'
GATEWAY_USER='dicom-direct'
POLICY_KEYS={'version','basis','projects','sources','profiles','not_before','expires_at','formats'}


def run(*args):
    return subprocess.run(args,capture_output=True,text=True,check=True,timeout=60).stdout.strip()


def directory(path,mode,uid=0,gid=0):
    path.mkdir(mode=mode)
    os.chown(path,uid,gid)
    os.chmod(path,mode)


def put(path,value,mode=0o600,gid=0):
    data=value if isinstance(value,bytes) else (json.dumps(value)+'\n').encode()
    with path.open('xb') as stream:
        os.fchmod(stream.fileno(),mode)
        os.fchown(stream.fileno(),0,gid)
        stream.write(data)


def unit(name,text):
    path=Path('/etc/systemd/system')/name
    put(path,text.encode(),0o644)
    return path


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bundle',type=Path,required=True,
                        help='Reviewed repository root with src/research_export.')
    parser.add_argument('--client-ca',type=Path,required=True)
    parser.add_argument('--approval-public-key',type=Path,required=True)
    parser.add_argument('--client-sha256',required=True)
    args=parser.parse_args()
    if os.geteuid()!=0:
        parser.error('Trusted host administrator required')
    if len(args.client_sha256)!=64 or any(c not in '0123456789abcdef' for c in args.client_sha256):
        parser.error('Exact H217 certificate fingerprint required')
    with socket.socket() as probe:
        probe.bind((HOST,8444))
    if any(path.exists() for path in (APP,ROOT,ETC)):
        raise SystemExit('DIRECT_SITE_ALREADY_PREPARED')
    source_policy=Path('/etc/pi-approval-rpc/source-policy.json')
    raw=json.loads(source_policy.read_bytes())
    if set(raw)!=POLICY_KEYS or raw['basis']!='USER_DECLARED_DEIDENTIFIED_UPSTREAM' or SITE not in raw['sources']:
        raise SystemExit('EXISTING_SOURCE_PRIVACY_POLICY_REQUIRED')
    raw['sources']=[SITE]
    py='/opt/ia-runtime/bin/python3.12'
    vendor='/opt/research-export/vendor'
    env=f'PYTHONPATH={APP}:{vendor}'
    run('/usr/bin/env',env,py,'-c','import numpy,nibabel,openpyxl,PIL')
    run('/usr/bin/python3','-I','-c','from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey')
    try:
        user=pwd.getpwnam(GATEWAY_USER)
    except KeyError:
        run('/usr/sbin/useradd','--system','--user-group','--no-create-home',
            '--home-dir',str(ROOT),'--shell','/usr/sbin/nologin',GATEWAY_USER)
        user=pwd.getpwnam(GATEWAY_USER)
    if user.pw_uid==0 or user.pw_gid==0 or user.pw_shell!='/usr/sbin/nologin' or user.pw_dir!=str(ROOT):
        raise SystemExit('UNEXPECTED_GATEWAY_IDENTITY')
    for path in (APP,ROOT,ETC):
        directory(path,0o755)
    shutil.copytree(args.bundle/'src/research_export',APP/'research_export',
                    ignore=shutil.ignore_patterns('__pycache__'))
    for path in (APP/'research_export').iterdir():
        if not path.is_file() or path.is_symlink() or path.suffix!='.py':
            raise ValueError('CODE_BUNDLE_MEMBER')
        compile(path.read_bytes(),path.name,'exec')
        os.chown(path,0,0)
        path.chmod(0o644)
    (APP/'research_export').chmod(0o755)
    directory(ROOT/'private',0o700)
    for name in ('specs','work','reviews','budgets'):
        directory(ROOT/'private'/name,0o700)
    for name in ('status','grants','exports'):
        directory(ROOT/name,0o750,0,user.pw_gid)
    for name in ('published','staging','quarantine'):
        directory(ROOT/'exports'/name,0o750 if name=='published' else 0o700,0,user.pw_gid)
    for name in ('ingress','gateway-state'):
        directory(ROOT/name,0o700,user.pw_uid,user.pw_gid)
    put(ROOT/'registry.json',{'cohorts':{}},0o640,user.pw_gid)
    put(ROOT/'gateway-policy.json',{'grants':{}},0o640,user.pw_gid)
    put(ROOT/'private'/'mapping.key',secrets.token_bytes(32))
    put(ROOT/'private'/'source-policy.json',raw)
    put(ROOT/'private'/'source-contracts.json',{'version':1,'contracts':[]})
    put(ETC/'client-ca.pem',args.client_ca.read_bytes(),0o644)
    put(ETC/'approval-issuer.pem',args.approval_public_key.read_bytes(),0o644)
    cert=ETC/'server.pem'
    key=ETC/'server.key'
    run('/usr/bin/openssl','req','-x509','-newkey','rsa:3072','-sha256','-nodes','-days','365',
        '-subj','/CN=Dicom-193-research','-addext',f'subjectAltName=IP:{HOST}',
        '-addext','extendedKeyUsage=serverAuth','-keyout',str(key),'-out',str(cert))
    os.chown(key,0,user.pw_gid)
    key.chmod(0o640)
    gateway={'site_source_id':SITE,'host':HOST,'port':8444,'state':str(ROOT/'gateway-state'),
             'certificate':str(cert),'key':str(key),'ca':str(ETC/'client-ca.pem'),
             'policy':str(ROOT/'gateway-policy.json'),'published':str(ROOT/'exports'/'published'),
             'cohort_registry':str(ROOT/'registry.json'),'cohort_ingress':str(ROOT/'ingress'),
             'cohort_status':str(ROOT/'status'),'cohort_grants':str(ROOT/'grants'),'cohort_control_rate':120}
    worker={'site_source_id':SITE,'state':str(ROOT/'private'),'registry':gateway['cohort_registry'],
            'ingress':gateway['cohort_ingress'],'status':gateway['cohort_status'],'exports':str(ROOT/'exports'),
            'grant_directory':gateway['cohort_grants'],'mapping_key':str(ROOT/'private'/'mapping.key'),
            'export_gid':user.pw_gid,'direct_approval_public_key':str(ETC/'approval-issuer.pem'),
            'direct_research_peer_sha256':args.client_sha256,'direct_source_policy':str(ROOT/'private'/'source-policy.json'),
            'source_contracts':str(ROOT/'private'/'source-contracts.json'),
            'case_budget_policies':str(ROOT/'private'/'case-budgets.json'),
            'rolling_cache':{'version':1,'cohorts':[],'max_bytes':96*1024**3,'max_pending_cases':8},
            'batch_pipeline':{'version':1,'per_source_inflight':3,'steps_per_cohort':8,'steps_per_tick':24,
                              'tick_seconds':1,'rate_bytes_s':52428800,'processing_workers':3,'nifti_compresslevel':3}}
    put(ETC/'gateway.json',gateway,0o640,user.pw_gid)
    put(ETC/'worker.json',worker)
    common=f'''[Unit]
After=network-online.target
[Service]
WorkingDirectory={APP}
Environment={env}
Environment=PYTHONDONTWRITEBYTECODE=1
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ProtectKernelTunables=yes
ProtectControlGroups=yes
RestrictAddressFamilies=AF_INET AF_UNIX
Restart=on-failure
RestartSec=5s
IPAddressDeny=any
InaccessiblePaths=-/run/docker.sock -/run/systemd/private -/etc/ssh -/root
'''
    enabled='\n[Install]\nWantedBy=multi-user.target\n'
    before=run('systemctl','show','dicom193-managed.service','-p','MainPID','--value')
    assert before.isdecimal() and int(before)>0
    units=[]
    try:
        units.append(unit(GATE,common+f'''User={GATEWAY_USER}
Group={GATEWAY_USER}
IPAddressAllow={HOST}/32 192.0.0.217/32
ReadWritePaths={ROOT}/gateway-state {ROOT}/ingress
ExecStart={py} -B -m research_export.gateway --config {ETC}/gateway.json
'''+enabled))
        units.append(unit(WORK,common+f'''IPAddressAllow=127.0.0.1/32
ReadWritePaths={ROOT}
CapabilityBoundingSet=CAP_CHOWN CAP_DAC_OVERRIDE CAP_FOWNER
ExecStart={py} -B -m research_export.cohort_worker --config {ETC}/worker.json
MemoryMax=4G
CPUQuota=400%
TasksMax=32
'''+enabled))
        run('systemd-analyze','verify',*[str(path) for path in units])
        run('systemctl','daemon-reload')
        run('systemctl','start',GATE,WORK)
        assert all(run('systemctl','is-active',name)=='active' for name in (GATE,WORK))
        run('systemctl','enable',GATE,WORK)
    except BaseException:
        subprocess.run(['systemctl','disable','--now',GATE,WORK],capture_output=True)
        for path in units:
            path.unlink(missing_ok=True)
        subprocess.run(['systemctl','daemon-reload'],capture_output=True)
        raise
    assert run('systemctl','show','dicom193-managed.service','-p','MainPID','--value')==before
    print(json.dumps({'state':'DIRECT_SITE_STARTED','listener':f'{HOST}:8444','server_certificate':str(cert)}))


if __name__=='__main__':
    main()
