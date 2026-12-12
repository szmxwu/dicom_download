#!/usr/bin/env python3
"""H217 fixed project client. No admin credentials, arbitrary commands, paths or URLs."""
import argparse
import base64
import hashlib
import gzip
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import time

DEFAULT_CONFIG = Path.home() / '.config/dicom193-project-ops/client.json'
CHUNK = 512 * 1024


def request(config, payload, timeout=330):
    args = ['/usr/bin/ssh','-F','/dev/null','-T','-p',str(config['port']),
            '-i',config['identity'],'-o','IdentitiesOnly=yes','-o','BatchMode=yes',
            '-o','StrictHostKeyChecking=yes','-o','UserKnownHostsFile='+config['known_hosts'],
            '-o','ConnectTimeout=8','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3',
            'ops-dicom-project@192.0.0.193','dicom193-project']
    for attempt in range(5):
        result = subprocess.run(args,input=json.dumps(payload).encode(),capture_output=True,timeout=timeout)
        try:value=json.loads(result.stdout)
        except (ValueError,UnicodeError):raise RuntimeError('PROJECT_CHANNEL_UNAVAILABLE; retry status before repeating a deployment') from None
        if value.get('error')=='OPERATIONS_BUSY' and attempt<4:time.sleep(1+attempt);continue
        if not value.get('ok'):raise RuntimeError(value.get('error','PROJECT_OPERATION_FAILED'))
        return value
    raise RuntimeError('OPERATIONS_BUSY')


def package(project, component):
    paths=[]
    if component=='research':paths=list((project/'src/research_export').glob('*.py'))
    else:
        for name in ['src','static','templates','dicom_tags','docs','test']:
            for directory,dirs,files in os.walk(project/name,followlinks=False):
                dirs[:]=[x for x in dirs if x not in {'output','__pycache__','.pytest_cache','node_modules','vendor'} and not (Path(directory)/x).is_symlink()]
                for name in files:
                    f=Path(directory)/name
                    if name.startswith('.') or f.suffix.lower() in {'.env','.pem','.key','.p12','.pfx','.db','.sqlite','.pyc'}:continue
                    if f.is_symlink():raise RuntimeError('SYMLINK_IN_RELEASE: '+str(f.relative_to(project)))
                    paths.append(f)
        for name in ['README.md','README_CN.md','AGENTS.md','requirements.txt','keywords.json','mr_clean_config.json','dcm2niix','dcm2niix.exe']:
            if (project/name).is_file():paths.append(project/name)
    out=io.BytesIO();total=0
    with tarfile.open(fileobj=out,mode='w') as archive:
        for f in sorted(set(paths)):
            data=f.read_bytes();total+=len(data)
            if len(data)>16*1024**2 or total>64*1024**2:raise RuntimeError('RELEASE_BUDGET_EXCEEDED')
            info=tarfile.TarInfo(f.relative_to(project).as_posix());info.size=len(data);info.mode=0o755 if f.name=='dcm2niix' else 0o644
            archive.addfile(info,io.BytesIO(data))
    return gzip.compress(out.getvalue(), mtime=0)


def upload(config,raw,component):
    sha=hashlib.sha256(raw).hexdigest();value=request(config,{'action':'upload-info','release':sha});offset=value['offset']
    if offset>len(raw):raise RuntimeError('REMOTE_UPLOAD_CONFLICT')
    while offset<len(raw):
        data=raw[offset:offset+CHUNK];value=request(config,{'action':'upload','release':sha,'offset':offset,'data':base64.b64encode(data).decode()});offset=value['offset']
    return request(config,{'action':'seal','release':sha,'component':component})


def fetch_artifact(config,sha):
    offset=0;parts=[]
    while True:
        value=request(config,{'action':'artifact','release':sha,'offset':offset});data=base64.b64decode(value['data'],validate=True);parts.append(data);offset+=len(data)
        if offset==value['total']:break
        if not data or offset>64*1024**2:raise RuntimeError('ARTIFACT_BUDGET')
    raw=b''.join(parts)
    if hashlib.sha256(raw).hexdigest()!=sha:raise RuntimeError('ARTIFACT_SHA_MISMATCH')
    return raw


def main():
    parser=argparse.ArgumentParser(description='DICOM H193 maintenance; isolated web releases, signed privileged research components.')
    parser.add_argument('--config',type=Path,default=DEFAULT_CONFIG)
    sub=parser.add_subparsers(dest='command',required=True)
    sub.add_parser('status');sub.add_parser('check',help='Check the real parser identity/network boundary without touching PACS.')
    sub.add_parser('restart',help='Restart the existing trusted web version only; refuse active/unknown jobs.')
    p=sub.add_parser('maintenance',help='Pause new H193 source tasks while existing results drain; auto-expires.');p.add_argument('--seconds',type=int,default=900)
    p=sub.add_parser('repair-download',help='Recover an existing approved cohort without changing its cases, accounting or review.');p.add_argument('cohort_id')
    p=sub.add_parser('stage');p.add_argument('--project',type=Path,default=Path.home()/'work/python/dicom_download');p.add_argument('--component',choices=['web','research'],default='web')
    p=sub.add_parser('inspect');p.add_argument('release');p.add_argument('--component',choices=['web','research'],default='web')
    p=sub.add_parser('deploy');p.add_argument('release');p.add_argument('--component',choices=['web','research'],default='web');p.add_argument('--grant',type=Path)
    p=sub.add_parser('rollback');p.add_argument('release')
    p=sub.add_parser('recover',help='Restore the original backed-up version after an interrupted deployment.');p.add_argument('release')
    p=sub.add_parser('discard',help='Remove one unpublished upload; never remove release/rollback history.');p.add_argument('release')
    args=parser.parse_args();config=json.loads(args.config.read_text())
    if args.command in {'status','check','restart'}:value=request(config,{'action':args.command})
    elif args.command=='maintenance':value=request(config,{'action':'maintenance','seconds':args.seconds})
    elif args.command=='repair-download':value=request(config,{'action':'repair_download','cohort_id':args.cohort_id})
    elif args.command=='stage':value=upload(config,package(args.project,args.component),args.component)
    elif args.command=='inspect':value=request(config,{'action':'inspect','release':args.release,'component':args.component})
    elif args.command in {'rollback','recover','discard'}:value=request(config,{'action':args.command,'release':args.release})
    else:value=request(config,{'action':'deploy','release':args.release,'component':args.component,'grant':json.loads(args.grant.read_text()) if args.grant else None})
    print(json.dumps(value,ensure_ascii=False,indent=2))


if __name__=='__main__':
    try:main()
    except (RuntimeError,subprocess.TimeoutExpired) as error:
        print(json.dumps({'ok':False,'error':str(error) if isinstance(error,RuntimeError) else 'CHANNEL_TIMEOUT; query status to reconcile the original release'}));raise SystemExit(1)
