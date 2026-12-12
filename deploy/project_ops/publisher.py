#!/usr/bin/python3 -I
"""Trusted H211 release review/signing CLI. Not granted to Pi or H217."""
import argparse
import base64
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

BASE=Path('/opt/dicom193-publisher')
CONFIG=Path('/etc/dicom193-publisher/config.json')


def main():
    if os.geteuid()!=0:raise SystemExit('Run with sudo on trusted H211; H217 cannot approve its own production code.')
    spec=importlib.util.spec_from_file_location('dicom193_client',BASE/'client.py');client=importlib.util.module_from_spec(spec);spec.loader.exec_module(client)
    parser=argparse.ArgumentParser(description='Review or approve a frozen H193 DICOM release; does not deploy it.')
    parser.add_argument('action',choices=['inspect','approve']);parser.add_argument('release');parser.add_argument('--component',choices=['web','research'],default='web');parser.add_argument('--reason');parser.add_argument('--output',type=Path)
    args=parser.parse_args();config=json.loads(CONFIG.read_text());descriptor=client.request(config['transport'],{'action':'inspect','release':args.release,'component':args.component})['descriptor']
    review=Path('/var/lib/dicom193-publisher/review')/args.release;review.mkdir(mode=0o700,parents=True,exist_ok=True)
    raw=client.fetch_artifact(config['transport'],args.release);(review/'payload.tar.gz').write_bytes(raw);(review/'descriptor.json').write_text(json.dumps(descriptor,indent=2))
    if args.action=='inspect':
        print(json.dumps({'descriptor':descriptor,'frozen_archive':str(review/'payload.tar.gz'),'approval_written':False},indent=2));return
    if not args.reason:raise SystemExit('--reason is required after reviewing the frozen artifact; approval is version-specific.')
    now=int(time.time());payload={k:descriptor[k] for k in ['server_id','project','component','archive_sha256','baseline_sha256','manifest_sha256']};payload.update(schema=1,issued_at=now,expires_at=now+48*3600,reason=args.reason[:500])
    data=json.dumps(payload,sort_keys=True,separators=(',',':'),ensure_ascii=True).encode()
    with tempfile.TemporaryDirectory(prefix='dicom193-publish-') as tmp:
        f=Path(tmp)/'payload';f.write_bytes(data);r=subprocess.run(['/usr/bin/openssl','pkeyutl','-sign','-rawin','-inkey',config['signing_key'],'-in',str(f)],capture_output=True,check=True,timeout=10)
    grant={'payload':payload,'signature':base64.b64encode(r.stdout).decode()};output=args.output or review/'grant.json'
    output.write_text(json.dumps(grant,indent=2));output.chmod(0o600)
    print(json.dumps({'state':'APPROVED_NOT_DEPLOYED','release':args.release,'grant_file':str(output),'expires_at':payload['expires_at'],'next':'Deliver grant.json through the research outbox; run dicom193 deploy on H217.'},indent=2))


if __name__=='__main__':main()
