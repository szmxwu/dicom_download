"""Trusted console registers immutable cohorts/reviews; the research API accepts only opaque IDs."""
import argparse,hashlib,json,os,secrets,time
from pathlib import Path
from .cohorts import validate_spec,read_json,canonical,atomic,identifier,CohortLedger,CohortDenied
from .direct_site import site_source, validate_site

def register(config,spec):
 s=validate_spec(spec);root=Path(config['state']);registry=Path(config['registry']);value=read_json(registry)
 validate_site(config,s)
 if s['cohort_id'] in value['cohorts'] or len(value['cohorts'])>=128:raise CohortDenied('COHORT_REGISTRY_LIMIT_OR_EXISTS')
 if not s['not_before']<=time.time()<s['expires_at']:raise CohortDenied('COHORT_TIME')
 atomic(root/'specs'/(s['cohort_id']+'.json'),s)
 value['cohorts'][s['cohort_id']]={k:s[k] for k in ['project_id','certificate_sha256','not_before','expires_at']}
 value['cohorts'][s['cohort_id']].update(source_id=s.get('source_id','dicom193'),status='APPROVED',spec_sha256=hashlib.sha256(canonical(s)).hexdigest())
 atomic(registry,value,0o640,config.get('export_gid'));return s['cohort_id']

def install_approved(config, envelope, issuer, *, root_owned=True):
 """Enroll once using the existing approval issuer. No network enrollment endpoint."""
 import base64, binascii, fcntl, hmac
 from cryptography.exceptions import InvalidSignature
 if type(envelope) is not dict or set(envelope)!={'version','kind','spec','signature'} or type(envelope['version']) is not int or envelope['version']!=1 or envelope['kind']!='direct-research-cohort':
  raise CohortDenied('DIRECT_APPROVAL_ENVELOPE')
 try:
  signed=canonical({k:envelope[k] for k in ('version','kind','spec')})
  issuer.verify(base64.b64decode(envelope['signature'],validate=True),signed)
 except (InvalidSignature,binascii.Error,TypeError,ValueError):
  raise CohortDenied('DIRECT_APPROVAL_SIGNATURE') from None
 spec=validate_spec(envelope['spec']);source=site_source(config)
 if source is None or spec.get('source_id')!=source:raise CohortDenied('SITE_SOURCE_SCOPE')
 if spec['profile'] not in {'nifti-v1','npz-v1'} or not spec['not_before']<=time.time()<spec['expires_at']:
  raise CohortDenied('DIRECT_APPROVAL_SCOPE')
 if not hmac.compare_digest(spec['certificate_sha256'],config['direct_research_peer_sha256']):
  raise CohortDenied('DIRECT_APPROVAL_PEER')
 from .case_budget_policy import enroll_from_registered_spec
 root=Path(config['state']);cid=spec['cohort_id'];digest=hashlib.sha256(canonical(spec)).hexdigest()
 with (root/'direct-enrollment.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX)
  known=read_json(config['registry'],root_owned=root_owned)['cohorts'].get(cid)
  if known is not None and (known['status']!='APPROVED' or known.get('spec_sha256')!=digest or known.get('source_id')!=source
        or read_json(root/'specs'/(cid+'.json'),root_owned=root_owned)!=spec):
   raise CohortDenied('DIRECT_APPROVAL_CONFLICT')
  if spec['backend']=='legacy_http':
   from .source_contract import enroll
   enroll(config,spec,root_owned=root_owned)
  if known is None:
   register(config,spec)
  if config.get('case_budget_policies'):enroll_from_registered_spec(config,spec,root_owned=root_owned)
 return {'cohort_id':cid,'project_id':spec['project_id'],'source_id':source,'transport':'direct-v1',
         'cases':len(spec['cases']),'spec_sha256':digest,'expires_at':spec['expires_at']}

def main():
 p=argparse.ArgumentParser();p.add_argument('--config',default='/etc/research-cohort/config.json');sub=p.add_subparsers(dest='op',required=True)
 a=sub.add_parser('register');a.add_argument('--spec',required=True)
 a=sub.add_parser('install-approved');a.add_argument('--envelope',required=True)
 a=sub.add_parser('synthetic');a.add_argument('--project',default='commissioning');a.add_argument('--certificate-sha256',required=True);a.add_argument('--cases',type=int,default=1)
 for op in ['status','revoke']:
  a=sub.add_parser(op);a.add_argument('cohort_id')
 a=sub.add_parser('review');a.add_argument('cohort_id');a.add_argument('case_id');a.add_argument('--file',required=True)
 a=sub.add_parser('approve-wait');a.add_argument('cohort_id');a.add_argument('case_id')
 args=p.parse_args()
 if os.geteuid()!=0:p.error('Root console required')
 c=read_json(args.config,root_owned=True);root=Path(c['state'])
 if args.op=='register':cid=register(c,read_json(args.spec));print(json.dumps({'cohort_id':cid,'state':'REGISTERED_NOT_STARTED'}));return
 if args.op=='install-approved':
  import stat
  from cryptography.hazmat.primitives.serialization import load_pem_public_key
  from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
  with os.fdopen(os.open(c['direct_approval_public_key'],os.O_RDONLY|os.O_NOFOLLOW),'rb') as fp:
   info=os.fstat(fp.fileno())
   if not stat.S_ISREG(info.st_mode) or info.st_uid!=0 or info.st_mode&0o022 or not 1<=info.st_size<=8192:raise CohortDenied('DIRECT_ISSUER_KEY')
   issuer=load_pem_public_key(fp.read(8193))
  if not isinstance(issuer,Ed25519PublicKey):raise CohortDenied('DIRECT_ISSUER_KEY')
  print(json.dumps(install_approved(c,read_json(args.envelope),issuer)));return
 if args.op=='synthetic':
  if not 1<=args.cases<=2:p.error('Synthetic case count must be 1-2')
  now=int(time.time());s={'version':1,'cohort_id':secrets.token_hex(16),'project_id':args.project,'backend':'synthetic','profile':'nifti-v1','certificate_sha256':args.certificate_sha256,'not_before':now,'expires_at':now+86400,'max_source_bytes':32*1024**2,'max_published_bytes':32*1024**2,'max_download_bytes':64*1024**2,'max_case_bytes':8*1024**2,'min_free_bytes':24*1024**3,'cases':[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_'+str(i)} for i in range(args.cases)]};cid=register(c,s);print(json.dumps({'cohort_id':cid,'state':'SYNTHETIC_REGISTERED_NOT_STARTED'}));return
 cid=identifier(args.cohort_id);registry=read_json(c['registry'],root_owned=True)
 if cid not in registry['cohorts']:p.error('Unknown cohort')
 if args.op=='revoke':registry['cohorts'][cid]['status']='REVOKED';atomic(c['registry'],registry,0o640,c['export_gid']);print('REVOKED');return
 if args.op=='status':
  ledger=CohortLedger(root/'cohorts.sqlite');v=ledger.state(cid)
  # Console may see opaque case IDs and private review-manifest hashes, never raw patient identifiers.
  print(json.dumps(v,indent=2));return
 if args.op=='approve-wait' and args.case_id=='all':
  ledger=CohortLedger(root/'cohorts.sqlite');changed=0
  for row in ledger.state(cid)['cases']:
   if row['state']=='PENDING' or (row['state']=='HOLD' and row.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY'}):
    state=row.get('resume_state') if row.get('resume_state') in {'PENDING','ACQUIRING','VERIFYING'} else 'PENDING'
    row.update(state=state,reason='',resource_wait_approved=True);ledger.update(cid,row);changed+=1
  print(json.dumps({'cohort_id':cid,'wait_approved_cases':changed}));return
 case=identifier(args.case_id);s=read_json(root/'specs'/(cid+'.json'),root_owned=True)
 if case not in {x['case_id'] for x in s['cases']}:p.error('Case not in cohort')
 ledger=CohortLedger(root/'cohorts.sqlite')
 if args.op=='approve-wait':
  row=next(x for x in ledger.state(cid)['cases'] if x['case_id']==case)
  if row.get('reason') not in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'}:p.error('No matching resource decision')
  if row['reason']=='COHORT_BUDGET':p.error('Budget cannot be extended by approving wait')
  row.update(state=row.get('resume_state') if row.get('resume_state') in {'PENDING','ACQUIRING','VERIFYING'} else 'PENDING',reason='',resource_wait_approved=True);ledger.update(cid,row);print('WAIT_APPROVED');return
 review=read_json(args.file);folder=root/'reviews'/cid;folder.mkdir(mode=0o700,exist_ok=True)
 atomic(folder/(case+'.json'),review);print('REVIEW_INSTALLED_REQUEST_RESUME_SAME_COHORT')
if __name__=='__main__':main()
