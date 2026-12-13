"""Root-declared upstream trust, distinct from independently reviewed pixels.

This module never infers that pixels contain no PHI. It binds an administrator's
explicit upstream assertion to one approved cohort, source version and file set;
the existing publisher still validates and rebuilds each permitted file.
"""
import hashlib,os,re,stat,time
from pathlib import Path
from .cohorts import CohortDenied,read_json,canonical,identifier,FP,SOURCES,atomic

BASIS='USER_DECLARED_DEIDENTIFIED_UPSTREAM'
KIND='upstream-source-contract-v1'
PROVENANCE='UPSTREAM_ASSERTED_NOT_INDEPENDENTLY_VERIFIED'
FORMATS={'.nii','.nii.gz','.npz','.png','.xlsx'}
CONTRACT_FIELDS={'version','contract_id','basis','source_id','profile','project_id','not_before','expires_at','cohorts','formats'}
ERRORS={'SOURCE_CONTRACT_INVALID','SOURCE_CONTRACT_EXPIRED','SOURCE_CONTRACT_CHANGED','SOURCE_VERSION_IDENTITY','SOURCE_MANIFEST_IDENTITY','SOURCE_CONTRACT_FORMAT','SOURCE_CONTRACT_NO_IMAGE','FORMAT_RECOVERY_PARENT_UNAVAILABLE'}


def _protected_path(path,root_owned):
 p=Path(path)
 if not p.is_absolute():raise CohortDenied('SOURCE_CONTRACT_INVALID')
 if root_owned:
  for parent in [p.parent,*p.parent.parents]:
   s=parent.lstat()
   if not stat.S_ISDIR(s.st_mode) or s.st_uid!=0 or s.st_mode&0o022:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 return p


def _valid_contract(c):
 if type(c)!=dict or set(c)!=CONTRACT_FIELDS or type(c['version'])!=int or c['version']!=1 or c['basis']!=BASIS:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 identifier(c['contract_id'])
 if type(c['source_id'])!=str or c['source_id'] not in SOURCES or c['profile'] not in {'nifti-v1','npz-v1'}:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 if type(c['project_id'])!=str or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',c['project_id']):raise CohortDenied('SOURCE_CONTRACT_INVALID')
 if type(c['not_before'])!=int or type(c['expires_at'])!=int or not 0<=c['not_before']<c['expires_at'] or c['expires_at']-c['not_before']>366*86400:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 if type(c['cohorts'])!=list or not 1<=len(c['cohorts'])<=128:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 seen=set()
 for entry in c['cohorts']:
  if type(entry)!=dict or set(entry)!={'cohort_id','spec_sha256'}:raise CohortDenied('SOURCE_CONTRACT_INVALID')
  identifier(entry['cohort_id'])
  if entry['cohort_id'] in seen or type(entry['spec_sha256'])!=str or not FP.fullmatch(entry['spec_sha256']):raise CohortDenied('SOURCE_CONTRACT_INVALID')
  seen.add(entry['cohort_id'])
 if type(c['formats'])!=list or not c['formats'] or any(type(x)!=str or x not in FORMATS for x in c['formats']) or len(set(c['formats']))!=len(c['formats']):raise CohortDenied('SOURCE_CONTRACT_INVALID')
 return c


def enroll(config,spec,*,root_owned=True):
 """Bind an admitted cohort to the site's pre-authorized deidentification policy."""
 policy=read_json(_protected_path(config['direct_source_policy'],root_owned),root_owned=root_owned)
 now=int(time.time());source=spec['source_id'];project=spec['project_id'];profile=spec['profile']
 if (type(policy) is not dict or set(policy)!={'version','basis','projects','sources','profiles','not_before','expires_at','formats'}
     or policy['version']!=1 or policy['basis']!=BASIS or source not in policy['sources'] or project not in policy['projects']
     or profile not in policy['profiles'] or not policy['not_before']<=now<spec['expires_at']<=policy['expires_at']):
  raise CohortDenied('SOURCE_ADMISSION_SCOPE')
 path=_protected_path(config['source_contracts'],root_owned)
 value=read_json(path,root_owned=root_owned)
 if type(value) is not dict or set(value)!={'version','contracts'} or value['version']!=1 or type(value['contracts']) is not list:
  raise CohortDenied('SOURCE_CONTRACT_INVALID')
 contracts=value['contracts'];key=hashlib.sha256(f'direct-source:{source}:{project}:{profile}'.encode()).hexdigest()[:32]
 contract=next((c for c in contracts if _valid_contract(c)['contract_id']==key),None)
 if contract is None:
  if len(contracts)>=128:raise CohortDenied('SOURCE_CONTRACT_LIMIT')
  contract={'version':1,'contract_id':key,'basis':BASIS,'source_id':source,'project_id':project,'profile':profile,
            **{k:policy[k] for k in ['not_before','expires_at','formats']},'cohorts':[]}
  contracts.append(contract)
 if any(contract[k]!=policy[k] for k in ['not_before','expires_at','formats']):raise CohortDenied('SOURCE_CONTRACT_CHANGED')
 entry={'cohort_id':spec['cohort_id'],'spec_sha256':hashlib.sha256(canonical(spec)).hexdigest()}
 previous=[row for row in contract['cohorts'] if row['cohort_id']==entry['cohort_id']]
 if previous:
  if previous!=[entry]:raise CohortDenied('SOURCE_CONTRACT_CHANGED')
  return
 contract['cohorts'].append(entry);_valid_contract(contract)
 atomic(path,value)


def select(worker,s,source_id=None):
 """Only the worker's root config can opt in; no client body supplies policy."""
 path=worker.c.get('source_contracts')
 if path is None:return None
 if type(path)!=str:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 try:
  p=_protected_path(path,worker.root_owned);v=read_json(p,1024*1024,root_owned=worker.root_owned)
  if type(v)!=dict or set(v)!={'version','contracts'} or type(v['version'])!=int or v['version']!=1 or type(v['contracts'])!=list or len(v['contracts'])>128:raise CohortDenied('SOURCE_CONTRACT_INVALID')
  matches=[];ids=set()
  for c in v['contracts']:
   _valid_contract(c)
   if c['contract_id'] in ids:raise CohortDenied('SOURCE_CONTRACT_INVALID')
   ids.add(c['contract_id'])
   if (s['backend']=='legacy_http' and c['project_id']==s['project_id'] and c['source_id']==(source_id or s.get('source_id','dicom193')) and c['profile']==s['profile']
       and {'cohort_id':s['cohort_id'],'spec_sha256':hashlib.sha256(canonical(s)).hexdigest()} in c['cohorts']):matches.append(c)
  if len(matches)>1:raise CohortDenied('SOURCE_CONTRACT_INVALID')
  if not matches:return None
  c=matches[0]
  if not c['not_before']<=time.time()<c['expires_at']:raise CohortDenied('SOURCE_CONTRACT_EXPIRED')
  return c
 except CohortDenied as e:
  if str(e) in ERRORS:raise
  raise CohortDenied('SOURCE_CONTRACT_INVALID') from None
 except (OSError,ValueError,TypeError,KeyError):raise CohortDenied('SOURCE_CONTRACT_INVALID') from None


def contract_digest(c,s):
 # Appending a different approved cohort must not interrupt an in-flight case.
 scoped=dict(c,cohorts=[x for x in c['cohorts'] if x['cohort_id']==s['cohort_id']])
 return hashlib.sha256(canonical(scoped)).hexdigest()


def format_recovery_parent(worker,s,row):
 """Resolve a signed link to a terminal format hold on this exact source."""
 from .case_outcomes import parked_format_rejection
 cid=s['format_recovery'][row['case_id']]
 try:
  spec=worker.spec(cid,cleanup=True)
  requested_case=next(c for c in s['cases'] if c['case_id']==row['case_id'])
  if (spec.get('source_id','dicom193')!=s['source_id'] or spec['profile']!=s['profile']
      or spec['project_id'] not in {'MR_YOLO','breast_cancer'} or 'format_recovery' in spec
      or spec['certificate_sha256']!=s['certificate_sha256'] or s['expires_at']>spec['expires_at']
      or requested_case not in spec['cases']):
   raise CohortDenied('FORMAT_RECOVERY_PARENT_UNAVAILABLE')
  history=worker.ledger.state(cid)
  original=next(r for r in history['cases'] if r['case_id']==row['case_id'])
  if not parked_format_rejection(original) or not original.get('source_task_id'):
   raise CohortDenied('FORMAT_RECOVERY_PARENT_UNAVAILABLE')
  path=worker.root/'work'/cid/row['case_id']
  _protected_path(path,worker.root_owned)
  return path,original
 except (OSError,ValueError,KeyError,TypeError,StopIteration):
  raise CohortDenied('FORMAT_RECOVERY_PARENT_UNAVAILABLE') from None


class Authorization:
 """Trusted in-process capability, never accepted as a JSON review claim."""
 def __init__(self,worker,s,row,path,contract):
  self.worker=worker;self.s=s;self.row=dict(row);self.path=Path(path)
  self.source_id=contract['source_id']
  self.contract_sha256=contract_digest(contract,s)
  self.contract_id=contract['contract_id'];self.evidence=None
  self.input_path=path
  self.format_recovery='format_recovery' in s
  if self.format_recovery:
   self.input_path,original=format_recovery_parent(worker,s,row)
   if any(row.get(key)!=original[key] for key in ('source_task_id','source_manifest_sha256')):
    raise CohortDenied('FORMAT_RECOVERY_PARENT_UNAVAILABLE')

 def assert_current(self):
  c=select(self.worker,self.s,self.source_id)
  if c is None or contract_digest(c,self.s)!=self.contract_sha256:raise CohortDenied('SOURCE_CONTRACT_CHANGED')
  return c

 def prepare(self,source,project):
  from .publish import regular,digest
  from . import ct_capture_bridge
  from .cohort_source import MR_AUXILIARY_ROLES,MR_IMAGE_SUFFIXES
  c=self.assert_current()
  if Path(source).resolve()!=(self.input_path/'source').resolve() or project!=self.s['project_id']:raise CohortDenied('SOURCE_CONTRACT_CHANGED')
  try:
   listing=read_json(self.input_path/'source-manifest.json',root_owned=self.worker.root_owned)
   if type(listing)!=list or not 1<=len(listing)<=1000 or hashlib.sha256(canonical(listing)).hexdigest()!=self.row.get('source_manifest_sha256'):raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
   version=read_json(self.input_path/'source.version.json',4096,root_owned=self.worker.root_owned)
   if (type(version)!=dict or set(version)!={'task_id','etag','bytes'} or version['task_id']!=self.row.get('source_task_id')
       or type(version['task_id'])!=str or not re.fullmatch(r'[0-9a-f-]{32,36}',version['task_id'])
       or type(version['etag'])!=str or not version['etag'] or version['etag'].startswith('W/') or len(version['etag'])>256
       or type(version['bytes'])!=int or not 0<version['bytes']<=self.s['max_case_bytes']):raise CohortDenied('SOURCE_VERSION_IDENTITY')
   files=[];paths=set();images=0;total=0
   case=next(x for x in self.s['cases'] if x['case_id']==self.row['case_id'])
   capture_site=None
   if self.row.get('ct_capture_requested') and any(isinstance(f,dict) and ('ct_capture' in f or 'ct_preview' in f) for f in listing):
    capture_site=ct_capture_bridge.worker_site(self.worker.c,self.s,self.row)
    if capture_site is not None:
     capture_scope,settings=capture_site
     capture_key,_=ct_capture_bridge._public_key(settings['evidence_public_key'])
   for f in listing:
    if (type(f)!=dict or not {'path','sha256'}<=set(f)<={'path','sha256','ct_capture','ct_preview','mr_auxiliary'} or type(f['path'])!=str
        or f['path'] in paths or type(f['sha256'])!=str or not FP.fullmatch(f['sha256'])):raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
    paths.add(f['path']);suffix=next((x for x in sorted(FORMATS,key=len,reverse=True) if f['path'].endswith(x)),None)
    if suffix not in c['formats']:raise CohortDenied('SOURCE_CONTRACT_FORMAT')
    src=regular(f['path'],self.input_path/'source')
    if digest(src)!=f['sha256']:raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
    total+=src.stat().st_size;images+=suffix!='.xlsx'
    entry={'path':f['path'],'sha256':f['sha256'],'case_ref':case['accession']}
    if 'ct_capture' in f:
     if not capture_site or suffix not in ct_capture_bridge.NIFTI_SUFFIXES:raise CohortDenied('CT_CAPTURE_SCOPE')
     entry['ct_capture']=ct_capture_bridge.verify_receipt(f['ct_capture'],capture_scope,f['sha256'],capture_key)
    if 'ct_preview' in f:
     if not capture_site or suffix!='.png':raise CohortDenied('CT_CAPTURE_SCOPE')
     entry['ct_preview']=ct_capture_bridge.verify_preview(f['ct_preview'],capture_scope,f['sha256'],capture_key)
    if 'mr_auxiliary' in f:
     auxiliary=f['mr_auxiliary']
     if (self.s['profile']!='nifti-v1' or suffix not in MR_IMAGE_SUFFIXES or 'ct_capture' in f
         or type(auxiliary) is not dict or set(auxiliary)!={'role','series_metadata_sha256'}
         or auxiliary['role'] not in MR_AUXILIARY_ROLES
         or type(auxiliary['series_metadata_sha256']) is not str
         or not FP.fullmatch(auxiliary['series_metadata_sha256'])):
      raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
     entry['mr_auxiliary']=auxiliary
    files.append(entry)
   if total>self.s['max_case_bytes']:raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
   if not images:raise CohortDenied('SOURCE_CONTRACT_NO_IMAGE')
  except CohortDenied:raise
  except (OSError,ValueError,KeyError,StopIteration,TypeError):raise CohortDenied('SOURCE_MANIFEST_IDENTITY') from None
  evidence={'kind':KIND,'basis':BASIS,'provenance':PROVENANCE,'contract_id':self.contract_id,'contract_sha256':self.contract_sha256,
   'source_id':self.source_id,'project_id':project,'profile':self.s['profile'],'cohort_id':self.s['cohort_id'],
   'case_id':self.row['case_id'],'cohort_spec_sha256':hashlib.sha256(canonical(self.s)).hexdigest(),
   'source_manifest_sha256':self.row['source_manifest_sha256'],
   'source_version_sha256':hashlib.sha256(canonical({'source_id':self.source_id,**version})).hexdigest(),
   'file_count':len(files),'pixel_review':'NOT_PERFORMED','independent_privacy_verification':False,
   'validation':'PENDING_FORMAT_REBUILD','created_at':int(time.time())}
  if self.format_recovery:
   evidence['format_recovery']={'original_cohort_id':self.s['format_recovery'][self.row['case_id']],
                                'disposition':'QC_ONLY','requires_project_review':True}
  self.evidence=evidence
  atomic(self.path/'source-contract-evidence.json',evidence)
  return files,evidence

 def completed(self,manifest):
  if self.evidence is None:raise CohortDenied('SOURCE_MANIFEST_IDENTITY')
  final=dict(self.evidence,validation=manifest['authorization']['validation'],export_id=manifest['export_id'],completed_at=int(time.time()))
  if manifest.get('excluded_auxiliaries'):
   final['excluded_auxiliaries']=manifest['excluded_auxiliaries']
  if 'excluded_files' in manifest:
   final['excluded_files']=manifest['excluded_files']
  if manifest['authorization'].get('partial_publication'):
   final['partial_publication']=manifest['authorization']['partial_publication']
  atomic(self.path/'source-contract-evidence.json',final)


def authorization(worker,s,row,path):
 source=row.get('acquisition_source_id',s.get('source_id','dicom193'))
 c=select(worker,s,source)
 if 'format_recovery' in s and c is None:raise CohortDenied('SOURCE_CONTRACT_INVALID')
 if source!=s.get('source_id','dicom193') and (c is None or worker.c.get('site_source_id') is not None):raise CohortDenied('SOURCE_CONTRACT_INVALID')
 return Authorization(worker,s,row,path,c) if c is not None else None


def resume_review_holds(worker,s):
 """Worker-lock-only recovery of known local verification, never acquisition."""
 try:
  if select(worker,s) is None:return 0
 except CohortDenied as e:
  for row in worker.ledger.state(s['cohort_id'])['cases']:
   if row['state']=='HOLD' and row.get('reason')=='REVIEW_REQUIRED':
    row['contract_error']=str(e) if str(e) in ERRORS else 'SOURCE_CONTRACT_INVALID';worker.ledger.update(s['cohort_id'],row)
  return 0
 changed=0
 for row in worker.ledger.state(s['cohort_id'])['cases']:
  if row.get('quarantined_by_operator') is True:continue
  if row['state']!='HOLD' or row.get('reason')!='REVIEW_REQUIRED' or row.get('resume_state')!='VERIFYING':continue
  path=worker.root/'work'/s['cohort_id']/row['case_id']
  try:
   proof=authorization(worker,s,row,path)
   proof.prepare(path/'source',s['project_id'])
  except CohortDenied as e:
   row['contract_error']=str(e) if str(e) in ERRORS else 'SOURCE_MANIFEST_IDENTITY';worker.ledger.update(s['cohort_id'],row);continue
  row.update(state='VERIFYING',reason='',source_contract_id=proof.contract_id);row.pop('contract_error',None)
  atomic(path/'source-contract-resume.json',{'cohort_id':s['cohort_id'],'case_id':row['case_id'],'contract_id':proof.contract_id,'contract_sha256':proof.contract_sha256,'source_manifest_sha256':row['source_manifest_sha256'],'state':'RESUMED_EXISTING_LOCAL_VERIFICATION','created_at':int(time.time())})
  worker.ledger.update(s['cohort_id'],row);changed+=1
 return changed
