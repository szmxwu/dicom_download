"""Root-only case-set accounting policy; immutable registered specs stay intact.

This is a cumulative finite allowance, not disk capacity. It cannot add cases,
change a source, reset charges, extend authorization, or create/replay a grant.
"""
import fcntl,hashlib,json,os,re,stat,time
from pathlib import Path
from .cohorts import CohortDenied,FP,SOURCES,atomic,canonical,identifier,read_json,validate_spec

BASIS='APPROVED_CASE_SET_V1'
FIELDS={'cohort_id','spec_sha256','project_id','source_id','profile','case_count','max_case_bytes','not_before','expires_at','basis'}
LIMIT_FIELDS={'max_source_bytes','max_published_bytes','max_download_bytes'}
ERRORS={'CASE_BUDGET_POLICY_INVALID','CASE_BUDGET_POLICY_SCOPE','CASE_BUDGET_POLICY_EXPIRED'}
MIB=1024**2


def _path(config,root_owned):
 value=config.get('case_budget_policies')
 if value is None:return None
 if type(value)!=str or not Path(value).is_absolute():raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 p=Path(value)
 for parent in [p.parent,*p.parent.parents]:
  st=parent.lstat()
  if not stat.S_ISDIR(st.st_mode) or (root_owned and (st.st_uid!=0 or st.st_mode&0o022)):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 return p


def _strict(raw):
 def pairs(items):
  result={}
  for k,v in items:
   if k in result:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
   result[k]=v
  return result
 def bad(_):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 return json.loads(raw,object_pairs_hook=pairs,parse_constant=bad)


def _validate(value):
 if type(value)!=dict or set(value)!={'version','policies'} or type(value['version'])!=int or value['version']!=1 or type(value['policies'])!=list or len(value['policies'])>128:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 seen=set()
 for p in value['policies']:
  if type(p)!=dict or set(p)!=FIELDS or p['basis']!=BASIS:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
  identifier(p['cohort_id'])
  if p['cohort_id'] in seen or type(p['spec_sha256'])!=str or not FP.fullmatch(p['spec_sha256']):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
  seen.add(p['cohort_id'])
  if type(p['project_id'])!=str or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',p['project_id']) or type(p['source_id'])!=str or p['source_id'] not in SOURCES or type(p['profile'])!=str or p['profile'] not in {'nifti-v1','npz-v1'}:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
  if any(type(p[k])!=int for k in ['case_count','max_case_bytes','not_before','expires_at']):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
  if not 1<=p['case_count']<=1000 or not 1<=p['max_case_bytes']<=8*1024**3 or not 0<=p['not_before']<p['expires_at'] or p['expires_at']-p['not_before']>14*86400:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 return value


def _read(path,root_owned):
 fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
 with os.fdopen(fd,'rb') as f:
  st=os.fstat(f.fileno())
  if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or st.st_size>128*1024 or st.st_mode&0o022 or (root_owned and st.st_uid!=0):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
  raw=f.read(128*1024+1)
  if len(raw)>128*1024:raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
 return _validate(_strict(raw))


def _entry(s):
 validate_spec(s)
 p={k:s[k] for k in ['cohort_id','project_id','profile','max_case_bytes','not_before','expires_at']}
 p.update(spec_sha256=hashlib.sha256(canonical(s)).hexdigest(),source_id=s.get('source_id','dicom193'),case_count=len(s['cases']),basis=BASIS)
 _validate({'version':1,'policies':[p]})
 return p


def _select(config,s,root_owned):
 p=_path(config,root_owned)
 if p is None:return None
 value=_read(p,root_owned)
 matches=[x for x in value['policies'] if x['cohort_id']==s['cohort_id']]
 if not matches:return None
 match=matches[0]
 if match!=_entry(s):raise CohortDenied('CASE_BUDGET_POLICY_SCOPE')
 if not match['not_before']<=time.time()<match['expires_at']:raise CohortDenied('CASE_BUDGET_POLICY_EXPIRED')
 return match


def _selected(config,s,root_owned):
 try:return _select(config,s,root_owned)
 except CohortDenied as error:
  if str(error) in ERRORS:raise
  raise CohortDenied('CASE_BUDGET_POLICY_INVALID') from None
 except (OSError,ValueError,TypeError,KeyError,RecursionError):raise CohortDenied('CASE_BUDGET_POLICY_INVALID') from None


def _derive(p):
 n=p['case_count'];b=p['max_case_bytes']
 return {'max_source_bytes':8*n*(b+4*MIB),'max_published_bytes':n*b,'max_download_bytes':n*(3*b+3*4*MIB+MIB)}


def effective_limits(config,s,root_owned=True):
 p=_selected(config,s,root_owned)
 return _derive(p) if p is not None else {k:s[k] for k in LIMIT_FIELDS}


def describe(config,s,root_owned=True):
 try:p=_selected(config,s,root_owned)
 except CohortDenied as error:return {'state':'REJECTED','basis':BASIS,'reason':str(error)}
 return {'state':'ACTIVE' if p is not None else 'LEGACY','basis':BASIS if p is not None else 'SPEC_LIMITS_V1','reason':'',
         'case_count':len(s['cases']),'max_case_bytes':s['max_case_bytes'],'policy_sha256':hashlib.sha256(canonical(p)).hexdigest() if p is not None else None,
         'effective_limits':_derive(p) if p is not None else {k:s[k] for k in LIMIT_FIELDS}}


def enroll_from_registered_spec(config,spec,root_owned=True):
 """Root registration hook; caller cannot supply a path, limits, or new scope.

 A configured policy path enables this hook. The spec must already exist in the
 root registry and spec store. Existing identical policy is idempotent; changed
 policy is rejected. No spec, registry, ledger, grant, or source task is written.
 """
 if os.geteuid()!=0:raise CohortDenied('ROOT_CASE_BUDGET_ENROLLMENT_REQUIRED')
 try:
  validate_spec(spec)
  path=_path(config,root_owned)
  if path is None:return {'state':'LEGACY','basis':'SPEC_LIMITS_V1'}
  entry=_entry(spec)
  if not entry['not_before']<=time.time()<entry['expires_at']:raise CohortDenied('CASE_BUDGET_POLICY_EXPIRED')
  registry=read_json(config['registry'],root_owned=root_owned)['cohorts'][spec['cohort_id']]
  registered=read_json(Path(config['state'])/'specs'/(spec['cohort_id']+'.json'),root_owned=root_owned)
  if canonical(registered)!=canonical(spec) or registry.get('status')!='APPROVED' or any(registry.get(k)!=entry[k] for k in ['spec_sha256','project_id','not_before','expires_at']) or registry.get('source_id','dicom193')!=entry['source_id'] or registry.get('certificate_sha256')!=spec['certificate_sha256']:raise CohortDenied('CASE_BUDGET_POLICY_SCOPE')
  lock=os.open(path.with_name('.'+path.name+'.lock'),os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW|os.O_NONBLOCK,0o600)
  try:
   st=os.fstat(lock)
   if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or st.st_mode&0o077 or (root_owned and st.st_uid!=0):raise CohortDenied('CASE_BUDGET_POLICY_INVALID')
   fcntl.flock(lock,fcntl.LOCK_EX)
   value=_read(path,root_owned) if os.path.lexists(path) else {'version':1,'policies':[]}
   old=next((x for x in value['policies'] if x['cohort_id']==spec['cohort_id']),None)
   if old is not None:
    if old!=entry:raise CohortDenied('CASE_BUDGET_POLICY_SCOPE')
   else:
    value['policies'].append(entry);_validate(value);atomic(path,value,0o600)
  finally:os.close(lock)
  return {'state':'ACTIVE','basis':BASIS,'case_count':entry['case_count'],'policy_sha256':hashlib.sha256(canonical(entry)).hexdigest(),'effective_limits':_derive(entry)}
 except CohortDenied:raise
 except (OSError,ValueError,TypeError,KeyError):raise CohortDenied('CASE_BUDGET_POLICY_INVALID') from None
