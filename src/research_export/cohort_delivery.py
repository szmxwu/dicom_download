"""Fixed-scope delivery receipts and bounded, root-enabled research scratch reclamation."""
import hashlib,json,os,secrets,stat,time
from pathlib import Path
from .case_outcomes import closed_failure,parked_format_rejection
from .cohorts import CohortDenied,atomic,canonical,read_json,identifier

MAX_FORMAT_EVIDENCE_BYTES=256*1024**3
DIRECT_FORMAT_EVIDENCE_LIMITS={'dicom136':MAX_FORMAT_EVIDENCE_BYTES,
                              'dicoma800':MAX_FORMAT_EVIDENCE_BYTES,'dicom193':128*1024**3}

def policy(worker,s):
 p=worker.c.get('rolling_cache')
 if p is None:return None
 if (type(p)!=dict or set(p)!={'version','cohorts','max_bytes','max_pending_cases'} or p['version']!=1
     or type(p['cohorts'])!=list or len(p['cohorts'])>128
     or type(p['max_bytes'])!=int or not 1<=p['max_bytes']<=128*1024**3
     or type(p['max_pending_cases'])!=int or not 1<=p['max_pending_cases']<=8):raise CohortDenied('CACHE_POLICY')
 for cid in p['cohorts']:identifier(cid)
 if worker.c.get('site_source_id') is not None:
  from .direct_site import site_source
  site=site_source(worker.c)
  if p['cohorts']:raise CohortDenied('DIRECT_CACHE_REGISTRY')
  registry=read_json(worker.c['registry'],root_owned=worker.root_owned)['cohorts']
  if len(registry)>128:raise CohortDenied('DIRECT_CACHE_REGISTRY')
  p={**p,'cohorts':[identifier(cid) for cid,g in registry.items() if g.get('source_id')==site]}
 return p if s['cohort_id'] in p['cohorts'] else None

def directory(root,parts=()):
 fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 try:
  for name in parts:
   new=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd);os.close(fd);fd=new
  return fd
 except BaseException:os.close(fd);raise

def tree_bytes(fd):
 total=0
 for n in os.listdir(fd):
  s=os.stat(n,dir_fd=fd,follow_symlinks=False)
  if stat.S_ISDIR(s.st_mode):
   d=os.open(n,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
   try:total+=tree_bytes(d)
   finally:os.close(d)
  elif stat.S_ISREG(s.st_mode):total+=s.st_size
  else:raise CohortDenied('CACHE_PATH')
 return total

def _usage(worker):
 total=0
 for root,parts in [(worker.root,['work']),(Path(worker.c['exports']),['published']),(Path(worker.c['exports']),['staging']),(Path(worker.c['exports']),['quarantine'])]:
  try:fd=directory(root,parts)
  except FileNotFoundError:continue
  try:total+=tree_bytes(fd)
  finally:os.close(fd)
 return total

def usage(worker):
 # A bounded processing phase may atomically rename a publication while the
 # observer counts it. Retry a disappearing entry; never invent zero usage.
 for _ in range(3):
  try:return _usage(worker)
  except FileNotFoundError:continue
 raise CohortDenied('CACHE_BACKPRESSURE')

def cache_usage(worker):
 """Keep closed, manifest-bound format evidence outside the working quota."""
 default=DIRECT_FORMAT_EVIDENCE_LIMITS.get(worker.c.get('site_source_id'),0)
 allowance=worker.c.get('closed_format_evidence_limit_bytes',default)
 if type(allowance) is not int or not 0<=allowance<=MAX_FORMAT_EVIDENCE_BYTES:raise CohortDenied('CACHE_POLICY')
 retained=cases=0
 if allowance:
  with worker.ledger.db() as db:
   rows=db.execute("SELECT cohort,body FROM cases WHERE state='HOLD'").fetchall()
  for cid,body in rows:
   row=json.loads(body)
   if not parked_format_rejection(row) or row.get('cache_reclaimed'):continue
   try:
    case=identifier(row['case_id']);parts=('work',identifier(cid),case)
    directory_fd=directory(worker.root,parts)
    try:
     source_manifest=read_json(worker.root.joinpath(*parts,'source-manifest.json'),root_owned=worker.root_owned)
     if (type(source_manifest) is not list or not source_manifest or
         hashlib.sha256(canonical(source_manifest)).hexdigest()!=row['source_manifest_sha256']):continue
     retained+=tree_bytes(directory_fd);cases+=1
    finally:os.close(directory_fd)
   except (OSError,ValueError,KeyError):continue
 used=usage(worker)
 credit=min(used,retained,allowance)
 return {'used_bytes':used,'working_bytes':used-credit,'retained_format_bytes':retained,
         'retained_format_cases':cases,'retained_format_credit_bytes':credit,
         'retained_format_allowance_bytes':allowance}

def hold_releases_slot(row, *, pooled=False):
 return row['state']=='HOLD' and (
  row.get('source_terminal_failed_no_payload') is True
  or row.get('quarantined_by_operator') is True
  or closed_failure(row)
  or pooled and row.get('reason') in {'SOURCE_FORMAT_VALIDATION_REJECTED','SOURCE_RETRY_EXHAUSTED'})


def hold_occupies_window(worker,s,row,*,pooled=False):
 from .batch_pipeline import queue_only_input
 return (row['state']=='HOLD' and not row.get('cache_reclaimed') and not hold_releases_slot(row,pooled=pooled)
         and bool(row.get('source_task_id') or row.get('source_manifest_sha256'))
         and (s is None or not queue_only_input(worker,s,row)))


def pending(worker,p,cid=None,*,spec=None,exclude_remote_input=False):
 from . import batch_pipeline, source_pool
 pooled=(spec is not None and batch_pipeline.policy(worker.c) is not None and len(source_pool.routes(worker,spec))>1)
 count=0
 with worker.ledger.db() as db:
  for cohort_id,body in db.execute('SELECT cohort,body FROM cases'):
   if cohort_id not in p['cohorts'] or (cid is not None and cohort_id!=cid):continue
   row=json.loads(body)
   if row.get('cache_reclaimed'):continue
   state=row['state']
   if state=='HOLD':
    scoped=spec if spec is not None and spec['cohort_id']==cohort_id else None
    count+=hold_occupies_window(worker,scoped,row,pooled=pooled and scoped is not None)
   elif state in {'SUBMITTING','ACQUIRING','VERIFYING','PUBLISHING','PUBLISHED'}:
    if (exclude_remote_input and spec is not None and spec['cohort_id']==cohort_id
        and batch_pipeline.queue_only_input(worker,spec,row)):continue
    count+=1
 return count

def admission(worker,s):
 from .batch_pipeline import cache_admission
 cache_admission(worker,s)
 p=policy(worker,s)
 if p and (pending(worker,p,s['cohort_id'],spec=s)>=p['max_pending_cases'] or cache_usage(worker)['working_bytes']+3*s['max_case_bytes']+2*1024**2>p['max_bytes']):raise CohortDenied('CACHE_BACKPRESSURE')

def charge_check(worker,s,n):
 p=policy(worker,s)
 if p and cache_usage(worker)['working_bytes']+n>p['max_bytes']:raise CohortDenied('CACHE_BACKPRESSURE')

def safe_unlink(fd,name,uid):
 try:s=os.stat(name,dir_fd=fd,follow_symlinks=False)
 except FileNotFoundError:return
 if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_uid!=uid:raise CohortDenied('CACHE_PATH')
 os.unlink(name,dir_fd=fd);os.fsync(fd)

def validate_tree(fd,name,uid):
 try:d=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
 except FileNotFoundError:return
 try:
  if os.fstat(d).st_uid!=uid:raise CohortDenied('CACHE_PATH')
  for n in os.listdir(d):
   info=os.stat(n,dir_fd=d,follow_symlinks=False)
   if stat.S_ISDIR(info.st_mode):validate_tree(d,n,uid)
   elif not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=uid:raise CohortDenied('CACHE_PATH')
 finally:os.close(d)

def purge(fd,name,uid):
 try:d=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
 except FileNotFoundError:return
 try:
  if os.fstat(d).st_uid!=uid:raise CohortDenied('CACHE_PATH')
  # Published trees are read-only; retire their grant before changing their owner permissions.
  os.fchmod(d,0o700)
  for n in os.listdir(d):
   s=os.stat(n,dir_fd=d,follow_symlinks=False)
   if stat.S_ISDIR(s.st_mode):purge(d,n,uid)
   else:safe_unlink(d,n,uid)
 finally:os.close(d)
 os.rmdir(name,dir_fd=fd);os.fsync(fd)

def archive_manifest(case,raw):
 path=case/'published-manifest.json'
 if path.exists():
  if path.read_bytes()!=raw:raise CohortDenied('CACHE_MANIFEST')
  return
 tmp=case/('published-manifest.'+secrets.token_hex(8)+'.new');fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
 with os.fdopen(fd,'wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
 os.replace(tmp,path);d=directory(case)
 try:os.fsync(d)
 finally:os.close(d)

def reclaim(worker,s,row):
 if not policy(worker,s) or row.get('cache_reclaimed') or row['state']!='PUBLISHED' or not row.get('delivery_ack'):return False
 cid=identifier(s['cohort_id']);caseid=identifier(row['case_id']);eid=identifier(row['export_id']);gid=identifier(row['grant_id'])
 # Row identity and manifest are bound by the persistent authenticated delivery command.
 receipt=row['delivery_ack']
 if any(receipt.get(k)!=row[k] for k in ['export_id','grant_id','manifest_sha256']):raise CohortDenied('DELIVERY_SCOPE')
 case=worker.root/'work'/cid/caseid;casefd=directory(worker.root,['work',cid,caseid]);pubfd=directory(worker.c['exports'],['published']);uid=0 if worker.root_owned else os.getuid()
 try:
  grantpath=Path(worker.c['grant_directory'])/(gid+'.json');grant=read_json(grantpath,root_owned=worker.root_owned)
  if (grant.get('parent_cohort')!=cid or grant.get('export_id')!=eid or grant.get('manifest_sha256')!=row['manifest_sha256']
      or grant.get('certificate_sha256')!=s['certificate_sha256'] or grant.get('status') not in {'APPROVED','DELIVERED'}):raise CohortDenied('DELIVERY_SCOPE')
  try:
   ef=os.open(eid,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=pubfd)
   try:
    mf=os.open('manifest.json',os.O_RDONLY|os.O_NOFOLLOW,dir_fd=ef)
    with os.fdopen(mf,'rb') as f:
     st=os.fstat(f.fileno())
     if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or st.st_size>2*1024**2:raise CohortDenied('CACHE_MANIFEST')
     raw=f.read(2*1024**2+1)
   finally:os.close(ef)
  except FileNotFoundError:raw=(case/'published-manifest.json').read_bytes()
  if hashlib.sha256(raw).hexdigest()!=row['manifest_sha256']:raise CohortDenied('CACHE_MANIFEST')
  m=json.loads(raw)
  if m.get('export_id')!=eid or m.get('project_id')!=s['project_id']:raise CohortDenied('CACHE_MANIFEST')
  validate_tree(pubfd,eid,uid);validate_tree(casefd,'source',uid)
  for name in ['source.zip','source.partial']:
   try:info=os.stat(name,dir_fd=casefd,follow_symlinks=False)
   except FileNotFoundError:continue
   if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=uid:raise CohortDenied('CACHE_PATH')
  archive_manifest(case,raw)
  audit={'cohort_id':cid,'case_id':caseid,'export_id':eid,'grant_id':gid,'manifest_sha256':row['manifest_sha256'],'delivery_ack':receipt,'state':'RECLAIMING','started_at':int(time.time())}
  atomic(case/'reclaim-audit.json',audit)
  grant['status']='DELIVERED';atomic(grantpath,grant,0o640,worker.c.get('export_gid'))
  purge(pubfd,eid,uid)
  purge(casefd,'source',uid)
  for name in ['source.zip','source.partial']:safe_unlink(casefd,name,uid)
  row['cache_reclaimed']=True;row['reclaimed_at']=int(time.time());row.pop('cleanup_error',None)
  audit.update(state='RECLAIMED',completed_at=row['reclaimed_at']);atomic(case/'reclaim-audit.json',audit);worker.ledger.update(cid,row)
  return True
 finally:os.close(casefd);os.close(pubfd)
