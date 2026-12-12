"""Root-only bounded pipeline policy; source identifiers never cross the research API."""
import re
import time
from .cohorts import CohortDenied
from . import source_pool

FIELDS={'version','per_source_inflight','steps_per_cohort','steps_per_tick','tick_seconds','rate_bytes_s'}

def policy(config):
 p=config.get('batch_pipeline')
 if p is None:return None
 if type(p)!=dict or not FIELDS<=set(p)<=FIELDS|{'processing_workers','nifti_compresslevel','remote_prefetch_extra'} or any(type(p[k])!=int for k in p):raise CohortDenied('BATCH_POLICY')
 if p['version']!=1 or not 1<=p['per_source_inflight']<=3 or not 1<=p['steps_per_cohort']<=12 or not p['steps_per_cohort']<=p['steps_per_tick']<=32 or not 1<=p['tick_seconds']<=3 or not 1024**2<=p['rate_bytes_s']<=50*1024**2:raise CohortDenied('BATCH_POLICY')
 if not 1<=p.get('processing_workers',1)<=3 or not 1<=p.get('nifti_compresslevel',9)<=9:raise CohortDenied('BATCH_POLICY')
 if not 0<=p.get('remote_prefetch_extra',0)<=p['per_source_inflight']:raise CohortDenied('BATCH_POLICY')
 return p

def owned_by_source(worker):
 from .cohorts import read_json, SOURCES
 registry=read_json(worker.c['registry'],root_owned=worker.root_owned)['cohorts']
 result={sid:set() for sid in SOURCES}
 with worker.ledger.db() as db:
  for cid,task,assigned in db.execute("SELECT cohort,json_extract(body,'$.source_task_id'),json_extract(body,'$.acquisition_source_id') FROM cases WHERE json_extract(body,'$.source_task_id') IS NOT NULL"):
   if cid not in registry:continue
   sid=assigned or registry[cid].get('source_id','dicom193')
   if sid not in result or not isinstance(task,str) or not re.fullmatch('[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
   result[sid].add(task)
 return result

def owned_tasks(worker,source_id):
 return owned_by_source(worker)[source_id]

def source_admission(worker,s,row=None):
 row=row or {}
 p=policy(worker.c);source=source_pool.client(worker,s,row)
 if not p or not hasattr(source,'available'):
  if source.busy():raise CohortDenied('CLINICAL_QUEUE_BUSY')
  return
 value=source.available(owned_tasks(worker,source_pool.physical(s,row)),p['per_source_inflight'])
 if value['foreign']:raise CohortDenied('CLINICAL_QUEUE_BUSY')
 if not value['slots']:raise CohortDenied('SOURCE_BATCH_BACKPRESSURE')

def queue_only_input(worker,s,row,covered=0):
 """Known remote work has no private input until a local reservation is claimed."""
 from . import cohort_delivery as d
 import os
 active=row['state']=='ACQUIRING'
 parked=(row['state']=='HOLD' and row.get('resume_state')=='ACQUIRING'
         and row.get('reason') in {'SOURCE_OR_REVIEW_REJECTED','CAPACITY'})
 if (s['backend']!='legacy_http' or not policy(worker.c) or not d.policy(worker,s)
     or not (active or parked) or row.get('source_queue_only') is not True
     or any(row.get(k) for k in ('source_input_version','source_input_expanded_bytes','source_manifest_sha256','export_id','grant_id','delivery_ack'))
     or not row.get('source_task_id') or covered>2*1024**2):return False
 path=worker.root/'work'/s['cohort_id']/row['case_id']
 return not any(os.path.lexists(path/name) for name in
                ['source','source.zip','source.partial','source.version.json','source-manifest.json','published-manifest.json'])

def queue_admission(worker,s):
 """Bound upstream look-ahead separately from private ZIP/extraction space.

 A bounded remote surplus can overlap local processing. Source queue limits
 still apply and private input must claim both an original local slot and
 the full byte reservation before streaming or extraction.
 """
 from . import cohort_delivery as d
 p=d.policy(worker,s)
 pipeline=policy(worker.c)
 if s['backend']!='legacy_http' or not pipeline or not p:return False
 if d.cache_usage(worker)['working_bytes']+2*1024**2>p['max_bytes']:
  raise CohortDenied('CACHE_BACKPRESSURE')
 extra=pipeline.get('remote_prefetch_extra',0)
 if extra and len(source_pool.routes(worker,s))>1:
  # The selector bounds remote results per physical source. Local imports
  # still claim their own slots and byte reservations in claim_source_input.
  return True
 cid=s['cohort_id'];limit=p['max_pending_cases']
 if d.pending(worker,p,cid,spec=s)>=limit+extra:
  raise CohortDenied('CACHE_BACKPRESSURE')
 return True

def claim_source_input(worker,s,row):
 """Persist a full reservation before any private input write; serialize claims."""
 from . import cohort_delivery as d
 if row.get('source_queue_only') is not True:return
 source=source_pool.client(worker,s,row)
 version=source.describe(row['source_task_id'],s['max_case_bytes']) if hasattr(source,'describe') else None
 expanded=source.expanded_size(version,s['max_case_bytes']) if version and hasattr(source,'expanded_size') else s['max_case_bytes']
 required=(version['bytes']+expanded+s['max_case_bytes'] if version else 3*s['max_case_bytes'])+2*1024**2
 with worker.input_reservation_lock:
  current=next(r for r in worker.ledger.state(s['cohort_id'])['cases'] if r['case_id']==row['case_id'])
  if current.get('source_queue_only') is not True:
   row.update(current);return
  if not queue_only_input(worker,s,current):raise CohortDenied('RECONCILE_REQUIRED')
  p=d.policy(worker,s)
  if (policy(worker.c).get('remote_prefetch_extra',0)
      and d.pending(worker,p,s['cohort_id'],spec=s,exclude_remote_input=True)>=p['max_pending_cases']):
   raise CohortDenied('CACHE_BACKPRESSURE')
  worker.capacity(s,{'state':'PENDING'},required)
  cache_admission(worker,s,required)
  current['source_queue_only']=False
  if version is not None:current.update(source_input_version=version,source_input_expanded_bytes=expanded)
  worker.ledger.update(s['cohort_id'],current)
  row.update(current)

def case_reservation(worker,s,row,covered):
 """Only a bound, completed acquisition can release its unused input reserve.

 VERIFYING/PUBLISHING never acquire or extract more input. Their root-owned
 source manifest must match the ledger before counting the fixed input bytes
 plus one bounded future publication. Unknown or payload-bearing HOLD states
 retain their worst-case reservation. A rejected remote acquisition without
 private input still has to claim its full reservation before writing input.
 """
 from .cohorts import read_json,canonical
 from . import cohort_delivery as d
 import hashlib,json,os,stat
 margin=2*1024**2;worst=3*s['max_case_bytes']+margin
 if d.closed_failure(row):
  # Terminal cases cannot schedule future writes. Retained artifacts still
  # occupy real disk and remain charged by cache admission.
  return covered
 if queue_only_input(worker,s,row,covered):return covered+margin
 if row['state']=='ACQUIRING' and row.get('source_task_id'):
  # LegacySource has already HEAD-bound this private snapshot to a strong
  # ETag and length; every resumed write checks that same identity and bound.
  # Extraction and publication still reserve a full case each.
  try:
   version=row.get('source_input_version')
   if version is None:version=read_json(worker.root/'work'/s['cohort_id']/row['case_id']/'source.version.json',4096,root_owned=worker.root_owned)
   if (type(version)==dict and set(version)=={'task_id','etag','bytes'}
       and version['task_id']==row['source_task_id'] and isinstance(version['etag'],str)
       and version['etag'] and not version['etag'].startswith('W/')
       and type(version['bytes'])==int and 0<version['bytes']<=s['max_case_bytes']):
    expanded=row.get('source_input_expanded_bytes',s['max_case_bytes'])
    if type(expanded)!=int or not 0<expanded<=s['max_case_bytes']:raise CohortDenied('SOURCE_SIZE')
    return max(version['bytes']+expanded+s['max_case_bytes']+margin,covered+s['max_case_bytes']+margin)
  except (OSError,ValueError):pass
 if row['state']=='PUBLISHED' and row.get('export_id') and row.get('manifest_sha256'):
  # Final publications and their inputs cannot grow. Verify the small manifest,
  # not every image, and keep all actual bytes plus metadata safety margin.
  try:
   directory=d.directory(worker.c['exports'],['published',row['export_id']])
   try:fd=os.open('manifest.json',os.O_RDONLY|os.O_NOFOLLOW,dir_fd=directory)
   finally:os.close(directory)
   with os.fdopen(fd,'rb') as f:
    info=os.fstat(f.fileno())
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_size>2*1024**2
        or info.st_mode&0o022 or worker.root_owned and info.st_uid!=0):raise CohortDenied('CACHE_MANIFEST')
    raw=f.read(2*1024**2+1)
   manifest=json.loads(raw)
   if (hashlib.sha256(raw).hexdigest()==row['manifest_sha256']
       and manifest.get('export_id')==row['export_id'] and manifest.get('project_id')==s['project_id']):
    return covered+margin
  except (OSError,ValueError,AttributeError):pass
 if row['state'] in {'VERIFYING','PUBLISHING'} and row.get('source_manifest_sha256'):
  path=worker.root/'work'/s['cohort_id']/row['case_id']/'source-manifest.json'
  try:
   manifest=read_json(path,root_owned=worker.root_owned)
   if (type(manifest)==list and 1<=len(manifest)<=1000
       and hashlib.sha256(canonical(manifest)).hexdigest()==row['source_manifest_sha256']):
    return covered+s['max_case_bytes']+margin
  except (OSError,ValueError):pass
 return max(worst,covered+margin)

def cache_admission(worker,s,additional_bytes=None):
 """Reserve future growth without repeatedly reserving already fixed input.

 Actual bytes belonging to those reservations are not counted twice. Orphaned,
 quarantined and other exports remain charged as real occupied space.
 """
 from . import cohort_delivery as d
 p=d.policy(worker,s)
 if not policy(worker.c) or not p:return
 reserved=0;covered=0
 for cid in p['cohorts']:
  spec=worker.spec(cid,cleanup=True)
  try:state=worker.ledger.state(cid)
  except CohortDenied as error:
   if str(error)=='UNKNOWN_COHORT':continue
   raise
  if (spec['expires_at']<=time.time()
      and not any(key[0]==cid for key in tuple(worker.phase_futures))):
   # Expiry prevents new work even without a cancel request. Only future
   # reservations end once all phases drain. Existing bytes still count.
   continue
  for row in state['cases']:
   if row.get('cache_reclaimed') or row.get('quarantined_by_operator') is True or row['state']=='HOLD' and row.get('source_terminal_failed_no_payload') is True:continue
   if row['state'] not in {'SUBMITTING','ACQUIRING','VERIFYING','PUBLISHING','PUBLISHED','HOLD'}:continue
   if row['state']=='HOLD' and not (row.get('source_task_id') or row.get('source_manifest_sha256')):continue
   case_covered=0
   paths=[(worker.root,['work',cid,row['case_id']])]
   if row.get('export_id'):paths.append((worker.c['exports'],['published',row['export_id']]))
   for root,parts in paths:
    try:fd=d.directory(root,parts)
    except FileNotFoundError:continue
    try:case_covered+=d.tree_bytes(fd)
    finally:__import__('os').close(fd)
   covered+=case_covered
   reserved+=case_reservation(worker,spec,row,case_covered)
 if additional_bytes is None:additional_bytes=3*s['max_case_bytes']+2*1024**2
 cache=d.cache_usage(worker)
 if max(0,cache['used_bytes']-covered)+reserved-cache['retained_format_credit_bytes']+additional_bytes>p['max_bytes']:raise CohortDenied('CACHE_BACKPRESSURE')
 # Claims share the physical free space as well as the logical cache budget.
 # Actual bytes are already absent from disk_usage.free; count future growth
 # once, under input_reservation_lock, before committing another claim.
 import shutil
 if shutil.disk_usage(worker.root).free < s['min_free_bytes']+max(0,reserved-covered)+additional_bytes:raise CohortDenied('CACHE_BACKPRESSURE')

def delivery_can_release_headroom(worker,s,free,required):
 """Classify a wait; never admit a case before its original free-space gate.

 Already running acquisition/processing must drain before reserving another
 case. Once drained, only published, deliverable payload can account for the
 shortfall. Orphans, HOLDs and failed cleanup are never promises of free space.
 A drop below the real floor remains CAPACITY in every phase.
 """
 from . import cohort_delivery as d
 from .cohorts import read_json
 import os,stat,time
 if free<s['min_free_bytes'] or not d.policy(worker,s):return False
 rows=worker.ledger.state(s['cohort_id'])['cases']
 if any(not r.get('cleanup_error') and ((r['state']=='ACQUIRING' and r.get('source_task_id')) or (r['state'] in {'VERIFYING','PUBLISHING'} and r.get('source_manifest_sha256'))) for r in rows):return True
 releasable=0
 for row in rows:
  if row['state']!='PUBLISHED' or row.get('cache_reclaimed') or row.get('cleanup_error'):continue
  if not row.get('grant_id') or not row.get('export_id'):continue
  grant=read_json(__import__('pathlib').Path(worker.c['grant_directory'])/(row['grant_id']+'.json'),root_owned=worker.root_owned)
  if grant.get('status')!='APPROVED' or grant.get('expires_at',0)<=time.time():continue
  paths=[(worker.root,['work',s['cohort_id'],row['case_id'],'source']),(worker.c['exports'],['published',row['export_id']])]
  for root,parts in paths:
   try:fd=d.directory(root,parts)
   except FileNotFoundError:continue
   try:releasable+=d.tree_bytes(fd)
   finally:os.close(fd)
  try:fd=d.directory(worker.root,['work',s['cohort_id'],row['case_id']])
  except FileNotFoundError:continue
  try:
   for name in ['source.zip','source.partial']:
    try:info=os.stat(name,dir_fd=fd,follow_symlinks=False)
    except FileNotFoundError:continue
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:raise CohortDenied('CACHE_PATH')
    releasable+=info.st_size
  finally:os.close(fd)
 return releasable>=required-free

def resume_capacity_holds(worker,s):
 """Resume safe work after its original disk headroom recovers."""
 from . import cohort_delivery as d
 if not d.policy(worker,s):return 0
 import hashlib,os,shutil
 from .cohorts import atomic,canonical,read_json
 queue_only=s['backend']=='legacy_http' and policy(worker.c)
 count=0;free=shutil.disk_usage(worker.root).free
 admission_required=s['min_free_bytes']+(2*1024**2 if queue_only else 3*s['max_case_bytes'])
 for row in worker.ledger.state(s['cohort_id'])['cases']:
  if row['state']!='HOLD' or row.get('reason')!='CAPACITY' or row.get('quarantined_by_operator') is True:continue
  resume=row.get('resume_state');required=admission_required
  if resume=='ACQUIRING':
   # The existing source task survives the low-watermark pause. The worker
   # must still reserve the bound archive, extraction and output before write.
   if free<required or not queue_only_input(worker,s,row):continue
  elif resume=='PENDING':
   if any(row.get(k) for k in ['source_task_id','source_manifest_sha256','export_id','grant_id']):continue
   if free<required and not delivery_can_release_headroom(worker,s,free,required):continue
  elif resume=='VERIFYING':
   # Acquired input is immutable; the next phase revalidates it and the
   # current publication approval. Never replay a committed or unknown write.
   required=s['min_free_bytes']+s['max_case_bytes']+2*1024**2
   if free<required or shutil.disk_usage(worker.c['exports']).free<required:continue
   if any(row.get(k) for k in ('export_id','grant_id','manifest_sha256','delivery_ack','cache_reclaimed')):continue
  else:continue
  path=worker.paths(s,row)
  if resume=='VERIFYING':
   source=path/'source'
   if source.is_symlink() or not source.is_dir() or any(os.path.lexists(path/name) for name in ('source.partial','published-manifest.json')):continue
   try:manifest=read_json(path/'source-manifest.json',root_owned=worker.root_owned)
   except (OSError,ValueError):continue
   if not isinstance(manifest,list) or not 1<=len(manifest)<=1000:continue
   if hashlib.sha256(canonical(manifest)).hexdigest()!=row.get('source_manifest_sha256'):continue
  elif any(os.path.lexists(path/name) for name in ['source','source.zip','source.partial','source-manifest.json','published-manifest.json']):continue
  atomic(path/'capacity-delivery-recovery.json',{'previous_reason':'CAPACITY','basis':'FREE_SPACE_RECOVERED' if free>=required else 'OWN_INFLIGHT_CACHE_MUST_DRAIN','observed_free_bytes':free,'required_free_bytes':required,'no_admission_before_original_gate':True,'observed_at':int(time.time())})
  row.update(state=resume,reason='CACHE_BACKPRESSURE');worker.ledger.update(s['cohort_id'],row);count+=1
 return count

def resume_idle_holds(worker,s):
 """A past queue conflict is not permission to occupy a currently busy source.

 Re-evaluate only never-submitted PENDING admissions. Each real submission
 performs the queue check again. No capacity, budget or unknown-outcome HOLD
 is cleared here, and genuine clinical contention remains an explicit incident.
 """
 if not policy(worker.c) or s['backend']!='legacy_http':return 0
 candidates=[row for row in worker.ledger.state(s['cohort_id'])['cases'] if row['state']=='HOLD' and row.get('reason')=='CLINICAL_QUEUE_BUSY' and row.get('resume_state')=='PENDING' and not row.get('source_task_id') and not row.get('source_manifest_sha256')]
 if not candidates:return 0
 source=worker.source_for(s)
 if not hasattr(source,'available'):return 0
 value=source.available(owned_tasks(worker,s.get('source_id','dicom193')),policy(worker.c)['per_source_inflight'])
 if value['foreign']:return 0
 import time
 from .cohorts import atomic
 for row in candidates:
  now=int(time.time());atomic(worker.paths(s,row)/'queue-idle-recovery.json',{'cohort_id':s['cohort_id'],'case_id':row['case_id'],'previous_reason':'CLINICAL_QUEUE_BUSY','basis':'CURRENT_QUEUE_NO_FOREIGN_TASKS','own_tasks':value.get('own',0),'recovered_at':now})
  row.update(state='PENDING',reason='',idle_queue_resumed_at=now);worker.ledger.update(s['cohort_id'],row)
 return len(candidates)

def terminal_failure_without_payload(worker,s,row,path,status):
 """A confirmed failed upstream task with no local payload consumes no stream slot.

 Its HOLD, original task ID and accounting stay intact. Payload-bearing and
 unknown outcomes retain the existing reconciliation/quarantine route.
 """
 if not policy(worker.c) or status not in {'failed','cancelled','missing'}:return False
 from pathlib import Path
 import os,time
 from .cohorts import atomic
 if any(os.path.lexists(Path(path)/name) for name in ['source','source.zip','source.partial','source-manifest.json','published-manifest.json']):return False
 if any(row.get(k) for k in ['source_manifest_sha256','export_id','grant_id','manifest_sha256','delivery_ack']):return False
 atomic(Path(path)/'terminal-source-failure.json',{'cohort_id':s['cohort_id'],'case_id':row['case_id'],'source_task_id':row['source_task_id'],'source_status':status,'observed_at':int(time.time()),'local_payload_absent':True,'state_retained':'HOLD','no_resubmission':True})
 row.update(source_terminal_failed_no_payload=True,source_terminal_status=status);return True

def observe_failed_windows(worker,s):
 if not policy(worker.c) or s['backend']!='legacy_http':return
 for row in worker.ledger.state(s['cohort_id'])['cases']:
  if row['state']!='HOLD' or row.get('reason')!='SOURCE_TASK_FAILED' or row.get('source_terminal_failed_no_payload') or not row.get('source_task_id'):continue
  try:
   status=source_pool.client(worker,s,row).status(row['source_task_id'])
   if terminal_failure_without_payload(worker,s,row,worker.paths(s,row),status):worker.ledger.update(s['cohort_id'],row)
  except (OSError,ValueError,KeyError):continue
