"""Trusted bounded cohort pipeline. Original clinical service and source results are never modified."""
from .read_recovery import recover_reads
from .case_outcomes import INVALID_REMOTE_FORMAT,closed_failure,summarize
import os,json,hashlib,time,shutil,secrets,fcntl,logging,threading
from collections import Counter
from pathlib import Path
from .cohorts import CohortDenied,CohortLedger,read_json,canonical,atomic,validate_spec,identifier
from .cohort_source import LegacySource,extract_research_files,FAILURE_MESSAGES
from .publish import publish,digest,Rejected
from .bounded_output import OutputLimit
from . import cohort_delivery as delivery
from . import source_contract,case_budget_policy,batch_pipeline,direct_site,source_pool,ct_capture_bridge
logger=logging.getLogger('DICOMApp')

# Only explicit machine codes may cross the existing cohort status boundary.
INCIDENT_DETAILS = {
 'SOURCE_VERSION_OR_SIZE': '来源未提供有效的归档版本或大小，或归档超过本批限制。',
 'SOURCE_VERSION_CHANGED': '来源归档版本已变化，无法核对原下载。',
 'SOURCE_ZIP_METADATA': '来源 ZIP 目录无效或不完整。',
 'SOURCE_ZIP_METADATA_LIMIT': '来源 ZIP 目录超过读取限制。',
 'SOURCE_RANGE_IDENTITY': '断点读取返回的归档范围或版本不符。',
 'SOURCE_ARCHIVE_IDENTITY': '来源归档与已登记的下载版本不符。',
 'ARCHIVE_ENTRY_LIMIT': '来源归档条目超限或存在重名。',
 'ARCHIVE_BYTE_LIMIT': '来源归档展开后超过本批限制。',
 'ARCHIVE_PATH': '来源归档包含不受支持的文件路径。',
 'ARCHIVE_SIZE': '来源归档成员的实际大小不符。',
 'SOURCE_VOLUME_POLICY_UNAVAILABLE': '来源 Web 未提供当前取图所需的卷格式能力。',
 'SOURCE_CONTRACT_NO_IMAGE': '已接收的来源归档中没有符合发布契约的影像。',
 'SOURCE_CONTRACT_FORMAT': '来源归档含发布契约不支持的文件格式。',
 'SOURCE_FORMAT_VALIDATION_REJECTED': '来源影像未通过格式质控，未记录更细的可公开原因。',
 'constant_nifti': 'NIfTI 体素恒定，未通过影像格式质控。',
 'unsupported_nifti_pixel_type': 'NIfTI 像素类型不受支持。',
 'required_mr_volume_missing': '仍有影像未通过质控，且保留部分缺少必需的 MR 主卷。',
 'truncated_nifti': 'NIfTI 体素载荷不完整。',
 'nonfinite_nifti': 'NIfTI 含有非有限体素值。',
 'format_decode_rejected': '来源影像解码失败。',
 'SOURCE_RESULT_MISSING': '来源任务结果或归档已不可读，无法再确认更细的原因。',
 'SOURCE_TASK_CANCELLED': '来源已取消该取图任务。',
 'REVIEW_REQUIRED': '此检查仍缺符合发布条件的审核记录。',
 'SOURCE_OR_REVIEW_REJECTED': '历史记录未保留可区分来源和审核失败的细分类。',
}
SOURCE_DETAIL = frozenset(k for k in INCIDENT_DETAILS if k.startswith(('SOURCE_', 'ARCHIVE_'))) - {
 'SOURCE_RESULT_MISSING', 'SOURCE_TASK_CANCELLED', 'SOURCE_OR_REVIEW_REJECTED',
}
FORMAT_DETAIL = frozenset(k for k in INCIDENT_DETAILS if k.islower())
INCIDENT_PHASES = {'PENDING', 'SUBMITTING', 'ACQUIRING', 'VERIFYING', 'PUBLISHING'}


def incident_detail(row, reason):
    phase = row.get('resume_state', row.get('state'))
    public_phase = phase if phase in INCIDENT_PHASES else 'UNKNOWN'
    code = reason
    if reason == 'SOURCE_OR_REVIEW_REJECTED':
        code = next((row[field] for field in ('source_rejection_code', 'retained_source_error')
                     if row.get(field) in SOURCE_DETAIL), reason)
    elif reason == 'SOURCE_FORMAT_VALIDATION_REJECTED':
        code = row.get('format_rejection_code', reason)
        if code not in FORMAT_DETAIL:
            code = reason
    elif reason == 'SOURCE_TASK_FAILED':
        source_code = row.get('source_failure_code')
        if source_code in FAILURE_MESSAGES and source_code != reason and row.get('source_task_id') and row.get('source_failure_for_task') == row['source_task_id']:
            code = source_code
        elif row.get('source_terminal_status') in {'missing', 'cancelled'}:
            code = {'missing': 'SOURCE_RESULT_MISSING', 'cancelled': 'SOURCE_TASK_CANCELLED'}[row['source_terminal_status']]
    message = INCIDENT_DETAILS.get(code) or FAILURE_MESSAGES.get(code)
    return {'phase': public_phase, 'code': code, 'message': message} if message else {'phase': public_phase}

class CohortWorker:
 def __init__(self,config,source=None,root_owned=True,*,recover=True):
  self.c=config;self.root=Path(config['state']);self.root_owned=root_owned;self.ledger=CohortLedger(self.root/'cohorts.sqlite',recover=recover);self.source=source;self.sources={};self.last_processed=None;self.status_lock=threading.Lock();self.ingest_lock=threading.RLock();self.input_reservation_lock=threading.RLock();self.phase_pool=None;self.phase_futures={};self.phase_last={};self.phase_profiles={}
 def source_for(self,s):
  if self.source is not None:return self.source
  sid=direct_site.validate_site(self.c,s)
  if sid not in self.sources:self.sources[sid]=LegacySource(sid,local=direct_site.site_source(self.c) is not None)
  return self.sources[sid]
 def publication_fs_ready(self):
  import tempfile
  base=Path(self.c['exports']);p=Path(tempfile.mkdtemp(prefix='.cohort-fs-probe-',dir=base/'staging'));q=base/'published'/p.name
  try:os.rename(p,q)
  finally:
   if p.exists():p.rmdir()
   if q.exists():q.rmdir()
 def failure_record(self,path,error):
  import traceback
  try:atomic(path/'worker-error.json',{'type':type(error).__name__,'frames':[{'module':Path(x.filename).name,'function':x.name,'line':x.lineno} for x in traceback.extract_tb(error.__traceback__)[-8:]]})
  except OSError:logger.error('COHORT_DIAGNOSTIC_STORE_UNAVAILABLE')
 def spec(self,cid,cleanup=False):
  identifier(cid);registry=read_json(self.c['registry'],root_owned=self.root_owned)['cohorts'];g=registry[cid]
  s=validate_spec(read_json(self.root/'specs'/(cid+'.json'),root_owned=self.root_owned))
  direct_site.validate_site(self.c,s)
  if hashlib.sha256(canonical(s)).hexdigest()!=g['spec_sha256'] or g['certificate_sha256']!=s['certificate_sha256'] or g['project_id']!=s['project_id'] :raise CohortDenied('NOT_APPROVED')
  if not cleanup and (g['status']!='APPROVED' or not g['not_before']<=time.time()<g['expires_at'] or not s['not_before']<=time.time()<s['expires_at']):raise CohortDenied('NOT_APPROVED')
  return s
 def ingest(self):
  with self.ingest_lock:return self._ingest()
 def _ingest(self):
  for p in sorted(Path(self.c['ingress']).glob('*.json'))[:32]:
   try:
    v=read_json(p,4096);s=self.spec(v['cohort_id']);self.ledger.register(s);self.ledger.command(s,v)
   except (CohortDenied,ValueError,KeyError,OSError):logger.warning('COHORT_CONTROL_REJECTED')
   # These are consumed control records, never clinical source files.
   p.unlink(missing_ok=True)
 def emit(self,s,cache_used=None):
  # Serialize projections, not business work, so a slow old heartbeat cannot
  # overwrite the main tick's newer completion with a stale phase.
  with self.status_lock:return self._emit(s,cache_used)
 def _emit(self,s,cache_used=None):
  st=self.ledger.state(s['cohort_id']);all_rows=st.pop('cases')
  routed=[r for r in all_rows if r['state']=='ROUTED_DIRECT']
  rows=[r for r in all_rows if r['state']!='ROUTED_DIRECT'] if routed else all_rows
  counts={k:sum(r['state']==k for r in rows) for k in ['PENDING','SUBMITTING','ACQUIRING','VERIFYING','PUBLISHING','HOLD','PUBLISHED']}
  if routed:
   counts['ROUTED_DIRECT']=len(routed)
   for field in ('source_bytes','published_bytes','transfer_reserved_bytes'):
    st[field]-=sum(r.get('routed_budget',{}).get(field,0) for r in routed)
  outcomes=summarize(rows)
  pipeline=batch_pipeline.policy(self.c)
  routes=source_pool.routes(self,s) if pipeline else ()
  pooled=len(routes)>1
  occupied_holds={r['case_id'] for r in rows if delivery.hold_occupies_window(self,s,r,pooled=pooled)}
  active=next((k for k in ['PUBLISHING','VERIFYING','ACQUIRING','SUBMITTING'] if counts[k]),None)
  reason='';state='RUNNING'
  if st.pop('cancelled'):state='CANCELLED';reason='NO_NEW_WORK_SHARED_SOURCE_NOT_CANCELLED'
  elif time.time()>=s['expires_at']:state='EXPIRED'
  elif outcomes['succeeded']==len(rows):state='COMPLETE'
  elif outcomes['succeeded']+outcomes['failed']==len(rows):state='COMPLETE_WITH_FAILURES'
  elif st['lease_until']==0 and counts['PENDING']==len(rows):state='COHORT_REGISTERED'
  elif st['lease_until']<=time.time():state='LEASE_EXPIRED'
  elif counts['HOLD'] and all(r['state'] in {'HOLD','PUBLISHED'} for r in rows):state='PARTIAL_REVIEW_REQUIRED';reason='REVIEW_OR_RECONCILIATION_REQUIRED'
  if any(r.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'} for r in rows):state='NEEDS_RESOURCE_DECISION';reason=next(r['reason'] for r in rows if r.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'})
  if not active and any(r.get('reason')=='CACHE_BACKPRESSURE' for r in rows) and state not in {'CANCELLED','EXPIRED','LEASE_EXPIRED','NEEDS_RESOURCE_DECISION'}:
   state='WAITING_FOR_REVIEW' if any(r.get('reason')=='REVIEW_REQUIRED' for r in rows) else 'WAITING_FOR_DELIVERY';reason='BOUNDED_CACHE_BACKPRESSURE'
   if any(r['case_id'] in occupied_holds and r.get('reason')!='REVIEW_REQUIRED' for r in rows):state='PARTIAL_REVIEW_REQUIRED';reason='CASE_INCIDENT_BLOCKS_BOUNDED_WINDOW'
  phase=active or ('PENDING' if counts['PENDING'] else 'HOLD' if counts['HOLD'] else 'COMPLETE')
  if state in {'CANCELLED','EXPIRED','LEASE_EXPIRED','COMPLETE','COMPLETE_WITH_FAILURES'}:phase=state
  value=dict(cohort_id=s['cohort_id'],project_id=s['project_id'],source_id=s.get('source_id','dicom193'),state=state,phase=phase,counts=counts,outcomes=outcomes,published=[{k:r[k] for k in ['export_id','grant_id','manifest_sha256']} for r in rows if r['state']=='PUBLISHED'],reason=reason,updated_at=int(time.time()),**st)
  if pipeline:value['execution']={'mode':'BOUNDED_BATCH_PIPELINE','per_source_inflight':pipeline['per_source_inflight'],'steps_per_tick':pipeline['steps_per_tick'],'processing_workers':pipeline.get('processing_workers',1),'active_processing':len(self.phase_futures),'rate_bytes_s':pipeline['rate_bytes_s'],'source_network_retrying':sum(r.get('reason')=='SOURCE_TRANSIENT' and r.get('source_retry_at',0)>time.time() for r in rows)}
  if pooled:
   value['execution']['acquisition_sources']={sid:{'submitted':sum(source_pool.physical(s,r)==sid and bool(r.get('source_task_id')) for r in rows),'acknowledged':sum(source_pool.physical(s,r)==sid and bool(r.get('delivery_ack')) for r in rows)} for sid in routes}
  if routed:
   value.setdefault('execution',{})['direct_continuations']=dict(Counter(r['direct_cohort_id'] for r in routed))
  value['budget_policy']=case_budget_policy.describe(self.c,s,self.root_owned)
  incident_reasons={'REVIEW_REQUIRED','CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET','RECONCILE_REQUIRED','SOURCE_TASK_FAILED','SOURCE_RETRY_EXHAUSTED','SOURCE_OR_REVIEW_REJECTED','SOURCE_FORMAT_VALIDATION_REJECTED'}|source_contract.ERRORS|case_budget_policy.ERRORS|INVALID_REMOTE_FORMAT
  value['incidents']=[{'case_id':r['case_id'],'state':r['state'],'reason':r.get('contract_error') if r.get('contract_error') in source_contract.ERRORS else r.get('reason') if r.get('reason') in incident_reasons else 'SOURCE_OR_REVIEW_REJECTED','requires_action':not closed_failure(r),'scheduling_window_released':r['state']=='HOLD' and r['case_id'] not in occupied_holds,'quarantined_by_operator':r.get('quarantined_by_operator') is True} for r in rows if r['state']=='HOLD' or r.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'}][:64]
  by_case={r['case_id']:r for r in rows}
  for incident in value['incidents']:
   row=by_case[incident['case_id']]
   incident['diagnostic']=incident_detail(row,incident['reason'])
   if incident['reason']!='SOURCE_TASK_FAILED':continue
   code=row.get('source_failure_code','SOURCE_TASK_FAILED')
   if code not in FAILURE_MESSAGES:code='SOURCE_TASK_FAILED'
   used=row.get('channel_retries',0);used=used if type(used)is int and 0<=used<=3 else 3
   incident.update(source_failure_code=code,message=FAILURE_MESSAGES[code],automatic_retries_used=used,automatic_retry_limit=3,retry_exhausted=used>=3)
  cache_policy=delivery.policy(self,s)
  if cache_policy:
   value['delivery']={'acknowledged':sum(bool(r.get('delivery_ack')) for r in rows),'reclaimed':sum(bool(r.get('cache_reclaimed')) for r in rows),'cleanup_errors':sum(bool(r.get('cleanup_error')) for r in rows),'acknowledged_grants':[r['grant_id'] for r in rows if r.get('delivery_ack')],'reclaimed_grants':[r['grant_id'] for r in rows if r.get('cache_reclaimed')]}
   cache=delivery.cache_usage(self) if cache_used is None else cache_used
   value['cache']={'max_bytes':cache_policy['max_bytes'],'max_pending_cases':cache_policy['max_pending_cases'],**cache,'source_free_bytes':shutil.disk_usage(self.root).free,'min_free_bytes':s['min_free_bytes']}
  atomic(Path(self.c['status'])/(s['cohort_id']+'.json'),value,0o640,self.c.get('export_gid'))
  return value
 def heartbeat(self):
  """Read-only ledger/filesystem observer; writes only finite status projections."""
  registry=read_json(self.c['registry'],root_owned=self.root_owned)['cohorts'];updated=0;skipped=0;cache_used=None
  for cid in list(registry)[:128]:
   try:
    s=self.spec(cid,cleanup=True)
    if delivery.policy(self,s) and cache_used is None:cache_used=delivery.cache_usage(self)
    self.emit(s,cache_used);updated+=1
   except (CohortDenied,OSError,ValueError,KeyError):
    # A concurrent reclaim/rename may invalidate one traversal. Keep the last
    # complete status, never report a fabricated zero or mutate a case.
    skipped+=1;logger.debug('COHORT_HEARTBEAT_PROJECTION_SKIPPED')
  return {'updated':updated,'skipped':skipped}
 def start_heartbeat(self,stop,interval=5):
  def run():
   while not stop.is_set():
    try:self.heartbeat()
    except Exception:logger.warning('COHORT_HEARTBEAT_FAILED')
    stop.wait(interval)
  thread=threading.Thread(target=run,name='cohort-status-heartbeat',daemon=True);thread.start();return thread
 def capacity(self,s,row=None,reserve_bytes=None):
  copies=({'PENDING':3,'ACQUIRING':2,'VERIFYING':1}.get(row['state'],3) if row and delivery.policy(self,s) else 3)
  free=shutil.disk_usage(self.root).free;required=s['min_free_bytes']+(copies*s['max_case_bytes'] if reserve_bytes is None else reserve_bytes)
  if free<required:
   if row and row['state'] in {'PENDING','ACQUIRING','VERIFYING'} and batch_pipeline.delivery_can_release_headroom(self,s,free,required):raise CohortDenied('CACHE_BACKPRESSURE')
   raise CohortDenied('CAPACITY')
 def paths(self,s,row):
  path=self.root/'work'/s['cohort_id']/row['case_id'];path.mkdir(mode=0o700,parents=True,exist_ok=True);return path
 def charge_source(self,s,n,token=None,*,reserved_archive=False):
  self.ingest();self.spec(s['cohort_id']);st=self.ledger.state(s['cohort_id'])
  if st['cancelled'] or st['lease_until']<=time.time() or time.time()>=s['expires_at']:raise CohortDenied('LEASE_EXPIRED')
  if shutil.disk_usage(self.root).free<s['min_free_bytes']+n:raise CohortDenied('CAPACITY')
  # A version-bound ZIP has already reserved its complete archive, extraction
  # and publication space before opening the stream. New reservations still
  # account for it. Preserve the real disk floor and durable charge per write.
  if not reserved_archive:delivery.charge_check(self,s,n)
  self.ledger.reserve(s,'source',n,token=token,effective_limits=case_budget_policy.effective_limits(self.c,s,self.root_owned))
 def acquired(self,s,row,path,files,review=None):
  listing=sorted(files,key=lambda x:x['path']);atomic(path/'source-manifest.json',listing)
  row.update(state='VERIFYING',source_manifest_sha256=hashlib.sha256(canonical(listing)).hexdigest())
  if review is not None:
   review['source_manifest_sha256']=row['source_manifest_sha256'];atomic(path/'synthetic-review.json',review)
  self.ledger.update(s['cohort_id'],row)
 def review(self,s,row,path):
  authorization=source_contract.authorization(self,s,row,path)
  if authorization is not None:return authorization
  if s['backend']=='synthetic':p=path/'synthetic-review.json'
  else:p=self.root/'reviews'/s['cohort_id']/(row['case_id']+'.json')
  if not p.exists():raise CohortDenied('REVIEW_REQUIRED')
  v=read_json(p,root_owned=self.root_owned)
  if type(v)!=dict:raise CohortDenied('REVIEW_REQUIRED')
  if v.pop('source_manifest_sha256',None)!=row['source_manifest_sha256']:raise CohortDenied('REVIEW_REQUIRED')
  if type(v)!=dict or v.get('policy_version')!='research-v1' or not isinstance(v.get('reviewer'),str) or not v['reviewer'] or type(v.get('files'))!=list:raise CohortDenied('REVIEW_REQUIRED')
  for entry in v['files']:
   if type(entry)!=dict:raise CohortDenied('REVIEW_REQUIRED')
   if not entry.get('path','').endswith('.xlsx'):
    for kind in ['pixel_review','quality_review']:
     evidence=entry.get(kind,{})
     if type(evidence)!=dict or evidence.get('status')!='approved' or not isinstance(evidence.get('evidence'),str) or not evidence['evidence']:raise CohortDenied('REVIEW_REQUIRED')
  files=read_json(path/'source-manifest.json')
  if {(f['path'],f['sha256']) for f in v.get('files',[])}!={(f['path'],f['sha256']) for f in files}:raise CohortDenied('REVIEW_REQUIRED')
  # The trusted source-of-truth case reference is fixed by the registered cohort.
  case=next(c for c in s['cases'] if c['case_id']==row['case_id'])
  for f in v.get('files',[]):f['case_ref']=case['accession']
  return v
 def grant(self,s,manifest,row):
  self.ingest();self.spec(s['cohort_id']);current=self.ledger.state(s['cohort_id'])
  if current['cancelled'] or current['lease_until']<=time.time():raise CohortDenied('LEASE_EXPIRED')
  cid=s['cohort_id'];gid=hashlib.sha256((cid+'\0'+row['case_id']+'\0download-v1').encode()).hexdigest()[:32]
  raw=(Path(self.c['exports'])/'published'/manifest['export_id']/'manifest.json').read_bytes();size=sum(a['bytes'] for a in manifest['artifacts']);allowance=3*size+3*len(raw)+1024**2
  grant_path=Path(self.c['grant_directory'])/(gid+'.json')
  if os.path.lexists(grant_path):raise CohortDenied('RECONCILE_REQUIRED')
  if size>s['max_case_bytes'] or len(raw)>4*1024**2:raise CohortDenied('RECONCILE_REQUIRED')
  limits=case_budget_policy.effective_limits(self.c,s,self.root_owned)
  fresh=self.ledger.reserve_publication(s,size,allowance,token=row['case_id']+':'+manifest['export_id'],effective_limits=limits)
  if not fresh:raise CohortDenied('RECONCILE_REQUIRED')
  grant={'status':'APPROVED','project_id':s['project_id'],'export_id':manifest['export_id'],'certificate_sha256':s['certificate_sha256'],'manifest_sha256':hashlib.sha256(raw).hexdigest(),'not_before':int(time.time()),'expires_at':s['expires_at'],'max_cases':1,'max_bytes':allowance,'rate_bytes_s':(batch_pipeline.policy(self.c) or {}).get('rate_bytes_s',5*1024**2),'concurrency':1,'lease_seconds':600,'parent_cohort':cid}
  atomic(grant_path,grant,0o640,self.c.get('export_gid'))
  folder=Path(self.c['exports'])/'published'/manifest['export_id']
  for base,dirs,files in os.walk(folder):
   os.chmod(base,0o550)
   if self.c.get('export_gid') is not None:os.chown(base,0,self.c['export_gid'])
   for name in files:
    p=Path(base)/name;os.chmod(p,0o440)
    if self.c.get('export_gid') is not None:os.chown(p,0,self.c['export_gid'])
  return gid,hashlib.sha256(raw).hexdigest()
 def case_tick(self,s,row):
  cid=s['cohort_id'];path=self.paths(s,row);authorization=None
  try:
   if row.get('source_retry_at',0)>time.time():return
   if 'format_recovery' in s:
    if row['state']=='PENDING':
     if source_contract.select(self,s) is None:raise CohortDenied('SOURCE_CONTRACT_INVALID')
     _,original=source_contract.format_recovery_parent(self,s,row)
     row.update(state='VERIFYING',source_task_id=original['source_task_id'],
                source_manifest_sha256=original['source_manifest_sha256'])
     self.ledger.update(cid,row);return
    if row['state']!='VERIFYING':raise CohortDenied('RECONCILE_REQUIRED')
   pause=self.root/'project-web-maintenance.json'
   if row['state']=='PENDING' and s.get('source_id','dicom193')=='dicom193' and pause.exists():
    value=read_json(pause,4096,root_owned=self.root_owned)
    if value.get('schema')==1 and type(value.get('expires_at')) is int and time.time()<value['expires_at']:
     return
   case_limits=case_budget_policy.effective_limits(self.c,s,self.root_owned)
   # Remote look-ahead creates only bounded metadata locally. Its archive and
   # extraction space is claimed separately after the source version is known.
   queue_only_pending=(row['state']=='PENDING' and s['backend']=='legacy_http'
                       and batch_pipeline.policy(self.c) and delivery.policy(self,s))
   queue_only_acquiring=(row['state']=='ACQUIRING' and batch_pipeline.queue_only_input(self,s,row))
   bound_expanded=row.get('source_input_expanded_bytes')
   reserve=(bound_expanded+s['max_case_bytes'] if row['state']=='ACQUIRING'
            and type(bound_expanded) is int and 0<bound_expanded<=s['max_case_bytes'] else None)
   self.capacity(s,row,2*1024**2 if queue_only_pending or queue_only_acquiring else reserve)
   if row.get('resource_wait_approved') and row.get('reason')=='CAPACITY':row.pop('reason',None);self.ledger.update(cid,row)
   if row['state']=='PENDING':
    if row.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'} and not (row.get('resource_wait_approved') and row.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY'}):return
    queue_only=batch_pipeline.queue_admission(self,s)
    if not queue_only:delivery.admission(self,s)
    row.pop('reason',None)
    if s['backend']=='synthetic':
     from .synthetic import generate
     source=path/'source';generate(source);review=read_json(source/'review.json');files=[{'path':f['path'],'sha256':f['sha256']} for f in review['files']]
     self.ledger.reserve(s,'source',sum((source/f['path']).stat().st_size for f in files),effective_limits=case_limits);self.acquired(s,row,path,files,review);return
    try:selected=source_pool.select(self,s,row,queue_only=queue_only)
    except CohortDenied as error:
     if str(error)=='CLINICAL_QUEUE_BUSY' and row.get('resource_wait_approved'):row.update(reason='CLINICAL_QUEUE_BUSY');self.ledger.update(cid,row);return
     raise
    if len(source_pool.routes(self,s))>1:
     self.ingest();self.spec(cid);current=self.ledger.state(cid)
     if current['cancelled'] or current['lease_until']<=time.time():return
     row['acquisition_source_id']=selected
    case=next(c for c in s['cases'] if c['case_id']==row['case_id'])
    source=source_pool.client(self,s,row)
    capture_site=ct_capture_bridge.worker_site(self.c,s,row)
    capture_request=None
    row.pop('ct_capture_requested',None)
    if capture_site is not None and source_contract.select(self,s) is not None:
     capture_request=ct_capture_bridge.worker_request(capture_site,case['accession'])
     row['ct_capture_requested']=True
    row.pop('source_retry_at',None)
    row.update(state='SUBMITTING')
    if queue_only:row['source_queue_only']=True
    self.ledger.update(cid,row)
    if capture_request is not None:
     task=source.submit(case['accession'],s['profile'],capture_request=capture_request)
    else:
     task=source.submit(case['accession'],s['profile'])
    row.update(state='ACQUIRING',source_task_id=task,submitted_at=int(time.time()));self.ledger.update(cid,row);return
   if row['state']=='ACQUIRING':
    archive=path/'source.zip'
    if not (os.path.lexists(archive) or os.path.lexists(path/'source-manifest.json')):
     status=source_pool.client(self,s,row).status(row['source_task_id'])
     if row.get('reason')=='SOURCE_TRANSIENT':
      row.pop('reason',None);row.pop('source_retry_at',None);row.pop('source_network_failures',None);self.ledger.update(cid,row)
     if status in {'pending','queued','running'}:return
     if status!='completed':
      batch_pipeline.terminal_failure_without_payload(self,s,row,path,status)
      raise CohortDenied('SOURCE_TASK_FAILED')
    batch_pipeline.claim_source_input(self,s,row)
    if (path/'source-manifest.json').exists():
     files=read_json(path/'source-manifest.json',root_owned=self.root_owned)
     from .publish import regular
     if not isinstance(files,list) or not 1<=len(files)<=1000:raise CohortDenied('RECONCILE_REQUIRED')
     if any(digest(regular(f['path'],path/'source'))!=f['sha256'] for f in files):raise CohortDenied('RECONCILE_REQUIRED')
     self.acquired(s,row,path,files);return
    if (path/'source').exists():raise CohortDenied('RECONCILE_REQUIRED')
    options={'expected_version':row['source_input_version']} if row.get('source_input_version') else {}
    source_pool.client(self,s,row).download(row['source_task_id'],archive,s['max_case_bytes'],
        lambda n:self.charge_source(s,n,reserved_archive=bool(options)),**options)
    import zipfile
    from .publish import EXTENSIONS
    with zipfile.ZipFile(archive) as z:expanded=sum(m.file_size for m in z.infolist() if any(m.filename.endswith(e) for e in EXTENSIONS))
    if expanded>s['max_case_bytes']:raise CohortDenied('SOURCE_SIZE')
    if row.get('source_input_expanded_bytes') is not None and expanded!=row['source_input_expanded_bytes']:raise CohortDenied('SOURCE_VERSION_CHANGED')
    self.charge_source(s,expanded,token=row['case_id']+':expanded')
    if row.get('ct_capture_requested'):
     files=extract_research_files(archive,path/'source',s['max_case_bytes'],capture_site=ct_capture_bridge.worker_site(self.c,s,row))
    else:
     files=extract_research_files(archive,path/'source',s['max_case_bytes'],mark_mr=s['profile']=='nifti-v1' and source_contract.select(self,s) is not None)
    self.acquired(s,row,path,files);return
   if row['state']=='VERIFYING':
    review=self.review(s,row,path)
    authorization=review if isinstance(review,source_contract.Authorization) else None
    if delivery.policy(self,s):delivery.charge_check(self,s,s['max_case_bytes']+2*1024**2)
    row.update(state='PUBLISHING');self.ledger.update(cid,row)
    limits={'max_output_bytes':s['max_case_bytes'],'min_free_bytes':s['min_free_bytes']} if delivery.policy(self,s) else {}
    pipeline=batch_pipeline.policy(self.c)
    if pipeline:limits['nifti_compresslevel']=pipeline.get('nifti_compresslevel',9)
    source_path=authorization.input_path if authorization is not None else path
    m=publish(source_path/'source',review,Path(self.c['exports']),s['project_id'],Path(self.c['mapping_key']).read_bytes(),**limits)
    if authorization is not None:authorization.assert_current()
    gid,sha=self.grant(s,m,row);row.update(state='PUBLISHED',export_id=m['export_id'],grant_id=gid,manifest_sha256=sha,reason='');self.ledger.update(cid,row)
  except CohortDenied as e:
   code=str(e)
   if code=='SOURCE_READ_LOST' and row['state']=='ACQUIRING':
    atomic(path/'lost-source-output.json',{'cohort_id':cid,'case_id':row['case_id'],'source_task_id':row['source_task_id'],'observed_at':int(time.time())})
    row.update(state='HOLD',reason='SOURCE_TASK_FAILED',resume_state='ACQUIRING');self.ledger.update(cid,row);return
   if code=='SOURCE_TRANSIENT':
    if row['state']=='SUBMITTING':row.update(state='HOLD',reason='RECONCILE_REQUIRED',resume_state='SUBMITTING')
    else:
     failures=row.get('source_network_failures',0)+1
     row.update(reason=code,source_network_failures=failures,source_retry_at=time.time()+min(120,5*2**min(failures-1,5)))
    self.ledger.update(cid,row);return
   if code=='LEASE_EXPIRED':
    if row['state'] in {'SUBMITTING','PUBLISHING'}:row.update(state='HOLD',reason='RECONCILE_REQUIRED');self.ledger.update(cid,row)
    return
   if code in {'CACHE_BACKPRESSURE','SOURCE_BATCH_BACKPRESSURE'} and row['state'] in {'PENDING','ACQUIRING','VERIFYING'}:
    row.update(reason=code);self.ledger.update(cid,row);return
   if code=='SOURCE_ROUTE_BACKPRESSURE' and row['state']=='PENDING':
    row.update(reason=code,source_retry_at=time.time()+5);self.ledger.update(cid,row);return
   if code=='CAPACITY' and row.get('resource_wait_approved'):row.update(reason='CAPACITY');self.ledger.update(cid,row);return
   row['resume_state']=row['state']
   row.pop('source_rejection_code',None)
   if code in SOURCE_DETAIL:
    row['source_rejection_code']=code
   row.update(state='HOLD',reason=code if code in {'REVIEW_REQUIRED','CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET','RECONCILE_REQUIRED','SOURCE_TASK_FAILED'}|source_contract.ERRORS|case_budget_policy.ERRORS|INVALID_REMOTE_FORMAT else 'SOURCE_OR_REVIEW_REJECTED');self.ledger.update(cid,row)
  except (Rejected,OutputLimit) as error:
   self.failure_record(path,error)
   if authorization is not None:
    capacity_wait=str(error) in {'publication_capacity','publication_capacity_reserve'}
    row.pop('format_rejection_code',None)
    if str(error) in FORMAT_DETAIL:
     row['format_rejection_code']=str(error)
    reason='CAPACITY' if capacity_wait else 'SOURCE_FORMAT_VALIDATION_REJECTED'
    row.update(state='HOLD',reason=reason,resume_state='VERIFYING');self.ledger.update(cid,row)
    atomic(path/'source-contract-incident.json',{'cohort_id':cid,'case_id':row['case_id'],'contract_id':authorization.contract_id,'source_manifest_sha256':row.get('source_manifest_sha256'),'reason':reason,'exception_type':type(error).__name__,'created_at':int(time.time())})
   else:
    row['attempts']=row.get('attempts',0)+1
    if row['state'] in {'SUBMITTING','PUBLISHING'}:row.update(state='HOLD',reason='RECONCILE_REQUIRED')
    elif row['attempts']>=3:row.update(state='HOLD',reason='SOURCE_RETRY_EXHAUSTED')
    self.ledger.update(cid,row)
  except Exception as error:
   self.failure_record(path,error)
   # Unknown submit/publish outcomes must never be replayed after a failure.
   row['attempts']=row.get('attempts',0)+1
   if row['state'] in {'SUBMITTING','PUBLISHING'}:row.update(state='HOLD',reason='RECONCILE_REQUIRED')
   elif row['attempts']>=3:row.update(state='HOLD',reason='SOURCE_RETRY_EXHAUSTED')
   self.ledger.update(cid,row)
 def collect_phases(self):
  for key,(future,sid) in list(self.phase_futures.items()):
   if future.done():
    try:future.result()
    except Exception:logger.error('COHORT_PHASE_FAILED')
    del self.phase_futures[key];self.phase_profiles.pop(key,None)
 def process_phase(self,s,row,registry,pipeline):
  self.collect_phases()
  key=(s['cohort_id'],row['case_id']);sid=source_pool.physical(s,row)
  if key in self.phase_futures:return False
  maximum=pipeline.get('processing_workers',1)
  if maximum==1:
   if self.phase_futures:return False
   self.case_tick(s,row);return True
  # A streaming NIfTI publication may overlap the next case's private fetch.
  # Keep the same case unique, NPZ materialization serial, and the existing
  # global/source ceilings plus other-cohort fairness below.
  cohort_maximum=2 if maximum>=3 and s['profile']=='nifti-v1' else 1
  if len(source_pool.routes(self,s))>1 and s['profile']=='nifti-v1':cohort_maximum=maximum
  if len(self.phase_futures)>=maximum or sum(k[0]==s['cohort_id'] for k in self.phase_futures)>=cohort_maximum:return False
  active_sources={source for _,source in self.phase_futures.values()}
  if sum(source==sid for _,source in self.phase_futures.values())>=(2 if maximum>=3 else 1):return False
  # NPZ rebuilding may materialize bounded arrays; keep only one such phase.
  if s['profile']=='npz-v1' and 'npz-v1' in self.phase_profiles.values():return False
  # Give an unserved source first use of a free worker before lending a second
  # worker to another source. Within each source, rotate between ready cohorts.
  rotate_cohort=self.phase_last.get(sid)==s['cohort_id']
  lend_second_worker=sid in active_sources
  unserved=set()
  if rotate_cohort or lend_second_worker:
   for cid,g in registry.items():
    if cid==s['cohort_id'] or any(k[0]==cid for k in self.phase_futures) or g.get('status')!='APPROVED' or not g.get('not_before',float('inf'))<=time.time()<g.get('expires_at',0):continue
    other=self.spec(cid)
    other_source=other.get('source_id','dicom193')
    if not ((rotate_cohort and other_source==sid) or (lend_second_worker and other_source not in active_sources)):continue
    try:state=self.ledger.state(cid)
    except CohortDenied as error:
     if str(error)=='UNKNOWN_COHORT':continue
     raise
    now=time.time()
    if state['cancelled'] or state['lease_until']<=now or not any(r['state'] in {'ACQUIRING','VERIFYING'} and not r.get('quarantined_by_operator') and r.get('source_retry_at',0)<=now for r in state['cases']):continue
    if other_source==sid:return False
    unserved.add(other_source)
    if len(unserved)>=maximum-len(self.phase_futures):return False
  if self.phase_pool is None:
   from concurrent.futures import ThreadPoolExecutor
   self.phase_pool=ThreadPoolExecutor(max_workers=3,thread_name_prefix='cohort-phase')
  with self.input_reservation_lock:
   if s['expires_at']<=time.time():return False
   self.phase_futures[key]=(self.phase_pool.submit(self.case_tick,s,dict(row)),sid)
   self.phase_last[sid]=s['cohort_id'];self.phase_profiles[key]=s['profile']
  return True
 def close(self):
  if self.phase_pool is not None:self.phase_pool.shutdown(wait=True)
  self.collect_phases()
 def tick(self):
  self.collect_phases();self.ingest();registry=read_json(self.c['registry'],root_owned=self.root_owned)['cohorts'];processed=False;steps=0;pipeline=batch_pipeline.policy(self.c);projection_usage=None
  cohort_ids=list(registry)[:128]
  if self.last_processed in cohort_ids:
   offset=cohort_ids.index(self.last_processed)+1;cohort_ids=cohort_ids[offset:]+cohort_ids[:offset]
  if self.c.get('site_source_id'):
   now=time.time()
   def deadline(cid):
    expires=registry[cid].get('expires_at')
    return expires if type(expires) is int and now<expires<=now+12*3600 else float('inf')
   # Stable sort preserves rotation among equal deadlines and later approvals.
   cohort_ids.sort(key=deadline)
  for cid in cohort_ids:
   g=registry[cid]
   try:
    clean=self.spec(cid,cleanup=True)
    if delivery.policy(self,clean):
     self.ledger.register(clean)
     for r in self.ledger.state(cid)['cases']:
      try:delivery.reclaim(self,clean,r)
      except (CohortDenied,OSError,ValueError,KeyError):
       if r.get('delivery_ack') and not r.get('cache_reclaimed'):
        r['cleanup_error']='RECLAMATION_REQUIRES_REVIEW';self.ledger.update(cid,r)
   except (CohortDenied,OSError,ValueError,KeyError):pass
   if g.get('status')!='APPROVED' or not g.get('not_before',float('inf'))<=time.time()<g.get('expires_at',0):continue
   try:
    s=self.spec(cid);self.ledger.register(s);state=self.ledger.state(cid)
    if not state['cancelled'] and state['lease_until']>time.time():
     source_contract.resume_review_holds(self,s);batch_pipeline.resume_idle_holds(self,s);batch_pipeline.resume_capacity_holds(self,s);batch_pipeline.observe_failed_windows(self,s);recover_reads(self,s);state=self.ledger.state(cid)
    if (not processed or pipeline and steps<pipeline['steps_per_tick']) and not state['cancelled'] and state['lease_until']>time.time():
     resource_blocked=any(r['state']=='HOLD' and r.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'} for r in state['cases'])
     # Drain already acquired work before trying a new admission. A lexically
     # earlier PENDING row must not block VERIFYING through its own cache gate.
     if not hasattr(self,'phase_checked'):self.phase_checked={}
     live={r['case_id'] for r in state['cases'] if r['state'] in {'ACQUIRING','VERIFYING'}}
     recent=self.phase_checked.setdefault(cid,{})
     for finished in recent.keys()-live:del recent[finished]
     candidates=sorted(state['cases'],key=lambda r:({'VERIFYING':0,'ACQUIRING':1}.get(r['state'],2),recent.get(r['case_id'],0)))
     cohort_steps=0
     for row in candidates:
      if getattr(self,'stop_event',None) is not None and self.stop_event.is_set():break
      if row.get('quarantined_by_operator') is True:continue
      if row['state']=='PENDING' and (resource_blocked or row.get('source_retry_at',0)>time.time()):continue
      if row['state'] in {'PENDING','ACQUIRING','VERIFYING'}:
       if pipeline and row['state'] in {'ACQUIRING','VERIFYING'}:
        if not self.process_phase(s,row,registry,pipeline):continue
        recent[row['case_id']]=time.monotonic()
       else:self.case_tick(s,row)
       processed=True;self.last_processed=cid;steps+=1;cohort_steps+=1
       if not pipeline or cohort_steps>=pipeline['steps_per_cohort'] or steps>=pipeline['steps_per_tick']:break
       if row['state']=='HOLD' and row.get('reason') in {'CLINICAL_QUEUE_BUSY','CAPACITY','COHORT_BUDGET'}:break
       if row['state']=='PENDING' and row.get('reason') in {'CACHE_BACKPRESSURE','SOURCE_BATCH_BACKPRESSURE','SOURCE_TRANSIENT'}:break
    if projection_usage is None and delivery.policy(self,s):projection_usage=delivery.cache_usage(self)
    self.emit(s,projection_usage)
   except (CohortDenied,ValueError,KeyError,OSError):logger.warning('COHORT_SCOPE_UNAVAILABLE')

def main():
 import argparse,signal
 p=argparse.ArgumentParser();p.add_argument('--config',default='/etc/research-cohort/config.json');args=p.parse_args()
 if os.geteuid()!=0:p.error('Trusted service identity required')
 os.umask(0o077);c=read_json(args.config,root_owned=True)
 with open(Path(c['state'])/'worker.lock','a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);worker=CohortWorker(c);worker.publication_fs_ready()
  stop=threading.Event();worker.stop_event=stop
  def shutdown(*_):stop.set()
  signal.signal(signal.SIGTERM,shutdown);signal.signal(signal.SIGINT,shutdown)
  heartbeat_stop=threading.Event();heartbeat=worker.start_heartbeat(heartbeat_stop)
  try:
   while not stop.is_set():
    try:
     # Root may admit another cohort while existing transfers are running.
     # Reload only bounded admission policy; live filesystem roots stay pinned.
     live=read_json(args.config,root_owned=True);worker.c['rolling_cache']=live.get('rolling_cache');worker.c['source_contracts']=live.get('source_contracts');worker.c['case_budget_policies']=live.get('case_budget_policies');worker.c['batch_pipeline']=live.get('batch_pipeline')
     worker.tick()
    except Exception:logger.error('COHORT_TICK_FAILED')
    stop.wait((batch_pipeline.policy(worker.c) or {}).get('tick_seconds',3))
  finally:
   worker.close()
   heartbeat_stop.set();heartbeat.join(timeout=10)
   if heartbeat.is_alive():logger.warning('COHORT_HEARTBEAT_STOP_PENDING')
if __name__=='__main__':main()
