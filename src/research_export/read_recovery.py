"""Bounded retries of the same approved read, never unknown publication writes."""
import json,os,time,stat,zipfile
from .cohorts import read_json
from . import source_pool
from .cohort_source import FAILURE_MESSAGES

def recover_missing_queue_result(worker,s,row):
 """Older workers collapsed pre-import source 404s into a generic HOLD."""
 from . import batch_pipeline
 from .cohorts import CohortDenied,atomic
 if (row['state']!='HOLD' or row.get('reason')!='SOURCE_OR_REVIEW_REJECTED'
     or row.get('resume_state')!='ACQUIRING' or row.get('quarantined_by_operator')
     or row.get('channel_retries',0)>=3 or row.get('queue_result_check_after',0)>time.time()
     or row.get('retained_source_error') or not batch_pipeline.queue_only_input(worker,s,row)):
  return
 source=source_pool.client(worker,s,row)
 task=row['source_task_id']
 if not hasattr(source,'describe') or not hasattr(source,'expanded_size'):return
 try:
  status=source.status(task)
  if status=='completed':
   version=source.describe(task,s['max_case_bytes'])
   source.expanded_size(version,s['max_case_bytes'])
  if status!='missing':
   row['queue_result_check_after']=int(time.time())+3600
   worker.ledger.update(s['cohort_id'],row)
   return
 except (OSError,ValueError) as error:
  if not isinstance(error,CohortDenied) or str(error)!='SOURCE_READ_LOST':
   if isinstance(error,CohortDenied) and str(error) in {'SOURCE_VERSION_OR_SIZE','SOURCE_VERSION_CHANGED','SOURCE_SIZE','SOURCE_ZIP_METADATA','ARCHIVE_ENTRY_LIMIT'}:
    row['retained_source_error']=str(error)
   else:row['queue_result_check_after']=int(time.time())+300
   worker.ledger.update(s['cohort_id'],row)
   return
 path=worker.paths(s,row)
 atomic(path/'lost-source-output.json',{'cohort_id':s['cohort_id'],'case_id':row['case_id'],'source_task_id':task,'observed_at':int(time.time())})
 row.update(reason='SOURCE_TASK_FAILED',resume_state='ACQUIRING')
 worker.ledger.update(s['cohort_id'],row)


def recover_reads(worker,s):
 count=0
 for row in worker.ledger.state(s['cohort_id'])['cases']:
  recover_missing_queue_result(worker,s,row)
  if row['state']=='HOLD' and row.get('reason')=='RECONCILE_REQUIRED' and row.get('resume_state')=='SUBMITTING' and s['backend']=='legacy_http':
   names=['source_task_id','source_manifest_sha256','export_id','grant_id','delivery_ack','cache_reclaimed']
   path=worker.paths(s,row)
   if (row.get('submission_read_retry') or row.get('quarantined_by_operator') or any(row.get(k) for k in names)
       or any(os.path.lexists(path/n) for n in ['source','source.zip','source.partial','source-manifest.json','published-manifest.json'])):continue
   from . import batch_pipeline
   try:batch_pipeline.source_admission(worker,s,row)
   except (OSError,ValueError):continue
   new=dict(row,state='PENDING',submission_read_retry=True);new.pop('reason',None);new.pop('resume_state',None)
   worker.ledger.update(s['cohort_id'],new);count+=1;continue
  if (row['state']!='HOLD' or row.get('reason')!='SOURCE_TASK_FAILED' or row.get('quarantined_by_operator')):continue
  if row.get('source_failure_for_task')!=row.get('source_task_id'):
   describe=getattr(source_pool.client(worker,s,row),'failure_code',None)
   try:code=describe(row['source_task_id']) if callable(describe) else 'SOURCE_TASK_FAILED'
   except (OSError,ValueError):code=None
   if code in FAILURE_MESSAGES:
    row=dict(row,source_failure_code=code,source_failure_for_task=row['source_task_id']);worker.ledger.update(s['cohort_id'],row)
  retries=row.get('channel_retries',0)
  if type(retries)!=int or not 0<=retries<3:continue
  if any(row.get(k) for k in ['source_manifest_sha256','export_id','grant_id','delivery_ack','cache_reclaimed']):continue
  path=worker.paths(s,row);proof=path/'terminal-source-failure.json'
  if any(os.path.lexists(path/n) for n in ['source','source.zip','source-manifest.json','published-manifest.json']):continue
  prior=read_json(proof,4096,root_owned=worker.root_owned) if proof.exists() else {}
  if prior.get('source_task_id')!=row.get('source_task_id'):
   # A lost source process may leave only our private transport prefix. It is
   # not a committed clinical/research artifact and never resets source debit.
   lost=path/'lost-source-output.json';record=read_json(lost,4096,root_owned=worker.root_owned) if lost.exists() else {}
   if record.get('source_task_id')==row.get('source_task_id') and record.get('cohort_id')==s['cohort_id'] and record.get('case_id')==row['case_id']:status='missing'
   else:
    try:status=source_pool.client(worker,s,row).status(row['source_task_id'])
    except (OSError,ValueError):continue
   if status not in {'failed','missing'}:continue
   partial=path/'source.partial';version=path/'source.version.json';discarded=0
   if partial.exists():
    if not version.exists():continue
    binding=read_json(version,4096,root_owned=worker.root_owned);info=partial.lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=os.getuid() or binding.get('task_id')!=row['source_task_id']
        or type(binding.get('bytes')) is not int or not 0<=info.st_size<=binding['bytes']<=s['max_case_bytes']):continue
    if info.st_size==binding['bytes'] and zipfile.is_zipfile(partial):
     fd=os.open(partial,os.O_RDONLY|os.O_NOFOLLOW)
     try:os.fsync(fd)
     finally:os.close(fd)
     partial.rename(path/'source.zip');new=dict(row,state='ACQUIRING');new.pop('reason',None);new.pop('resume_state',None);worker.ledger.update(s['cohort_id'],new);count+=1;continue
    discarded=info.st_size;partial.unlink()
   from .cohorts import atomic
   atomic(proof,{'cohort_id':s['cohort_id'],'case_id':row['case_id'],'source_task_id':row['source_task_id'],'source_status':status,'observed_at':int(time.time()),'local_payload_absent':True,'discarded_private_partial_bytes':discarded})
  evidence=read_json(proof,4096,root_owned=worker.root_owned)
  if (evidence.get('source_status') not in {'failed','missing'} or evidence.get('cohort_id')!=s['cohort_id'] or evidence.get('case_id')!=row['case_id']
      or evidence.get('source_task_id')!=row.get('source_task_id') or evidence.get('local_payload_absent') is not True
      or time.time()<evidence.get('observed_at',time.time())+min(300,30*2**retries)):continue
  history=list(row.get('source_attempt_history',[]))
  if len(history)>=8:continue
  history.append({'task_id':row['source_task_id'],'status':evidence['source_status'],'recovered_at':int(time.time()),'basis':'SAME_APPROVED_READ_BOUNDED_RECOVERY'})
  version=path/'source.version.json'
  if version.exists():
   old=read_json(version,4096,root_owned=worker.root_owned)
   if old.get('task_id')!=row['source_task_id']:continue
   version.rename(path/('attempt_'+str(retries+1)+'.version.json'))
  new=dict(row)
  for name in ['source_task_id','submitted_at','source_queue_only','source_terminal_failed_no_payload','source_input_version','source_input_expanded_bytes','reason','resume_state']:new.pop(name,None)
  new.update(state='PENDING',channel_retries=retries+1,source_attempt_history=history)
  worker.ledger.update(s['cohort_id'],new);count+=1
 return count
