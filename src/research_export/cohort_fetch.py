"""Certificate-owning cohort follower. Only registered opaque IDs and approved child grants."""
import json,os,re,pwd,stat,secrets,threading,time,urllib.request,urllib.error
from functools import lru_cache
from pathlib import Path
from .cohorts import atomic,read_json,identifier,CohortDenied,SOURCES
from .fetch import NoRedirect,error_code,failure_diagnostic
from .case_outcomes import COMPLETE_STATES,verified_summary
from .direct_site import cohort_endpoint,tls_context

# Retained cohorts can each contain 1,000 published children. Their durable
# grants, batch IDs and ACK history exceed the generic 1 MiB reader.
FOLLOW_STATE_LIMIT=128*1024**2
GRANT_STATE_LIMIT=32*1024**2
ACTIVE_FOLLOW_LIMIT=8
# H217 retained registrations only. Keep in step with admission and the
# issuer's reservation ledger. This does not grant a live transfer slot.
COHORT_LIMIT=256
WAITING_FOR_SLOT='WAITING_FOR_SLOT'
ORDINARY_CASE_STATES=('PENDING','SUBMITTING','ACQUIRING','VERIFYING','PUBLISHING')
TRANSIENT_ERRORS={'SERVICE_UNAVAILABLE','UPSTREAM_UNAVAILABLE','RETRY_LATER','REQUEST_FAILED','COHORT_METADATA_NOT_READY'}
BLOCKING_ERRORS={'ACCESS_DENIED_OR_NOT_READY','MANIFEST_IDENTITY','TLS_CERTIFICATE_ERROR','VERSION_MISMATCH'}

def takes_follow_slot(row):
 return (row.get('follow') and row.get('command')!='cancel'
         and row.get('state') not in {'CANCELLED','EXPIRED','REVOKED','BLOCKED'}
         and (row.get('state')!='FAILED' or row.get('error') in TRANSIENT_ERRORS))

def direct_slot(scope):
 source=scope.get('source_id','dicom193')
 return source if scope.get('transport')=='direct-v1' and source in SOURCES else None

def follow_usage(registered,rows):
 shared=0
 direct=set()
 for cid,row in rows.items():
  if cid not in registered or not takes_follow_slot(row):continue
  site=direct_slot(registered[cid])
  if site and site not in direct:direct.add(site)
  else:shared+=1
 return shared,direct

def delivery_pending(row):
 status=row.get('source_status',{})
 if 'cache' not in status and row.get('source_state')!='COMPLETE_WITH_FAILURES':return False
 receipts=row.get('delivery_receipts',{})
 confirmed=set(status.get('delivery',{}).get('acknowledged_grants',[]))
 expected=set(row.get('batches',{}))
 if 'cache' in status:expected.update(child['grant_id'] for child in status.get('published',[]))
 return any(gid not in confirmed or receipts.get(gid,{}).get('state')!='CONFIRMED' for gid in expected)

def retrying_source_read(status):
 # An all-HOLD projection can be a short inter-attempt backoff. Only the
 # worker can confirm absence of a payload and submit the next read. Keep
 # polling and renewing its lease here, never create a second request.
 incidents=status.get('incidents')
 if not isinstance(incidents,list):return False
 return any(isinstance(i,dict) and i.get('state')=='HOLD'
            and i.get('reason')=='SOURCE_TASK_FAILED'
            and i.get('requires_action') is True and i.get('quarantined_by_operator') is False
            and i.get('retry_exhausted') is False and i.get('automatic_retry_limit')==3
            and type(i.get('automatic_retries_used')) is int and 0<=i['automatic_retries_used']<3
            for i in incidents)

def park_review_only(row):
 # Park only the ordinary work. Keep the source status, failure records, and
 # original proofs. Acknowledgements must agree on both ends before parking.
 if not row.get('follow') or row.get('command') or row.get('state')!='PARTIAL_REVIEW_REQUIRED':return False
 status=row.get('source_status',{})
 if type(status) is not dict or status.get('state')!='PARTIAL_REVIEW_REQUIRED' or status.get('reason')!='REVIEW_OR_RECONCILIATION_REQUIRED':return False
 counts=status.get('counts',{})
 fields=(*ORDINARY_CASE_STATES,'HOLD','PUBLISHED')
 if type(counts) is not dict or any(type(counts.get(k)) is not int or counts[k]<0 for k in fields):return False
 if not counts['HOLD'] or any(counts[k] for k in ORDINARY_CASE_STATES):return False
 if retrying_source_read(status):return False
 published={child['grant_id'] for child in status.get('published',[])}
 acks=set(status.get('delivery',{}).get('acknowledged_grants',[]))
 if len(published)!=counts['PUBLISHED'] or published!=set(row.get('batches',{})) or published!=acks:return False
 receipts=row.get('delivery_receipts',{})
 if any(receipts.get(gid,{}).get('state')!='CONFIRMED' for gid in published):return False
 row.update(follow=False,follow_pause='REVIEW_ONLY')
 return True

def read_client_snapshot(path,limit=2*1024**2):
 # atomic replacement can unlink an already-open old inode just before fstat.
 # Reopen the CURRENT snapshot; never accept a zero-link/unsafe old file or
 # relax read_json's permission, hardlink, size or type checks.
 for attempt in range(3):
  try:return read_json(path,limit)
  except CohortDenied as error:
   if str(error)!='UNTRUSTED_FILE' or attempt==2:raise

def _binding_identity(path):
 info=path.lstat()
 if (not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_mode&0o022
     or info.st_size>GRANT_STATE_LIMIT):
  raise CohortDenied('UNTRUSTED_FILE')
 return (info.st_dev,info.st_ino,info.st_size,info.st_ctime_ns,info.st_mtime_ns)

@lru_cache(maxsize=2)
def _binding_index(path,identity,scope_json,with_routes):
 # The daemon owns this directory and writes snapshots by atomic replacement.
 # Only parse/bind IDs here. No credential, lease or decision is cached.
 c=json.loads(scope_json)
 endpoints={}
 grants=dict(c['grants'])
 value=read_client_snapshot(path,GRANT_STATE_LIMIT)
 if type(value)!=dict or len(value)>128000:raise ValueError('invalid_grant')
 for gid,row in value.items():
  identifier(gid);identifier(row['export_id']);cid=identifier(row['cohort_id'])
  if cid not in c['cohorts'] or row['project_id']!=c['cohorts'][cid]['project_id']:raise ValueError('invalid_grant')
  if gid in grants and grants[gid]!=row['export_id']:raise ValueError('invalid_grant')
  if with_routes:
   endpoint=cohort_endpoint(c,c['cohorts'][cid])
   if gid in c['grants'] and endpoint!=c['server']:raise ValueError('invalid_grant')
   endpoints[gid]=endpoint
  grants[gid]=row['export_id']
 return grants,endpoints

def configured_grants(c, endpoints=None):
 if not c.get('cohorts'):return dict(c['grants'])
 path=Path(c['state'])/'cohort-grants.json'
 # Derive the key anew from the current protected config, including all
 # route and project bindings. Never return an index across a replacement.
 scope=json.dumps({k:c.get(k) for k in ('server','cohorts','grants')},sort_keys=True)
 for _ in range(3):
  try:identity=_binding_identity(path)
  except FileNotFoundError:return dict(c['grants'])
  grants,routes=_binding_index(path,identity,scope,endpoints is not None)
  try:
   if _binding_identity(path)!=identity:continue
  except FileNotFoundError:continue
  if endpoints is not None:endpoints.update(routes)
  return grants.copy()
 raise CohortDenied('UNTRUSTED_FILE')

class CohortFollower:
 def __init__(self,queue):
  self.queue=queue;self.lock=threading.RLock();self.thread=None;self.lease_refresh_at={}
  self.lease_io_lock=threading.Lock();self.lease_thread=None;self.lease_health={'updated_at':0}
 def renew_lease(self,cid):
  with self.lease_io_lock:
   if time.monotonic()<self.lease_refresh_at.get(cid,0):return
   self.request(cid,'lease',secrets.token_hex(16));self.lease_refresh_at[cid]=time.monotonic()+120
 def renew_due_leases(self):
  # Renewal within the original approval must not wait for local fsync, ACKs,
  # expansion, or the follower's mutation lock. Cancellation/revocation and
  # the fixed server deadline are still enforced by the source controller.
  c,_,rows=self.store();renewed=0;errors=0
  for cid,row in rows.items():
   if cid not in c.get('cohorts',{}) or not takes_follow_slot(row) or row.get('state')=='FAILED':continue
   try:self.renew_lease(cid);renewed+=1
   except Exception:errors+=1
  self.lease_health={'updated_at':int(time.time()),'following':renewed,'errors':errors}
  return dict(self.lease_health)
 def settings(self,cid):
  c=json.loads(self.queue.config.read_text());identifier(cid)
  if type(c.get('cohorts'))!=dict or len(c['cohorts'])>COHORT_LIMIT or cid not in c['cohorts']:raise ValueError('unknown_grant')
  sid=c['cohorts'][cid].get('source_id','dicom193')
  if type(sid)!=str or sid not in SOURCES:raise ValueError('manifest_identity')
  endpoint=cohort_endpoint(c,c['cohorts'][cid]);context=tls_context(c,endpoint)
  opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=context),NoRedirect())
  return dict(c,server=endpoint),opener
 def request(self,cid,action=None,rid=None,delivery=None):
  c,opener=self.settings(cid);path='/v1/cohorts/'+cid+('/'+action if action else '')
  body=json.dumps({'request_id':rid,**(delivery or {})}).encode() if action else None
  attempts=3 if action is None else 1
  for attempt in range(attempts):
   try:
    with opener.open(urllib.request.Request(c['server']+path,data=body,headers={'Content-Type':'application/json'}),timeout=20) as r:raw=r.read(2*1024**2+1)
    break
   except urllib.error.HTTPError as error:
    # Re-read only the same authenticated metadata endpoint. No action or
    # artifact is retried here; persistent denials remain denied.
    if action is not None or error.code!=404 or attempt==attempts-1:raise
    error.close()
  if len(raw)>2*1024**2:raise ValueError('manifest_limit')
  value=json.loads(raw)
  if type(value)!=dict or value.get('cohort_id')!=cid:raise ValueError('manifest_identity')
  return value
 def store(self):
  c=json.loads(self.queue.config.read_text());path=Path(c['state'])/'cohort-following.json'
  rows=read_client_snapshot(path,FOLLOW_STATE_LIMIT) if path.exists() else {}
  if type(rows)!=dict or len(rows)>COHORT_LIMIT:raise ValueError('cohort_state_invalid')
  return c,path,rows
 def health(self):
  c=json.loads(self.queue.config.read_text());path=Path(c['state'])/'cohort-health.json'
  value=read_client_snapshot(path,16384) if path.exists() else {'state':'STARTING','updated_at':0}
  value['lease_heartbeat']=dict(self.lease_health)
  return value
 def record_health(self,state,summary=None,error=None):
  c=json.loads(self.queue.config.read_text());value={'state':state,'updated_at':int(time.time())}
  if summary is not None:value.update(summary)
  if error is not None:value.update(error=error_code(error),diagnostic=failure_diagnostic(error))
  atomic(Path(c['state'])/'cohort-health.json',value)
 def retry(self,row,error):
  code=error_code(error);row['attempts']=row.get('attempts',0)+1
  transient=code in TRANSIENT_ERRORS
  row.update(error=code,state='BLOCKED' if code in BLOCKING_ERRORS else 'RETRY_WAIT' if transient or row['attempts']<3 else 'FAILED',failure_diagnostic=failure_diagnostic(error))
  row['retry_at']=time.time()+min(120,5*2**min(row['attempts']-1,5))
 def transfer_state(self,row):
  if row.get('source_state') not in COMPLETE_STATES or row.get('state') in {'CANCELLED','QUEUED',WAITING_FOR_SLOT}:return
  ids=list(row.get('batches',{}).values())
  if row.get('source_state')=='COMPLETE_WITH_FAILURES':
   outcomes=verified_summary(row.get('source_status',{}))
   if len(ids)!=outcomes['succeeded']:raise ValueError('manifest_identity')
  if not ids and row.get('source_state')=='COMPLETE':row['state']='FETCHING';return
  with self.queue.db() as db:
   states=[db.execute('SELECT state FROM jobs WHERE job_id=?',(jid,)).fetchone() for jid in ids]
  if any(x is None for x in states):row.update(state='BLOCKED',error='TRANSFER_STATE_UNAVAILABLE')
  elif all(x[0]=='SUCCEEDED' for x in states):
   if delivery_pending(row):row['state']='FETCHING'
   else:row['state']='ACCEPTED_WITH_FAILURES' if row.get('source_state')=='COMPLETE_WITH_FAILURES' else 'ACCEPTED'
   row.pop('error',None)
  elif any(x[0] in {'BLOCKED','FAILED','INTERRUPTED'} for x in states):row.update(state='BLOCKED',error='TRANSFER_REQUIRES_REVIEW')
  else:row['state']='FETCHING'
 def call(self,request):
  if type(request)!=dict or set(request)!={'operation','cohort_id'}:raise ValueError('operation_denied')
  action={'cohort_start':'start','cohort_status':None,'cohort_cancel':'cancel','cohort_resume':'resume'}.get(request['operation'],'INVALID')
  if action=='INVALID':raise ValueError('operation_denied')
  cid=identifier(request['cohort_id']);c=json.loads(self.queue.config.read_text())
  if cid not in c.get('cohorts',{}):raise ValueError('unknown_grant')
  if action is None:
   # The follower may hold its mutation lock across durable ACK/network work.
   # Status reads a complete atomic snapshot without waiting for that work or
   # rewriting history. Local transfer aggregation changes only this reply.
   c,path,allrows=self.store();row=allrows.get(cid,{'cohort_id':cid,'state':'NOT_STARTED','attempts':0})
   self.transfer_state(row)
   return row
  with self.lock:
   c,path,allrows=self.store();row=allrows.get(cid,{'cohort_id':cid,'state':'NOT_STARTED','attempts':0})
   if row.get('state')=='CANCELLED' or row.get('command')=='cancel':
    if action=='cancel':return row
    raise ValueError('operation_denied')
   # Starting an already accepted local intent is idempotent. Never replace
   # its source command ID, batch IDs, ACKs or a pending cancellation.
   if action=='start' and cid in allrows and row.get('state')!='NOT_STARTED':
    if row.get('follow') or row.get('follow_pause') or row.get('source_state') in COMPLETE_STATES:return row
   if action in {'start','resume'} and row.get('state')==WAITING_FOR_SLOT:return row
   if cid not in allrows and len(allrows)>=COHORT_LIMIT:raise ValueError('cohort_state_limit')
   waiting=False
   if action in {'start','resume'} and not takes_follow_slot(row):
    registered=c.get('cohorts',{})
    shared,direct=follow_usage(registered,allrows)
    site=direct_slot(registered[cid])
    waiting=((shared>=ACTIVE_FOLLOW_LIMIT and (not site or site in direct))
             or any(r.get('state')==WAITING_FOR_SLOT for k,r in allrows.items() if k in registered))
   row.update(command=action,request_id=secrets.token_hex(16),state=WAITING_FOR_SLOT if waiting else 'QUEUED',
              attempts=0,follow=action!='cancel' and not waiting)
   for key in ('error','retry_at','failure_diagnostic','follow_pause','follow_queued_at'):row.pop(key,None)
   if waiting:row['follow_queued_at']=time.time()
   allrows[cid]=row;atomic(path,allrows)
  return row
 def schedule_followers(self,c,rows):
  registered=c.get('cohorts',{})
  changed=False
  active={}
  pending=[]
  for cid,row in rows.items():
   if cid not in registered:continue
   if park_review_only(row):changed=True
   source=registered[cid].get('source_id','dicom193')
   if takes_follow_slot(row):active[source]=active.get(source,0)+1
   elif row.get('state')==WAITING_FOR_SLOT and row.get('command') in {'start','resume'}:
    pending.append((cid,source,row))
  pool_load,direct=follow_usage(registered,rows)
  # One direct cohort per source is independent of the shared relay backlog.
  # Use the oldest waiting cohort for each available direct slot.
  for item in sorted(pending,key=lambda x:(x[2]['follow_queued_at'],x[0])):
   cid,source,row=item
   site=direct_slot(registered[cid])
   if not site or site in direct:continue
   pending.remove(item)
   row.update(state='QUEUED',follow=True)
   row.pop('follow_queued_at')
   direct.add(site)
   active[source]=active.get(source,0)+1
   changed=True
  # Within one source, preserve enqueue order. Prefer sources with fewer
  # working cohorts so an existing backlog cannot starve another server.
  for _ in range(min(len(pending),max(0,ACTIVE_FOLLOW_LIMIT-pool_load))):
   item=min(pending,key=lambda x:(active.get(x[1],0),x[2]['follow_queued_at'],x[0]))
   pending.remove(item)
   _,source,row=item
   row.update(state='QUEUED',follow=True)
   row.pop('follow_queued_at')
   active[source]=active.get(source,0)+1
   changed=True
  return changed
 def verify_delivery(self,child,jid,c):
  gid=child['grant_id']
  with self.queue.db() as db:
   parent=db.execute('SELECT state,payload FROM jobs WHERE job_id=? AND grant_id=?',(jid,gid)).fetchone()
   children=db.execute('SELECT state,payload FROM jobs WHERE batch_id=? AND grant_id=?',(jid,gid)).fetchall()
  if not parent or parent[0]!='SUCCEEDED':return False
  batch=json.loads(parent[1])
  if not children or len(children)!=batch.get('total') or any(x[0]!='SUCCEEDED' for x in children):raise ValueError('manifest_identity')
  for _,raw in children:
   job=json.loads(raw);p=Path(job['path'])
   if p.parent!=Path(c['downloads'])/child['export_id'] or not p.name.startswith(job['artifact_id']+'.'):raise ValueError('manifest_identity')
   fd=os.open(p,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
   try:
    st=os.fstat(fd)
    if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or st.st_uid!=os.getuid() or st.st_mode&0o022:raise ValueError('manifest_identity')
    if job.get('verified_file')!={k:getattr(st,'st_'+k) for k in ['dev','ino','size','mtime_ns','ctime_ns']}:raise ValueError('manifest_identity')
    if 'total_bytes' in job and st.st_size!=job['total_bytes']:raise ValueError('manifest_identity')
    if not re.fullmatch('[0-9a-f]{64}',job.get('sha256','')):raise ValueError('manifest_identity')
    os.fsync(fd)
   finally:os.close(fd)
  d=os.open(Path(c['downloads'])/child['export_id'],os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
  try:os.fsync(d)
  finally:os.close(d)
  return True
 def acknowledge_deliveries(self,cid,row,path,rows):
  status=row.get('source_status',{})
  if 'cache' not in status or row.get('state')=='CANCELLED':return
  confirmed=set(status.get('delivery',{}).get('acknowledged_grants',[]));c=json.loads(self.queue.config.read_text());sent=0;delivery_error=None
  for child in status.get('published',[]):
   gid=child['grant_id'];jid=row.get('batches',{}).get(gid)
   if not jid:continue
   receipts=row.setdefault('delivery_receipts',{});rec=receipts.get(gid)
   if gid in confirmed:
    if rec:rec['state']='CONFIRMED'
    continue
   if rec and rec.get('next_at',0)>time.time():continue
   try:
    if not self.verify_delivery(child,jid,c):continue
   except (OSError,ValueError,KeyError) as error:
    delivery_error=error_code(error)
    continue
   rec=rec or {'request_id':secrets.token_hex(16),'state':'PENDING','attempts':0}
   receipts[gid]=rec;rec['attempts']+=1;rec['next_at']=int(time.time())+30
   # Persist the same confirmation ID before the externally visible request.
   atomic(path,rows)
   try:
    self.request(cid,'delivered',rec['request_id'],delivery={k:child[k] for k in ['grant_id','export_id','manifest_sha256']})
    rec['state']='SUBMITTED';rec.pop('error',None)
   except Exception as error:rec['error']=error_code(error)
   sent+=1
   if sent>=4:break
  return delivery_error

 def tick(self):
  with self.lock:
   c,path,rows=self.store()
   if self.schedule_followers(c,rows):atomic(path,rows)
   for cid,row in rows.items():
    if row.get('state')==WAITING_FOR_SLOT or row.get('follow_pause')=='REVIEW_ONLY':continue
    if not row.get('follow') and not row.get('command'):
     if row.get('state') in {'CANCELLED','EXPIRED'}:continue
     if row.get('state') in {'ACCEPTED','ACCEPTED_WITH_FAILURES'} and not delivery_pending(row):continue
    self.transfer_state(row)
    if row.get('state')=='FAILED' and row.get('follow') and row.get('error') in TRANSIENT_ERRORS:
     row['state']='RETRY_WAIT'
    if row.get('state')=='RETRY_WAIT' and row.get('retry_at',0)>time.time():continue
    # Renew before ACK bookkeeping and manifest expansion. A short lease is
    # maintained by this daemon inside the original long-lived approval.
    if cid in c.get('cohorts',{}) and takes_follow_slot(row):
     try:
      if time.monotonic()>=self.lease_refresh_at.get(cid,0):
       self.renew_lease(cid)
     except Exception as error:
      self.retry(row,error);atomic(path,rows);continue
    can_ack=(row.get('state') not in {'CANCELLED','BLOCKED'} or
             row.get('error') in {'TRANSFER_REQUIRES_REVIEW','TRANSFER_STATE_UNAVAILABLE'})
    if cid in c.get('cohorts',{}) and can_ack:
     try:
      if not row.get('follow') and any(x.get('state')!='CONFIRMED' for x in row.get('delivery_receipts',{}).values()):
       row['source_status']=self.request(cid)
      error=self.acknowledge_deliveries(cid,row,path,rows)
      if error:row['delivery_error']=error
      else:row.pop('delivery_error',None)
      if not row.get('follow'):self.transfer_state(row)
     except Exception as error:row['delivery_error']=error_code(error)
    if cid not in c.get('cohorts',{}) or (not takes_follow_slot(row) and row.get('command')!='cancel'):
     atomic(path,rows);continue
    try:
     if row.get('command'):
      self.request(cid,row['command'],row['request_id']);row.pop('command');row['state']='FOLLOWING'
     if not row.get('follow'):row['state']='CANCELLED';continue
     if time.monotonic()>=self.lease_refresh_at.get(cid,0):
      self.renew_lease(cid)
     status=self.request(cid)
     if status.get('project_id')!=c['cohorts'][cid]['project_id'] or status.get('source_id','dicom193')!=c['cohorts'][cid].get('source_id','dicom193'):raise ValueError('manifest_identity')
     published=status.get('published',[])
     if type(published)!=list or len(published)>1000:raise ValueError('manifest_limit')
     gp=Path(c['state'])/'cohort-grants.json';existed=gp.exists();grants=read_client_snapshot(gp,GRANT_STATE_LIMIT) if existed else {};previous=dict(grants);pending=[]
     for child in published:
      if type(child)!=dict or set(child)!={'export_id','grant_id','manifest_sha256'}:raise ValueError('manifest_identity')
      gid=identifier(child['grant_id']);eid=identifier(child['export_id'])
      if not re.fullmatch(r'[0-9a-f]{64}',child['manifest_sha256']):raise ValueError('manifest_identity')
      bound={'cohort_id':cid,'project_id':status['project_id'],'export_id':eid,'manifest_sha256':child['manifest_sha256']}
      if gid in grants and grants[gid]!=bound:raise ValueError('manifest_identity')
      grants[gid]=bound
      if gid not in row.get('batches',{}):pending.append(gid)
     if len(grants)>128000:raise ValueError('job_limit')
     if not existed or grants!=previous:atomic(gp,grants)
     for gid in pending:
      uid=pwd.getpwnam(c['clients'][0]).pw_uid
      result=self.queue.call({'operation':'batch','grant_id':gid},uid)
      row.setdefault('batches',{})[gid]=result['job_id']
     row.update(state=status['state'],source_state=status['state'],source_status=status,attempts=0,updated_at=int(time.time()));row.pop('error',None)
     row.pop('retry_at',None);row.pop('failure_diagnostic',None)
     if status['state'] in COMPLETE_STATES|{'CANCELLED','EXPIRED'}:row['follow']=False
     self.transfer_state(row)
     park_review_only(row)
    except Exception as error:
     self.retry(row,error)
    finally:atomic(path,rows)
   return {'cohorts':len(rows),'active_following':sum(bool(takes_follow_slot(r)) for k,r in rows.items() if k in c.get('cohorts',{})),
           'waiting_for_slot':sum(r.get('state')==WAITING_FOR_SLOT for r in rows.values()),
           'review_only':sum(r.get('follow_pause')=='REVIEW_ONLY' for r in rows.values()),
           'retrying':sum(r.get('state')=='RETRY_WAIT' for r in rows.values()),'blocked':sum(r.get('state') in {'BLOCKED','FAILED'} for r in rows.values())}
 def start(self):
  def leases():
   while not self.queue.shutdown.is_set():
    try:self.renew_due_leases()
    except Exception:self.lease_health={'updated_at':int(time.time()),'errors':1}
    self.queue.shutdown.wait(30)
  self.lease_thread=threading.Thread(target=leases,name='cohort-lease',daemon=True);self.lease_thread.start()
  def loop():
   while not self.queue.shutdown.is_set():
    try:
     summary=self.tick();self.record_health('DEGRADED' if summary['retrying'] or summary['blocked'] else 'READY',summary)
    except Exception as error:
     import logging
     logging.getLogger('DICOMApp').error('COHORT_FOLLOWER_STATE_UNAVAILABLE')
     try:self.record_health('RETRY_WAIT',error=error)
     except Exception:logging.getLogger('DICOMApp').error('COHORT_HEALTH_STORE_UNAVAILABLE')
    interval=json.loads(self.queue.config.read_text()).get('cohort_poll_seconds',30)
    if type(interval)!=int or not 2<=interval<=30:raise ValueError('cohort_poll_interval')
    self.queue.shutdown.wait(interval)
  self.thread=threading.Thread(target=loop,daemon=True);self.thread.start()
