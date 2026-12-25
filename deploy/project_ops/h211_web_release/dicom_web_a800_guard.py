import json,os,sys,sqlite3,urllib.request,urllib.error,time,collections
from pathlib import Path
cfg=json.loads(Path('/code/worker.json').read_text())
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
def get(path):
 with opener.open('http://127.0.0.1:5005'+path,timeout=6) as r:return json.load(r)
def queue():
 d=get('/api/queue/status')
 return [d['max_concurrent'],d['running'],d['pending'],len(d['active_tasks']),len(d['pending_tasks'])]
ledgers=[(Path(cfg['state'])/'cohorts.sqlite',False)]
import collections,sqlite3,re,urllib.request,urllib.error,json,pwd,time,os,sys
from pathlib import Path
def read_ledger(p,legacy=False):
 pending=collections.Counter()
 sources=collections.Counter()
 entries={}
 refs=[]
 from contextlib import closing
 with closing(sqlite3.connect(p.as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
  db.execute('pragma query_only=ON')
  for st,raw,cancelled,lease,cid in db.execute('select a.state,a.body,c.cancelled,c.lease,a.cohort from cases a join cohorts c on a.cohort=c.id'):
   if legacy:
    spec=json.loads((p.parent/'specs'/(cid+'.json')).read_text())
    if spec.get('source_id','dicom193')!='dicom193':continue
   r=json.loads(raw)
   key=r.get('source_task_id') or ''
   if re.fullmatch(r'[0-9a-f-]{32,36}',key):
    entries[key]=(st,bool(r.get('source_manifest_sha256')),bool(r.get('delivery_ack')),bool(cancelled))
   if st in ('SUBMITTING','ACQUIRING') or st=='HOLD' and key and r.get('resume_state') in ('SUBMITTING','ACQUIRING'):
    if r.get('quarantined_by_operator') or r.get('source_terminal_failed_no_payload') is True: continue
    refs.append((key,st,bool(cancelled)))
    sources[(st,bool(cancelled),r.get('reason','') if re.fullmatch('[A-Z_]{1,70}',r.get('reason') or '') else 'other')]+=1
   if not cancelled and st in {'PENDING','SUBMITTING','ACQUIRING','VERIFYING','PUBLISHING','RECEIVING'}:
    pending[(st,bool(lease>time.time()),bool(key),bool(r.get('source_manifest_sha256')))]+=1
 print('ledger', 'legacy' if legacy else 'direct','refs',dict(sources),'inflight',dict(pending))
 return entries,refs

def reconcile(ledgers):
 tasks={}
 ready=True
 for p,legacy in ledgers:
  entries,refs=read_ledger(p,legacy)
  tasks.update(entries)
  checks=collections.Counter()
  for k,s,c in refs:
   if not k or not re.fullmatch(r'[0-9a-f-]{32,36}',k):v='missing id'
   else:
    try:v=get('/api/task/'+k+'/status')['status']
    except urllib.error.HTTPError as e:v=str(e.code)
   checks[(s,v,c)]+=1
   if v!='404':ready=False
  print('ref check',dict(checks))
 hist=get('/api/tasks/history?page_size=200')
 assert hist['total']==len(hist['tasks'])
 completed=collections.Counter()
 for h in hist['tasks']:
  e=tasks.get(h['task_id'])
  completed[(h['task_type'],h['status'],e)]+=1
  if h['status']=='completed' and h['task_type']!='upload' and (not e or not e[1]):ready=False
 print('history',dict(completed),'no live references at risk',ready)
 return ready

assert queue()==[3,0,0,0,0]
assert reconcile(ledgers)
assert queue()==[3,0,0,0,0]
print('READY')
