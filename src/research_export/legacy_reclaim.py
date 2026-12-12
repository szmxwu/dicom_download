"""Root-selected ACKed local task copies; unlink only as their unprivileged owner.

Separate from clinical cleanup: no arbitrary paths, cache eviction, patient lookup,
task submission, cancellation, HTTP mutation or change to acquisition admission.
"""
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import time
import urllib.error
from pathlib import Path

from .cohorts import CohortDenied, atomic, identifier, read_json


def validate_policy(p):
 fields={'version','cohorts','source_id','results_root','source_uid','source_gid',
         'min_age_seconds','max_cases_per_run','target_free_bytes','expires_at'}
 if type(p)!=dict or type(p.get('version'))!=int or p['version'] not in {1,2}:
  raise CohortDenied('LEGACY_RECLAIM_POLICY')
 if p['version']==2:fields|={'results_owner_uid','results_owner_gid'}
 if set(p)!=fields:
  raise CohortDenied('LEGACY_RECLAIM_POLICY')
 roots={'/home/wmx/work/dicom_download_prod/results'}
 if p['version']==2:roots.add('/var/lib/dicom193-results-reclaim/results')
 automatic=p['version']==2 and p['cohorts']=='registered_acked_dicom193'
 if (p['source_id']!='dicom193' or p['results_root'] not in roots
     or not automatic and (type(p['cohorts'])!=list or not 1<=len(p['cohorts'])<=16)):
  raise CohortDenied('LEGACY_RECLAIM_POLICY')
 if not automatic:
  for cid in p['cohorts']:identifier(cid)
 for key,low,high in [('source_uid',1,65535),('source_gid',1,65535),
                      ('min_age_seconds',1800,86400),('max_cases_per_run',1,32),
                      ('target_free_bytes',80*1024**3,128*1024**3),('expires_at',1,2**40)]:
  if type(p[key])!=int or not low<=p[key]<=high:raise CohortDenied('LEGACY_RECLAIM_POLICY')
 if p['version']==2:
  for key in ['results_owner_uid','results_owner_gid']:
   if type(p[key])!=int or not 1<=p[key]<=65535:raise CohortDenied('LEGACY_RECLAIM_POLICY')
 return p


def receipt_proof(worker,s,row):
 """Re-check the durable proof even when private research copies are already gone."""
 if row.get('state')!='PUBLISHED' or not row.get('cache_reclaimed') or not row.get('delivery_ack'):
  return False
 for key in ['export_id','grant_id']:identifier(row[key])
 receipt=row['delivery_ack']
 if any(receipt.get(k)!=row[k] for k in ['export_id','grant_id','manifest_sha256']):
  raise CohortDenied('DELIVERY_SCOPE')
 grant=read_json(Path(worker.c['grant_directory'])/(row['grant_id']+'.json'),root_owned=worker.root_owned)
 if (grant.get('status')!='DELIVERED' or grant.get('parent_cohort')!=s['cohort_id']
     or grant.get('project_id')!=s['project_id'] or grant.get('certificate_sha256')!=s['certificate_sha256']
     or any(grant.get(k)!=row[k] for k in ['export_id','manifest_sha256'])):
  raise CohortDenied('DELIVERY_SCOPE')
 raw=(worker.paths(s,row)/'published-manifest.json').read_bytes()
 if hashlib.sha256(raw).hexdigest()!=row['manifest_sha256']:raise CohortDenied('CACHE_MANIFEST')
 manifest=json.loads(raw)
 if manifest.get('export_id')!=row['export_id'] or manifest.get('project_id')!=s['project_id']:
  raise CohortDenied('CACHE_MANIFEST')
 return True


def open_directory(path):
 """Every path component is opened without following symlinks."""
 path=Path(path)
 if not path.is_absolute() or '..' in path.parts:raise CohortDenied('LEGACY_RECLAIM_PATH')
 fd=os.open('/',os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 try:
  for part in path.parts[1:]:
   new=os.open(part,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
   os.close(fd);fd=new
  return fd
 except BaseException:os.close(fd);raise


def inspect_entry(parent,name,uid,dev,nodes,depth=0):
 info=os.stat(name,dir_fd=parent,follow_symlinks=False)
 nodes[0]+=1
 if nodes[0]>20000 or depth>32 or info.st_uid!=uid or info.st_dev!=dev:
  raise CohortDenied('LEGACY_RECLAIM_PATH')
 if stat.S_ISREG(info.st_mode):return info.st_size
 if not stat.S_ISDIR(info.st_mode):raise CohortDenied('LEGACY_RECLAIM_PATH')
 fd=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=parent)
 try:
  if (os.fstat(fd).st_dev,os.fstat(fd).st_ino)!=(info.st_dev,info.st_ino):
   raise CohortDenied('LEGACY_RECLAIM_CHANGED')
  return sum(inspect_entry(fd,n,uid,dev,nodes,depth+1) for n in os.listdir(fd))
 finally:os.close(fd)


def unlink_entry(parent,name,uid,dev,nodes,depth=0):
 """Never chmod: an ordinary file may have another cache hard link."""
 info=os.stat(name,dir_fd=parent,follow_symlinks=False);nodes[0]+=1
 if nodes[0]>20000 or depth>32 or info.st_uid!=uid or info.st_dev!=dev:
  raise CohortDenied('LEGACY_RECLAIM_PATH')
 if stat.S_ISREG(info.st_mode):os.unlink(name,dir_fd=parent);return
 if not stat.S_ISDIR(info.st_mode):raise CohortDenied('LEGACY_RECLAIM_PATH')
 fd=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=parent)
 try:
  if (os.fstat(fd).st_dev,os.fstat(fd).st_ino)!=(info.st_dev,info.st_ino):
   raise CohortDenied('LEGACY_RECLAIM_CHANGED')
  for child in os.listdir(fd):unlink_entry(fd,child,uid,dev,nodes,depth+1)
  os.fsync(fd)
 finally:os.close(fd)
 current=os.stat(name,dir_fd=parent,follow_symlinks=False)
 if (current.st_dev,current.st_ino)!=(info.st_dev,info.st_ino):raise CohortDenied('LEGACY_RECLAIM_CHANGED')
 os.rmdir(name,dir_fd=parent)


def delete_plan(plan):
 """Executed in a child after permanent uid/gid drop, never with root identity."""
 if os.getuid()==0 or os.getuid()!=plan['uid']:raise CohortDenied('LEGACY_RECLAIM_IDENTITY')
 task=plan['task_id']
 if not isinstance(task,str) or not re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',task):
  raise CohortDenied('SOURCE_JOB_ID')
 if plan['names']!=[task,'result_'+task+'.zip']:raise CohortDenied('LEGACY_RECLAIM_PATH')
 fd=open_directory(plan['root']);removed=[];skipped=[];logical=0
 try:
  root_info=os.fstat(fd)
  if (root_info.st_uid!=plan.get('root_uid',plan['uid']) or root_info.st_gid!=plan.get('root_gid',plan['gid'])
      or root_info.st_mode&0o002):raise CohortDenied('LEGACY_RECLAIM_PATH')
  for name in plan['names']:
   try:info=os.stat(name,dir_fd=fd,follow_symlinks=False)
   except FileNotFoundError:continue
   if time.time()-max(info.st_mtime,info.st_ctime)<plan['min_age_seconds']:
    skipped.append(name);continue
   size=inspect_entry(fd,name,plan['uid'],root_info.st_dev,[0])
   current=os.stat(name,dir_fd=fd,follow_symlinks=False)
   if (current.st_dev,current.st_ino,current.st_mtime_ns,current.st_ctime_ns)!=(info.st_dev,info.st_ino,info.st_mtime_ns,info.st_ctime_ns):
    raise CohortDenied('LEGACY_RECLAIM_CHANGED')
   unlink_entry(fd,name,plan['uid'],root_info.st_dev,[0]);os.fsync(fd)
   removed.append(name);logical+=size
 finally:os.close(fd)
 return {'removed':removed,'young':skipped,'logical_bytes':logical}


def run(worker,p,execute=None,*,other_ledgers=()):
 p=validate_policy(p)
 if time.time()>=p['expires_at']:raise CohortDenied('LEGACY_RECLAIM_EXPIRED')
 # A single task referenced by another cohort/case is never exclusive scratch.
 refs={}
 for ledger in (worker.ledger,*other_ledgers):
  with ledger.db() as db:
   for cid,body in db.execute('SELECT cohort,body FROM cases'):
    row=json.loads(body)
    if row.get('source_task_id'):refs.setdefault(row['source_task_id'],[]).append((cid,row['case_id']))
 result={'examined':0,'reclaimed_cases':0,'logical_bytes':0,'free_before':shutil.disk_usage(p['results_root']).free,'errors':0,'source_history_unavailable':0}
 cohorts=p['cohorts']
 if cohorts=='registered_acked_dicom193':
  with worker.ledger.db() as db:cohorts=[r[0] for r in db.execute('SELECT DISTINCT cohort FROM cases ORDER BY cohort LIMIT 129')]
  if len(cohorts)>128:raise CohortDenied('LEGACY_RECLAIM_POLICY')
 for cid in cohorts:
  s=worker.spec(cid,cleanup=True)
  automatic=p['version']==2 and p['cohorts']=='registered_acked_dicom193'
  if (not automatic and s.get('source_id','dicom193')!=p['source_id']) or s['backend']!='legacy_http':
   if p['version']==2 and p['cohorts']=='registered_acked_dicom193':continue
   raise CohortDenied('SOURCE_SCOPE')
  for row in worker.ledger.state(cid)['cases']:
   if result['examined']>=p['max_cases_per_run'] or shutil.disk_usage(p['results_root']).free>=p['target_free_bytes']:break
   if row.get('acquisition_source_id',s.get('source_id','dicom193'))!=p['source_id']:continue
   task=row.get('source_task_id','')
   if not re.fullmatch('[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',task) or refs.get(task)!=[(cid,row['case_id'])]:continue
   # Each fixed policy deletes only its own service identity's entries. A UID
   # transition must not let the first old-account entries starve the new one.
   if p['version']==2:
    fd=open_directory(p['results_root'])
    try:
     owners=[]
     for name in [task,'result_'+task+'.zip']:
      try:owners.append(os.stat(name,dir_fd=fd,follow_symlinks=False).st_uid)
      except FileNotFoundError:pass
     if not owners or any(uid!=p['source_uid'] for uid in owners):continue
    finally:os.close(fd)
   if not receipt_proof(worker,s,row):continue
   audit=worker.paths(s,row)/'legacy-results-reclaim.json'
   if audit.exists():
    prior=read_json(audit,root_owned=worker.root_owned)
    if (prior.get('state')=='RECLAIMED' and prior.get('task_id')==task
        and prior.get('manifest_sha256')==row['manifest_sha256']):continue
   result['examined']+=1
   try:status=worker.source_for(dict(s,source_id=p['source_id'])).status(task)
   except urllib.error.HTTPError as error:
    if error.code==404:status='missing'
    else:result['errors']+=1;continue
   except (OSError,ValueError,KeyError):result['errors']+=1;continue
   if status=='missing':result['source_history_unavailable']+=1
   # A restarted source loses its in-memory task history. Durable, verified
   # delivery ACK + manifest above already prove completion of this exact read.
   if status not in {'completed','missing'}:continue
   plan={'root':p['results_root'],'task_id':task,'names':[task,'result_'+task+'.zip'],
         'uid':p['source_uid'],'gid':p['source_gid'],'min_age_seconds':p['min_age_seconds']}
   if p['version']==2:plan.update(root_uid=p['results_owner_uid'],root_gid=p['results_owner_gid'])
   atomic(audit,{'state':'RECLAIMING','started_at':int(time.time()),'grant_id':row['grant_id'],
                 'manifest_sha256':row['manifest_sha256'],'task_id':task,'delivery_ack':row['delivery_ack']})
   if execute is None:
    child=subprocess.run([sys.executable,'-I','-c',
     "import sys,json;sys.path[:0]=['/opt/research-export/vendor','/opt/research-export'];from research_export.legacy_reclaim import delete_plan;print(json.dumps(delete_plan(json.load(sys.stdin))))"],
     input=json.dumps(plan),text=True,capture_output=True,timeout=120,user=p['source_uid'],group=p['source_gid'],extra_groups=[])
    if child.returncode:
     result['errors']+=1;atomic(audit,{'state':'REQUIRES_REVIEW','task_id':task,'observed_at':int(time.time())});continue
    outcome=json.loads(child.stdout)
   else:outcome=execute(plan)
   done=not outcome['young']
   atomic(audit,{'state':'RECLAIMED' if done else 'WAITING_MIN_AGE','task_id':task,
                 'manifest_sha256':row['manifest_sha256'],'delivery_ack':row['delivery_ack'],
                 'outcome':outcome,'finished_at':int(time.time())})
   if done:
    result['reclaimed_cases']+=1
   result['logical_bytes']+=outcome['logical_bytes']
 result['free_after']=shutil.disk_usage(p['results_root']).free
 return result


def main():
 import argparse
 import fcntl
 from .cohort_worker import CohortWorker
 from .cohorts import CohortLedger
 from .cohort_source import LegacySource
 from contextlib import contextmanager
 import sqlite3
 class ReadOnlyLedger:
  state=CohortLedger.state
  def __init__(self,path):self.path=path
  @contextmanager
  def db(self):
   db=sqlite3.connect('file:'+str(self.path)+'?mode=ro',uri=True,timeout=30)
   try:yield db
   finally:db.close()
 class Context:
  # No CohortWorker constructor: its recovery pass would alter live tasks.
  spec=CohortWorker.spec
  root_owned=True
  def __init__(self,c):
   self.c=c;self.root=Path(c['state']);self.ledger=ReadOnlyLedger(self.root/'cohorts.sqlite')
  def paths(self,s,row):
   path=self.root/'work'/identifier(s['cohort_id'])/identifier(row['case_id'])
   if not path.is_dir() or path.is_symlink():raise CohortDenied('CACHE_PATH')
   return path
  def source_for(self,s):return LegacySource(s.get('source_id','dicom193'))
 parser=argparse.ArgumentParser();parser.add_argument('--config',default='/etc/research-cohort/config.json')
 parser.add_argument('--other-config',action='append',default=[],
                     help='other live cohort ledgers sharing the source result directory')
 parser.add_argument('--policy',default='/etc/research-cohort/legacy-results-reclaim.json');args=parser.parse_args()
 if os.getuid()!=0:raise CohortDenied('ROOT_REQUIRED')
 os.umask(0o077)
 with open('/run/research-legacy-reclaim.lock','a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  c=read_json(args.config,root_owned=True);p=read_json(args.policy,root_owned=True)
  validate_policy(p)
  if time.time()>=p['expires_at']:
   print(json.dumps({'state':'EXPIRED_NO_OPERATION'}));return
  others=[Context(read_json(path,root_owned=True)).ledger for path in args.other_config]
  print(json.dumps(run(Context(c),p,other_ledgers=others)))


if __name__=='__main__':main()
