"""Apply only a checked Web file delta to the existing A800 container."""
import base64,hashlib,json,os,stat,subprocess,sys,tempfile,time,urllib.request,fcntl
from pathlib import Path
os.umask(0o077)
ROOT=Path.home()/'dicom_download'
APP=ROOT/'app'
WEB='dicom-download-a800'
WORKER='dicom-research-direct-worker'
GATEWAY='dicom-research-direct-gateway'
p=json.load(sys.stdin)
def sha(b):return hashlib.sha256(b).hexdigest()
def run(*a,body=None,timeout=75):
 r=subprocess.run(a,input=body,capture_output=True,text=True,timeout=timeout)
 if r.returncode:raise RuntimeError('COMMAND_FAILED_'+a[0])
 return r.stdout
def inspect(name):return json.loads(run('docker','inspect',name))[0]
def filehash(n):
 f=APP/n
 if f.resolve()!=f or not f.is_file():return None
 return sha(f.read_bytes())
def matches(expected):return all(filehash(n)==h for n,h in expected.items())
def queue():
 o=urllib.request.build_opener(urllib.request.ProxyHandler({}))
 with o.open('http://127.0.0.1:5005/api/queue/status',timeout=6) as r:q=json.load(r)
 return q
def idle():
 q=queue()
 if q['running'] or q['pending'] or q['active_tasks'] or q['pending_tasks']:return False
 if run('ss','-Htn','state','established','sport','=',':5005').strip():return False
 try:
  r=run('docker','exec','-i',WORKER,'python','-I','-B','-',body=p['guard'],timeout=35)
  return r.strip().endswith('READY')
 except RuntimeError:return False
def atomic(f,raw):
 s=f.stat()
 fd,tmp=tempfile.mkstemp(dir=f.parent,prefix='.dicom-release-')
 try:
  with os.fdopen(fd,'wb') as o:
   os.fchmod(o.fileno(),stat.S_IMODE(s.st_mode));o.write(raw);o.flush();os.fsync(o.fileno())
  os.replace(tmp,f)
 finally:Path(tmp).unlink(missing_ok=True)
def result(state,**v):print(json.dumps(dict(state=state,**v)),flush=True)
def main():
 assert APP.resolve()==APP and set(p['updates'])==set(p['baseline'])==set(p['target'])
 raw={n:base64.b64decode(x,validate=True) for n,x in p['updates'].items()}
 for n,b in raw.items():
  if sha(b)!=p['target'][n] or not (APP/n).resolve().is_relative_to(APP):raise RuntimeError('PATCH_HASH')
  if n.endswith('.py'):compile(b,n,'exec')
  elif n.endswith('.json'):json.loads(b)
  else:raise RuntimeError('PATCH_TYPE')
 init=inspect(WEB);ident=init['Id'];protected={n:inspect(n)['State']['StartedAt'] for n in (WORKER,GATEWAY)}
 limits={k:init['HostConfig'][k] for k in ('NanoCpus','Memory','MemorySwap','PidsLimit')}
 assert init['State']['Running'] and [(m['Source'],m['Destination']) for m in init['Mounts']]==[(str(APP),'/app')]
 full_target=p['full_target'];full_baseline={**full_target,**p['baseline']}
 if matches(full_target):
  q=queue();result('APPLIED',already_present=True,queue_running=q['running'],queue_pending=q['pending'],release=p['release']);return
 if not matches(full_baseline):result('BASELINE_CHANGED');return
 if not idle():result('WAITING_BUSY');return
 b=ROOT/'backups'/('web-'+p['release'])
 b.mkdir(mode=0o700,parents=True,exist_ok=True)
 for n,h in p['baseline'].items():
  f=b/n;f.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
  if not f.exists():f.write_bytes((APP/n).read_bytes())
  assert sha(f.read_bytes())==h
 if not idle() or not matches(full_baseline):result('WAITING_BUSY');return
 def stop():
  old=inspect(ident)['State']['Pid']
  run('docker','stop','--time','60',ident,timeout=80)
  v=inspect(ident)['State'];assert not v['Running'] and v['Pid']==0 and not v['OOMKilled']
  assert not Path('/proc',str(old)).exists()
 def start():
  run('docker','start',ident)
  for _ in range(90):
   try:
    q=queue();v=inspect(ident)
    if q['max_concurrent']==3 and v['State']['Running'] and not v['State']['OOMKilled'] and all(v['HostConfig'][k]==x for k,x in limits.items()):return q
   except Exception:pass
   time.sleep(1)
  raise RuntimeError('HEALTH_FAILED')
 try:
  stop()
  assert matches(p['baseline'])
  for n,data in raw.items():atomic(APP/n,data)
  assert matches(full_target)
  q=start()
  assert all(inspect(n)['State']['StartedAt']==s for n,s in protected.items())
  result('APPLIED',release=p['release'],queue_running=q['running'],queue_pending=q['pending'],worker_and_gateway_preserved=True,backup=str(b))
 except Exception:
  # Only restore this frozen delta; never reset queues or unrelated containers.
  if inspect(ident)['State']['Running']:
   if matches(p['baseline']):raise
   if not idle():result('OUTCOME_UNCERTAIN');return
   stop()
  for n,h in p['baseline'].items():
   if filehash(n) not in (h,p['target'][n]):result('OUTCOME_UNCERTAIN');return
   atomic(APP/n,(b/n).read_bytes())
  assert matches(p['baseline']);start();result('ROLLED_BACK')
if __name__=='__main__':
 with (ROOT/'.h211-web-release.lock').open('a') as lock:
  try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  except BlockingIOError:result('WAITING_BUSY');raise SystemExit(0)
  main()
