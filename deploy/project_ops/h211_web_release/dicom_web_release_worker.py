"""Execute an approved immutable plan, with per-host receipts and bounded retries."""
import base64,fcntl,hashlib,importlib.util,json,os,subprocess,sys,tarfile,tempfile,time,urllib.request,shlex
from pathlib import Path
sys.path.insert(0,'/opt/research-approval')
from dicom_web_release import plan,read,canonical,ROOT
STAGE=sys.argv[1]
F,P=plan(STAGE)
assert json.loads(read(F/'approved.json',4096))['stage']==STAGE
OUT=Path('/mnt/d/Research-Outbox')
PUBLIC=Path('/var/lib/research-approval-public/dicom-web-deployments.json')
STATUS=F/'status.json'
def atomic(path,data,mode=0o600,gid=None):
 fd,n=tempfile.mkstemp(dir=path.parent,prefix='.dicom-web-')
 try:
  with os.fdopen(fd,'wb') as f:
   os.fchmod(f.fileno(),mode)
   if gid is not None:os.fchown(f.fileno(),0,gid)
   f.write(data);f.flush();os.fsync(f.fileno())
  os.replace(n,path)
 finally:Path(n).unlink(missing_ok=True)
def put(path,v,mode=0o600,gid=None):atomic(path,canonical(v)+b'\n',mode,gid)
def run(args,timeout=60,data=None,check=True):
 r=subprocess.run(args,input=data,capture_output=True,text=True,timeout=timeout)
 if check and r.returncode:raise RuntimeError('COMMAND_FAILED_'+Path(args[0]).name)
 return r
def jsonlast(r):
 for line in reversed(r.stdout.splitlines()):
  try:return json.loads(line)
  except ValueError:pass
 try:return json.loads(r.stdout)
 except ValueError:raise RuntimeError('INVALID_RECEIPT')
def health(host):
 ip={'193':'192.0.0.193','A800':'172.21.0.27','136':'172.17.250.136'}[host]
 op=urllib.request.build_opener(urllib.request.ProxyHandler({}))
 with op.open('http://'+ip+':5005/api/queue/status',timeout=8) as x:
  q=json.load(x);return {'http':x.status,'running':q['running'],'pending':q['pending'],'slots':q['max_concurrent']}
def report():
 labels={'PENDING':'待部署','WAITING_BUSY':'等待空闲','RUNNING':'执行中','APPLIED':'已验收','FAILED':'需核对','ROLLED_BACK':'已回退','OUTCOME_UNCERTAIN':'结果待核对'}
 state='APPLIED' if all(x['state']=='APPLIED' for x in states.values()) else 'FAILED_NEEDS_REVIEW' if any(x['state'] in ('FAILED','ROLLED_BACK','OUTCOME_UNCERTAIN') for x in states.values()) else 'RETRY_WAIT' if any(x['state']=='WAITING_BUSY' for x in states.values()) else 'RUNNING'
 v={'stage':STAGE,'commit':P['commit'],'release':P['release'],'state':state,'hosts':states,'updated_at':int(time.time())}
 put(STATUS,v)
 text='；'.join(k+'：'+labels.get(x['state'],x['state']) for k,x in states.items())
 old=json.loads(PUBLIC.read_text()) if PUBLIC.exists() else {'version':1,'deployments':{}}
 old['deployments'][STAGE]={'stage':STAGE,'state':state,'message':text,'updated_at':v['updated_at']}
 old['deployments']=dict(sorted(old['deployments'].items(),key=lambda item:item[1]['updated_at'])[-64:])
 put(PUBLIC,old,0o640,PUBLIC.parent.stat().st_gid)
 put(OUT/('dicom-web-release-progress-'+P['commit'][:8]+'.json'),v)
def record(host,v):
 states[host]=v;report()
 name={'193':'dicom193-web-release-result-','A800':'a800-web-release-result-','136':'dicom136-web-release-result-'}[host]+P['commit'][:8]+'.json'
 if v['state'] in ('APPLIED','FAILED','ROLLED_BACK','OUTCOME_UNCERTAIN'):
  put(OUT/name,{'source_commit':P['commit'],'target':host,'release':P['h136_sha'] if host=='136' else P['release'],**v})
spec=importlib.util.spec_from_file_location('dicom193_client','/opt/dicom193-publisher/client.py')
client=importlib.util.module_from_spec(spec);spec.loader.exec_module(client)
cfg=json.loads(Path('/etc/dicom193-publisher/config.json').read_text())['transport']
def rpc(a,**k):return client.request(cfg,{'action':a,**k})
def h193():
 rel=P['release']
 def status():return rpc('status')
 def job(v):return next((j for j in v.get('jobs',[]) if j.get('action')=='deploy' and j.get('key')==rel),None)
 v=status();j=job(v)
 if j and j['state']=='SUCCEEDED' and j.get('result',{}).get('state')=='APPLIED':
  assert v['web_identity']=='verified' and v['web_guard_ok'];return {'state':'APPLIED','release':rel,'health':health('193'),'job':j['state']}
 d=rpc('inspect',release=rel,component='web')['descriptor']
 if any(d[k]!=P['descriptor'][k] for k in ('archive_sha256','baseline_sha256','manifest_sha256')):return {'state':'FAILED','reason':'BASELINE_CHANGED'}
 if v.get('web_identity')!='verified' or not v.get('web_guard_ok') or v.get('web_import_summary',{}).get('ledgers')!=2: return {'state':'FAILED','reason':'GUARD_NOT_VERIFIED'}
 if v['queue']['running'] or v['queue']['pending'] or v['web_pending_imports']!=0:return {'state':'WAITING_BUSY'}
 grant=F/'grant.json'
 if not grant.exists():
  run(['/usr/local/bin/dicom193-publish','approve',rel,'--component','web','--reason','User approved frozen three-source DICOM Web release','--output',str(grant)],timeout=60)
 g=json.loads(read(grant,16384));assert g['payload']['archive_sha256']==rel and g['payload']['baseline_sha256']==d['baseline_sha256']
 atomic(OUT/('dicom193-grant-'+P['commit'][:8]+'.json'),read(grant,16384))
 atomic(OUT/'dicom193-grant.json',read(grant,16384))
 rpc('maintenance',seconds=900)
 try:
  v=status()
  if v['queue']['running'] or v['queue']['pending'] or v['web_pending_imports']!=0:return {'state':'WAITING_BUSY'}
  j=job(v)
  if not j or j['state'] not in ('QUEUED','RUNNING','SUCCEEDED'):
   if j and j['state'] in ('FAILED','INTERRUPTED'):return {'state':'FAILED','reason':'EXISTING_JOB_'+j['state']}
   rpc('deploy',release=rel,component='web',grant=g)
  end=time.monotonic()+300
  while time.monotonic()<end:
   v=status();j=job(v)
   if j and j['state']=='SUCCEEDED':
    if j.get('result',{}).get('state')!='APPLIED' or not v.get('web_guard_ok'):return {'state':'FAILED','reason':'POSTCHECK_FAILED'}
    return {'state':'APPLIED','release':rel,'health':health('193'),'job':'SUCCEEDED'}
   if j and j['state'] in ('FAILED','INTERRUPTED'):return {'state':'FAILED','reason':'JOB_'+j['state']}
   time.sleep(3)
  return {'state':'OUTCOME_UNCERTAIN','reason':'JOB_STATUS_TIMEOUT'}
 finally:rpc('maintenance',seconds=0)
def h136():
 rel=P['h136_sha'];cmd='/usr/local/sbin/dicom136-release'
 def status():
  r=run([cmd,'status',rel],timeout=35,check=False)
  try:return jsonlast(r)
  except RuntimeError:return {}
 v=status()
 if v.get('state')=='APPLIED':return {'state':'APPLIED','release':rel,'health':health('136')}
 if v.get('state') in ('FAILED','ROLLED_BACK','REJECTED'):return {'state':'FAILED','reason':'SOURCE_'+v['state']}
 if v.get('state') not in ('STAGED','APPLYING','PENDING','WAITING_IDLE'):
  r=run([cmd,'push',str(F/'h136.tar.gz')],timeout=60,check=False);v=jsonlast(r)
  if not v.get('ok'):return {'state':'FAILED','reason':'SIGNED_PUSH_REJECTED'}
 end=time.monotonic()+180
 while time.monotonic()<end:
  v=status()
  if v.get('state')=='APPLIED':return {'state':'APPLIED','release':rel,'health':health('136')}
  if v.get('state') in ('FAILED','ROLLED_BACK','REJECTED'):return {'state':'FAILED','reason':'SOURCE_'+v['state']}
  time.sleep(5)
 return {'state':'WAITING_BUSY','reason':'SOURCE_STAGED'}
def a800():
 with tarfile.open(F/'a800.tar.gz') as t:
  updates={n:base64.b64encode(t.extractfile(n).read()).decode() for n in P['changes']}
 payload={'release':P['release'],'updates':updates,'baseline':P['a800_baseline'],'target':P['a800_target'],'full_target':P['full_target'],'guard':read(F/'guard.py').decode()}
 ssh=['/usr/bin/ssh','-F','/dev/null','-i','/home/ubuntu/.ssh/id_ed25519','-o','BatchMode=yes','-o','IdentitiesOnly=yes','-o','StrictHostKeyChecking=yes','-o','HostKeyAlgorithms=ssh-ed25519','-o','ConnectTimeout=7','-o','UserKnownHostsFile=/home/ubuntu/.ssh/known_hosts','srmyy@172.21.0.27']
 source=read('/opt/research-approval/dicom_web_a800_remote.py').decode()
 r=run(ssh+[shlex.join(['/usr/bin/python3','-I','-B','-c',source])],timeout=300,data=json.dumps(payload),check=False)
 if r.returncode:return {'state':'OUTCOME_UNCERTAIN','reason':'A800_REMOTE_COMMAND_UNCERTAIN'}
 v=jsonlast(r)
 if v['state']=='APPLIED':v['health']=health('A800')
 return v
states={h:{'state':'PENDING'} for h in ('193','A800','136')}
if STATUS.exists():states=json.loads(read(STATUS,65536))['hosts']
with (F/'lock').open('a') as lock,(ROOT/'.deployment.lock').open('a') as global_lock:
 fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
 fcntl.flock(global_lock,fcntl.LOCK_EX)
 report()
 while time.time()<P['expires']:
  for host,action in (('193',h193),('A800',a800),('136',h136)):
   if states[host]['state'] in ('APPLIED','FAILED','ROLLED_BACK','OUTCOME_UNCERTAIN'):continue
   if host=='136' and any(states[h].get('reason')=='BASELINE_CHANGED' for h in ('193','A800')):
    record(host,{'state':'FAILED','reason':'OTHER_SOURCE_BASELINE_CHANGED'});continue
   record(host,{'state':'RUNNING'})
   try:
    v=action()
    if v['state'] not in ('APPLIED','WAITING_BUSY','FAILED','ROLLED_BACK','OUTCOME_UNCERTAIN'):
     v={'state':'FAILED','reason':v['state']}
    record(host,v)
   except Exception as e:record(host,{'state':'OUTCOME_UNCERTAIN','reason':type(e).__name__})
  if all(v['state'] in ('APPLIED','FAILED','ROLLED_BACK','OUTCOME_UNCERTAIN') for v in states.values()):break
  time.sleep(30)
 if time.time()>=P['expires']:
  for h,v in states.items():
   if v['state'] in ('WAITING_BUSY','RUNNING','PENDING'):record(h,{'state':'FAILED','reason':'APPROVAL_EXPIRED'})
 report()
