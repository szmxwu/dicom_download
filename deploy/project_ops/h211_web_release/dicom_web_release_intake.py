"""Recognize existing three Web-release delivery files and create one human approval."""
import hashlib,io,json,os,re,shlex,stat,subprocess,tarfile,time,tempfile
from pathlib import Path,PurePosixPath
import sys
sys.path.insert(0,"/opt/research-approval")
from dicom_web_release import ROOT,canonical
INBOX=Path('/mnt/d/Research-Inbox')
OUT=Path('/mnt/d/Research-Outbox')
GUARD=Path('/opt/research-approval/dicom_web_a800_guard.py')
SHA=re.compile('[0-9a-f]{64}\\Z')
COMMIT=re.compile('[0-9a-f]{40}\\Z')
SAFE=re.compile('[A-Za-z0-9_.-]{1,160}\\Z')
LAST=0
def digest(b):return hashlib.sha256(b).hexdigest()
def stable(p,limit):
 with os.fdopen(os.open(p,os.O_RDONLY|os.O_NOFOLLOW),'rb') as f:
  s=os.fstat(f.fileno())
  if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_size>limit:raise ValueError('INPUT_FILE')
  b=f.read(limit+1);t=os.fstat(f.fileno())
  if len(b)>limit or (s.st_size,s.st_mtime_ns)!=(t.st_size,t.st_mtime_ns):raise ValueError('INPUT_CHANGED')
  return b
def unique(name,limit):
 if not SAFE.fullmatch(name):raise ValueError('BUNDLE_NAME')
 paths=list(INBOX.glob('*__'+name))
 if not paths:raise FileNotFoundError('WAITING_FOR_FILES')
 data=[stable(p,limit) for p in paths]
 if any(x!=data[0] for x in data):raise ValueError('AMBIGUOUS_FILE')
 return data[0]
def archive(raw):
 out={};total=0
 with tarfile.open(fileobj=io.BytesIO(raw),mode='r:gz') as t:
  for m in t:
   p=PurePosixPath(m.name)
   if p.is_absolute() or not p.parts or '..' in p.parts or '\\' in m.name or not m.isfile() or m.name in out:
    raise ValueError('UNSAFE_ARCHIVE_MEMBER')
   if any(x.startswith('.') or x in {'cache','results','credentials','private','offline_packages','__pycache__'} for x in p.parts):raise ValueError('PRIVATE_ARCHIVE_MEMBER')
   if p.parts[0] not in {'src','static','templates','dicom_tags','docs','test','README.md','README_CN.md','keywords.json','mr_clean_config.json','requirements.txt','dcm2niix','dcm2niix.exe'}:raise ValueError('UNEXPECTED_ARCHIVE_ROOT')
   total+=m.size
   if total>64*1024**2 or len(out)>1000:raise ValueError('ARCHIVE_LIMIT')
   data=t.extractfile(m).read()
   if m.name.endswith('.py'):compile(data,m.name,'exec')
   out[m.name]=digest(data)
 return out
def run(args,timeout=60,body=None):
 r=subprocess.run(args,input=body,capture_output=True,text=True,timeout=timeout)
 if r.returncode:raise RuntimeError('FIXED_CHECK_FAILED')
 return r.stdout
def a800_baseline(names):
 source="import json,sys,hashlib;from pathlib import Path;p=Path('/home/srmyy/dicom_download/app');print(json.dumps({n:hashlib.sha256((p/n).read_bytes()).hexdigest() if (p/n).is_file() and (p/n).resolve()==p/n else None for n in json.load(sys.stdin)}))"
 ssh=['/usr/bin/ssh','-F','/dev/null','-i','/home/ubuntu/.ssh/id_ed25519','-o','BatchMode=yes','-o','IdentitiesOnly=yes','-o','StrictHostKeyChecking=yes','-o','HostKeyAlgorithms=ssh-ed25519','-o','ConnectTimeout=7','-o','UserKnownHostsFile=/home/ubuntu/.ssh/known_hosts','srmyy@172.21.0.27']
 return json.loads(run(ssh+[shlex.join(['/usr/bin/python3','-I','-B','-c',source])],40,json.dumps(names)))
def put(path,raw):
 if path.exists() and path.read_bytes()==raw:return
 fd,n=tempfile.mkstemp(dir=path.parent,prefix='.dicom-request-')
 try:
  with os.fdopen(fd,'wb') as f:f.write(raw);f.flush();os.fsync(f.fileno())
  os.replace(n,path)
 finally:Path(n).unlink(missing_ok=True)
def prepare(short,client,verified_tests=0):
 if not re.fullmatch('[0-9a-f]{8}',short):raise ValueError('REQUEST_SUFFIX')
 ROOT.mkdir(mode=0o700,exist_ok=True)
 index=ROOT/('commit-'+short+'.json')
 if index.exists():
  v=json.loads(index.read_text())
  return client.call({'op':'intake','id':v['stage'][:32],'kind':'dicom_web_release','payload':v})
 req=[]
 for label,schema,host in [('dicom193','dicom193-web-signature-request-v1','192.0.0.193'),('a800','a800-dicom-web-release-request-v1','172.21.0.27'),('dicom136','dicom136-web-release-request-v1','172.17.250.136')]:
  v=json.loads(unique(label+'-web-release-request-'+short+'.json',32768))
  if v.get('schema')!=schema or v.get('target')!=host or v.get('component')!='web':raise ValueError('REQUEST_SCOPE')
  req.append(v)
 h193,a800,h136=req;commit=h193['source_commit'];rel=h193['release'];h136_sha=h136['bundle_sha256']
 if not COMMIT.fullmatch(commit) or not commit.startswith(short) or not SHA.fullmatch(rel) or not SHA.fullmatch(h136_sha):raise ValueError('REQUEST_ID')
 for v in req:
  if v.get('source_commit')!=commit or v.get('source_manifest_sha256')!=h193['source_manifest_sha256'] or v.get('component_changes')!=h193['component_changes']:raise ValueError('THREE_SOURCE_MISMATCH')
 if a800['bundle_sha256']!=rel or h136['expected_release_sha256']!=h136_sha:raise ValueError('CANDIDATE_HASH_MISMATCH')
 if h193['component_changes'].get('research_worker_changed') is not False:raise ValueError('RESEARCH_WORKER_REQUIRES_SEPARATE_REVIEW')
 raw_a=unique(a800['bundle_name'],16*1024**2);raw_h=unique(h136['bundle_name'],16*1024**2)
 if digest(raw_a)!=rel or digest(raw_h)!=h136_sha:raise ValueError('ARCHIVE_HASH')
 m=archive(raw_a);hm=archive(raw_h)
 if not hm or any(m.get(n)!=h for n,h in hm.items()):raise ValueError('RUNTIME_SNAPSHOT_MISMATCH')
 dirs={'src':{'.py','.json'},'static':{'.css','.js','.png','.svg','.ico','.ttf','.woff2'},'templates':{'.html'},'dicom_tags':{'.json'}}
 expected={n for n in m if PurePosixPath(n).parts[0] in dirs and PurePosixPath(n).suffix in dirs[PurePosixPath(n).parts[0]]}|{'keywords.json','mr_clean_config.json','requirements.txt'}
 if set(hm)!=expected:raise ValueError('RUNTIME_SCOPE')
 changes=h193['component_changes']['code']
 if not isinstance(changes,list) or not 1<=len(changes)<=40 or len(set(changes))!=len(changes):raise ValueError('CHANGE_LIST')
 for n in changes:
  if n not in hm or not (n.startswith('src/') and n.endswith('.py') or n.startswith('dicom_tags/') and n.endswith('.json') or n in {'keywords.json','mr_clean_config.json'}):raise ValueError('CHANGE_OUTSIDE_WEB_SCOPE')
 result=json.loads(run(['/usr/local/bin/dicom193-publish','inspect',rel,'--component','web'],75))
 desc=result['descriptor']
 if any(desc[k]!=v for k,v in [('archive_sha256',rel),('baseline_sha256',h193['baseline_sha256']),('manifest_sha256',h193['manifest_sha256'])]):raise ValueError('H193_BASELINE_CHANGED')
 actual={x['path'] for x in desc['changed_files'] if x['path'].split('/')[0] not in {'docs','test','README.md','README_CN.md'}}
 if actual!=set(changes):raise ValueError('H193_UNDECLARED_CHANGE')
 old=a800_baseline(list(hm))
 actual={n for n in hm if hm[n]!=old.get(n)}
 if actual!=set(changes) or any(not SHA.fullmatch(old.get(n) or '') for n in changes):raise ValueError('A800_BASELINE_OR_CHANGE_MISMATCH')
 if h193['tests'].get('failed')!=0 or not isinstance(h193['tests'].get('passed'),int) or h193['tests']['passed']<1:raise ValueError('PROJECT_TEST_REPORT_MISSING')
 purpose=[str(x)[:140] for x in h193.get('purpose',[])[:6] if isinstance(x,str)]
 guard=GUARD.read_bytes()
 v={'commit':commit,'release':rel,'h136_sha':h136_sha,'descriptor':{k:desc[k] for k in ('archive_sha256','baseline_sha256','manifest_sha256')},'changes':sorted(changes),'a800_baseline':{n:old[n] for n in changes},'a800_target':{n:hm[n] for n in changes},'full_target':hm,'purpose':purpose,'reported_tests':h193['tests']['passed'],'verified_tests':verified_tests,'reviewed':True,'artifacts':{'a800.tar.gz':rel,'h136.tar.gz':h136_sha,'guard.py':digest(guard)},'expires':int(time.time())+24*3600}
 stage=digest(canonical(v));f=ROOT/stage;f.mkdir(mode=0o700,exist_ok=False)
 for n,b in [('plan.json',canonical(v)),('a800.tar.gz',raw_a),('h136.tar.gz',raw_h),('guard.py',guard)]:put(f/n,b)
 payload={'stage':stage,'expires':v['expires']}
 put(index,canonical(payload))
 return client.call({'op':'intake','id':stage[:32],'kind':'dicom_web_release','payload':payload})
def tick(client):
 global LAST
 if time.monotonic()-LAST<60:return
 LAST=time.monotonic()
 ROOT.mkdir(mode=0o700,exist_ok=True)
 for f in INBOX.glob('*__dicom193-web-release-request-????????.json'):
  short=f.name.rsplit('-',1)[-1].split('.')[0]
  if not re.fullmatch('[0-9a-f]{8}',short):continue
  index=ROOT/('commit-'+short+'.json')
  if index.exists():
   v=json.loads(index.read_text())
   try:client.call({'op':'show','id':v['stage'][:32]});continue
   except Exception:
    if v['expires']<=time.time():continue
  retry=ROOT/('retry-'+short+'.json')
  if retry.exists() and json.loads(retry.read_text()).get('next_retry',0)>time.time():continue
  # Run fixed read-only preparation outside the collector's ProtectHome sandbox.
  unit='dicom-web-intake-'+short
  if subprocess.run(['/usr/bin/systemctl','is-active','--quiet',unit]).returncode:
   subprocess.run(['/usr/bin/systemd-run','--quiet','--collect','--no-block','--unit',unit,'-p','RuntimeMaxSec=180','-p','UMask=0077','/usr/bin/python3','-I','-B','/opt/research-approval/dicom_web_release_intake.py',short],check=False,capture_output=True,timeout=15)
  break

if __name__=='__main__':
 import sys
 sys.path.insert(0,'/opt/research-approval')
 from approval_core import UnixClient
 try:
  prepare(sys.argv[1],UnixClient('/run/research-approval/core.sock'))
 except FileNotFoundError:
  short=sys.argv[1]
  if re.fullmatch('[0-9a-f]{8}',short):put(ROOT/('retry-'+short+'.json'),canonical({'next_retry':int(time.time())+60}))
 except Exception as e:
  short=sys.argv[1]
  if re.fullmatch('[0-9a-f]{8}',short):
   put(ROOT/('retry-'+short+'.json'),canonical({'next_retry':int(time.time())+300}))
   put(OUT/('dicom-web-release-intake-'+short+'.json'),canonical({'state':'NEEDS_REVIEW','commit_prefix':short,'reason':str(e) if re.fullmatch('[A-Z0-9_]{1,80}',str(e)) else type(e).__name__}))
