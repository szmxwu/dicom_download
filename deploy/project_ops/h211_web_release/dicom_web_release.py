"""Fixed, human-only approval for a frozen three-host DICOM Web release."""
import hashlib,json,os,re,stat,subprocess,time
from pathlib import Path
from approval_core import Denied
ROOT=Path('/var/lib/research-approval/collector/dicom-web-releases')
ID=re.compile(r'[0-9a-f]{64}\Z')
def canonical(v):return json.dumps(v,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()
def read(p,maximum=16*1024**2):
 p=Path(p)
 if any(a.is_symlink() for a in (p,*p.parents)):raise Denied('RELEASE_PATH')
 with p.open('rb') as f:
  s=os.fstat(f.fileno())
  if s.st_uid or s.st_mode&0o022 or not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_size>maximum:raise Denied('RELEASE_NOT_PROTECTED')
  return f.read(maximum+1)
def plan(stage):
 if not isinstance(stage,str) or not ID.fullmatch(stage):raise Denied('RELEASE_ID')
 folder=ROOT/stage
 raw=read(folder/'plan.json',512*1024)
 if hashlib.sha256(raw).hexdigest()!=stage:raise Denied('RELEASE_PLAN_CHANGED')
 v=json.loads(raw)
 if set(v['artifacts'])!={'a800.tar.gz','h136.tar.gz','guard.py'} or not v['reviewed']:raise Denied('RELEASE_REVIEW_REQUIRED')
 for n,h in v['artifacts'].items():
  if hashlib.sha256(read(folder/n)).hexdigest()!=h:raise Denied('RELEASE_ARTIFACT_CHANGED')
 return folder,v
class DicomWebRelease:
 def validate(self,p):
  if type(p) is not dict or set(p)!={'stage','expires'}:raise Denied('RELEASE_FIELDS')
  _,v=plan(p['stage'])
  if type(p['expires']) is not int or p['expires']!=v['expires'] or not time.time()<p['expires']<=time.time()+48*3600:raise Denied('RELEASE_EXPIRED')
  return {'summary':{'project':'dicom_download','stage':p['stage'],'commit':v['commit'][:12],'changed_modules':len(v['changes']),'changes':v['changes'],'purpose':v['purpose'],'reported_tests':v['reported_tests'],'verified_tests':v['verified_tests'],'hosts':['193','A800','136'],'scope':'WEB_ONLY'},'pi_allowed':False,'expires':p['expires']}
 def execute(self,p,request_id):
  self.validate(p);folder,_=plan(p['stage'])
  record=folder/'approved.json'
  data={'request_id':request_id,'stage':p['stage'],'approved_at':int(time.time())}
  if not record.exists():
   fd=os.open(record,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600)
   with os.fdopen(fd,'wb') as f:f.write(canonical(data));f.flush();os.fsync(f.fileno())
  elif json.loads(read(record,4096))['request_id']!=request_id:raise Denied('RELEASE_ALREADY_APPROVED')
  unit='dicom-web-release-'+p['stage'][:24]
  subprocess.run(['/usr/bin/systemd-run','--quiet','--collect','--no-block','--unit',unit,'-p','RuntimeMaxSec=90000','-p','UMask=0077','/usr/bin/python3','-I','-B','/opt/research-approval/dicom_web_release_worker.py',p['stage']],check=True,capture_output=True,timeout=20)
  return {'state':'DEPLOYMENT_SUBMITTED','stage':p['stage'],'job_unit':unit}

 def observe(self,p,request_id):
  folder,_=plan(p['stage'])
  record=folder/'approved.json'
  if not record.exists() or json.loads(read(record,4096))['request_id']!=request_id:return None
  unit='dicom-web-release-'+p['stage'][:24]
  if not (folder/'status.json').exists() and subprocess.run(['/usr/bin/systemctl','is-active','--quiet',unit]).returncode:return None
  return {'state':'DEPLOYMENT_SUBMITTED','stage':p['stage'],'job_unit':unit}
