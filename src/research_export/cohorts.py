"""Opaque cohort control. Public registry contains no patient identifiers or paths."""
import hashlib,json,os,re,secrets,sqlite3,stat,time,threading
from pathlib import Path
ID=re.compile(r'[0-9a-f]{32}\Z');FP=re.compile(r'[0-9a-f]{64}\Z')
SOURCES={
 'dicom193':'http://127.0.0.1:5005',
 'dicom136':'http://172.17.250.136:5005',
 'dicoma800':'http://172.21.0.27:5005',
}
ACTIONS={'start','lease','cancel','resume','delivered'}
class CohortDenied(ValueError):pass
class CohortBusy(CohortDenied):pass

def identifier(value):
 if not isinstance(value,str) or not ID.fullmatch(value):raise CohortDenied('INVALID_ID')
 return value

def canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':')).encode()

def read_json(path,limit=1024*1024,root_owned=False):
 fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
 with os.fdopen(fd,'rb') as f:
  s=os.fstat(f.fileno())
  if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1 or s.st_size>limit or s.st_mode&0o022 or (root_owned and s.st_uid!=0):raise CohortDenied('UNTRUSTED_FILE')
  raw=f.read(limit+1)
  if len(raw)>limit:raise CohortDenied('SIZE_LIMIT')
 return json.loads(raw)

def atomic(path,value,mode=0o600,gid=None):
 path=Path(path);tmp=path.with_name('.cohort-'+secrets.token_hex(16))
 fd=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,mode)
 try:
  with os.fdopen(fd,'wb') as f:
   os.fchmod(f.fileno(),mode)
   if gid is not None:os.fchown(f.fileno(),0,gid)
   f.write(canonical(value)+b'\n');f.flush();os.fsync(f.fileno())
  os.replace(tmp,path)
  directory=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
  try:os.fsync(directory)
  finally:os.close(directory)
 finally:
  if tmp.exists():tmp.unlink()

def validate_spec(s):
 keys={'version','cohort_id','project_id','backend','profile','certificate_sha256','not_before','expires_at','max_source_bytes','max_published_bytes','max_download_bytes','max_case_bytes','min_free_bytes','cases'}
 if type(s)!=dict or not keys<=set(s)<=keys|{'source_id','format_recovery'} or type(s['version'])!=int or s['version']!=1:raise CohortDenied('SPEC_FIELDS')
 identifier(s['cohort_id'])
 if type(s.get('source_id','dicom193'))!=str or s.get('source_id','dicom193') not in SOURCES:raise CohortDenied('SOURCE_SCOPE')
 if not isinstance(s['project_id'],str) or not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',s['project_id']):raise CohortDenied('PROJECT')
 if s['backend'] not in {'synthetic','legacy_http'} or s['profile'] not in {'nifti-v1','npz-v1'} or not isinstance(s['certificate_sha256'],str) or not FP.fullmatch(s['certificate_sha256']):raise CohortDenied('PROFILE')
 for k in ['not_before','expires_at','max_source_bytes','max_published_bytes','max_download_bytes','max_case_bytes','min_free_bytes']:
  if type(s[k])!=int or s[k]<0:raise CohortDenied('LIMIT_TYPE')
 if not 0<s['expires_at']-s['not_before']<=14*86400:raise CohortDenied('DURATION')
 if not 1<=s['max_case_bytes']<=20*1024**3 or not 1<=s['max_source_bytes']<=1024**4 or not 1<=s['max_published_bytes']<=1024**4 or not 1<=s['max_download_bytes']<=1024**4 or s['min_free_bytes']<24*1024**3:raise CohortDenied('LIMIT')
 if type(s['cases'])!=list or not 1<=len(s['cases'])<=1000:raise CohortDenied('CASES')
 seen=set();accessions=set()
 for c in s['cases']:
  if type(c)!=dict or set(c)!={'case_id','accession'}:raise CohortDenied('CASE_FIELDS')
  identifier(c['case_id'])
  if c['case_id'] in seen or c['accession'] in accessions:raise CohortDenied('DUPLICATE_CASE')
  if not isinstance(c['accession'],str) or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,80}',c['accession']):raise CohortDenied('CASE_IDENTITY')
  if s['backend']=='synthetic' and not re.fullmatch(r'SYNTHETIC_CASE_[0-9]+',c['accession']):raise CohortDenied('NOT_SYNTHETIC')
  seen.add(c['case_id']);accessions.add(c['accession'])
 if 'format_recovery' in s:
  links=s['format_recovery']
  if (s['project_id']!='breast_cancer' or s['backend']!='legacy_http' or s['profile']!='nifti-v1'
      or 'source_id' not in s or type(links) is not dict or set(links)!=seen):
   raise CohortDenied('FORMAT_RECOVERY_SCOPE')
  for cid in links.values():
   identifier(cid)
   if cid==s['cohort_id']:raise CohortDenied('FORMAT_RECOVERY_SCOPE')
 return s

class CohortControl:
 def __init__(self,registry,ingress,status,root_owned=True,rate_limit=30,site_source_id=None):
  if type(rate_limit)!=int or not 1<=rate_limit<=120:raise ValueError('control_rate_limit')
  from .direct_site import site_source
  self.rate_limit=rate_limit;self.site_source=site_source({'site_source_id':site_source_id})
  self.registry=Path(registry);self.ingress=Path(ingress);self.status=Path(status);self.root_owned=root_owned;self.recent={};self.lock=threading.Lock()
 def grant(self,cid,peer):
  identifier(cid)
  try:
   g=read_json(self.registry,root_owned=self.root_owned)['cohorts'][cid];now=time.time()
   if self.site_source is not None and g.get('source_id')!=self.site_source:raise CohortDenied('SOURCE_SCOPE')
   if g['status']!='APPROVED' or g['certificate_sha256']!=peer or not g['not_before']<=now<g['expires_at']:raise CohortDenied('NOT_APPROVED')
   return g
  except (KeyError,TypeError,OSError,ValueError):raise CohortDenied('NOT_APPROVED') from None
 def submit(self,cid,peer,action,body):
  self.grant(cid,peer)
  fields={'request_id'}|({'grant_id','export_id','manifest_sha256'} if action=='delivered' else set())
  if action not in ACTIONS or type(body)!=dict or set(body)!=fields:raise CohortDenied('OPERATION')
  if action=='delivered':
   identifier(body['grant_id']);identifier(body['export_id'])
   if not isinstance(body['manifest_sha256'],str) or not FP.fullmatch(body['manifest_sha256']):raise CohortDenied('DELIVERY_SCOPE')
  rid=identifier(body['request_id']);key=hashlib.sha256((cid+'\0'+action+'\0'+rid).encode()).hexdigest()[:32]
  path=self.ingress/(key+'.json');packet={'cohort_id':cid,'request_id':rid,'peer':peer,'action':action,**({k:body[k] for k in ['grant_id','export_id','manifest_sha256']} if action=='delivered' else {})}
  if path.exists():
   if read_json(path,4096)!=packet:raise CohortDenied('REQUEST_CHANGED')
   return {'cohort_id':cid,'state':'REQUESTED'}
  with self.lock:
   now=time.monotonic();times=[t for t in self.recent.get(peer,[]) if now-t<60]
   if len(times)>=self.rate_limit or len(list(self.ingress.iterdir()))>=1024:raise CohortBusy('CONTROL_RATE_LIMIT')
   self.recent[peer]=times+[now];atomic(path,packet,0o600)
  return {'cohort_id':cid,'state':'REQUESTED'}
 def public(self,cid,peer):
  g=self.grant(cid,peer);path=self.status/(cid+'.json')
  if not path.exists():return {'cohort_id':cid,'project_id':g['project_id'],'state':'COHORT_REGISTERED','source_id':g.get('source_id','dicom193'),'published':[]}
  # Atomic projection replacement can unlink an already-open old inode.
  # Reopen the fixed protected path rather than interpreting that race as a
  # revoked cohort. Hardlinks/unsafe owner/mode still fail every attempt.
  for attempt in range(3):
   try:
    s=read_json(path,2*1024**2,root_owned=self.root_owned);break
   except (FileNotFoundError,CohortDenied) as error:
    if attempt==2 or isinstance(error,CohortDenied) and str(error)!='UNTRUSTED_FILE':raise
  if s.get('cohort_id')!=cid or s.get('project_id')!=g['project_id']:raise CohortDenied('STATUS_IDENTITY')
  # Only this finite, worker-generated projection crosses to the research side.
  return {k:s[k] for k in ['cohort_id','project_id','source_id','state','phase','counts','outcomes','source_bytes','published_bytes','transfer_reserved_bytes','published','reason','lease_until','updated_at','delivery','cache','incidents','budget_policy','execution'] if k in s}

class CohortLedger:
 def __init__(self,path,recover=False):
  self.path=Path(path)
  self.wal_anchor=sqlite3.connect(self.path,timeout=30,check_same_thread=False)
  self.wal_anchor.execute('PRAGMA synchronous=FULL')
  if self.wal_anchor.execute('PRAGMA journal_mode=WAL').fetchone()[0]!='wal':
   self.wal_anchor.close();raise CohortDenied('LEDGER_JOURNAL_MODE')
  with self.db() as db:
   db.execute('CREATE TABLE IF NOT EXISTS cohorts(id TEXT PRIMARY KEY,sha TEXT,lease REAL,cancelled INTEGER,source_bytes INTEGER,published_bytes INTEGER,transfer_bytes INTEGER)')
   db.execute('CREATE TABLE IF NOT EXISTS cases(cohort TEXT,id TEXT,state TEXT,body TEXT,PRIMARY KEY(cohort,id))')
   db.execute('CREATE TABLE IF NOT EXISTS commands(id TEXT PRIMARY KEY,digest TEXT)')
   db.execute('CREATE TABLE IF NOT EXISTS reservations(cohort TEXT,token TEXT,kind TEXT,n INTEGER,PRIMARY KEY(cohort,token))')
   db.execute('CREATE TABLE IF NOT EXISTS publication_reservations(cohort TEXT,token TEXT,published INTEGER,transfer INTEGER,PRIMARY KEY(cohort,token))')
   # Never blindly repeat an acquisition/publication with an unknown outcome.
   for cid,caseid,state,raw in (db.execute("SELECT cohort,id,state,body FROM cases WHERE state IN ('SUBMITTING','PUBLISHING')").fetchall() if recover else []):
    row=json.loads(raw);row.update(state='HOLD',reason='RECONCILE_REQUIRED');self.save(db,cid,row)
  os.chmod(self.path,0o600)
 def db(self):
  class DB:
   def __init__(self,p):self.c=sqlite3.connect(p,timeout=30);self.c.execute('PRAGMA synchronous=FULL')
   def __enter__(self):return self.c
   def __exit__(self,t,v,b):
    try:self.c.rollback() if t else self.c.commit()
    finally:self.c.close()
  return DB(self.path)
 @staticmethod
 def save(db,cid,row):db.execute('INSERT OR REPLACE INTO cases VALUES (?,?,?,?)',(cid,row['case_id'],row['state'],json.dumps(row)))
 def register(self,s):
  sha=hashlib.sha256(canonical(s)).hexdigest()
  with self.db() as db:
   db.execute('BEGIN IMMEDIATE');old=db.execute('SELECT sha FROM cohorts WHERE id=?',(s['cohort_id'],)).fetchone()
   if old and old[0]!=sha:raise CohortDenied('IMMUTABLE_COHORT')
   if not old:
    db.execute('INSERT INTO cohorts VALUES (?,?,0,0,0,0,0)',(s['cohort_id'],sha))
    for c in s['cases']:self.save(db,s['cohort_id'],{'case_id':c['case_id'],'state':'PENDING','attempts':0})
 def command(self,s,packet):
  cid=s['cohort_id'];rid=identifier(packet['request_id']);action=packet['action']
  if packet['cohort_id']!=cid or packet['peer']!=s['certificate_sha256'] or action not in ACTIONS:raise CohortDenied('COMMAND_SCOPE')
  key=hashlib.sha256((cid+'\0'+action+'\0'+rid).encode()).hexdigest();sha=hashlib.sha256(canonical(packet)).hexdigest()
  with self.db() as db:
   db.execute('BEGIN IMMEDIATE');old=db.execute('SELECT digest FROM commands WHERE id=?',(key,)).fetchone()
   if old:
    if old[0]!=sha:raise CohortDenied('REQUEST_CHANGED')
    return
   if db.execute('SELECT COUNT(*) FROM commands').fetchone()[0]>=1000000:raise CohortDenied('COMMAND_LIMIT')
   db.execute('INSERT INTO commands VALUES (?,?)',(key,sha))
   if action=='delivered':
    if set(packet)!={'cohort_id','request_id','peer','action','grant_id','export_id','manifest_sha256'}:raise CohortDenied('DELIVERY_SCOPE')
    identifier(packet['grant_id']);identifier(packet['export_id'])
    if not isinstance(packet['manifest_sha256'],str) or not FP.fullmatch(packet['manifest_sha256']):raise CohortDenied('DELIVERY_SCOPE')
    matches=[json.loads(x[0]) for x in db.execute('SELECT body FROM cases WHERE cohort=?',(cid,))]
    matches=[r for r in matches if r['state']=='PUBLISHED' and all(r.get(k)==packet[k] for k in ['grant_id','export_id','manifest_sha256'])]
    if len(matches)!=1:raise CohortDenied('DELIVERY_SCOPE')
    row=matches[0]
    if not row.get('delivery_ack'):
     row['delivery_ack']={k:packet[k] for k in ['request_id','grant_id','export_id','manifest_sha256']};row['delivery_ack']['accepted_at']=int(time.time());self.save(db,cid,row)
    return
   if action=='cancel':db.execute('UPDATE cohorts SET cancelled=1,lease=0 WHERE id=?',(cid,))
   else:
    # A cancellation is final for this cohort; a new request cannot silently undo it.
    old=db.execute('SELECT cancelled FROM cohorts WHERE id=?',(cid,)).fetchone()
    if old[0]:raise CohortDenied('CANCELLED')
    db.execute('UPDATE cohorts SET lease=? WHERE id=?',(min(time.time()+600,s['expires_at']),cid))
    if action=='resume':
     for raw, in db.execute("SELECT body FROM cases WHERE cohort=? AND state='HOLD'",(cid,)).fetchall():
      row=json.loads(raw)
      if row.get('reason')=='REVIEW_REQUIRED':row.update(state='VERIFYING',reason='');self.save(db,cid,row)
 def state(self,cid):
  with self.db() as db:
   row=db.execute('SELECT lease,cancelled,source_bytes,published_bytes,transfer_bytes FROM cohorts WHERE id=?',(cid,)).fetchone()
   cases=[json.loads(x[0]) for x in db.execute('SELECT body FROM cases WHERE cohort=? ORDER BY id',(cid,))]
  if row is None:raise CohortDenied('UNKNOWN_COHORT')
  return dict(lease_until=row[0],cancelled=bool(row[1]),source_bytes=row[2],published_bytes=row[3],transfer_reserved_bytes=row[4],cases=cases)
 def update(self,cid,row):
  with self.db() as db:self.save(db,cid,row)
 def reserve(self,s,kind,n,token=None,effective_limits=None):
  column,limit={'source':('source_bytes','max_source_bytes'),'published':('published_bytes','max_published_bytes'),'transfer':('transfer_bytes','max_download_bytes')}[kind]
  if type(n)!=int or n<0:raise CohortDenied('ACCOUNTING')
  with self.db() as db:
   db.execute('BEGIN IMMEDIATE')
   if token is not None:
    old=db.execute('SELECT kind,n FROM reservations WHERE cohort=? AND token=?',(s['cohort_id'],token)).fetchone()
    if old:
     if old!=(kind,n):raise CohortDenied('ACCOUNTING')
     return
   used=db.execute('SELECT '+column+' FROM cohorts WHERE id=?',(s['cohort_id'],)).fetchone()[0]
   ceiling=s[limit] if effective_limits is None else effective_limits[limit]
   if type(ceiling)!=int or ceiling<1:raise CohortDenied('ACCOUNTING')
   if used+n>ceiling:raise CohortDenied('COHORT_BUDGET')
   db.execute('UPDATE cohorts SET '+column+'=? WHERE id=?',(used+n,s['cohort_id']))
   if token is not None:db.execute('INSERT INTO reservations VALUES(?,?,?,?)',(s['cohort_id'],token,kind,n))
 def reserve_publication(self,s,size,allowance,token,effective_limits=None):
  # Both cumulative charges commit together. False means a previous attempt
  # already charged this exact publication; it does NOT authorize grant replay.
  if type(size)!=int or type(allowance)!=int or size<0 or allowance<0 or type(token)!=str or not re.fullmatch(r'[0-9a-f]{32}:[0-9a-f]{32}',token):raise CohortDenied('ACCOUNTING')
  limits=s if effective_limits is None else effective_limits
  if any(type(limits[k])!=int or limits[k]<1 for k in ['max_published_bytes','max_download_bytes']):raise CohortDenied('ACCOUNTING')
  with self.db() as db:
   db.execute('BEGIN IMMEDIATE')
   old=db.execute('SELECT published,transfer FROM publication_reservations WHERE cohort=? AND token=?',(s['cohort_id'],token)).fetchone()
   if old:
    if old!=(size,allowance):raise CohortDenied('ACCOUNTING')
    return False
   if db.execute('SELECT 1 FROM publication_reservations WHERE cohort=? AND substr(token,1,33)=?',(s['cohort_id'],token[:33])).fetchone():raise CohortDenied('RECONCILE_REQUIRED')
   used=db.execute('SELECT published_bytes,transfer_bytes FROM cohorts WHERE id=?',(s['cohort_id'],)).fetchone()
   if used is None:raise CohortDenied('UNKNOWN_COHORT')
   if used[0]+size>limits['max_published_bytes'] or used[1]+allowance>limits['max_download_bytes']:raise CohortDenied('COHORT_BUDGET')
   db.execute('UPDATE cohorts SET published_bytes=?,transfer_bytes=? WHERE id=?',(used[0]+size,used[1]+allowance,s['cohort_id']))
   db.execute('INSERT INTO publication_reservations VALUES(?,?,?,?)',(s['cohort_id'],token,size,allowance))
  return True
