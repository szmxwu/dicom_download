"""Trusted fixed-source adapter. No caller-controlled URL, SQL, PACS address or options."""
import json,urllib.request,urllib.error,zipfile,stat,os,re,hashlib,io,http.client,functools
from pathlib import Path,PurePosixPath
from .cohorts import CohortDenied,atomic,read_json,SOURCES
from .publish import EXTENSIONS,digest
FAILURE_MESSAGES={
 'NO_IMAGES_RECEIVED':'来源未收到图像；检查可能不存在或影像不可用。',
 'NO_MATCHING_SERIES':'来源未找到符合现行过滤条件的序列。',
 'PACS_UNAVAILABLE':'来源无法建立PACS连接。',
 'SOURCE_TIMEOUT':'来源读取超时。',
 'SOURCE_DISK_FULL':'来源磁盘空间不足。',
 'SOURCE_TASK_FAILED':'来源读取失败，未提供可安全分类的原因。',
}
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kw):return None

def transient_network(method):
 @functools.wraps(method)
 def call(*args,**kwargs):
  try:return method(*args,**kwargs)
  except urllib.error.HTTPError as error:
   if error.code==404 and method.__name__ in {'describe','download','expanded_size'}:raise CohortDenied('SOURCE_READ_LOST') from None
   if error.code in {429,500,502,503,504}:raise CohortDenied('SOURCE_TRANSIENT') from None
   raise
  except (urllib.error.URLError,TimeoutError,ConnectionError,http.client.HTTPException):
   raise CohortDenied('SOURCE_TRANSIENT') from None
 return call

class ZipMetadataReader(io.RawIOBase):
 """Seekable, version-bound ZIP directory reads, with a small network budget."""
 def __init__(self,source,version,*,charge=None,max_requests=12):
  self.source=source;self.version=version;self.position=0;self.received=0;self.requests=0
  self.charge=charge;self.max_requests=max_requests
 def seekable(self):return True
 def readable(self):return True
 def tell(self):return self.position
 def seek(self,offset,whence=0):
  position=offset if whence==0 else self.position+offset if whence==1 else self.version['bytes']+offset
  if not 0<=position<=self.version['bytes']:raise CohortDenied('SOURCE_ZIP_METADATA')
  self.position=position;return position
 def read(self,size=-1):
  size=self.version['bytes']-self.position if size<0 else min(size,self.version['bytes']-self.position)
  if size==0:return b''
  if size>4*1024**2 or self.received+size>4*1024**2 or self.requests>=self.max_requests:raise CohortDenied('SOURCE_ZIP_METADATA_LIMIT')
  end=self.position+size-1;url=self.source.BASE+'/api/download/'+self.version['task_id']+'/zip'
  headers={'If-Match':self.version['etag'],'Range':f'bytes={self.position}-{end}'}
  self.requests+=1
  if self.charge is not None:self.charge(size)
  with self.source.opener.open(urllib.request.Request(url,headers=headers),timeout=20) as response:
   if (response.status!=206 or response.headers.get('ETag')!=self.version['etag']
       or response.headers.get('Content-Range')!=f"bytes {self.position}-{end}/{self.version['bytes']}"):raise CohortDenied('SOURCE_RANGE_IDENTITY')
   data=response.read(size+1)
  if len(data)!=size:raise CohortDenied('SOURCE_ZIP_METADATA')
  self.position+=size;self.received+=size;return data

class LegacySource:
 BASE='http://127.0.0.1:5005'
 def __init__(self,source_id='dicom193',*,local=False):
  if type(source_id)!=str or source_id not in SOURCES:raise CohortDenied('SOURCE_SCOPE')
  self.BASE='http://127.0.0.1:5005' if local else SOURCES[source_id];self.source_id=source_id;self.local=local
  self.opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
 @transient_network
 def json(self,path,body=None):
  req=urllib.request.Request(self.BASE+path,data=json.dumps(body).encode() if body is not None else None,headers={'Content-Type':'application/json'})
  with self.opener.open(req,timeout=3 if path=='/api/queue/status' else 20) as r:raw=r.read(2*1024**2+1)
  if len(raw)>2*1024**2:raise CohortDenied('SOURCE_REPLY_LIMIT')
  return json.loads(raw)
 def busy(self):
  value=self.json('/api/queue/status')
  if not isinstance(value.get('active_tasks'),list) or not isinstance(value.get('pending_tasks'),list):raise CohortDenied('SOURCE_QUEUE_SCHEMA')
  return bool(value['active_tasks'] or value['pending_tasks'])
 def available(self,owned,limit):
  value=self.json('/api/queue/status');ids=[]
  for key in ['active_tasks','pending_tasks']:
   rows=value.get(key)
   if not isinstance(rows,list):raise CohortDenied('SOURCE_QUEUE_SCHEMA')
   for row in rows:
    task=row if isinstance(row,str) else row.get('task_id') if isinstance(row,dict) else None
    if not isinstance(task,str) or not re.fullmatch('[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_QUEUE_SCHEMA')
    ids.append(task)
  maximum=value.get('max_concurrent')
  if type(maximum)!=int or not 1<=maximum<=32 or len(ids)!=len(set(ids)):raise CohortDenied('SOURCE_QUEUE_SCHEMA')
  return {'slots':max(0,min(maximum,limit)-len(ids)),'foreign':sum(t not in owned for t in ids),'own':sum(t in owned for t in ids)}
 def submit(self,accession,profile,*,capture_request=None):
  if not re.fullmatch(r'[a-zA-Z0-9_.-]{1,80}',accession) or profile not in {'nifti-v1','npz-v1'}:raise CohortDenied('SOURCE_SCOPE')
  payload={'accession_number':accession,'options':{'output_format':'npz' if profile=='npz-v1' else 'nifti','auto_metadata':True,'auto_organize':True,'exclude_derived':True}}
  if capture_request is not None:
   if not self.local or profile!='nifti-v1':raise CohortDenied('CT_CAPTURE_SCOPE')
   payload['research_ct_capture']=capture_request
  else:
   payload['options']['research_volumes']=True
  # An older Web version silently ignores unknown options. Never submit to it.
  if self.json('/api/queue/status').get('research_volume_version')!=1:
   raise CohortDenied('SOURCE_VOLUME_POLICY_UNAVAILABLE')
  row=self.json('/api/process/single',payload)
  task=row.get('task_id','')
  if not isinstance(task,str) or not re.fullmatch(r'[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
  return task
 def status(self,task):
  if not re.fullmatch(r'[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
  # Never return task logs, free errors, source paths or patient identifiers.
  try:status=self.json('/api/task/'+task+'/status').get('status')
  except urllib.error.HTTPError as error:
   if error.code==404:return 'missing'
   raise
  if status not in {'pending','queued','running','completed','failed','cancelled'}:raise CohortDenied('SOURCE_STATUS')
  return status
 def failure_code(self,task):
  """Only fixed categories leave the trusted source; never raw clinical logs."""
  if not re.fullmatch(r'[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
  row=self.json('/api/task/'+task+'/status')
  if row.get('status')!='failed':return 'SOURCE_TASK_FAILED'
  error=row.get('error');error=error if isinstance(error,str) else ''
  if error.startswith('No files received from PACS'):return 'NO_IMAGES_RECEIVED'
  if error.startswith('No series found in PACS'):return 'NO_MATCHING_SERIES'
  if error.startswith(('PACS service unavailable after retries','Failed to establish PACS association')):return 'PACS_UNAVAILABLE'
  if 'timeout' in error.lower() or 'timed out' in error.lower():return 'SOURCE_TIMEOUT'
  if 'no space left on device' in error.lower() or 'disk full' in error.lower():return 'SOURCE_DISK_FULL'
  return 'SOURCE_TASK_FAILED'
 @transient_network
 def describe(self,task,limit):
  """Bind a completed source version without creating or streaming local input."""
  if not re.fullmatch(r'[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
  url=self.BASE+'/api/download/'+task+'/zip'
  with self.opener.open(urllib.request.Request(url,method='HEAD'),timeout=20) as r:
   etag=r.headers.get('ETag');length=r.headers.get('Content-Length')
  if (not etag or etag.startswith('W/') or len(etag)>256 or
      not length or not length.isdecimal() or not 0<int(length)<=limit):raise CohortDenied('SOURCE_VERSION_OR_SIZE')
  return {'task_id':task,'etag':etag,'bytes':int(length)}
 @transient_network
 def expanded_size(self,version,limit):
  reader=ZipMetadataReader(self,version)
  with zipfile.ZipFile(reader) as archive:
   members=archive.infolist()
   if len(members)>20000 or len({m.filename for m in members})!=len(members):raise CohortDenied('ARCHIVE_ENTRY_LIMIT')
   size=sum(m.file_size for m in members if not m.is_dir() and any(m.filename.endswith(e) for e in EXTENSIONS))
  if not 0<size<=limit:raise CohortDenied('SOURCE_SIZE')
  return size
 @transient_network
 def download(self,task,path,limit,charge,expected_version=None):
  if not re.fullmatch(r'[0-9a-f-]{32,36}',task):raise CohortDenied('SOURCE_JOB_ID')
  path=Path(path);partial=path.with_suffix('.partial');meta=path.with_suffix('.version.json');url=self.BASE+'/api/download/'+task+'/zip'
  # A committed private snapshot survives source-result eviction. Only partials need a fresh HEAD.
  if os.path.lexists(path):
   try:prior=read_json(meta,4096)
   except (OSError,ValueError):raise CohortDenied('SOURCE_ARCHIVE_IDENTITY') from None
   if (type(prior)!=dict or set(prior)!={'task_id','etag','bytes'} or prior['task_id']!=task
       or not isinstance(prior['etag'],str) or not prior['etag'] or prior['etag'].startswith('W/')
       or type(prior['bytes'])!=int or not 0<prior['bytes']<=limit):raise CohortDenied('SOURCE_ARCHIVE_IDENTITY')
   if expected_version is not None and prior!=expected_version:raise CohortDenied('SOURCE_VERSION_CHANGED')
   fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
   try:
    info=os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_uid!=os.getuid() or info.st_size!=prior['bytes']:raise CohortDenied('SOURCE_ARCHIVE_IDENTITY')
   finally:os.close(fd)
   return prior['bytes']
  expected=self.describe(task,limit);etag=expected['etag'];length=expected['bytes']
  if expected_version is not None and expected!=expected_version:raise CohortDenied('SOURCE_VERSION_CHANGED')
  if meta.exists():
   if read_json(meta,4096)!=expected:raise CohortDenied('SOURCE_VERSION_CHANGED')
  else:atomic(meta,expected)
  fd=os.open(partial,os.O_RDWR|os.O_CREAT|os.O_NOFOLLOW,0o600)
  with os.fdopen(fd,'r+b') as out:
   st=os.fstat(out.fileno());start=st.st_size
   if not stat.S_ISREG(st.st_mode) or st.st_nlink!=1 or start>int(length):raise CohortDenied('SOURCE_PARTIAL_IDENTITY')
   if start<int(length):
    headers={'If-Match':etag}
    if start:headers['Range']='bytes='+str(start)+'-'
    with self.opener.open(urllib.request.Request(url,headers=headers),timeout=30) as r:
     if r.status!=(206 if start else 200) or r.headers.get('ETag')!=etag:raise CohortDenied('SOURCE_RANGE_IDENTITY')
     out.seek(start);total=start
     while True:
      # Account durably before each bounded write. A caller without a bound
      # archive reservation also rechecks its shared cache budget here.
      b=r.read(min(4*1024**2,limit-total+1))
      if not b:break
      if total+len(b)>int(length):raise CohortDenied('SOURCE_SIZE')
      charge(len(b));out.write(b);total+=len(b)
    if total!=int(length):raise OSError('SOURCE_SHORT_READ')
   out.flush();os.fsync(out.fileno())
  os.replace(partial,path);return int(length)

MR_AUXILIARY_LABELS = {
    'CSA BLACK IMAGE': 'SCANNER_PLACEHOLDER',
    'LOCALIZER': 'LOCALIZER',
    'SCOUT': 'LOCALIZER',
    'SURVEY': 'LOCALIZER',
}
MR_AUXILIARY_ROLES = frozenset(MR_AUXILIARY_LABELS.values())
MR_IMAGE_SUFFIXES = frozenset({'.nii', '.nii.gz', '.png'})
MAX_CACHE_BYTES = 512 * 1024
MAX_CASE_CACHE_BYTES = 4 * 1024**2


def _auxiliary_role(cache):
    if type(cache) is not dict or str(cache.get('modality', '')).upper() != 'MR':
        return None
    sample = cache.get('sample_tags', {})
    records = cache.get('records', [])
    if type(sample) is not dict or type(records) is not list:
        return None
    roles = set()
    for metadata in [sample, *records]:
        if type(metadata) is not dict or str(metadata.get('Modality') or 'MR').upper() != 'MR':
            return None
        description = re.sub(r'[ _-]+', ' ', str(metadata.get('SeriesDescription') or '').strip().upper())
        if description:
            role = MR_AUXILIARY_LABELS.get(description)
            if role is None:
                return None
            roles.add(role)
    return next(iter(roles)) if len(roles) == 1 else None


def mark_archive_auxiliaries(archive, members, extracted):
    """Bind opaque output hashes to the sole metadata cache of each ZIP parent."""
    caches = {}
    for member in members:
        path = PurePosixPath(member.filename)
        if not member.is_dir() and path.name == 'dicom_metadata_cache.json':
            caches.setdefault(path.parent, []).append(member)
    parents = {}
    read_bytes = 0
    for member, suffix, entry in extracted:
        if suffix not in MR_IMAGE_SUFFIXES:
            continue
        parent = PurePosixPath(member.filename).parent
        if parent == PurePosixPath('.') or PurePosixPath(member.filename).as_posix() != member.filename:
            continue
        if parent not in parents:
            parents[parent] = None
            candidates = caches.get(parent, ())
            cache = candidates[0] if len(candidates) == 1 else None
            if (cache is not None and PurePosixPath(cache.filename).as_posix() == cache.filename
                    and 0 < cache.file_size <= MAX_CACHE_BYTES
                    and read_bytes + cache.file_size <= MAX_CASE_CACHE_BYTES):
                read_bytes += cache.file_size
                try:
                    with archive.open(cache) as stream:
                        raw = stream.read(MAX_CACHE_BYTES + 1)
                    role = _auxiliary_role(json.loads(raw)) if len(raw) == cache.file_size else None
                except (ValueError, OSError, RuntimeError, zipfile.BadZipFile):
                    role = None
                if role is not None:
                    parents[parent] = {
                        'role': role,
                        'series_metadata_sha256': hashlib.sha256(raw).hexdigest(),
                    }
        if parents[parent] is not None:
            entry['mr_auxiliary'] = parents[parent]


# This worker is deployed independently of the Web converter. Older completed
# tasks may still contain overlays or unassigned MR planes in a resumed ZIP.
_OLD_MR_STACK = re.compile(r'mr_\d{4,}_(?:part|stack)\.(?:nii(?:\.gz)?|npz)', re.I)
_OVERLAY = re.compile(r'(?:^|_)roi\d*(?:_preview)?\.(?:nii(?:\.gz)?|npz|png)$', re.I)


def extract_research_files(archive,target,limit,*,capture_site=None,mark_mr=False):
 """Extract only supported research formats; metadata JSON/DICOM remain private in the source ZIP."""
 target=Path(target);target.mkdir(mode=0o700,parents=True,exist_ok=False);files=[];extracted=[];total=0
 with zipfile.ZipFile(archive) as z:
  members=z.infolist()
  if len(members)>20000 or len({m.filename for m in members})!=len(members):raise CohortDenied('ARCHIVE_ENTRY_LIMIT')
  mixed={p.parent for p in (PurePosixPath(m.filename) for m in members) if _OLD_MR_STACK.fullmatch(p.name)}
  if capture_site is not None:
   from . import ct_capture_bridge
   scope, settings = capture_site
   key, _ = ct_capture_bridge._public_key(settings['evidence_public_key'])
   entries = {member.filename: member for member in members}
   captures = 0
  for m in members:
   p=Path(m.filename);mode=m.external_attr>>16
   if p.is_absolute() or '..' in p.parts or '\\' in m.filename or '\x00' in m.filename or stat.S_ISLNK(mode) or (stat.S_IFMT(mode) not in [0,stat.S_IFREG,stat.S_IFDIR]):raise CohortDenied('ARCHIVE_PATH')
   if m.is_dir():continue
   if p.parent in mixed or _OVERLAY.search(p.name):continue
   suffix=next((s for s in EXTENSIONS if m.filename.endswith(s)),None)
   if suffix is None:continue
   total+=m.file_size
   if total>limit or len(files)>=1000:raise CohortDenied('ARCHIVE_BYTE_LIMIT')
   # Opaque internal names prevent source paths from reaching a publication record.
   dest=target/(hashlib.sha256(m.filename.encode()).hexdigest()[:32]+suffix)
   with z.open(m) as src,dest.open('xb') as out:
    copied=0
    for b in iter(lambda:src.read(1024*1024),b''):
     copied+=len(b)
     if copied>m.file_size:raise CohortDenied('ARCHIVE_SIZE')
     out.write(b)
    if copied!=m.file_size:raise CohortDenied('ARCHIVE_SIZE')
   entry={'path':dest.name,'sha256':digest(dest)}
   if capture_site is not None and captures < ct_capture_bridge.MAX_CASE_CAPTURES:
    receipt=ct_capture_bridge.archive_receipt(z,entries,m,entry['sha256'],scope,key)
    if receipt is not None:
     entry['ct_capture']=receipt
     captures+=1
   if capture_site is not None and suffix=='.png':
    preview=ct_capture_bridge.archive_preview(z,entries,m,entry['sha256'],scope,key)
    if preview is not None:entry['ct_preview']=preview
   files.append(entry)
   if mark_mr:extracted.append((m,suffix,entry))
  if mark_mr:mark_archive_auxiliaries(z,members,extracted)
 if not any(f['path'].endswith(('.nii.gz','.nii','.npz')) for f in files):
  raise CohortDenied('NO_RESEARCH_ARTIFACTS')
 return files
