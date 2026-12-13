"""Trusted-side publisher: explicit review, type allowlist, rebuilt metadata."""
import gzip,hashlib,hmac,json,os,re,secrets,shutil,stat,struct,time,zipfile
from pathlib import Path
import numpy as np
import nibabel as nib
from PIL import Image,UnidentifiedImageError
from openpyxl import load_workbook,Workbook
from openpyxl.utils.exceptions import InvalidFileException
from .bounded_output import BoundedOutput,OutputLimit

POLICY='research-v1'
EXTENSIONS=('.nii.gz','.nii','.npz','.png','.xlsx')
NUMERIC_FIELDS={'Rows','Columns','SliceThickness','PixelSpacing','WindowCenter','WindowWidth','KVP','XRayTubeCurrent','ExposureTime','Exposure','InstanceNumber','SeriesNumber','Low_quality','FileIndex','TotalFilesInSeries','FilesReadForMetadata','SliceLocation','ImagePositionPatient','ImageOrientationPatient'}
CATEGORICAL={'Modality':{'CT','MR','DX','CR','DR','MG','OT'},'BodyPartExamined':{'HEAD','CHEST','ABDOMEN','PELVIS','SPINE','KNEE','ANKLE','WRIST','ELBOW','HIP','SHOULDER','FOOT','HAND','SKULL','NECK','LIMB'}}
BREAST_DIRECT_IDENTITY_FIELDS={
 'name','patientname','patientnames','patientsname','otherpatientnames','patientbirthname',
 'patientmotherbirthname','姓名','患者姓名','病人姓名',
 'phone','phonenumber','telephone','telephonenumber','patientphone','patientphonenumber',
 'patienttelephone','patienttelephonenumber','patienttelephonenumbers','patientstelephonenumbers',
 'mobile','mobilephone','patientmobile','电话','电话号码','联系电话','患者电话','患者联系电话',
 '家庭电话','手机','手机号','手机号码',
 'identitycard','identitycardnumber','idcard','idcardnumber','nationalid','nationalidnumber',
 'patientidentitycard','patientidcard','patientnationalid','nationalidno','身份证','身份证号','身份证号码',
 'address','homeaddress','patientaddress','patientsaddress','patienthomeaddress',
 '住址','家庭住址','家庭地址','患者住址','患者地址','现住址','通讯地址',
}
PARTIAL_QC_VALIDATION='FORMAT_PARTIAL_QC_ONLY'
MR_AUXILIARY_FORMAT_REJECTIONS={'constant_nifti','unsupported_nifti_pixel_type','constant_preview_requires_review'}
QC_RECOVERY_FORMAT_REJECTIONS=MR_AUXILIARY_FORMAT_REJECTIONS|{
 'invalid_nifti','paired_nifti_unsupported','invalid_nifti_offset','nifti_payload_limit',
 'truncated_nifti','nonfinite_nifti','unexpected_nifti_trailing_bytes','invalid_image_shape',
 'format_decode_rejected','png_dimensions','png_mode'}

class Rejected(ValueError):pass

def digest(path):
 h=hashlib.sha256()
 with open(path,'rb') as f:
  for chunk in iter(lambda:f.read(1024*1024),b''):h.update(chunk)
 return h.hexdigest()

def regular(path,root):
 p=Path(path)
 if p.is_absolute() or '..' in p.parts:raise Rejected('unsafe_path')
 current=root
 for part in p.parts:
  current=current/part
  if current.is_symlink():raise Rejected('symlink')
 s=current.stat()
 if not stat.S_ISREG(s.st_mode) or s.st_nlink!=1:raise Rejected('not_single_regular_file')
 if not current.resolve().is_relative_to(root.resolve()):raise Rejected('outside_source')
 return current

def copy_bounded(src,dst,limit=8*1024**3):
 total=0
 for b in iter(lambda:src.read(1024*1024),b''):
  total+=len(b)
  if total>limit:raise Rejected('decoded_size_limit')
  dst.write(b)

def clean_nifti(src,dst,limit=None,min_free=0,compresslevel=9):
 if type(compresslevel)!=int or not 1<=compresslevel<=9:raise Rejected("nifti_compression_level")
 opener=gzip.open if src.name.endswith('.gz') else open
 with opener(src,'rb') as f:
  block=f.read(4)
  size=next((struct.unpack(e+'i',block)[0] for e in ('<','>') if struct.unpack(e+'i',block)[0] in (348,540)),None)
  if size is None:raise Rejected('invalid_nifti')
  raw=block+f.read(size-4)
  header=(nib.Nifti1Header if size==348 else nib.Nifti2Header)(binaryblock=raw,check=True)
  if not bytes(header['magic']).startswith(b'n+'):raise Rejected('paired_nifti_unsupported')
  offset=int(header['vox_offset'])
  if not size+4<=offset<=1024*1024:raise Rejected('invalid_nifti_offset')
  for field in header.structarr.dtype.names:
   if header.structarr.dtype[field].kind in ('S','U') and field!='magic':header[field]=b''
  f.read(offset-size)
  if dst.name.endswith('.gz'):
   stream=gzip.GzipFile(filename='',mode='wb',fileobj=BoundedOutput(dst,limit,min_free),mtime=0,compresslevel=compresslevel)
  else:stream=BoundedOutput(dst,limit,min_free)
  with stream as out:
   out.write(header.binaryblock);out.write(bytes(offset-size))
   expected=int(np.prod(header.get_data_shape(),dtype=object))*header.get_data_dtype().itemsize
   if not 0<expected<=8*1024**3:raise Rejected('nifti_payload_limit')
   dtype=header.get_data_dtype()
   if dtype.kind not in 'biufc':raise Rejected('unsupported_nifti_pixel_type')
   remaining=expected;first_value=None;different=False
   while remaining:
    chunk=f.read(min(remaining,1024*1024))
    if not chunk:raise Rejected('truncated_nifti')
    values=np.frombuffer(chunk,dtype=dtype)
    if not np.isfinite(values).all():raise Rejected('nonfinite_nifti')
    if first_value is None:first_value=values[0]
    different=different or bool(np.any(values!=first_value))
    out.write(chunk);remaining-=len(chunk)
   if not different:raise Rejected('constant_nifti')
   if f.read(1):raise Rejected('unexpected_nifti_trailing_bytes')
 # Validation reads image shape/header; raw payload bytes and geometry were preserved.
 image=nib.load(str(dst))
 if not all(x>0 for x in image.shape):raise Rejected('invalid_image_shape')

def clean_npz(src,dst,limit=None,min_free=0):
 allowed={'data','image','volume','spacing','origin','direction','affine'}
 with zipfile.ZipFile(src) as z:
  if sum(x.file_size for x in z.infolist())>2*1024**3 or len(z.infolist())>16:raise Rejected('npz_limits')
  total_array_bytes=0
  for member in z.infolist():
   if member.filename not in {name+'.npy' for name in allowed}:raise Rejected('npz_keys')
   with z.open(member) as stream:
    version=np.lib.format.read_magic(stream)
    if version==(1,0):shape,order,dtype=np.lib.format.read_array_header_1_0(stream)
    elif version==(2,0):shape,order,dtype=np.lib.format.read_array_header_2_0(stream)
    else:raise Rejected('npz_header_version')
    if dtype.kind not in 'biufc' or dtype.hasobject or not 0<=len(shape)<=5 or any(not isinstance(n,int) or n<1 for n in shape):raise Rejected('npz_array_header')
    size=int(np.prod(shape,dtype=object))*dtype.itemsize
    total_array_bytes+=size
    if total_array_bytes>2*1024**3 or stream.tell()+size!=member.file_size:raise Rejected('npz_shape_size_limit')
 with np.load(src,allow_pickle=False) as data:
  if not set(data.files)<=allowed or not set(data.files)&{'data','image','volume'}:raise Rejected('npz_keys')
  arrays={}
  for name in data.files:
   value=data[name]
   if value.dtype.kind not in 'biufc' or not np.isfinite(value).all():raise Rejected('npz_non_numeric_or_nonfinite')
   if name in {'data','image','volume'} and (value.size<2 or not np.any(value!=value.flat[0])):raise Rejected('constant_npz_image')
   arrays[name]=value
  with BoundedOutput(dst,limit,min_free) as out:np.savez_compressed(out,**arrays)

def clean_excel(src,dst,subject,limit=None,min_free=0,*,breast_mri=False):
 with zipfile.ZipFile(src) as z:
  if sum(x.file_size for x in z.infolist())>64*1024**2:raise Rejected('xlsx_size_limit')
 book=load_workbook(src,read_only=True,data_only=False)
 out=Workbook();out.remove(out.active)
 identities={'AccessionNumber':set()} if breast_mri else {'PatientID':set(),'AccessionNumber':set()}
 excluded_columns=BREAST_DIRECT_IDENTITY_FIELDS|{'researchid'}
 try:
  for index,sheet in enumerate(book.worksheets):
   if sheet.sheet_state!='visible':continue
   rows=sheet.iter_rows();head=tuple(cell.value for cell in next(rows,()))
   identity_indices=[(i,k) for i,k in enumerate(head) if k in identities]
   if breast_mri:
    keep=[(i,k) for i,k in enumerate(head) if isinstance(k,str) and k.strip()
          and re.sub(r'[^\w]|_', '', k.casefold()) not in excluded_columns]
   else:
    keep=[(i,str(k)) for i,k in enumerate(head) if k in NUMERIC_FIELDS or k in CATEGORICAL]
   target=out.create_sheet('Metadata_'+str(index+1));target.append(['ResearchID']+[k for _,k in keep])
   for cell in target[1]:cell.data_type='s'
   for number,row in enumerate(rows):
    if number>=100000:raise Rejected('xlsx_row_limit')
    for i,key in identity_indices:
     if i<len(row) and row[i].value is not None:identities[key].add(str(row[i].value))
     if len(identities[key])>1:raise Rejected('one_case_per_excel_required')
    if breast_mri:
     target.append([subject]+[row[i].value if i<len(row) else None for i,_ in keep])
     for column,(i,_) in enumerate(keep,2):
      if i>=len(row):continue
      source_cell=row[i]
      cell=target.cell(number+2,column)
      if isinstance(cell.value,str):cell.data_type='s'
      if source_cell.number_format:cell.number_format=source_cell.number_format
     continue
    values=[subject]
    for i,key in keep:
     v=row[i].value if i<len(row) else None
     if key in CATEGORICAL:v=v if isinstance(v,str) and v in CATEGORICAL[key] else None
     elif v is not None:
      if isinstance(v,(int,float)) and not isinstance(v,bool):pass
      elif isinstance(v,str) and re.fullmatch(r'[\d+.,eE\-\\\[\] ]{1,160}',v):pass
      else:v=None
     values.append(v)
    target.append(values)
  if not out.worksheets:raise Rejected('xlsx_no_visible_sheet')
  with BoundedOutput(dst,limit,min_free) as target:out.save(target)
 finally:book.close();out.close()

def clean_png(src,dst,limit=None,min_free=0):
 with Image.open(src) as image:
  if image.width*image.height>64_000_000 or getattr(image,'n_frames',1)!=1:raise Rejected('png_dimensions')
  if image.format!='PNG' or image.mode not in ('L','RGB','RGBA','I;16'):raise Rejected('png_mode')
  # Preserve numerical pixels/mode; a new image has no inherited text/EXIF/profile.
  pixels=np.asarray(image)
  if pixels.size<2 or not np.any(pixels!=pixels[0,0]):raise Rejected('constant_preview_requires_review')
  with BoundedOutput(dst,limit,min_free) as out:Image.fromarray(pixels).save(out,format='PNG')

def publish(source,review,root,project,key,max_output_bytes=20*1024**3,min_free_bytes=24*1024**3,nifti_compresslevel=9):
 from .source_contract import Authorization
 source=Path(source).resolve();root=Path(root);authorization=review if isinstance(review,Authorization) else None
 recovery=authorization is not None and authorization.format_recovery
 breast_mri=authorization is not None and project=='breast_cancer' and authorization.s['profile']=='nifti-v1'
 partial=False
 if authorization is not None:files,provenance=authorization.prepare(source,project)
 else:
  files=review.get('files',[])
  if review.get('policy_version')!=POLICY or not review.get('reviewer') or not 1<=len(files)<=1000:raise Rejected('review_required')
 if not re.fullmatch(r'[a-zA-Z0-9_-]{1,64}',project):raise Rejected('invalid_project')
 export=secrets.token_hex(16);stage=root/'staging'/export;stage.mkdir(parents=True,mode=0o700);artifacts=[];subjects=set();excluded=[]
 try:
  (stage/'artifacts').mkdir(mode=0o750)
  native_volumes={};preview_links=[]
  output_bytes=0
  for entry in files:
   if shutil.disk_usage(root).free<min_free_bytes:raise Rejected('publication_capacity_reserve')
   src=regular(entry['path'],source);before=src.stat();suffix=next((s for s in EXTENSIONS if src.name.endswith(s)),None)
   if not suffix:raise Rejected('unsupported_file_type')
   sha=digest(src)
   if sha!=entry.get('sha256'):raise Rejected('source_digest_mismatch')
   if authorization is None:
    if suffix!='.xlsx' and (entry.get('pixel_review',{}).get('status')!='approved' or not entry['pixel_review'].get('evidence')):raise Rejected('pixel_review_required')
    if suffix!='.xlsx' and (entry.get('quality_review',{}).get('status')!='approved' or not entry['quality_review'].get('evidence')):raise Rejected('quality_review_required')
   case=entry.get('case_ref')
   if not isinstance(case,str) or not case or len(case)>256:raise Rejected('case_reference_required')
   subject=hmac.new(key,(project+'\0'+case).encode(),hashlib.sha256).hexdigest()[:32];subjects.add(subject)
   series=entry.get('series_number')
   if series is not None and (not isinstance(series,int) or isinstance(series,bool) or not 0<=series<=1000000):raise Rejected('invalid_series_number')
   artifact=secrets.token_hex(16);path=stage/'artifacts'/(artifact+suffix)
   remaining=max_output_bytes-output_bytes
   auxiliary=entry.get('mr_auxiliary') if authorization is not None else None
   rejection=None
   try:
    if suffix.startswith('.nii'):clean_nifti(src,path,remaining,min_free_bytes,nifti_compresslevel)
    elif suffix=='.npz':clean_npz(src,path,remaining,min_free_bytes)
    elif suffix=='.png':clean_png(src,path,remaining,min_free_bytes)
    else:clean_excel(src,path,subject,remaining,min_free_bytes,breast_mri=breast_mri)
   except (UnidentifiedImageError,InvalidFileException,zipfile.BadZipFile,gzip.BadGzipFile,EOFError,struct.error,ValueError) as error:
    if isinstance(error,OutputLimit):raise
    code=str(error) if isinstance(error,Rejected) else 'format_decode_rejected'
    known_auxiliary=auxiliary is not None and code in MR_AUXILIARY_FORMAT_REJECTIONS
    recoverable_image=suffix in {'.nii','.nii.gz','.png'} and code in QC_RECOVERY_FORMAT_REJECTIONS
    if known_auxiliary or ((recovery or breast_mri) and recoverable_image):
     rejection=code
     partial=partial or (breast_mri and not recovery and not known_auxiliary)
    else:
     if authorization is not None and not isinstance(error,Rejected):raise Rejected('format_decode_rejected') from None
     raise
   after=src.stat()
   if (before.st_ino,before.st_size,before.st_mtime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns) or digest(src)!=sha:raise Rejected('source_changed')
   if rejection:
    path.unlink(missing_ok=True)
    excluded.append({'format':suffix,'source_sha256':sha,'reason':rejection,**(auxiliary or {'role':'UNKNOWN'})})
    continue
   output_bytes+=path.stat().st_size
   if output_bytes>max_output_bytes:raise Rejected('initial_publication_size_limit')
   os.chmod(path,0o440)
   published={'artifact_id':artifact,'name':subject+'_'+artifact[:8]+suffix,'file':artifact+suffix,'format':suffix,'research_id':subject,'series_number':entry.get('series_number'),'bytes':path.stat().st_size,'sha256':digest(path)}
   if authorization is not None and 'ct_capture' in entry:
    published['ct_capture']=entry['ct_capture']
   if auxiliary is not None:
    published['mr_auxiliary']=auxiliary
   if authorization is not None and suffix in ('.nii','.nii.gz'):
    native_volumes.setdefault((subject,sha),[]).append(artifact)
   if authorization is not None and 'ct_preview' in entry:
    preview_links.append((published,entry['ct_preview']))
   artifacts.append(published)
  for preview,proof in preview_links:
   sources=native_volumes.get((preview['research_id'],proof['volume_sha256']),[])
   if len(sources)==1:
    preview['source_artifact_id']=sources[0]
    preview['preview_evidence_sha256']=hashlib.sha256(json.dumps(proof,sort_keys=True,separators=(',',':')).encode()).hexdigest()
  if (excluded or recovery) and not any(a['format'] in ('.nii','.nii.gz') and 'mr_auxiliary' not in a for a in artifacts):
   raise Rejected('required_mr_volume_missing')
  manifest={'export_id':export,'project_id':project,'version':1,'policy_version':POLICY,'publisher_sha256':digest(Path(__file__)),'case_count':len(subjects),'created_at':int(time.time()),'artifacts':artifacts}
  if authorization is not None:
   authorization.assert_current()
   validation='FORMAT_REBUILD_AND_SHA_PASSED'
   if recovery:validation='FORMAT_RECOVERY_QC_ONLY'
   elif partial:validation=PARTIAL_QC_VALIDATION
   elif excluded:validation='FORMAT_REBUILD_WITH_AUXILIARY_EXCLUSIONS'
   manifest['authorization']=dict(provenance,validation=validation)
  if partial:
   manifest['authorization']['partial_publication']={'requires_project_review':True}
  if recovery or partial:
   for artifact in artifacts:artifact['publication_role']='QC_ONLY'
   manifest['excluded_files']=excluded
  elif excluded:
   for artifact in artifacts:
    artifact['publication_role']='AUXILIARY' if 'mr_auxiliary' in artifact else 'REQUIRED'
   manifest['excluded_auxiliaries']=excluded
  (stage/'manifest.json').write_text(json.dumps(manifest,sort_keys=True)+'\n');os.chmod(stage/'manifest.json',0o440)
  target=root/'published'/export;target.parent.mkdir(exist_ok=True,mode=0o750)
  os.chmod(stage,0o750)
  if authorization is not None:authorization.assert_current()
  os.rename(stage,target)
  if authorization is not None:authorization.completed(manifest)
  return manifest
 except BaseException:
  quarantine=root/'quarantine';quarantine.mkdir(exist_ok=True,mode=0o700);os.rename(stage,quarantine/export);raise
