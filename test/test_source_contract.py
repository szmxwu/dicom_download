import copy,hashlib,io,json,os,secrets,signal,subprocess,sys,tempfile,time,zipfile
from pathlib import Path
import nibabel as nib
import numpy as np
import pytest
from PIL import Image
from openpyxl import load_workbook,Workbook
from src.research_export.cohorts import CohortDenied,atomic,canonical,read_json
from src.research_export.cohort_worker import CohortWorker
from src.research_export import source_contract
from src.research_export.synthetic import generate
from test_research_cohorts import cohort,start,FakeLegacy


def install_contract(c,s,**patch):
 now=int(time.time());contract={'version':1,'contract_id':secrets.token_hex(16),'basis':source_contract.BASIS,'source_id':s.get('source_id','dicom193'),'project_id':s['project_id'],'profile':s['profile'],'not_before':now-10,'expires_at':now+365*86400,'cohorts':[{'cohort_id':s['cohort_id'],'spec_sha256':hashlib.sha256(canonical(s)).hexdigest()}],'formats':['.nii','.nii.gz','.npz','.png','.xlsx'],**patch}
 p=Path(c['state'])/'source-contracts.json';atomic(p,{'version':1,'contracts':[contract]});c['source_contracts']=str(p);return contract,p


class ContractLegacy(FakeLegacy):
 def __init__(self,bad_png=False):super().__init__();self.bad_png=bad_png
 def download(self,task,path,limit,charge):
  out=io.BytesIO()
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);generate(root)
   if self.bad_png:(root/'synthetic_preview.png').write_bytes(b'not-a-png')
   with zipfile.ZipFile(out,'w') as z:
    for p in root.iterdir():
     if p.name!='review.json':z.write(p,p.name)
    z.writestr('private.dcm',b'ORIGINAL_DICOM_MUST_NEVER_BE_RELEASED')
  raw=out.getvalue();charge(len(raw));Path(path).write_bytes(raw)
  atomic(Path(path).with_suffix('.version.json'),{'task_id':task,'etag':'"'+hashlib.sha256(raw).hexdigest()+'"','bytes':len(raw)})
  return len(raw)


def run_ready(cohort,*,contract=True,source=None,rolling=False):
 c,s=cohort;s['backend']='legacy_http'
 if contract:policy,p=install_contract(c,s)
 else:policy=p=None
 if rolling:c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**2,'max_pending_cases':1}
 cid,ctl=start(c,s);src=source or ContractLegacy();w=CohortWorker(c,src,root_owned=False)
 for _ in range(3):w.tick()
 return c,s,w,ctl,src,policy,p


class MrAuxiliaryLegacy(FakeLegacy):
 def __init__(self,mode):
  super().__init__();self.mode=mode

 def download(self,task,path,limit,charge):
  raw=io.BytesIO()
  with tempfile.TemporaryDirectory() as tmp, zipfile.ZipFile(raw,'w') as archive:
   root=Path(tmp);generate(root)
   retained=next(root.glob('*.nii.gz'))
   bad=root/'zero.nii.gz'
   dtype=nib.nifti1.data_type_codes.dtype[128] if self.mode=='rgb' else np.int16
   nib.save(nib.Nifti1Image(np.zeros((4,5,6),dtype=dtype),np.eye(4)),bad)
   Image.fromarray(np.zeros((4,5),dtype=np.uint8)).save(root/'zero.png')
   if self.mode!='no_required_volume':
    archive.write(retained,'dce/retained.nii.gz')
   archive.write(next(root.glob('*.xlsx')),'metadata.xlsx')
   archive.write(bad,'series/zero.nii.gz')
   archive.write(root/'zero.png','series/zero.png')
   metadata={
    'modality':'MR',
    'sample_tags':{'SeriesDescription':'CSA BLACK IMAGE','Private':'SYNTHETIC_DO_NOT_PUBLISH'},
    'records':[{'SeriesDescription':'CSA BLACK IMAGE'}],
   }
   if self.mode=='conflicting':
    metadata['records'].append({'SeriesDescription':'DCE SUBTRACT'})
   if self.mode=='required':
    metadata['sample_tags']['SeriesDescription']='DCE SUBTRACT'
    metadata['records'][0]['SeriesDescription']='DCE SUBTRACT'
   parent='other' if self.mode=='wrong_parent' else 'series'
   archive.writestr(parent+'/dicom_metadata_cache.json',json.dumps(metadata))
   if self.mode=='ambiguous_path':
    archive.writestr(parent+'/./dicom_metadata_cache.json',json.dumps(metadata))
  data=raw.getvalue();charge(len(data));Path(path).write_bytes(data)
  atomic(Path(path).with_suffix('.version.json'),{'task_id':task,'etag':'"'+hashlib.sha256(data).hexdigest()+'"','bytes':len(data)})
  return len(data)


@pytest.mark.parametrize(('mode','nifti_rejection'),[
 ('auxiliary','constant_nifti'),('rgb','unsupported_nifti_pixel_type'),
])
def test_verified_mr_auxiliary_rejections_preserve_the_required_volume(cohort,mode,nifti_rejection):
 c,s,w,_,src,_,_=run_ready(cohort,source=MrAuxiliaryLegacy(mode))
 row=w.ledger.state(s['cohort_id'])['cases'][0]
 assert row['state']=='PUBLISHED' and len(src.submissions)==1
 folder=Path(c['exports'])/'published'/row['export_id']
 manifest=read_json(folder/'manifest.json')
 assert manifest['authorization']['validation']=='FORMAT_REBUILD_WITH_AUXILIARY_EXCLUSIONS'
 assert {(x['format'],x['publication_role']) for x in manifest['artifacts']}=={('.nii.gz','REQUIRED'),('.xlsx','REQUIRED')}
 omissions=manifest['excluded_auxiliaries']
 assert {x['reason'] for x in omissions}=={nifti_rejection,'constant_preview_requires_review'}
 assert {x['role'] for x in omissions}=={'SCANNER_PLACEHOLDER'}
 assert all(len(x['source_sha256'])==len(x['series_metadata_sha256'])==64 for x in omissions)
 assert len(list((folder/'artifacts').iterdir()))==2
 proof=read_json(w.paths(s,row)/'source-contract-evidence.json')
 assert proof['excluded_auxiliaries']==omissions
 assert 'SYNTHETIC_DO_NOT_PUBLISH' not in json.dumps(manifest)


@pytest.mark.parametrize('mode',['required','wrong_parent','conflicting','ambiguous_path','no_required_volume'])
def test_mr_auxiliary_policy_does_not_publish_an_unproven_or_empty_check(cohort,mode):
 c,s,w,_,_,_,_=run_ready(cohort,source=MrAuxiliaryLegacy(mode))
 row=w.ledger.state(s['cohort_id'])['cases'][0]
 assert row['state']=='HOLD' and row['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED'
 assert not list(Path(c['grant_directory']).glob('*.json'))


@pytest.mark.parametrize('mode',['required','no_required_volume'])
def test_breast_check_retains_usable_volume_for_qc_without_assuming_failed_series_role(cohort,mode):
 c,s=cohort
 s['project_id']='breast_cancer'
 c,s,w,_,src,_,_=run_ready((c,s),source=MrAuxiliaryLegacy(mode))
 row=w.ledger.state(s['cohort_id'])['cases'][0]
 assert len(src.submissions)==1
 if mode=='no_required_volume':
  assert row['state']=='HOLD' and row['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED'
  assert not list(Path(c['grant_directory']).glob('*.json'))
  return
 assert row['state']=='PUBLISHED'
 manifest=read_json(Path(c['exports'])/'published'/row['export_id']/'manifest.json')
 assert manifest['authorization']['validation']=='FORMAT_PARTIAL_QC_ONLY'
 assert manifest['authorization']['partial_publication']=={'requires_project_review':True}
 assert all(item['publication_role']=='QC_ONLY' for item in manifest['artifacts'])
 assert any(item['format']=='.nii.gz' for item in manifest['artifacts'])
 assert all(item['role']=='UNKNOWN' for item in manifest['excluded_files'])
 evidence=read_json(w.paths(s,row)/'source-contract-evidence.json')
 assert evidence['excluded_files']==manifest['excluded_files']


def test_breast_workbook_retains_report_join_keys_and_mri_metadata(tmp_path):
 from src.research_export.publish import clean_excel

 src,dst=tmp_path/'source.xlsx',tmp_path/'export.xlsx'
 book=Workbook()
 book.active.append(['PatientID','AccessionNumber','SeriesDescription','AcquisitionTime','EchoTime',
                     'TemporalPositionIdentifier','dynamicPhase','PatientName','PatientTelephoneNumbers',
                     '身份证号','Patient_Address'])
 book.active.append(['000111','00A-222','DCE native','123015',2.3,4,'POST','Name 1','Phone 1','Card 1','Address 1'])
 book.active.append([112,'00A-222','DCE delayed','123016',2.3,5,'POST','Name 2','Phone 2','Card 2','Address 2'])
 book.active['A3'].number_format='000000'
 book.save(src)
 book.close()
 clean_excel(src,dst,'opaque',breast_mri=True)
 clean=load_workbook(dst,read_only=True)
 try:
  rows=list(clean.active.values)
  assert rows==[('ResearchID','PatientID','AccessionNumber','SeriesDescription','AcquisitionTime',
                 'EchoTime','TemporalPositionIdentifier','dynamicPhase'),
                ('opaque','000111','00A-222','DCE native','123015',2.3,4,'POST'),
                ('opaque',112,'00A-222','DCE delayed','123016',2.3,5,'POST')]
  assert clean.active['B3'].number_format=='000000'
 finally:clean.close()


@pytest.mark.parametrize('mode',['qc','wrong_accession','source_changed','previous_publication'])
def test_signed_format_recovery_reads_only_the_bound_old_inputs(cohort,mode):
 c,parent=cohort
 parent.update(project_id='MR_YOLO',source_id='dicom193',backend='legacy_http')
 _,p,w,ctl,src,_,contracts=run_ready((c,parent),source=MrAuxiliaryLegacy('required'))
 cid=p['cohort_id'];old=w.ledger.state(cid)['cases'][0]
 assert old['state']=='HOLD' and old['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED'
 ctl.submit(cid,p['certificate_sha256'],'cancel',{'request_id':secrets.token_hex(16)});w.tick()
 assert w.ledger.state(cid)['cancelled']
 requested=copy.deepcopy(p['cases']);member=requested[0]['case_id']
 if mode=='wrong_accession':requested[0]['accession']='DIFFERENT_CASE'
 if mode=='source_changed':
  private=w.paths(p,old);entry=read_json(private/'source-manifest.json')[0]
  (private/'source'/entry['path']).write_bytes(b'modified evidence')
 if mode=='previous_publication':
  old['grant_id']='f'*32;w.ledger.update(cid,old)
 recovered=dict(p,cohort_id=secrets.token_hex(16),project_id='breast_cancer',
                cases=requested,format_recovery={member:cid})
 previous=read_json(contracts)
 added,_=install_contract(c,recovered)
 atomic(contracts,{'version':1,'contracts':previous['contracts']+[added]})
 new_id,_=start(c,recovered)
 for _ in range(4):w.tick()
 result=w.ledger.state(new_id)
 assert len(src.submissions)==1 and result['source_bytes']==0
 assert w.ledger.state(cid)['cases'][0]==old
 item=result['cases'][0]
 if mode=='qc':
  assert item['state']=='PUBLISHED'
  m=read_json(Path(c['exports'])/'published'/item['export_id']/'manifest.json')
  assert m['authorization']['validation']=='FORMAT_RECOVERY_QC_ONLY'
  assert m['authorization']['format_recovery']['original_cohort_id']==cid
  assert all(a['publication_role']=='QC_ONLY' for a in m['artifacts'])
  assert any(a['format']=='.nii.gz' for a in m['artifacts'])
  assert len(m['excluded_files'])==2 and all(o['role']=='UNKNOWN' for o in m['excluded_files'])
 else:
  assert item['state']=='HOLD' and not list(Path(c['grant_directory']).glob('*.json'))


def test_declared_upstream_contract_publishes_all_clean_formats_without_human_claim(cohort):
 c,s,w,ctl,src,policy,p=run_ready(cohort)
 st=w.ledger.state(s['cohort_id']);row=st['cases'][0];assert row['state']=='PUBLISHED' and len(src.submissions)==1
 pub=Path(c['exports'])/'published'/row['export_id'];m=read_json(pub/'manifest.json');e=m['authorization']
 assert e['basis']==source_contract.BASIS and e['provenance']==source_contract.PROVENANCE
 assert e['pixel_review']=='NOT_PERFORMED' and e['independent_privacy_verification'] is False
 assert e['validation']=='FORMAT_REBUILD_AND_SHA_PASSED' and e['source_manifest_sha256']==row['source_manifest_sha256']
 assert not list((Path(c['state'])/'reviews').rglob('*.json'))
 assert len(m['artifacts'])==4 and {x['format'] for x in m['artifacts']}=={'.nii.gz','.npz','.png','.xlsx'}
 for a in m['artifacts']:
  file=pub/'artifacts'/a['file'];assert hashlib.sha256(file.read_bytes()).hexdigest()==a['sha256']
  if a['format']=='.nii.gz':
   im=nib.load(file);assert not bytes(im.header['descrip']).strip(b'\0');assert not im.header.extensions
   np.testing.assert_array_equal(np.asarray(im.dataobj),np.arange(120,dtype=np.int16).reshape(4,5,6));np.testing.assert_array_equal(im.affine,np.diag([2.,3.,4.,1.]))
  elif a['format']=='.xlsx':
   book=load_workbook(file)
   try:
    for sh in book:
     rows=list(sh.values);assert rows[0][0]=='ResearchID'
     assert all('PatientID' not in str(r) and 'AccessionNumber' not in str(r) and 'SYNTHETIC_MARKER' not in str(r) and 'StudyDate' not in str(r) for r in rows)
   finally:book.close()
  elif a['format']=='.png':assert not Image.open(file).info
  else:
   with np.load(file,allow_pickle=False) as arrays:assert arrays.files==['data']
 private=w.paths(s,row);proof=read_json(private/'source-contract-evidence.json')
 version=read_json(private/'source.version.json')
 assert proof['source_version_sha256']==hashlib.sha256(canonical({'source_id':'dicom193',**version})).hexdigest()
 assert proof['contract_sha256']==source_contract.contract_digest(policy,s)
 assert 'accession' not in json.dumps(ctl.public(s['cohort_id'],s['certificate_sha256']))


def test_without_contract_old_manual_review_gate_is_unchanged(cohort):
 c,s,w,ctl,src,_,_=run_ready(cohort,contract=False)
 row=w.ledger.state(s['cohort_id'])['cases'][0]
 assert row['state']=='HOLD' and row['reason']=='REVIEW_REQUIRED' and not list(Path(c['grant_directory']).glob('*.json'))


@pytest.mark.parametrize('mismatch',['project','source','profile','cohort','spec_sha','expired','unknown_field','raw_format','client_dict','writable','symlink'])
def test_contract_is_not_cross_scope_or_client_supplied_authority(cohort,mismatch):
 c,s=cohort;s['backend']='legacy_http';policy,p=install_contract(c,s)
 if mismatch=='project':policy['project_id']='other'
 elif mismatch=='source':policy['source_id']='dicom136'
 elif mismatch=='profile':policy['profile']='npz-v1'
 elif mismatch=='cohort':policy['cohorts'][0]['cohort_id']='f'*32
 elif mismatch=='spec_sha':policy['cohorts'][0]['spec_sha256']='f'*64
 elif mismatch=='expired':policy['expires_at']=int(time.time())-1
 elif mismatch=='unknown_field':policy['pixel_reviewed']=True
 elif mismatch=='raw_format':policy['formats'].append('.dcm')
 atomic(p,{'version':1,'contracts':[policy]})
 if mismatch=='client_dict':c['source_contracts']={'contract':policy}
 elif mismatch=='writable':p.chmod(0o666)
 elif mismatch=='symlink':q=p.with_name('actual-contract.json');p.rename(q);p.symlink_to(q)
 cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False)
 for _ in range(3):w.tick()
 row=w.ledger.state(cid)['cases'][0];assert row['state']=='HOLD' and not list(Path(c['grant_directory']).glob('*.json'))
 assert 'pixel_review' not in row


def test_client_cannot_submit_contract_through_opaque_control(cohort):
 c,s=cohort;cid,ctl=start(c,s)
 with pytest.raises(CohortDenied):ctl.submit(cid,s['certificate_sha256'],'start',{'request_id':secrets.token_hex(16),'source_contracts':{}})


@pytest.mark.parametrize('attack',['digest','version_task','weak_version','version_missing','manifest_changed'])
def test_source_evidence_is_bound_to_real_files_manifest_and_version(cohort,attack):
 c,s=cohort;s['backend']='legacy_http';install_contract(c,s);cid,ctl=start(c,s);w=CohortWorker(c,ContractLegacy(),root_owned=False)
 w.tick();w.tick();row=w.ledger.state(cid)['cases'][0];path=w.paths(s,row)
 if attack=='digest':
  listing=read_json(path/'source-manifest.json');(path/'source'/listing[0]['path']).write_bytes(b'changed')
 elif attack=='manifest_changed':
  listing=read_json(path/'source-manifest.json');listing.pop();atomic(path/'source-manifest.json',listing)
 elif attack=='version_missing':(path/'source.version.json').unlink()
 else:
  v=read_json(path/'source.version.json');v['task_id']='b'*32 if attack=='version_task' else v['task_id'];v['etag']='W/"weak"' if attack=='weak_version' else v['etag'];atomic(path/'source.version.json',v)
 w.tick();row=w.ledger.state(cid)['cases'][0];assert row['state']=='HOLD' and not list(Path(c['grant_directory']).glob('*.json'))
 assert row['reason'] in {'SOURCE_MANIFEST_IDENTITY','SOURCE_VERSION_IDENTITY'}


def test_old_review_hold_resumes_only_existing_verification_and_never_resubmits(cohort):
 c,s,w,ctl,src,_,_=run_ready(cohort,contract=False)
 before=w.ledger.state(s['cohort_id']);assert before['cases'][0]['reason']=='REVIEW_REQUIRED'
 install_contract(c,s);w.tick();after=w.ledger.state(s['cohort_id'])
 assert after['cases'][0]['state']=='PUBLISHED' and after['source_bytes']==before['source_bytes'] and len(src.submissions)==1
 assert read_json(w.paths(s,after['cases'][0])/'source-contract-resume.json')['state']=='RESUMED_EXISTING_LOCAL_VERIFICATION'


def test_old_review_restore_drains_existing_files_before_earlier_pending_admission(cohort):
 c,s=cohort;s['backend']='legacy_http';s['cases']=[{'case_id':'0'*32,'accession':'PRIVATE_PENDING'},{'case_id':'f'*32,'accession':'PRIVATE_ALREADY_ACQUIRED'}]
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**2,'max_pending_cases':1}
 cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False);w.ingest()
 row=w.ledger.state(cid)['cases'][1];row.update(state='ACQUIRING',source_task_id='a'*32);w.ledger.update(cid,row)
 w.case_tick(s,row);row=w.ledger.state(cid)['cases'][1];w.case_tick(s,row)
 assert w.ledger.state(cid)['cases'][1]['reason']=='REVIEW_REQUIRED'
 before=w.ledger.state(cid)['source_bytes'];install_contract(c,s);w.tick();rows=w.ledger.state(cid)['cases']
 assert rows[0]['state']=='PENDING' and rows[1]['state']=='PUBLISHED' and src.submissions==[]
 assert w.ledger.state(cid)['source_bytes']==before


@pytest.mark.parametrize('reason',['RECONCILE_REQUIRED','SOURCE_TASK_FAILED','CAPACITY','SOURCE_FORMAT_VALIDATION_REJECTED'])
def test_contract_does_not_resume_unrelated_holds(cohort,reason):
 c,s,w,ctl,src,_,_=run_ready(cohort,contract=False);row=w.ledger.state(s['cohort_id'])['cases'][0];row['reason']=reason;w.ledger.update(s['cohort_id'],row)
 install_contract(c,s);w.tick();assert w.ledger.state(s['cohort_id'])['cases'][0]['state']=='HOLD' and len(src.submissions)==1


@pytest.mark.parametrize('change',['revoke','expire'])
def test_contract_revoked_or_expired_during_rebuild_never_gets_a_new_grant(cohort,monkeypatch,change):
 import importlib
 pub=importlib.import_module('src.research_export.publish')
 c,s=cohort;s['backend']='legacy_http';policy,p=install_contract(c,s);cid,ctl=start(c,s);w=CohortWorker(c,ContractLegacy(),root_owned=False)
 original=pub.clean_png
 def revoke(*args,**kwargs):
  original(*args,**kwargs)
  if change=='revoke':atomic(p,{'version':1,'contracts':[]})
  else:policy['expires_at']=int(time.time())-1;atomic(p,{'version':1,'contracts':[policy]})
 monkeypatch.setattr(pub,'clean_png',revoke)
 for _ in range(3):w.tick()
 row=w.ledger.state(cid)['cases'][0];assert row['state']=='HOLD' and not list(Path(c['grant_directory']).glob('*.json'))
 assert row['reason'] in {'SOURCE_CONTRACT_CHANGED','SOURCE_CONTRACT_EXPIRED'}


def test_adding_another_cohort_does_not_revoke_current_scope(cohort):
 c,s=cohort;s['backend']='legacy_http';policy,p=install_contract(c,s);cid,ctl=start(c,s);w=CohortWorker(c,ContractLegacy(),root_owned=False)
 w.tick();w.tick();row=w.ledger.state(cid)['cases'][0];proof=source_contract.authorization(w,s,row,w.paths(s,row))
 policy['cohorts'].append({'cohort_id':'f'*32,'spec_sha256':'f'*64});atomic(p,{'version':1,'contracts':[policy]})
 assert proof.assert_current()['contract_id']==policy['contract_id']


def test_bad_format_has_opaque_incident_and_does_not_starve_other_cohorts(cohort):
 c,s,w,ctl,src,policy,p=run_ready(cohort,source=ContractLegacy(bad_png=True),rolling=True)
 row=w.ledger.state(s['cohort_id'])['cases'][0];assert row['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED'
 status=ctl.public(s['cohort_id'],s['certificate_sha256']);incident=status['incidents'][0]
 assert status['state']=='COMPLETE_WITH_FAILURES' and status['outcomes']['failed']==1
 assert incident['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED' and not incident['requires_action'] and 'accession' not in json.dumps(incident)
 other=copy.deepcopy(s);other['backend']='synthetic';other['cohort_id']=secrets.token_hex(16);other['cases']=[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_2'}]
 c['rolling_cache']['cohorts'].append(other['cohort_id']);other_id,_=start(c,other)
 for _ in range(6):w.tick()
 assert w.ledger.state(other_id)['cases'][0]['state']=='PUBLISHED'


def test_contract_does_not_change_budget_or_confirmed_reclamation(cohort):
 c,s,w,ctl,src,policy,p=run_ready(cohort,rolling=True);cid=s['cohort_id'];before=w.ledger.state(cid);row=before['cases'][0]
 assert row['state']=='PUBLISHED' and before['source_bytes']>0 and before['published_bytes']>0
 for _ in range(2):w.tick()
 assert not w.ledger.state(cid)['cases'][0].get('cache_reclaimed')
 ctl.submit(cid,s['certificate_sha256'],'delivered',{'request_id':secrets.token_hex(16),**{k:row[k] for k in ['grant_id','export_id','manifest_sha256']}});w.tick();after=w.ledger.state(cid)
 assert after['cases'][0]['cache_reclaimed'] and all(after[k]==before[k] for k in ['source_bytes','published_bytes','transfer_reserved_bytes'])
 assert (w.paths(s,row)/'source-contract-evidence.json').exists()
 # Removing the source assertion does not revoke an already issued artifact grant.
 atomic(p,{'version':1,'contracts':[]});assert read_json(Path(c['grant_directory'])/(row['grant_id']+'.json'))['status']=='DELIVERED'


def test_approved_capacity_or_queue_wait_remains_explicit_and_recovers(cohort,monkeypatch):
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False);w.ingest();row=w.ledger.state(cid)['cases'][0];row['resource_wait_approved']=True;w.ledger.update(cid,row)
 def no_capacity(*_):raise CohortDenied('CAPACITY')
 monkeypatch.setattr(w,'capacity',no_capacity);w.tick();public=ctl.public(cid,s['certificate_sha256'])
 assert public['state']=='NEEDS_RESOURCE_DECISION' and public['reason']=='CAPACITY' and public['incidents'][0]['reason']=='CAPACITY'
 monkeypatch.setattr(w,'capacity',lambda *_:None);src.busy_now=True;w.tick();assert ctl.public(cid,s['certificate_sha256'])['reason']=='CLINICAL_QUEUE_BUSY'
 src.busy_now=False;w.tick();assert w.ledger.state(cid)['cases'][0]['state']=='ACQUIRING' and len(src.submissions)==1


def test_main_sigterm_finishes_current_tick_and_does_not_start_another(tmp_path):
 marker=tmp_path/'marker';release=tmp_path/'release';ended=tmp_path/'ended';config=tmp_path/'config.json';config.write_text('{}')
 code=r'''import sys,time,pathlib
from src.research_export import cohort_worker as m
root=pathlib.Path(sys.argv[1]);m.os.geteuid=lambda:0;m.read_json=lambda *a,**kw:{'state':str(root)}
class W:
 def __init__(self,c):self.c=c
 def publication_fs_ready(self):pass
 def close(self):pass
 def start_heartbeat(self,stop):
  class T:
   def join(self,timeout):pass
   def is_alive(self):return False
  return T()
 def tick(self):
  (root/'marker').write_text('entered')
  while not (root/'release').exists():time.sleep(.02)
  (root/'ended').write_text('finished')
m.CohortWorker=W;sys.argv=['worker','--config',str(root/'config.json')];m.main()'''
 p=subprocess.Popen([sys.executable,'-c',code,str(tmp_path)],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
 try:
  deadline=time.monotonic()+5
  while not marker.exists() and time.monotonic()<deadline:time.sleep(.02)
  assert marker.exists();p.send_signal(signal.SIGTERM);release.write_text('continue');out,err=p.communicate(timeout=5)
  assert p.returncode==0 and ended.read_text()=='finished'
 finally:
  if p.poll() is None:p.kill();p.wait()


def test_delegated_delivery_binds_real_frontend_and_original_case_and_grant(cohort,monkeypatch):
 from test_batch_pipeline import PIPELINE
 c,s=cohort
 s.update(source_id='dicom193',backend='legacy_http')
 cid,ctl=start(c,s)
 c.update(batch_pipeline=dict(PIPELINE),relay_acquisition_pools={cid:['dicom193','dicom136']})
 first,path=install_contract(c,s)
 other,_=install_contract(c,s,source_id='dicom136')
 atomic(path,{'version':1,'contracts':[first,other]})
 local=ContractLegacy();remote=ContractLegacy()
 local.available=lambda *_:{'foreign':0,'slots':0}
 remote.available=lambda *_:{'foreign':0,'slots':3}
 worker=CohortWorker(c,root_owned=False)
 monkeypatch.setattr(worker,'source_for',lambda spec:local if spec['source_id']=='dicom193' else remote)
 for _ in range(3):worker.tick()
 row=worker.ledger.state(cid)['cases'][0]
 assert row['state']=='PUBLISHED' and row['acquisition_source_id']=='dicom136'
 assert not local.submissions and len(remote.submissions)==1
 grant=read_json(Path(c['grant_directory'])/(row['grant_id']+'.json'))
 assert grant['parent_cohort']==cid
 evidence=read_json(worker.paths(s,row)/'source-contract-evidence.json')
 version=read_json(worker.paths(s,row)/'source.version.json')
 assert evidence['cohort_spec_sha256']==hashlib.sha256(canonical(s)).hexdigest()
 assert evidence['contract_id']==other['contract_id'] and evidence['source_id']=='dicom136'
 assert evidence['source_version_sha256']==hashlib.sha256(canonical(dict(version,source_id='dicom136'))).hexdigest()
 assert ctl.public(cid,s['certificate_sha256'])['execution']['acquisition_sources']['dicom136']['submitted']==1
