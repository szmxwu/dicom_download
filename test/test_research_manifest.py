"""The original public manifest must survive the source retiring a delivery."""

import hashlib
from io import BytesIO
import json

import pytest

from src.research_export.fetch import Fetch


@pytest.fixture
def entry(tmp_path,monkeypatch):
 gid,e,cid='a'*32,'b'*32,'c'*32
 artifact={'artifact_id':'d'*32,'format':'.nii.gz','ct_capture':{'version':1}}
 live={'project_id':'research_agent','export_id':e,'authorization':{'cohort_id':cid},'artifacts':[artifact]}
 original={**live,'artifacts':[{**artifact,'file':'d'*32+'.nii.gz'}]}
 checksum=hashlib.sha256((json.dumps(original,sort_keys=True)+'\n').encode()).hexdigest()
 row=dict(export_id=e,project_id='research_agent',cohort_id=cid,manifest_sha256=checksum)
 (tmp_path/'cohort-grants.json').write_text(json.dumps({gid:row}))
 fetch=Fetch(tmp_path/'unused')
 monkeypatch.setattr(fetch,'settings',lambda key:({'state':str(tmp_path)},e,None))
 calls=[]
 def request(*args):
  calls.append(args)
  return BytesIO(json.dumps(live).encode())
 monkeypatch.setattr(fetch,'request',request)
 return fetch,gid,live,calls,tmp_path/'cohort-manifests'/(checksum+'.json')


def test_closed_source(entry):
 fetch,gid,live,calls,path=entry
 assert fetch.manifest(gid)==live
 assert path.stat().st_mode & 0o777==0o600
 assert 'file' not in json.loads(path.read_bytes())['artifacts'][0]
 live.clear()
 assert fetch.manifest(gid)['export_id']=='b'*32 and len(calls)==1


@pytest.mark.parametrize('change',['digest','cohort','file','export','project'])
@pytest.mark.parametrize('cached',[True,False])
def test_bad_identity(entry,change,cached):
 fetch,gid,live,calls,path=entry
 if cached:fetch.manifest(gid)
 if change=='digest':live['artifacts'][0]['ct_capture']['version']=2
 if change=='cohort':live['authorization']['cohort_id']='e'*32
 if change=='file':live['artifacts'][0]['file']='d'*32+'.nii.gz'
 if change=='export':live['export_id']='f'*32
 if change=='project':live['project_id']='other'
 if cached:path.write_text(json.dumps(live))
 with pytest.raises(ValueError,match='manifest_identity'):fetch.manifest(gid)
 assert len(calls)==1 and path.exists()==cached


def test_unsafe_cache(entry,tmp_path):
 fetch,gid,live,calls,path=entry
 path.parent.symlink_to(tmp_path,target_is_directory=True)
 with pytest.raises(ValueError,match='cache_path'):fetch.manifest(gid)
 assert not calls


def breast_delivery(tmp_path, monkeypatch, source, mode='ordinary'):
 gid, export, cid = 'a'*32, 'b'*32, 'c'*32
 auth = dict(cohort_id=cid, project_id='breast_cancer', source_id=source,
             cohort_spec_sha256='f'*64, validation='FORMAT_REBUILD_AND_SHA_PASSED')
 artifact = dict(artifact_id='e'*32, format='.nii.gz', sha256='9'*64)
 live = dict(project_id=auth['project_id'], export_id=export, authorization=auth, artifacts=[artifact])
 if mode != 'ordinary':
  auth.update(validation=mode)
  marker = 'partial_publication' if mode=='FORMAT_PARTIAL_QC_ONLY' else 'format_recovery'
  auth[marker]={'requires_project_review':True}
  artifact['publication_role']='QC_ONLY'
  live['excluded_files']=[{'reason':'constant_nifti'}]
 full={**live,'artifacts':[{**artifact,'file':artifact['artifact_id']+artifact['format']}]}
 raw=(json.dumps(full,sort_keys=True)+'\n').encode()
 digest=hashlib.sha256(raw).hexdigest()
 scope=dict(source_id=source,project_id=auth['project_id'],spec_sha256='f'*64)
 cfg=dict(downloads=str(tmp_path/'exports'),state=str(tmp_path),cohorts={cid:scope})
 (tmp_path/'exports').mkdir()
 (tmp_path/'cohort-grants.json').write_text(json.dumps({gid:dict(
     project_id=auth['project_id'],cohort_id=cid,export_id=export,manifest_sha256=digest)}))
 fetch=Fetch(tmp_path/'unused')
 monkeypatch.setattr(fetch,'settings',lambda _: (cfg,export,None))
 calls=[]
 def upstream(*args):
  calls.append(args)
  if len(calls)>1:raise AssertionError('Source grant was already retired')
  return BytesIO(json.dumps(live).encode())
 monkeypatch.setattr(fetch,'request',upstream)
 return fetch,gid,live,calls,scope,tmp_path/'exports'/export/'manifest.qc.json',raw


@pytest.mark.parametrize('source',['dicom193','dicom136','dicoma800'])
@pytest.mark.parametrize('mode',['ordinary','FORMAT_RECOVERY_QC_ONLY','FORMAT_PARTIAL_QC_ONLY'])
def test_breast_manifest_after_delivery(tmp_path,monkeypatch,source,mode):
 f,gid,m,calls,scope,qc,raw=breast_delivery(tmp_path,monkeypatch,source,mode)
 assert f.manifest(gid)==m
 assert len(calls)==1 and qc.exists()==(mode!='ordinary')
 if mode!='ordinary':assert qc.read_bytes()==raw
 assert f.manifest(gid)==m and len(calls)==1
 assert not (tmp_path/'exports'/m['export_id']/('e'*32+'.nii.gz')).exists()
 assert f.leases=={} and f.jobs=={}


@pytest.mark.parametrize('mode',['FORMAT_RECOVERY_QC_ONLY','FORMAT_PARTIAL_QC_ONLY'])
def test_verified_existing_qc_is_offline_and_public(tmp_path,monkeypatch,mode):
 f,gid,m,calls,scope,qc,raw=breast_delivery(tmp_path,monkeypatch,'dicom136',mode)
 qc.parent.mkdir();qc.write_bytes(raw)
 assert f.manifest(gid)==m and not calls
 assert qc.read_bytes()==raw and 'file' not in f.manifest(gid)['artifacts'][0]
 assert len(list((tmp_path/'cohort-manifests').glob('*.json')))==1


@pytest.mark.parametrize('key',['source_id','project_id','spec_sha256'])
def test_breast_scope_must_still_match(tmp_path,monkeypatch,key):
 f,gid,m,calls,scope,qc,raw=breast_delivery(tmp_path,monkeypatch,'dicoma800')
 assert f.manifest(gid)==m
 scope[key]='different'
 with pytest.raises(ValueError,match='manifest_identity'):f.manifest(gid)
 assert len(calls)==1


@pytest.mark.parametrize('bad',['edited','link','ordinary'])
def test_qc_substitution_denied(tmp_path,monkeypatch,bad):
 mode='ordinary' if bad=='ordinary' else 'FORMAT_PARTIAL_QC_ONLY'
 f,gid,m,calls,scope,qc,raw=breast_delivery(tmp_path,monkeypatch,'dicom136',mode)
 qc.parent.mkdir()
 if bad=='link':
  src=tmp_path/'other';src.write_bytes(raw);qc.symlink_to(src)
 else:qc.write_bytes(raw.replace(b'constant_nifti',b'changed') if bad=='edited' else raw)
 with pytest.raises((OSError,ValueError)):f.manifest(gid)
 assert not calls and not list((tmp_path/'cohort-manifests').glob('*.json'))
