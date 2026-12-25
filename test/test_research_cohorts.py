import io,json,os,pwd,secrets,time,zipfile,stat,hashlib
from pathlib import Path
import numpy as np
import pytest
from PIL import Image
from src.research_export.cohorts import CohortControl,CohortLedger,CohortDenied,atomic,canonical,validate_spec
from src.research_export.cohort_admin import register
from src.research_export.cohort_worker import CohortWorker
from src.research_export.cohort_source import LegacySource,extract_research_files
from src.research_export.cohort_fetch import CohortFollower,configured_grants

@pytest.fixture
def cohort(tmp_path):
 root=tmp_path/'private';root.mkdir();paths={'state':str(root),'registry':str(tmp_path/'registry.json'),'ingress':str(tmp_path/'ingress'),'status':str(tmp_path/'status'),'exports':str(tmp_path/'exports'),'grant_directory':str(tmp_path/'grants'),'mapping_key':str(tmp_path/'mapping.key')}
 for p in ['specs','reviews','work']:(root/p).mkdir()
 for key in ['ingress','status','exports','grant_directory']:Path(paths[key]).mkdir()
 Path(paths['mapping_key']).write_bytes(b'k'*32);atomic(paths['registry'],{'cohorts':{}})
 now=int(time.time());s={'version':1,'cohort_id':secrets.token_hex(16),'project_id':'test','backend':'synthetic','profile':'nifti-v1','certificate_sha256':'a'*64,'not_before':now-1,'expires_at':now+3600,'max_source_bytes':32*1024**2,'max_published_bytes':32*1024**2,'max_download_bytes':64*1024**2,'max_case_bytes':8*1024**2,'min_free_bytes':24*1024**3,'cases':[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_0'}]}
 return paths,s

def start(c,s):
 cid=register(c,s);control=CohortControl(c['registry'],c['ingress'],c['status'],root_owned=False);control.submit(cid,s['certificate_sha256'],'start',{'request_id':secrets.token_hex(16)})
 return cid,control

def test_synthetic_pipeline_publishes_clean_fixed_sub_batch(cohort):
 c,s=cohort;cid,ctl=start(c,s);worker=CohortWorker(c,root_owned=False)
 for _ in range(3):worker.tick()
 status=ctl.public(cid,s['certificate_sha256']);assert status['state']=='COMPLETE' and len(status['published'])==1
 assert 'SYNTHETIC_CASE' not in json.dumps(status) and 'accession' not in json.dumps(status)
 child=status['published'][0];g=json.loads((Path(c['grant_directory'])/(child['grant_id']+'.json')).read_text());assert g['parent_cohort']==cid and g['certificate_sha256']==s['certificate_sha256']
 m=json.loads((Path(c['exports'])/'published'/child['export_id']/'manifest.json').read_text());assert m['case_count']==1 and len(m['artifacts'])==4
 assert status['transfer_reserved_bytes']==g['max_bytes']
 # New request IDs cannot create new acquisition/publication or reset parent accounting.
 ctl.submit(cid,s['certificate_sha256'],'start',{'request_id':secrets.token_hex(16)});worker.tick();again=ctl.public(cid,s['certificate_sha256']);assert again['published']==status['published'];assert again['source_bytes']==status['source_bytes']

@pytest.mark.parametrize('extra',[{'accession':'PRIVATE'},{'url':'http://elsewhere'},{'options':{}},{'path':'/etc/passwd'}])
def test_only_opaque_control_fields_allowed(cohort,extra):
 c,s=cohort;cid,ctl=start(c,s)
 with pytest.raises(CohortDenied):ctl.submit(cid,s['certificate_sha256'],'start',dict(request_id=secrets.token_hex(16),**extra))
 with pytest.raises(CohortDenied):ctl.public(cid,'b'*64)

def test_spec_scope_and_immutability(cohort):
 c,s=cohort
 for patch in [dict(backend='shell'),dict(profile='raw_dicom'),dict(expires_at=s['not_before']+15*86400),dict(cases=[dict(s['cases'][0],url='http://other')]),dict(max_case_bytes=True)]:
  with pytest.raises((CohortDenied,TypeError)):validate_spec(dict(s,**patch))
 ledger=CohortLedger(Path(c['state'])/'ledger.sqlite');ledger.register(s)
 with pytest.raises(CohortDenied):ledger.register(dict(s,max_source_bytes=s['max_source_bytes']+1))

def test_budget_survives_new_requests_and_restart(cohort):
 c,s=cohort;s['max_source_bytes']=10;ledger=CohortLedger(Path(c['state'])/'ledger.sqlite');ledger.register(s);ledger.reserve(s,'source',7)
 for _ in range(3):ledger.command(s,{'cohort_id':s['cohort_id'],'request_id':secrets.token_hex(16),'peer':s['certificate_sha256'],'action':'start'})
 ledger=CohortLedger(ledger.path)
 with pytest.raises(CohortDenied):ledger.reserve(s,'source',4)
 assert ledger.state(s['cohort_id'])['source_bytes']==7

def test_unknown_submission_recovers_closed_but_status_read_does_not_change_it(cohort):
 c,s=cohort;ledger=CohortLedger(Path(c['state'])/'ledger.sqlite');ledger.register(s);row=ledger.state(s['cohort_id'])['cases'][0];row['state']='SUBMITTING';ledger.update(s['cohort_id'],row)
 assert CohortLedger(ledger.path).state(s['cohort_id'])['cases'][0]['state']=='SUBMITTING'
 assert CohortLedger(ledger.path,recover=True).state(s['cohort_id'])['cases'][0]['reason']=='RECONCILE_REQUIRED'

def test_cancel_is_final_and_never_cancels_shared_clinical_task(cohort):
 c,s=cohort;cid,ctl=start(c,s);worker=CohortWorker(c,root_owned=False);worker.tick();ctl.submit(cid,s['certificate_sha256'],'cancel',{'request_id':secrets.token_hex(16)});worker.tick()
 assert ctl.public(cid,s['certificate_sha256'])['state']=='CANCELLED'
 with pytest.raises(CohortDenied):worker.ledger.command(s,{'cohort_id':cid,'request_id':secrets.token_hex(16),'peer':s['certificate_sha256'],'action':'start'})
 assert not list(Path(c['grant_directory']).iterdir())

@pytest.mark.parametrize('attack',['traversal','symlink','oversize'])
def test_zip_paths_and_size_are_not_executable_or_extractable(tmp_path,attack):
 p=tmp_path/'source.zip'
 with zipfile.ZipFile(p,'w') as z:
  if attack=='traversal':z.writestr('../private.png',b'bad')
  elif attack=='symlink':
   i=zipfile.ZipInfo('link.png');i.create_system=3;i.external_attr=(stat.S_IFLNK|0o777)<<16;z.writestr(i,'/etc/passwd')
  else:z.writestr('image.png',b'x'*100)
 with pytest.raises(CohortDenied):extract_research_files(p,tmp_path/'out',50)
 assert not (tmp_path.parent/'private.png').exists()

class FakeLegacy:
 def __init__(self):self.submissions=[];self.busy_now=False
 def busy(self):return self.busy_now
 def submit(self,acc,profile):self.submissions.append((acc,profile));return 'a'*32
 def status(self,task):return 'completed'
 def download(self,task,path,limit,charge):
  import nibabel as nib
  data=io.BytesIO();image=io.BytesIO();Image.fromarray(np.arange(256,dtype=np.uint8).reshape(16,16)).save(image,format='PNG')
  with zipfile.ZipFile(data,'w') as z:
   z.writestr('PRIVATE_PATH/image.nii',nib.Nifti1Image(np.arange(512,dtype=np.int16).reshape(8,8,8),np.eye(4)).to_bytes())
   z.writestr('PRIVATE_PATH/preview.png',image.getvalue());z.writestr('metadata_private.json','PRIVATE_ID')
  raw=data.getvalue();charge(len(raw));Path(path).write_bytes(raw);return len(raw)

def test_new_acquisition_stays_private_without_hash_bound_review(cohort):
 c,s=cohort;s.update(backend='legacy_http');s['cases'][0]['accession']='PRIVATE_CASE_NOT_FOR_LOGS';cid,ctl=start(c,s);source=FakeLegacy();worker=CohortWorker(c,source,root_owned=False)
 for _ in range(3):worker.tick()
 state=worker.ledger.state(cid);row=state['cases'][0];assert row['state']=='HOLD' and row['reason']=='REVIEW_REQUIRED'
 assert len(source.submissions)==1 and not list(Path(c['grant_directory']).iterdir())
 public=ctl.public(cid,s['certificate_sha256']);assert 'PRIVATE_' not in json.dumps(public) and 'source_task_id' not in json.dumps(public)
 path=Path(c['state'])/'work'/cid/row['case_id'];files=json.loads((path/'source-manifest.json').read_text());review={'policy_version':'research-v1','reviewer':'trusted-test','source_manifest_sha256':row['source_manifest_sha256'],'files':[dict(f,case_ref='IGNORED_CALLER_VALUE',pixel_review={'status':'approved','evidence':'sha-bound-test'},quality_review={'status':'approved','evidence':'sha-bound-test'}) for f in files]}
 folder=Path(c['state'])/'reviews'/cid;folder.mkdir();atomic(folder/(row['case_id']+'.json'),review);ctl.submit(cid,s['certificate_sha256'],'resume',{'request_id':secrets.token_hex(16)});worker.tick()
 assert ctl.public(cid,s['certificate_sha256'])['state']=='COMPLETE' and len(source.submissions)==1

def test_busy_clinical_queue_requires_decision_and_is_not_silently_queued(cohort):
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s);source=FakeLegacy();source.busy_now=True;worker=CohortWorker(c,source,root_owned=False);worker.tick();assert ctl.public(cid,s['certificate_sha256'])['state']=='NEEDS_RESOURCE_DECISION';assert source.submissions==[]
 source.busy_now=False;ctl.submit(cid,s['certificate_sha256'],'resume',{'request_id':secrets.token_hex(16)});worker.tick();assert source.submissions==[]

def test_follower_persists_and_does_not_accept_unregistered_cohort(cohort,tmp_path,monkeypatch):
 from src.research_export.queue import DurableFetch
 c,s=cohort;state=tmp_path/'fetch';state.mkdir();cfg=state/'config.json';user=pwd.getpwuid(os.getuid()).pw_name
 cfg.write_text(json.dumps({'state':str(state),'grants':{},'clients':[user],'cohorts':{s['cohort_id']:{'project_id':s['project_id']}}}));q=DurableFetch(cfg)
 with pytest.raises(ValueError):q.call({'operation':'cohort_start','cohort_id':'f'*32},os.getuid())
 out=q.call({'operation':'cohort_start','cohort_id':s['cohort_id']},os.getuid());assert out['state']=='QUEUED'
 q2=DurableFetch(cfg);assert q2.call({'operation':'cohort_status','cohort_id':s['cohort_id']},os.getuid())['request_id']==out['request_id']


def test_full_shared_queue_leaves_one_direct_slot_per_source(tmp_path):
 from src.research_export.cohort_fetch import ACTIVE_FOLLOW_LIMIT,follow_usage
 from src.research_export.queue import DurableFetch
 cfg=tmp_path/'config.json';user=pwd.getpwuid(os.getuid()).pw_name
 relay=[f'{i+1:032x}' for i in range(ACTIVE_FOLLOW_LIMIT+1)]
 scope={cid:{'project_id':'test','source_id':'dicom136'} for cid in relay}
 direct=[f'{i+100:032x}' for i in range(4)]
 for cid,source in zip(direct,('dicom193','dicom136','dicoma800','dicom136')):
  scope[cid]={'project_id':'test','source_id':source,'transport':'direct-v1'}
 cfg.write_text(json.dumps({'state':str(tmp_path),'grants':{},'clients':[user],'cohorts':scope}))
 follower=DurableFetch(cfg).cohorts
 for cid in relay+direct:
  follower.call({'operation':'cohort_start','cohort_id':cid})
 config,_,rows=follower.store()
 assert rows[relay[-1]]['state']=='WAITING_FOR_SLOT'
 assert all(rows[cid]['state']=='WAITING_FOR_SLOT' for cid in direct)
 request_ids={cid:rows[cid]['request_id'] for cid in direct}
 assert follower.schedule_followers(config,rows)
 assert [rows[cid]['state'] for cid in direct]==['QUEUED','QUEUED','QUEUED','WAITING_FOR_SLOT']
 assert rows[relay[-1]]['state']=='WAITING_FOR_SLOT'
 assert follow_usage(scope,rows)==(ACTIVE_FOLLOW_LIMIT,{'dicom193','dicom136','dicoma800'})
 assert request_ids=={cid:rows[cid]['request_id'] for cid in direct}


# Reuse the existing gateway's locally generated CA and TLS server fixture.
from test_research_export import certificates,source,gateway

def test_tls_opaque_cohort_and_parent_revoke_gate(gateway,cohort,certificates):
 import ssl,urllib.request,urllib.error,urllib.parse
 get,_,_,_,g,store=gateway;c,s=cohort;s['certificate_sha256']=g['certificate_sha256'];c['exports']=str(store.published.parent)
 cid,ctl=start(c,s);store.cohorts=ctl;store.cohort_grants=Path(c['grant_directory'])
 with get('/v1/cohorts/'+cid) as r:
  assert json.load(r)['state']=='COHORT_REGISTERED';origin='https://'+urllib.parse.urlsplit(r.geturl()).netloc
 with pytest.raises(urllib.error.HTTPError) as error:get('/v1/cohorts/'+cid,client='other')
 assert error.value.code==404
 context=ssl.create_default_context(cafile=certificates/'ca.crt');context.load_cert_chain(certificates/'client.crt',certificates/'client.key');opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=context))
 def post(body):return opener.open(urllib.request.Request(origin+'/v1/cohorts/'+cid+'/start',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'}),timeout=5)
 with pytest.raises(urllib.error.HTTPError) as error:post({'request_id':secrets.token_hex(16),'accession':'PRIVATE'})
 assert error.value.code==404
 with post({'request_id':secrets.token_hex(16)}) as r:assert r.status==202
 worker=CohortWorker(c,root_owned=False)
 for _ in range(3):worker.tick()
 with get('/v1/cohorts/'+cid) as r:child=json.load(r)['published'][0]
 with get('/v1/exports/'+child['export_id']+'/lease',headers={'X-Export-Grant':child['grant_id']}) as r:lease=json.load(r)['token']
 headers={'X-Export-Grant':child['grant_id'],'X-Export-Lease':lease}
 with get('/v1/exports/'+child['export_id']+'/manifest',headers=headers) as r:assert len(json.load(r)['artifacts'])==4
 value=json.loads(Path(c['registry']).read_text());value['cohorts'][cid]['status']='REVOKED';atomic(c['registry'],value)
 with pytest.raises(urllib.error.HTTPError) as error:get('/v1/exports/'+child['export_id']+'/manifest',headers=headers)
 assert error.value.code==404

def test_source_zip_resumes_with_same_version_and_charges_remaining_bytes(tmp_path):
 class Reply:
  def __init__(self,data=b'',status=200,fail=False):self.headers={'ETag':'"fixed"','Content-Length':'20'};self.status=status;self.data=data;self.fail=fail;self.count=0
  def __enter__(self):return self
  def __exit__(self,*args):pass
  def read(self,n):
   self.count+=1
   if self.fail and self.count>1:raise TimeoutError('temporary')
   b=self.data[:n];self.data=self.data[n:];return b
 class Opener:
  def __init__(self):self.calls=0;self.ranges=[]
  def open(self,request,**kwargs):
   if request.get_method()=='HEAD':return Reply()
   self.calls+=1;self.ranges.append(request.get_header('Range'))
   return Reply(b'12345678',fail=True) if self.calls==1 else Reply(b'abcdefghijkl',206)
 source=LegacySource();source.opener=Opener();charge=[];path=tmp_path/'source.zip'
 with pytest.raises(CohortDenied,match='SOURCE_TRANSIENT'):source.download('a'*32,path,30,charge.append)
 assert path.with_suffix('.partial').stat().st_size==8
 source.download('a'*32,path,30,charge.append)
 assert path.read_bytes()==b'12345678abcdefghijkl';assert sum(charge)==20;assert source.opener.ranges==[None,'bytes=8-']

def test_cohort_follower_automatically_queues_only_published_grants(cohort,tmp_path,monkeypatch):
 from src.research_export.queue import DurableFetch
 c,s=cohort;state=tmp_path/'fetch';state.mkdir();cfg=state/'cfg.json';user=pwd.getpwuid(os.getuid()).pw_name;cid=s['cohort_id'];gid='c'*32;eid='d'*32
 cfg.write_text(json.dumps({'state':str(state),'grants':{},'clients':[user],'cohorts':{cid:{'project_id':'test'}}}));q=DurableFetch(cfg)
 def request(cid,action=None,rid=None):return {'cohort_id':cid,'state':'REQUESTED'} if action else {'cohort_id':cid,'project_id':'test','state':'COMPLETE','published':[{'grant_id':gid,'export_id':eid,'manifest_sha256':'e'*64}]}
 monkeypatch.setattr(q.cohorts,'request',request);q.call({'operation':'cohort_start','cohort_id':cid},os.getuid());q.cohorts.tick()
 assert configured_grants(json.loads(cfg.read_text()))[gid]==eid
 reply=q.call({'operation':'cohort_status','cohort_id':cid},os.getuid());assert reply['state']=='FETCHING' and len(reply['batches'])==1
 with q.db() as db:assert db.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==1
 q.cohorts.tick();assert q.call({'operation':'cohort_status','cohort_id':cid},os.getuid())['state']=='FETCHING'
 with q.db() as db:db.execute("UPDATE jobs SET state='SUCCEEDED'")
 assert q.call({'operation':'cohort_status','cohort_id':cid},os.getuid())['state']=='ACCEPTED'
 with q.db() as db:assert db.execute('SELECT COUNT(*) FROM jobs').fetchone()[0]==1

@pytest.mark.parametrize(('sid','url'),[
 ('dicom193','http://127.0.0.1:5005'),
 ('dicom136','http://172.17.250.136:5005'),
 ('dicoma800','http://172.21.0.27:5005'),
])
def test_fixed_source_selection_is_bound_to_immutable_scope(cohort,sid,url):
 c,s=cohort;s['source_id']=sid
 cid,ctl=start(c,s);worker=CohortWorker(c,root_owned=False)
 adapter=worker.source_for(s)
 assert adapter.BASE==url
 for _ in range(3):worker.tick()
 assert ctl.public(cid,s['certificate_sha256'])['source_id']==sid
 changed=dict(s,source_id='dicom136' if sid=='dicom193' else 'dicom193')
 with pytest.raises(CohortDenied):worker.ledger.register(changed)

@pytest.mark.parametrize('source',['http://172.17.250.136:5005','http://172.21.0.27:5005','http://169.254.169.254','localhost',None,[],{}])
def test_source_url_and_unknown_alias_denied(cohort,source):
 _,s=cohort
 with pytest.raises(CohortDenied):validate_spec(dict(s,source_id=source))
 with pytest.raises(CohortDenied):LegacySource(source)

def test_legacy_spec_hash_is_not_changed_by_source_default(cohort):
 _,s=cohort;before=canonical(s);assert validate_spec(s) is s
 assert canonical(s)==before and 'source_id' not in s
 worker=CohortWorker(cohort[0],root_owned=False)
 assert worker.source_for(s).BASE=='http://127.0.0.1:5005'
 assert worker.source_for(dict(s,source_id='dicom136')).BASE=='http://172.17.250.136:5005'
 assert worker.source_for(s).BASE=='http://127.0.0.1:5005'

def test_follower_rejects_different_registered_source(cohort,tmp_path):
 from src.research_export.queue import DurableFetch
 c,s=cohort;state=tmp_path/'client-source';state.mkdir();cfg=state/'config.json';user=pwd.getpwuid(os.getuid()).pw_name
 cfg.write_text(json.dumps({'state':str(state),'grants':{},'clients':[user],'cohorts':{s['cohort_id']:{'project_id':s['project_id'],'source_id':'dicom193'}}}))
 q=DurableFetch(cfg);f=CohortFollower(q);f.call({'operation':'cohort_start','cohort_id':s['cohort_id']})
 f.request=lambda *args,**kw:dict(cohort_id=s['cohort_id'],project_id=s['project_id'],source_id='dicom136',state='RUNNING',published=[])
 f.tick();row=f.call({'operation':'cohort_status','cohort_id':s['cohort_id']})
 assert row['state']=='BLOCKED' and row['error']=='MANIFEST_IDENTITY'

def test_unstarted_registration_is_not_reported_as_expired_machine_lease(cohort):
 c,s=cohort;cid=register(c,s);worker=CohortWorker(c,root_owned=False);worker.tick()
 ctl=CohortControl(c['registry'],c['ingress'],c['status'],root_owned=False)
 status=ctl.public(cid,s['certificate_sha256'])
 assert status['state']=='COHORT_REGISTERED' and status['lease_until']==0 and status['counts']['PENDING']==1


@pytest.mark.parametrize('profile', ['nifti-v1', 'npz-v1'])
def test_cohort_source_explicitly_requires_clean_volumes(profile):
 source=LegacySource(local=True);posts=[]
 def reply(path,body=None):
  if path=='/api/queue/status':return {'research_volume_version':1}
  posts.append(body)
  return {'task_id':'1'*32}
 source.json=reply
 source.submit('SYNTHETIC',profile)
 assert posts[0]['options']['research_volumes'] is True
 if profile=='nifti-v1':
  source.submit('SYNTHETIC',profile,capture_request={'signed':True})
  assert 'research_volumes' not in posts[1]['options']
  assert posts[1]['research_ct_capture']=={'signed':True}


def test_worker_guards_against_previous_mr_reconstructions_and_overlay_sidecars(tmp_path):
 archive=tmp_path/'old.zip';target=tmp_path/'clean'
 with zipfile.ZipFile(archive,'w') as z:
  for name in ('mixed/mr_0001_stack.nii.gz','mixed/mr_0002_part.nii.gz','mixed/preview.png',
               'other/mr_0001_part.npz','good/adc_ROI.nii.gz','good/adc_roi1_preview.png',
               'good/adc_roi3.npz','good/adc.npz','good/THYROID.nii.gz'):
   z.writestr(name,name.encode())
 files=extract_research_files(archive,target,5000)
 assert sorted((target/f['path']).read_bytes() for f in files)==[b'good/THYROID.nii.gz',b'good/adc.npz']


def test_source_rejects_legacy_web_before_submit_and_does_not_publish_workbook_only(tmp_path):
 source=LegacySource(local=True)
 calls=[]
 source.json=lambda path,body=None:calls.append((path,body)) or {}
 with pytest.raises(CohortDenied,match='SOURCE_VOLUME_POLICY_UNAVAILABLE'):
  source.submit('SYNTHETIC','nifti-v1')
 assert calls==[('/api/queue/status',None)]
 archive=tmp_path/'old.zip'
 with zipfile.ZipFile(archive,'w') as z:
  z.writestr('mixed/mr_0001_part.nii.gz',b'partial')
  z.writestr('data.xlsx',b'xlsx')
 with pytest.raises(CohortDenied,match='NO_RESEARCH_ARTIFACTS'):
  extract_research_files(archive,tmp_path/'out',500)


def test_incident_diagnostics_expose_safe_codes_with_no_queue_changes(cohort):
    c, s = cohort
    cid, control = start(c, s)
    worker = CohortWorker(c, root_owned=False)
    worker.ingest()
    original = worker.ledger.state(cid)['cases'][0]
    worker.ledger.update(cid, dict(original, state='HOLD', reason='SOURCE_OR_REVIEW_REJECTED',
                                   resume_state='ACQUIRING', source_queue_only=True,
                                   source_task_id='a' * 32, retained_source_error='SOURCE_ZIP_METADATA'))
    status = worker.emit(s)
    incident = control.public(cid, s['certificate_sha256'])['incidents'][0]
    assert status['state'] == 'COMPLETE_WITH_FAILURES'
    assert incident['reason'] == 'SOURCE_OR_REVIEW_REJECTED'
    assert incident['diagnostic']['phase'] == 'ACQUIRING'
    assert incident['diagnostic']['code'] == 'SOURCE_ZIP_METADATA'
    assert incident['requires_action'] is False
    assert 'source_task_id' not in json.dumps(incident)


def test_incident_diagnostics_omit_unbound_codes_and_arbitrary_text():
    from src.research_export.cohort_worker import incident_detail

    row = dict(state='HOLD', resume_state='VERIFYING', source_rejection_code='/private/source',
               format_rejection_code='constant_nifti', source_failure_code='NO_MATCHING_SERIES',
               source_failure_for_task='a' * 32, source_task_id='b' * 32)
    generic = incident_detail(row, 'SOURCE_OR_REVIEW_REJECTED')
    assert generic['code'] == 'SOURCE_OR_REVIEW_REJECTED'
    assert '/private' not in json.dumps(generic)
    assert incident_detail(row, 'SOURCE_FORMAT_VALIDATION_REJECTED')['code'] == 'constant_nifti'
    assert incident_detail(row, 'SOURCE_TASK_FAILED')['code'] == 'SOURCE_TASK_FAILED'
    row['source_failure_for_task'] = row['source_task_id']
    assert incident_detail(row, 'SOURCE_TASK_FAILED')['code'] == 'NO_MATCHING_SERIES'
