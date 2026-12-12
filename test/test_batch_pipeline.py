import collections,json,os,pwd,secrets,threading,time
from pathlib import Path
import pytest
from test_research_cohorts import cohort,start
from src.research_export.cohorts import CohortDenied,atomic,CohortControl
from src.research_export.cohort_source import LegacySource
from src.research_export.cohort_worker import CohortWorker
from src.research_export import batch_pipeline
from src.research_export.queue import DurableFetch

PIPELINE={'version':1,'per_source_inflight':3,'steps_per_cohort':12,'steps_per_tick':32,'tick_seconds':1,'rate_bytes_s':50*1024**2}

class Source:
 def __init__(self):self.tasks={};self.submitted=[]
 def available(self,owned,limit):return {'foreign':0,'slots':max(0,limit-sum(v=='running' for v in self.tasks.values()))}
 def submit(self,acc,profile):
  task=secrets.token_hex(16);self.tasks[task]='running';self.submitted.append(task);return task
 def status(self,task):return self.tasks[task]


def test_batch_fills_three_source_slots_and_does_not_duplicate_on_later_ticks(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);s['backend']='legacy_http';s['cases']=[{'case_id':secrets.token_hex(16),'accession':'PRIVATE_'+str(i)} for i in range(8)]
 cid,_=start(c,s);source=Source();worker=CohortWorker(c,source,root_owned=False);worker.tick()
 assert len(source.submitted)==3
 assert collections.Counter(r['state'] for r in worker.ledger.state(cid)['cases'])=={'ACQUIRING':3,'PENDING':5}
 for _ in range(4):worker.tick()
 assert len(source.submitted)==3
 public=worker.emit(s);assert public['execution']['mode']=='BOUNDED_BATCH_PIPELINE';assert not any(x in json.dumps(public) for x in ['PRIVATE_',*source.submitted])


def test_three_fixed_sources_schedule_independently(cohort,monkeypatch):
 c,s=cohort
 c['batch_pipeline']=dict(PIPELINE)
 sources={sid:Source() for sid in ('dicom193','dicom136','dicoma800')}
 ids={}
 for sid in sources:
  spec=dict(s,backend='legacy_http',source_id=sid,cohort_id=secrets.token_hex(16),
            cases=[{'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_{sid}_{i}'} for i in range(4)])
  ids[sid],_=start(c,spec)
 worker=CohortWorker(c,root_owned=False)
 monkeypatch.setattr(worker,'source_for',lambda spec:sources[spec['source_id']])
 for _ in range(2):worker.tick()
 for sid,source in sources.items():
  assert len(source.submitted)==3
  assert collections.Counter(r['state'] for r in worker.ledger.state(ids[sid])['cases'])=={'ACQUIRING':3,'PENDING':1}


def test_direct_scheduler_admits_soonest_expiry_before_later_batch(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);c['site_source_id']='dicom193'
 scopes=[]
 for hours in (48,2):
  spec=dict(s,backend='legacy_http',source_id='dicom193',cohort_id=secrets.token_hex(16),
            expires_at=int(time.time())+hours*3600,
            cases=[{'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_H{hours}_{i}'} for i in range(4)])
  scopes.append(start(c,spec)[0])
 worker=CohortWorker(c,Source(),root_owned=False);worker.tick()
 assert collections.Counter(r['state'] for r in worker.ledger.state(scopes[0])['cases'])=={'PENDING':4}
 assert collections.Counter(r['state'] for r in worker.ledger.state(scopes[1])['cases'])=={'ACQUIRING':3,'PENDING':1}


def test_a_free_processing_slot_prioritizes_an_unserved_source(cohort):
 from concurrent.futures import Future
 from types import SimpleNamespace
 from src.research_export.cohorts import read_json
 c,s=cohort
 pipeline=dict(PIPELINE,processing_workers=3)
 c['batch_pipeline']=pipeline
 slow=dict(s,source_id='dicom136',cohort_id=secrets.token_hex(16))
 other=dict(s,source_id='dicoma800',cohort_id=secrets.token_hex(16))
 s=dict(s,source_id='dicom193',cases=[{'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_CASE_{i}'} for i in range(2)])
 for spec in (s,slow,other):start(c,spec)
 worker=CohortWorker(c,root_owned=False);worker.ingest()
 worker.phase_pool=SimpleNamespace(submit=lambda *args:Future())
 registry=read_json(c['registry'])['cohorts']
 first,second=worker.ledger.state(s['cohort_id'])['cases']
 waiting=worker.ledger.state(slow['cohort_id'])['cases'][0]
 waiting['state']='ACQUIRING'
 worker.ledger.update(slow['cohort_id'],waiting)
 assert worker.process_phase(s,first,registry,pipeline)
 other_row=worker.ledger.state(other['cohort_id'])['cases'][0]
 assert worker.process_phase(other,other_row,registry,pipeline)
 assert not worker.process_phase(s,second,registry,pipeline)
 assert worker.process_phase(slow,waiting,registry,pipeline)
 worker.phase_futures[(other['cohort_id'],other_row['case_id'])][0].set_result(None)
 assert worker.process_phase(s,second,registry,pipeline)


def test_own_task_capacity_is_not_clinical_contention_and_unknown_task_is(cohort):
 source=LegacySource();own='a'*32
 source.json=lambda _: {'active_tasks':[{'task_id':own}],'pending_tasks':[],'max_concurrent':3}
 assert source.available({own},3)=={'slots':2,'foreign':0,'own':1}
 assert source.available(set(),3)['foreign']==1
 source.json=lambda _: {'active_tasks':[{'accession':'PRIVATE'}],'pending_tasks':[],'max_concurrent':3}
 with pytest.raises(CohortDenied,match='SOURCE_QUEUE_SCHEMA'):source.available(set(),3)


def test_pending_worst_case_reservations_cannot_overbook_rolling_cache(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**3,'max_pending_cases':3};s['max_case_bytes']=8*1024**3
 s['cases']=[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_'+str(i)} for i in range(3)];cid,_=start(c,s);worker=CohortWorker(c,root_owned=False);worker.ingest()
 rows=worker.ledger.state(cid)['cases']
 for row in rows[:2]:row.update(state='ACQUIRING',source_task_id=secrets.token_hex(16));worker.ledger.update(cid,row)
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.cache_admission(worker,s)
 worker.ledger.update(cid,{**rows[0],'cache_reclaimed':True})
 batch_pipeline.cache_admission(worker,s)


@pytest.mark.parametrize('cancelled',[True,False])
def test_expired_batch_releases_only_its_future_reservation(cohort,monkeypatch,cancelled):
 from concurrent.futures import Future
 from types import SimpleNamespace
 import shutil
 c,s=cohort
 now=int(time.time())
 old=dict(s,cohort_id=secrets.token_hex(16),max_case_bytes=8*1024**3,expires_at=now+20)
 cid,_=start(c,s)
 old_id,control=start(c,old)
 c['batch_pipeline']=dict(PIPELINE)
 limit=1024**2
 c['rolling_cache']={'version':1,'cohorts':[cid,old_id],'max_bytes':limit,'max_pending_cases':8}
 worker=CohortWorker(c,root_owned=False);worker.ingest()
 row=worker.ledger.state(old_id)['cases'][0]
 row.update(state='ACQUIRING',source_task_id=secrets.token_hex(16))
 worker.ledger.update(old_id,row)
 partial=worker.paths(old,row)/'source.partial'
 partial.write_bytes(b'X'*4096)
 monkeypatch.setattr(shutil,'disk_usage',lambda _:SimpleNamespace(free=60*1024**3))
 if cancelled:
  control.submit(old_id,old['certificate_sha256'],'cancel',{'request_id':secrets.token_hex(16)})
  worker.ingest()
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.cache_admission(worker,s,1)
 monkeypatch.setattr(time,'time',lambda:now+21)
 worker.phase_futures[(old_id,row['case_id'])]=(Future(),'dicom193')
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.cache_admission(worker,s,1)
 worker.phase_futures.clear()
 batch_pipeline.cache_admission(worker,s,limit-4096)
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.cache_admission(worker,s,limit-4095)
 assert partial.stat().st_size==4096
 assert worker.ledger.state(old_id)['cancelled'] is cancelled


def test_paused_remote_only_rejection_keeps_only_bookkeeping_reservation(cohort):
 c,s=cohort
 c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**3,'max_pending_cases':8}
 s.update(backend='legacy_http',max_case_bytes=3*1024**3)
 cid,_=start(c,s)
 worker=CohortWorker(c,root_owned=False)
 worker.ingest()
 row=worker.ledger.state(cid)['cases'][0]
 row.update(state='HOLD',reason='SOURCE_OR_REVIEW_REJECTED',resume_state='ACQUIRING',
            source_queue_only=True,source_task_id=secrets.token_hex(16))
 assert batch_pipeline.case_reservation(worker,s,row,1024)==2*1024**2+1024
 assert batch_pipeline.case_reservation(worker,s,dict(row,reason='RECONCILE_REQUIRED'),1024)>s['max_case_bytes']
 assert batch_pipeline.case_reservation(worker,s,dict(row,source_input_expanded_bytes=1024),1024)>s['max_case_bytes']
 (worker.paths(s,row)/'source.partial').write_bytes(b'private-prefix')
 assert batch_pipeline.case_reservation(worker,s,row,1024)>s['max_case_bytes']


def test_parked_format_rejection_holds_real_disk_without_reserving_future_writes(cohort,monkeypatch):
 from src.research_export import cohort_delivery
 from types import SimpleNamespace
 import shutil
 c,s=cohort
 s.update(backend='legacy_http',max_case_bytes=1024**3,min_free_bytes=50*1024**3)
 cid,control=start(c,s)
 c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':1024**2,'max_pending_cases':8}
 worker=CohortWorker(c,root_owned=False)
 worker.ingest()
 row=worker.ledger.state(cid)['cases'][0]
 row.update(state='HOLD',reason='SOURCE_FORMAT_VALIDATION_REJECTED',resume_state='VERIFYING',
            source_task_id=secrets.token_hex(16),source_manifest_sha256='a'*64)
 worker.ledger.update(cid,row)
 payload=worker.paths(s,row)/'source.zip'
 payload.write_bytes(b'abcd')
 assert cohort_delivery.pending(worker,c['rolling_cache'],cid,spec=s)==0
 assert not cohort_delivery.hold_releases_slot(dict(row,export_id=secrets.token_hex(16)))
 assert not cohort_delivery.hold_releases_slot(dict(row,reason='RECONCILE_REQUIRED'))
 monkeypatch.setattr(shutil,'disk_usage',lambda _:SimpleNamespace(free=s['min_free_bytes']+1024**2))
 batch_pipeline.cache_admission(worker,s,1024**2-4)
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,1024**2-3)
 control.submit(cid,s['certificate_sha256'],'resume',{'request_id':secrets.token_hex(16)})
 worker.ingest()
 assert worker.ledger.state(cid)['cases'][0]['state']=='HOLD'
 assert payload.read_bytes()==b'abcd'
 worker.ledger.update(cid,{**row,'reason':'RECONCILE_REQUIRED'})
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,1)


def test_closed_format_evidence_has_a_bounded_credit_without_bypassing_free_space(cohort,monkeypatch):
 import hashlib,shutil
 from types import SimpleNamespace
 from src.research_export import cohort_delivery
 from src.research_export.cohorts import atomic,canonical
 c,s=cohort
 s.update(backend='legacy_http',max_case_bytes=1024**3,min_free_bytes=50*1024**3)
 cid,_=start(c,s)
 c['batch_pipeline']=dict(PIPELINE)
 limit=1024**2
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':limit,'max_pending_cases':8}
 worker=CohortWorker(c,root_owned=False)
 worker.ingest()
 row=worker.ledger.state(cid)['cases'][0]
 source=['synthetic-format-fixture']
 row.update(state='HOLD',reason='SOURCE_FORMAT_VALIDATION_REJECTED',resume_state='VERIFYING',
            source_task_id=secrets.token_hex(16),source_manifest_sha256=hashlib.sha256(canonical(source)).hexdigest())
 worker.ledger.update(cid,row)
 work=worker.paths(s,row)
 payload=work/'source.zip'
 payload.write_bytes(b'x'*4096)
 atomic(work/'source-manifest.json',source)
 monkeypatch.setattr(shutil,'disk_usage',lambda _:SimpleNamespace(free=s['min_free_bytes']+limit))
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,limit)
 c['closed_format_evidence_limit_bytes']=1024
 report=cohort_delivery.cache_usage(worker)
 assert report['retained_format_cases']==1
 assert report['used_bytes']>=4096 and report['working_bytes']==report['used_bytes']-1024
 batch_pipeline.cache_admission(worker,s,limit-report['working_bytes'])
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,limit-report['working_bytes']+1)
 c['closed_format_evidence_limit_bytes']=8192
 assert cohort_delivery.cache_usage(worker)['working_bytes']==0
 batch_pipeline.cache_admission(worker,s,limit)
 monkeypatch.setattr(shutil,'disk_usage',lambda _:SimpleNamespace(free=s['min_free_bytes']+limit-1))
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,limit)
 atomic(work/'source-manifest.json',['mismatch'])
 assert cohort_delivery.cache_usage(worker)['retained_format_credit_bytes']==0
 assert payload.read_bytes()==b'x'*4096


def test_capacity_recovery_keeps_remote_task_and_does_not_reopen_retained_input(cohort,monkeypatch):
 from types import SimpleNamespace
 import shutil
 c,s=cohort
 s.update(backend='legacy_http',min_free_bytes=50*1024**3,max_case_bytes=1024**3,
          cases=[{'case_id':f'{i+1:032x}','accession':f'SYNTHETIC_{i}'} for i in range(2)])
 cid,_=start(c,s)
 c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':8*1024**3,'max_pending_cases':8}
 source=Source();worker=CohortWorker(c,source,root_owned=False);worker.ingest()
 remote,payload=worker.ledger.state(cid)['cases']
 for i,row in enumerate((remote,payload)):
  row.update(state='HOLD',reason='CAPACITY',resume_state='ACQUIRING',source_queue_only=True,
             source_task_id=source.submit(s['cases'][i]['accession'],s['profile']))
  worker.ledger.update(cid,row)
 partial=worker.paths(s,payload)/'source.partial';partial.write_bytes(b'original prefix')
 assert batch_pipeline.case_reservation(worker,s,remote,0)==2*1024**2
 assert batch_pipeline.case_reservation(worker,s,payload,partial.stat().st_size)>s['max_case_bytes']
 free=s['min_free_bytes']-1
 monkeypatch.setattr(shutil,'disk_usage',lambda _:SimpleNamespace(free=free))
 assert batch_pipeline.resume_capacity_holds(worker,s)==0
 free=s['min_free_bytes']+4*1024**3
 assert batch_pipeline.resume_capacity_holds(worker,s)==1
 active,held=worker.ledger.state(cid)['cases']
 assert active['state']=='ACQUIRING' and active['source_task_id']==remote['source_task_id']
 worker.case_tick(s,active)
 assert len(source.submitted)==2
 assert held==payload and partial.read_bytes()==b'original prefix'
 assert batch_pipeline.resume_capacity_holds(worker,s)==0


def test_capacity_recovery_verifies_retained_input_before_resuming_publication(cohort, monkeypatch):
 import hashlib
 import shutil
 from types import SimpleNamespace
 from src.research_export.cohorts import atomic,canonical

 c,s=cohort
 s.update(backend='legacy_http', min_free_bytes=50*1024**3, max_case_bytes=1024**3)
 cid,_=start(c,s)
 c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':8*1024**3,'max_pending_cases':8}
 worker=CohortWorker(c,Source(),root_owned=False);worker.ingest()
 row=worker.ledger.state(cid)['cases'][0]
 manifest=[{'path':'image.png','sha256':'b'*64}]
 row.update(state='HOLD',reason='CAPACITY',resume_state='VERIFYING',source_task_id='c'*32,
            source_manifest_sha256=hashlib.sha256(canonical(manifest)).hexdigest())
 path=worker.paths(s,row)
 (path/'source').mkdir()
 atomic(path/'source-manifest.json',[])
 worker.ledger.update(cid,row)
 surplus=2*1024**3
 export_free=0
 monkeypatch.setattr(shutil,'disk_usage',lambda p:SimpleNamespace(
  free=s['min_free_bytes']+(export_free if str(p)==c['exports'] else surplus)))
 assert batch_pipeline.resume_capacity_holds(worker,s)==0
 export_free=surplus
 assert batch_pipeline.resume_capacity_holds(worker,s)==0
 atomic(path/'source-manifest.json',manifest)
 worker.ledger.update(cid,dict(row,grant_id='d'*32))
 assert batch_pipeline.resume_capacity_holds(worker,s)==0
 worker.ledger.update(cid,row)
 assert batch_pipeline.resume_capacity_holds(worker,s)==1
 resumed=worker.ledger.state(cid)['cases'][0]
 assert resumed==dict(row,state='VERIFYING',reason='CACHE_BACKPRESSURE')
 assert (path/'source-manifest.json').read_bytes().strip()==canonical(manifest)


def test_remote_only_rejection_does_not_block_the_next_approved_case(cohort):
 c,s=cohort
 c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**3,'max_pending_cases':1}
 s.update(backend='legacy_http',cases=[{'case_id':secrets.token_hex(16),'accession':f'PRIVATE_{i}'} for i in range(2)])
 cid,_=start(c,s)
 worker=CohortWorker(c,root_owned=False)
 worker.ingest()
 rejected,_=worker.ledger.state(cid)['cases']
 rejected.update(state='HOLD',reason='SOURCE_OR_REVIEW_REJECTED',resume_state='ACQUIRING',
                 source_queue_only=True,source_task_id=secrets.token_hex(16))
 worker.ledger.update(cid,rejected)
 assert batch_pipeline.queue_admission(worker,s)
 assert worker.ledger.state(cid)['cases'][0]==rejected
 (worker.paths(s,rejected)/'source.partial').write_bytes(b'private-prefix')
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.queue_admission(worker,s)


def test_remote_prefetch_refills_source_without_overbooking_local_processing(cohort):
 from src.research_export import cohort_delivery
 c,s=cohort
 s.update(backend='legacy_http',cases=[
  {'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_{i}'} for i in range(8)])
 cid,_=start(c,s)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':3}
 c['batch_pipeline']=dict(PIPELINE,remote_prefetch_extra=3)
 source=Source()
 worker=CohortWorker(c,source,root_owned=False)
 worker.ingest()
 rows=worker.ledger.state(cid)['cases']
 # One local acquisition and two completed remote cases fill the old window.
 for index,row in enumerate(rows[:3]):
  task=source.submit(s['cases'][index]['accession'],s['profile'])
  source.tasks[task]='completed'
  row.update(state='ACQUIRING',source_task_id=task,source_queue_only=index!=0)
  worker.ledger.update(cid,row)
 for row in rows[3:6]:
  worker.case_tick(s,row)
 assert len(source.submitted)==6
 assert sum(status=='running' for status in source.tasks.values())==3
 p=cohort_delivery.policy(worker,s)
 assert cohort_delivery.pending(worker,p,cid,spec=s)==6
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.queue_admission(worker,s)
 batch_pipeline.claim_source_input(worker,s,rows[1])
 batch_pipeline.claim_source_input(worker,s,rows[2])
 assert cohort_delivery.pending(worker,p,cid,spec=s,exclude_remote_input=True)==3
 extra=next(r for r in worker.ledger.state(cid)['cases'] if r['case_id']==rows[3]['case_id'])
 source.tasks[extra['source_task_id']]='completed'
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.claim_source_input(worker,s,extra)
 assert next(r for r in worker.ledger.state(cid)['cases'] if r['case_id']==extra['case_id'])['source_queue_only']


def test_remote_prefetch_continues_when_local_window_is_full(cohort):
 from src.research_export import cohort_delivery
 c,s=cohort
 s.update(backend='legacy_http',cases=[
  {'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_{i}'} for i in range(3)])
 cid,_=start(c,s)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':1}
 c['batch_pipeline']=dict(PIPELINE,remote_prefetch_extra=1)
 source=Source()
 worker=CohortWorker(c,source,root_owned=False)
 worker.ingest()
 local,remote,last=worker.ledger.state(cid)['cases']
 task=source.submit(s['cases'][0]['accession'],s['profile'])
 source.tasks[task]='completed'
 local.update(state='ACQUIRING',source_task_id=task)
 worker.ledger.update(cid,local)
 worker.case_tick(s,remote)
 queued=next(row for row in worker.ledger.state(cid)['cases'] if row['case_id']==remote['case_id'])
 assert queued['state']=='ACQUIRING' and queued['source_queue_only']
 p=cohort_delivery.policy(worker,s)
 assert cohort_delivery.pending(worker,p,cid,spec=s,exclude_remote_input=True)==1
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.claim_source_input(worker,s,queued)
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):batch_pipeline.queue_admission(worker,s)


def test_parked_format_failures_do_not_take_active_import_slots(cohort):
 from src.research_export import cohort_delivery as delivery
 c,s=cohort
 s.update(backend='legacy_http',cases=[
  {'case_id':f'{i:032x}','accession':f'SYNTHETIC_CASE_{i}'} for i in range(5)])
 cid,_=start(c,s)
 c['batch_pipeline']=dict(PIPELINE,remote_prefetch_extra=3)
 c['relay_acquisition_pools']={cid:['dicom193','dicoma800']}
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':2}
 worker=CohortWorker(c,Source(),root_owned=False);worker.ingest()
 format_failure,retry_failure,uncertain,first,next_row=worker.ledger.state(cid)['cases']
 for row,reason in zip((format_failure,retry_failure,uncertain),
                       ('SOURCE_FORMAT_VALIDATION_REJECTED','SOURCE_RETRY_EXHAUSTED','RECONCILE_REQUIRED')):
  row.update(state='HOLD',reason=reason,source_task_id=secrets.token_hex(16))
  worker.ledger.update(cid,row)
 partial=worker.paths(s,format_failure)/'source.zip'
 partial.write_bytes(b'private rejected payload')
 for row in (first,next_row):
  row.update(state='ACQUIRING',source_task_id=secrets.token_hex(16),source_queue_only=True)
  worker.ledger.update(cid,row)
 policy=delivery.policy(worker,s)
 assert delivery.pending(worker,policy,cid,spec=s,exclude_remote_input=True)==1
 batch_pipeline.claim_source_input(worker,s,first)
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.claim_source_input(worker,s,next_row)
 problems={r['case_id']:r for r in worker.emit(s)['incidents']}
 assert problems[format_failure['case_id']]['requires_action']
 assert problems[format_failure['case_id']]['scheduling_window_released']
 assert not problems[uncertain['case_id']]['scheduling_window_released']
 assert partial.read_bytes()==b'private rejected payload'
 c['rolling_cache']['max_bytes']=2*s['max_case_bytes']
 with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):
  batch_pipeline.cache_admission(worker,s,1)


def test_archive_stream_uses_the_persisted_reservation_but_charges_each_write(cohort,monkeypatch):
 import io,zipfile
 from src.research_export import cohort_delivery
 c,s=cohort
 s['backend']='legacy_http';cid,_=start(c,s)
 c['batch_pipeline']=dict(PIPELINE,remote_prefetch_extra=3)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':8}
 content=b'bounded synthetic image content'
 buffer=io.BytesIO()
 with zipfile.ZipFile(buffer,'w') as archive:archive.writestr('image.nii',content)
 raw=buffer.getvalue()
 source=Source();worker=CohortWorker(c,source,root_owned=False);worker.ingest()
 row=worker.ledger.state(cid)['cases'][0];worker.case_tick(s,row)
 task=row['source_task_id'];source.tasks[task]='completed'
 version={'task_id':task,'etag':'"fixed"','bytes':len(raw)}
 source.describe=lambda *_:version
 source.expanded_size=lambda *_:len(content)
 checks=[]
 monkeypatch.setattr(cohort_delivery,'charge_check',lambda _,spec,n:checks.append(n))
 def stream(task_id,path,limit,charge,*,expected_version):
  persisted=worker.ledger.state(cid)['cases'][0]
  assert not persisted['source_queue_only'] and persisted['source_input_version']==expected_version==version
  mid=len(raw)//2
  charge(mid)
  assert worker.ledger.state(cid)['source_bytes']==mid
  charge(len(raw)-mid)
  path.write_bytes(raw)
 source.download=stream
 worker.case_tick(s,row)
 state=worker.ledger.state(cid)
 assert state['cases'][0]['state']=='VERIFYING'
 assert state['source_bytes']==len(raw)+len(content)
 assert checks==[len(content)]


def test_batch_never_silently_submits_into_foreign_clinical_queue(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);s['backend']='legacy_http';cid,_=start(c,s);source=Source();source.available=lambda *_:{'foreign':1,'slots':2}
 worker=CohortWorker(c,source,root_owned=False);worker.tick();assert not source.submitted
 row=worker.ledger.state(cid)['cases'][0];assert row['state']=='HOLD' and row['reason']=='CLINICAL_QUEUE_BUSY'
 source.available=lambda *_:{'foreign':0,'slots':3}
 worker.tick();assert len(source.submitted)==1 and worker.ledger.state(cid)['cases'][0]['state']=='ACQUIRING'
 assert (Path(c['state'])/'work'/cid/row['case_id']/'queue-idle-recovery.json').exists()


@pytest.mark.parametrize('patch',[{'per_source_inflight':4},{'remote_prefetch_extra':4},{'remote_prefetch_extra':-1},{'steps_per_tick':33},{'tick_seconds':0},{'rate_bytes_s':51*1024**2},{'version':True},{'arbitrary_url':'http://elsewhere'}])
def test_batch_policy_is_bounded_and_rejects_caller_shaped_extra_fields(patch):
 with pytest.raises(CohortDenied):batch_pipeline.policy({'batch_pipeline':dict(PIPELINE,**patch)})


def test_parallel_queue_claims_each_job_once_and_keeps_one_stream_per_grant(tmp_path):
 user=pwd.getpwuid(os.getuid()).pw_name;cfg=tmp_path/'config.json';cfg.write_text(json.dumps({'state':str(tmp_path),'clients':[user],'grants':{},'workers':4}))
 q=DurableFetch(cfg);guard=threading.Lock();active=collections.Counter();seen=collections.Counter();peak=[0];ready=threading.Event();release=threading.Event();errors=[]
 with q.db() as db:
  for i in range(8):
   for _ in range(2):q.save(db,q.new_job(f'{i:032x}',secrets.token_hex(16)))
 def download(gid,aid,jid):
  with guard:
   seen[jid]+=1;active[gid]+=1
   if active[gid]>1:errors.append('same_grant_overlap')
   peak[0]=max(peak[0],sum(active.values()))
   if sum(active.values())==4:ready.set()
  assert release.wait(5)
  q.jobs[jid]['state']='SUCCEEDED';q.persist(jid)
  with guard:active[gid]-=1
 q.download=download;q.start()
 try:
  assert ready.wait(5),'four distinct grants must transfer concurrently';release.set();end=time.monotonic()+10
  while time.monotonic()<end:
   with q.db() as db:done=db.execute("SELECT COUNT(*) FROM jobs WHERE state='SUCCEEDED'").fetchone()[0]
   if done==16:break
   time.sleep(.02)
  assert done==16 and not errors and peak[0]==4 and len(seen)==16 and set(seen.values())=={1}
 finally:
  release.set();q.stop()
  for thread in q.workers:thread.join(3)


@pytest.mark.parametrize('workers',[0,9,True])
def test_fetch_worker_limit_is_not_unbounded(tmp_path,workers):
 p=tmp_path/'config.json';p.write_text(json.dumps({'state':str(tmp_path),'workers':workers}))
 with pytest.raises(ValueError,match='worker_limit'):DurableFetch(p)


def test_opt_in_control_budget_remains_bounded(cohort):
 c,s=cohort;ctl=CohortControl(c['registry'],c['ingress'],c['status'],root_owned=False,rate_limit=120);assert ctl.rate_limit==120
 with pytest.raises(ValueError):CohortControl(c['registry'],c['ingress'],c['status'],rate_limit=121)


def test_unstarted_registered_cohort_does_not_block_existing_batch(cohort):
 from src.research_export.cohort_admin import register
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);s['backend']='legacy_http';cid,_=start(c,s)
 extra=dict(s,cohort_id=secrets.token_hex(16));register(c,extra)
 c['rolling_cache']={'version':1,'cohorts':[cid,extra['cohort_id']],'max_bytes':64*1024**3,'max_pending_cases':4}
 source=Source();worker=CohortWorker(c,source,root_owned=False);worker.tick();assert len(source.submitted)==1
 assert worker.ledger.state(extra['cohort_id'])['lease_until']==0


def test_faster_follower_polling_does_not_renew_lease_each_tick(cohort,tmp_path):
 c,s=cohort;user=pwd.getpwuid(os.getuid()).pw_name;cfg=tmp_path/'fetch.json';cfg.write_text(json.dumps({'state':str(tmp_path),'clients':[user],'grants':{},'cohorts':{s['cohort_id']:{'project_id':s['project_id']}}}))
 q=DurableFetch(cfg);calls=[]
 def request(cid,action=None,*args,**kwargs):
  calls.append(action);return {'cohort_id':cid,'project_id':s['project_id'],'state':'RUNNING','published':[]}
 q.cohorts.request=request;q.cohorts.call({'operation':'cohort_start','cohort_id':s['cohort_id']})
 for _ in range(10):q.cohorts.tick()
 assert calls.count('lease')==1 and calls.count('start')==1


def test_retryable_stream_failure_is_not_temporarily_terminal_to_another_worker(tmp_path):
 user=pwd.getpwuid(os.getuid()).pw_name;cfg=tmp_path/'config.json';cfg.write_text(json.dumps({'state':str(tmp_path),'clients':[user],'grants':{}}));q=DurableFetch(cfg)
 parent=q.new_job('a'*32);parent.update(state='RUNNING',expanded=True,total=1);child=q.new_job('a'*32,'b'*32,parent['job_id'])
 with q.db() as db:q.save(db,parent);q.save(db,child)
 def fail(gid,aid,jid):
  q.jobs[jid].update(state='FAILED',error='SERVICE_UNAVAILABLE');q.persist(jid);q.aggregate()
 q.download=fail;assert q.run_once()
 with q.db() as db:
  assert db.execute('SELECT state FROM jobs WHERE job_id=?',(parent['job_id'],)).fetchone()[0]=='RUNNING'
  assert db.execute('SELECT state FROM jobs WHERE job_id=?',(child['job_id'],)).fetchone()[0]=='RETRY_WAIT'


@pytest.mark.parametrize('processing_workers',[2,3])
def test_slow_phase_does_not_block_other_source_or_repeat_same_case(cohort,processing_workers):
 from src.research_export.cohort_admin import register
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE,processing_workers=processing_workers);s['backend']='legacy_http';s['source_id']='dicom193'
 cid,_=start(c,s);other=dict(s,cohort_id=secrets.token_hex(16),source_id='dicom136',cases=[{'case_id':secrets.token_hex(16),'accession':'PRIVATE_OTHER'}]);start(c,other)
 specs=[s,other]
 if processing_workers==3:
  third=dict(s,cohort_id=secrets.token_hex(16),cases=[{'case_id':secrets.token_hex(16),'accession':'PRIVATE_THIRD'}]);start(c,third);specs.append(third)
 w=CohortWorker(c,Source(),root_owned=False);w.ingest()
 for spec in specs:
  row=w.ledger.state(spec['cohort_id'])['cases'][0];row.update(state='VERIFYING');w.ledger.update(spec['cohort_id'],row)
 release=threading.Event();ready=threading.Event();calls=[];lock=threading.Lock()
 def phase(spec,row):
  with lock:
   calls.append((spec['cohort_id'],row['case_id']))
   if len(calls)==processing_workers:ready.set()
  assert release.wait(5)
  row.update(state='HOLD',reason='TEST_FINISHED');w.ledger.update(spec['cohort_id'],row)
 w.case_tick=phase
 try:
  before=time.monotonic();w.tick();assert time.monotonic()-before<1;assert ready.wait(3)
  for _ in range(3):w.tick()
  assert len(calls)==processing_workers and len(set(calls))==processing_workers
 finally:release.set();w.close()


def test_cancel_arriving_during_publication_cannot_mint_a_grant(cohort):
 c,s=cohort;cid,ctl=start(c,s);w=CohortWorker(c,root_owned=False);w.ingest();row=w.ledger.state(cid)['cases'][0]
 ctl.submit(cid,s['certificate_sha256'],'cancel',{'request_id':secrets.token_hex(16)})
 with pytest.raises(CohortDenied,match='LEASE_EXPIRED'):w.grant(s,{},row)
 assert not list(Path(c['grant_directory']).iterdir())


def test_fast_nifti_encoding_preserves_all_pixels_geometry_and_output_bound(tmp_path):
 import nibabel as nib
 import numpy as np
 from src.research_export.publish import clean_nifti
 from src.research_export.bounded_output import OutputLimit
 array=np.arange(64*64*8,dtype=np.int16).reshape(64,64,8);affine=np.diag([.7,.8,1.25,1]);image=nib.Nifti1Image(array,affine);image.header['descrip']=b'SYNTHETIC_PRIVATE_HEADER';source=tmp_path/'input.nii';nib.save(image,source)
 target=tmp_path/'fast.nii.gz';clean_nifti(source,target,compresslevel=1);clean=nib.load(target)
 assert np.array_equal(np.asanyarray(clean.dataobj),array) and np.allclose(clean.affine,affine)
 assert bytes(clean.header['descrip']).strip(b'\0')==b''
 with pytest.raises(OutputLimit):clean_nifti(source,tmp_path/'bounded.nii.gz',limit=40,compresslevel=1)


def test_confirmed_failed_source_without_payload_does_not_block_rest_of_batch(cohort):
 from src.research_export.cohort_delivery import pending,policy
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);s['backend']='legacy_http';s['cases']=[{'case_id':secrets.token_hex(16),'accession':'PRIVATE_'+str(i)} for i in range(2)]
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':32*1024**3,'max_pending_cases':1};cid,_=start(c,s);src=Source();w=CohortWorker(c,src,root_owned=False);w.tick();first=src.submitted[0];src.tasks[first]='failed';w.tick();w.tick()
 rows=w.ledger.state(cid)['cases'];failed=next(r for r in rows if r['state']=='HOLD');assert failed['reason']=='SOURCE_TASK_FAILED' and failed['source_terminal_failed_no_payload'] is True
 assert len(src.submitted)==2 and pending(w,policy(w,s),cid)==1
 assert failed['source_task_id']==first and not failed.get('quarantined_by_operator')


def test_failed_source_with_any_local_payload_keeps_protected_window(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);cid,_=start(c,s);w=CohortWorker(c,root_owned=False);w.ingest();row=w.ledger.state(cid)['cases'][0];row.update(source_task_id='a'*32);path=w.paths(s,row);(path/'source.partial').write_bytes(b'protected')
 assert not batch_pipeline.terminal_failure_without_payload(w,s,row,path,'failed')
 assert (path/'source.partial').read_bytes()==b'protected' and not row.get('source_terminal_failed_no_payload')


def test_atomic_status_replacement_does_not_look_like_cohort_revocation(cohort,monkeypatch):
 import src.research_export.cohorts as module
 c,s=cohort;cid,ctl=start(c,s);status=Path(c['status'])/(cid+'.json');atomic(status,{'cohort_id':cid,'project_id':s['project_id'],'state':'RUNNING','published':[]});real=module.read_json;seen=[]
 def read(path,*args,**kwargs):
  if Path(path)==status:
   seen.append(1)
   if len(seen)==1:raise CohortDenied('UNTRUSTED_FILE')
  return real(path,*args,**kwargs)
 monkeypatch.setattr(module,'read_json',read);assert ctl.public(cid,s['certificate_sha256'])['state']=='RUNNING' and len(seen)==2


def test_repeated_unsafe_status_still_denies_after_bounded_reopens(cohort,monkeypatch):
 import src.research_export.cohorts as module
 c,s=cohort;cid,ctl=start(c,s);status=Path(c['status'])/(cid+'.json');atomic(status,{'cohort_id':cid,'project_id':s['project_id'],'state':'RUNNING','published':[]});real=module.read_json;seen=[]
 def read(path,*args,**kwargs):
  if Path(path)==status:seen.append(1);raise CohortDenied('UNTRUSTED_FILE')
  return real(path,*args,**kwargs)
 monkeypatch.setattr(module,'read_json',read)
 with pytest.raises(CohortDenied,match='UNTRUSTED_FILE'):ctl.public(cid,s['certificate_sha256'])
 assert len(seen)==3



def test_status_get_rechecks_transient404_but_never_replays_actions():
 import urllib.error,io
 from src.research_export.cohort_fetch import CohortFollower
 cid='a'*32;calls=[]
 class Reply:
  def __enter__(self):return self
  def __exit__(self,*_):pass
  def read(self,_):return json.dumps({'cohort_id':cid,'state':'RUNNING'}).encode()
 class Opener:
  def open(self,request,timeout):
   calls.append(request.get_method())
   if len(calls)==1:raise urllib.error.HTTPError(request.full_url,404,'not ready',{},io.BytesIO())
   return Reply()
 f=CohortFollower(None);f.settings=lambda _:({'server':'https://192.0.0.193:8443'},Opener())
 assert f.request(cid)['state']=='RUNNING' and calls==['GET','GET']
 calls.clear()
 with pytest.raises(urllib.error.HTTPError):f.request(cid,'lease','b'*32)
 assert calls==['POST']


def test_failed_empty_case_does_not_mislabel_delivery_backpressure_as_review(cohort):
 c,s=cohort;c['batch_pipeline']=dict(PIPELINE);s['cases']=[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_'+str(i)} for i in range(3)];cid,_=start(c,s);w=CohortWorker(c,root_owned=False);w.ingest()
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':32*1024**3,'max_pending_cases':1};rows=w.ledger.state(cid)['cases']
 rows[0].update(state='HOLD',reason='SOURCE_TASK_FAILED',source_terminal_failed_no_payload=True)
 rows[1].update(state='PUBLISHED',export_id='a'*32,grant_id='b'*32,manifest_sha256='c'*64)
 rows[2].update(reason='CACHE_BACKPRESSURE')
 for row in rows:w.ledger.update(cid,row)
 status=w.emit(s);assert status['state']=='WAITING_FOR_DELIVERY' and status['counts']['HOLD']==1


def test_processing_thread_pool_has_a_finite_three_phase_ceiling():
 with pytest.raises(CohortDenied):batch_pipeline.policy({'batch_pipeline':dict(PIPELINE,processing_workers=4)})


def test_pooled_reads_fill_all_three_and_remain_bound_to_one_source(cohort, monkeypatch):
 from src.research_export import source_pool
 from test_source_contract import install_contract
 c,s=cohort
 sources=('dicom193','dicom136','dicoma800')
 s.update(source_id=sources[0],backend='legacy_http',cases=[
  {'case_id':secrets.token_hex(16),'accession':f'SYNTHETIC_CASE_{i}'} for i in range(10)])
 cid,_=start(c,s)
 c.update(batch_pipeline=dict(PIPELINE),relay_acquisition_pools={cid:list(sources)})
 contracts=[]
 for sid in sources:
  contract,path=install_contract(c,s,source_id=sid)
  contracts.append(contract)
 atomic(path,{'version':1,'contracts':contracts})
 clients={sid:Source() for sid in sources}
 worker=CohortWorker(c,root_owned=False);worker.ingest()
 monkeypatch.setattr(worker,'source_for',lambda spec:clients[spec['source_id']])
 rows=worker.ledger.state(cid)['cases']
 for row in rows:worker.case_tick(s,row)
 assert [len(adapter.submitted) for adapter in clients.values()]==[3,3,3]
 assert collections.Counter(r['state'] for r in worker.ledger.state(cid)['cases'])=={'ACQUIRING':9,'PENDING':1}
 restarted=CohortWorker(c,root_owned=False)
 monkeypatch.setattr(restarted,'source_for',lambda spec:clients[spec['source_id']])
 assert batch_pipeline.owned_by_source(restarted)=={sid:set(src.submitted) for sid,src in clients.items()}
 for row in restarted.ledger.state(cid)['cases']:
  if row['state']=='ACQUIRING':
   assert source_pool.client(restarted,s,row).status(row['source_task_id'])=='running'
   restarted.case_tick(s,row)
 borrowed=next(r for r in rows if r.get('acquisition_source_id')=='dicom136')
 atomic(path,{'version':1,'contracts':[x for x in contracts if x['source_id']!='dicom136']})
 with pytest.raises(CohortDenied,match='SOURCE_CONTRACT_INVALID'):
  source_pool.client(restarted,s,borrowed)
 assert len({t for a in clients.values() for t in a.submitted})==9


def test_pool_refills_other_sources_when_the_old_shared_window_is_full(cohort,monkeypatch):
 from src.research_export import cohort_delivery
 from test_source_contract import install_contract
 c,s=cohort
 sites=('dicom193','dicom136','dicoma800')
 s.update(source_id=sites[0],backend='legacy_http',cases=[
  {'case_id':f'{i:032x}','accession':f'SYNTHETIC_CASE_{i}'} for i in range(26)])
 cid,_=start(c,s)
 c.update(batch_pipeline=dict(PIPELINE,remote_prefetch_extra=3),relay_acquisition_pools={cid:list(sites)})
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':8}
 contracts=[]
 for sid in sites:
  contract,path=install_contract(c,s,source_id=sid)
  contracts.append(contract)
 atomic(path,{'version':1,'contracts':contracts})
 clients={sid:Source() for sid in sites}
 worker=CohortWorker(c,root_owned=False);worker.ingest()
 monkeypatch.setattr(worker,'source_for',lambda spec:clients[spec['source_id']])
 monkeypatch.setattr(worker,'process_phase',lambda *_:False)
 rows=worker.ledger.state(cid)['cases']
 # Six completed remote results held by A800 must not prevent 193 and 136
 # from refilling. Five local imports plus twelve remote results used to
 # consume the entire shared window of seventeen.
 seeded=iter(rows[1:])
 for sid,count in zip(sites,(3,3,6)):
  for _ in range(count):
   row=next(seeded);task=clients[sid].submit('SYNTHETIC_SEED',s['profile'])
   clients[sid].tasks[task]='completed'
   row.update(state='ACQUIRING',source_task_id=task,acquisition_source_id=sid,source_queue_only=True)
   worker.ledger.update(cid,row)
 for _ in range(5):
  row=next(seeded)
  row.update(state='ACQUIRING',source_task_id=secrets.token_hex(16),source_queue_only=False)
  worker.ledger.update(cid,row)
 pinned=dict(rows[0],acquisition_source_id=sites[2],channel_retries=1)
 worker.ledger.update(cid,pinned)
 p=cohort_delivery.policy(worker,s)
 assert cohort_delivery.pending(worker,p,cid,spec=s)==17
 worker.tick()
 current=worker.ledger.state(cid)['cases']
 assert current[0]['state']=='PENDING' and current[0]['reason']=='SOURCE_ROUTE_BACKPRESSURE'
 assert [sum(status=='running' for status in a.tasks.values()) for a in clients.values()]==[3,3,0]
 assert all(len(a.submitted)==6 for a in clients.values())
 assert cohort_delivery.pending(worker,p,cid,spec=s,exclude_remote_input=True)==5
 worker.tick()
 assert all(len(a.submitted)==6 for a in clients.values())
 for row in (r for r in current if r.get('acquisition_source_id')==sites[2] and r['state']=='ACQUIRING'):
  worker.ledger.update(cid,{**row,'source_queue_only':False})
  break
 worker.case_tick(s,dict(pinned))
 assert len(clients[sites[2]].submitted)==7


def test_pool_skips_unreachable_and_clinical_sources_and_never_lends_direct(cohort,monkeypatch):
 from src.research_export import source_pool
 from test_source_contract import install_contract
 c,s=cohort
 s.update(source_id='dicom193',backend='legacy_http')
 cid,_=start(c,s)
 ids=['dicom193','dicom136','dicoma800']
 c.update(batch_pipeline=dict(PIPELINE),relay_acquisition_pools={cid:ids})
 contracts=[]
 for sid in ids:
  item,path=install_contract(c,s,source_id=sid)
  contracts.append(item)
 atomic(path,{'version':1,'contracts':contracts})
 worker=CohortWorker(c,root_owned=False);worker.ingest()
 clients={sid:Source() for sid in ids}
 def down(*_):raise TimeoutError()
 clients['dicom193'].available=down
 clients['dicom136'].available=lambda *_:{'foreign':1,'slots':2}
 monkeypatch.setattr(worker,'source_for',lambda spec:clients[spec['source_id']])
 row=worker.ledger.state(cid)['cases'][0]
 worker.case_tick(s,row)
 assert row['acquisition_source_id']=='dicoma800'
 assert not clients['dicom136'].submitted and not clients['dicom193'].submitted
 assert source_pool.physical(s,{'source_task_id':'a'*32})=='dicom193'
 c['site_source_id']='dicom193'
 with pytest.raises(CohortDenied):source_pool.routes(worker,s)
 with pytest.raises(CohortDenied):source_pool.client(worker,s,row)


@pytest.mark.parametrize('present,expected',[('missing','SOURCE_TASK_FAILED'),('size','SOURCE_OR_REVIEW_REJECTED'),('private','SOURCE_OR_REVIEW_REJECTED')])
def test_old_preimport_missing_proof_is_required_to_retry(cohort,present,expected):
 from src.research_export.read_recovery import recover_missing_queue_result
 c,s=cohort;s['backend']='legacy_http'
 cid,_=start(c,s);c['batch_pipeline']=dict(PIPELINE)
 c['rolling_cache']={'version':1,'cohorts':[cid],'max_bytes':64*1024**3,'max_pending_cases':8}
 source=Source()
 source.describe=lambda *_:(_ for _ in ()).throw(CohortDenied('SOURCE_VERSION_OR_SIZE'))
 source.expanded_size=lambda *_:1
 worker=CohortWorker(c,source,root_owned=False);worker.ingest()
 row=worker.ledger.state(cid)['cases'][0];task=secrets.token_hex(16)
 row.update(state='HOLD',reason='SOURCE_OR_REVIEW_REJECTED',resume_state='ACQUIRING',source_queue_only=True,source_task_id=task)
 source.tasks[task]='completed' if present=='size' else 'missing'
 if present=='private':(worker.paths(s,row)/'source.partial').write_bytes(b'data')
 worker.ledger.update(cid,row)
 recover_missing_queue_result(worker,s,row)
 stored=worker.ledger.state(cid)['cases'][0]
 assert stored['reason']==expected
 assert (worker.paths(s,row)/'lost-source-output.json').exists()==(present=='missing')
 if present=='size':assert stored['retained_source_error']=='SOURCE_VERSION_OR_SIZE'
