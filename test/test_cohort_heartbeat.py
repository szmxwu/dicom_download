import copy,hashlib,json,secrets,threading,time
from pathlib import Path
import pytest
from src.research_export.cohorts import CohortDenied,canonical
from src.research_export.cohort_worker import CohortWorker
from src.research_export import cohort_delivery as delivery,source_contract
from test_research_cohorts import cohort,start
from test_source_contract import ContractLegacy,install_contract


def tick_until(w,predicate,limit=10):
 for _ in range(limit):
  if predicate():return
  w.tick()
 assert predicate()


def test_heartbeat_updates_slow_publication_without_executing_extra_work(cohort,monkeypatch):
 import src.research_export.cohort_worker as module
 c,s=cohort;s['backend']='legacy_http';s['cases']=[{'case_id':'a'*32,'accession':'PRIVATE_FIRST'},{'case_id':'b'*32,'accession':'PRIVATE_NEXT'}]
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**2,'max_pending_cases':1}
 cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False)
 for _ in range(4):w.tick()
 assert ctl.public(cid,s['certificate_sha256'])['state']=='WAITING_FOR_REVIEW'
 assert len(src.submissions)==1
 install_contract(c,s);entered=threading.Event();release=threading.Event();stop=threading.Event();original=module.publish
 def slow_publish(*a,**kw):entered.set();assert release.wait(4);return original(*a,**kw)
 monkeypatch.setattr(module,'publish',slow_publish)
 main=threading.Thread(target=w.tick);main.start();assert entered.wait(3)
 before=w.ledger.state(cid);assert before['cases'][0]['state']=='PUBLISHING'
 heartbeat=w.start_heartbeat(stop,interval=.02)
 try:
  deadline=time.monotonic()+2;public=None
  while time.monotonic()<deadline:
   public=ctl.public(cid,s['certificate_sha256'])
   if public.get('phase')=='PUBLISHING':break
   time.sleep(.02)
  assert main.is_alive() and public['state']=='RUNNING' and public['phase']=='PUBLISHING'
  assert public['counts']['PUBLISHING']==1 and public['counts']['SUBMITTING']==0
  assert sum(public['counts'].values())==2 and public['reason']==''
  assert w.ledger.state(cid)==before and len(src.submissions)==1
 finally:release.set();main.join(timeout=4);stop.set();heartbeat.join(timeout=3)
 assert not main.is_alive() and not heartbeat.is_alive()
 assert w.ledger.state(cid)['cases'][0]['state']=='PUBLISHED' and len(src.submissions)==1


@pytest.mark.parametrize('reason',['CAPACITY','CLINICAL_QUEUE_BUSY','REVIEW_REQUIRED','SOURCE_FORMAT_VALIDATION_REJECTED'])
def test_heartbeat_preserves_real_hold_and_resource_reason(cohort,monkeypatch,reason):
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False);w.ingest()
 row=w.ledger.state(cid)['cases'][0];row.update(state='HOLD',reason=reason);w.ledger.update(cid,row);before=w.ledger.state(cid)
 def forbidden(*a,**kw):raise AssertionError('heartbeat must not mutate business state')
 monkeypatch.setattr(w,'ingest',forbidden);monkeypatch.setattr(w,'case_tick',forbidden);monkeypatch.setattr(w.ledger,'update',forbidden);monkeypatch.setattr(w.ledger,'register',forbidden);monkeypatch.setattr(delivery,'reclaim',forbidden)
 assert w.heartbeat()=={'updated':1,'skipped':0}
 public=ctl.public(cid,s['certificate_sha256']);assert public['counts']['HOLD']==1 and public['phase']=='HOLD'
 assert public['incidents'][0]['reason']==reason and public['incidents'][0]['requires_action'] is True
 if reason in {'CAPACITY','CLINICAL_QUEUE_BUSY'}:assert public['state']=='NEEDS_RESOURCE_DECISION' and public['reason']==reason
 assert w.ledger.state(cid)==before and src.submissions==[]


def test_heartbeat_skip_on_concurrent_usage_rename_never_reports_zero(cohort,monkeypatch):
 c,s=cohort;c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**2,'max_pending_cases':1}
 cid,ctl=start(c,s);w=CohortWorker(c,root_owned=False);w.ingest();w.emit(s);path=Path(c['status'])/(cid+'.json');old=path.read_bytes();before=w.ledger.state(cid)
 def renamed(*_):raise FileNotFoundError('simulated concurrent rename')
 monkeypatch.setattr(delivery,'usage',renamed)
 assert w.heartbeat()=={'updated':0,'skipped':1}
 assert path.read_bytes()==old and w.ledger.state(cid)==before


@pytest.mark.parametrize('state',['SUBMITTING','PUBLISHING'])
def test_intermediate_counts_include_all_in_flight_states(cohort,state):
 c,s=cohort;cid,ctl=start(c,s);w=CohortWorker(c,root_owned=False);w.ingest();row=w.ledger.state(cid)['cases'][0];row['state']=state;w.ledger.update(cid,row)
 w.heartbeat();status=ctl.public(cid,s['certificate_sha256'])
 assert status['state']=='RUNNING' and status['phase']==state and status['counts'][state]==1 and sum(status['counts'].values())==1


@pytest.mark.parametrize('operator_quarantine',[False,True])
def test_parked_case_frees_window_only_and_good_case_can_progress(cohort,monkeypatch,operator_quarantine):
 c,s=cohort;s['backend']='legacy_http';s['cases']=[{'case_id':'a'*32,'accession':'PRIVATE_BAD'},{'case_id':'b'*32,'accession':'PRIVATE_GOOD'}]
 c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':32*1024**3,'max_pending_cases':1};install_contract(c,s)
 cid,ctl=start(c,s);src=ContractLegacy(bad_png=True);w=CohortWorker(c,src,root_owned=False)
 for _ in range(3):w.tick()
 row=w.ledger.state(cid)['cases'][0];assert row['reason']=='SOURCE_FORMAT_VALIDATION_REJECTED';before=w.ledger.state(cid);used=delivery.usage(w)
 if operator_quarantine:
  row['reason']='SOURCE_OR_REVIEW_REJECTED';w.ledger.update(cid,row)
  assert delivery.pending(w,c['rolling_cache'],cid)==1
  row['quarantined_by_operator']=True;w.ledger.update(cid,row)
 assert delivery.pending(w,c['rolling_cache'],cid)==0 and delivery.usage(w)==used
 with monkeypatch.context() as m:
  m.setattr(delivery,'usage',lambda *_:32*1024**3)
  with pytest.raises(CohortDenied,match='CACHE_BACKPRESSURE'):delivery.admission(w,s)
 src.bad_png=False
 tick_until(w,lambda:w.ledger.state(cid)['cases'][1]['state']=='PUBLISHED')
 after=w.ledger.state(cid);assert after['cases'][0]==row
 assert len(src.submissions)==2 and after['source_bytes']>before['source_bytes'] and after['published_bytes']>0
 assert after['transfer_reserved_bytes']>0 and delivery.usage(w)>0
 public=ctl.public(cid,s['certificate_sha256']);assert public['counts']['HOLD']==1 and public['counts']['PUBLISHED']==1
 assert public['incidents'][0]['scheduling_window_released'] is True
 assert public['incidents'][0]['requires_action'] is operator_quarantine
 assert public['state']==('PARTIAL_REVIEW_REQUIRED' if operator_quarantine else 'COMPLETE_WITH_FAILURES')
 assert public['incidents'][0]['quarantined_by_operator'] is operator_quarantine


def test_quarantined_review_hold_is_not_automatically_resumed(cohort):
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False)
 for _ in range(3):w.tick()
 row=w.ledger.state(cid)['cases'][0];assert row['reason']=='REVIEW_REQUIRED';row['quarantined_by_operator']=True;w.ledger.update(cid,row);install_contract(c,s)
 w.tick();after=w.ledger.state(cid)['cases'][0];assert after['state']=='HOLD' and after['reason']=='REVIEW_REQUIRED' and len(src.submissions)==1


def test_capacity_wait_at_publication_keeps_the_verified_input(cohort,monkeypatch):
 from src.research_export import cohort_worker
 from src.research_export.publish import Rejected
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s);src=ContractLegacy();w=CohortWorker(c,src,root_owned=False)
 install_contract(c,s)
 def low_space(*_,**__):
  raise Rejected('publication_capacity_reserve')
 monkeypatch.setattr(cohort_worker,'publish',low_space)
 w.ingest()
 tick_until(w,lambda:w.ledger.state(cid)['cases'][0]['state']=='HOLD')
 row=w.ledger.state(cid)['cases'][0]
 assert row['reason']=='CAPACITY' and row['resume_state']=='VERIFYING' and row['source_manifest_sha256']
 assert ctl.public(cid,s['certificate_sha256'])['outcomes']['failed']==0


def test_research_control_cannot_set_operator_quarantine(cohort):
 c,s=cohort;cid,ctl=start(c,s)
 with pytest.raises(CohortDenied):ctl.submit(cid,s['certificate_sha256'],'start',{'request_id':secrets.token_hex(16),'quarantined_by_operator':True})


def test_routed_cases_are_terminal_in_parent_without_false_incidents_or_bytes(cohort):
 c,s=cohort;s['backend']='legacy_http';cid,ctl=start(c,s)
 src=ContractLegacy();w=CohortWorker(c,src,root_owned=False);w.ingest()
 row=w.ledger.state(cid)['cases'][0];child='a'*32
 w.ledger.reserve(s,'source',256)
 row.update(state='ROUTED_DIRECT',reason='ROUTED_TO_DIRECT_136',direct_cohort_id=child,
            routed_budget={'source_bytes':256})
 w.ledger.update(cid,row)
 ctl.submit(cid,s['certificate_sha256'],'resume',{'request_id':secrets.token_hex(16)})
 w.tick()
 public=ctl.public(cid,s['certificate_sha256'])
 assert public['state']=='COMPLETE' and public['counts']['ROUTED_DIRECT']==1
 assert public['execution']['direct_continuations']=={child:1}
 assert not public['incidents'] and public['source_bytes']==0 and not src.submissions
 assert w.ledger.state(cid)['source_bytes']==256
