"""Protocol-scale durable state and retries must not disable approved downloads."""
import copy,json,os,pwd,secrets,ssl,time
from pathlib import Path
import pytest
from src.research_export.queue import DurableFetch
from src.research_export.cohorts import atomic,CohortDenied
from src.research_export.cohort_fetch import (
    ACTIVE_FOLLOW_LIMIT, FOLLOW_STATE_LIMIT, ORDINARY_CASE_STATES, WAITING_FOR_SLOT,
    park_review_only, read_client_snapshot,
)

@pytest.fixture
def follower(tmp_path):
 cid='a'*32;cfg=tmp_path/'config.json';cfg.write_text(json.dumps({'state':str(tmp_path),'grants':{},'clients':[pwd.getpwuid(os.getuid()).pw_name],'cohorts':{cid:{'project_id':'test'}}}))
 q=DurableFetch(cfg);return q,cid,tmp_path

def request(q,cid):
 return {'cohort_id':cid,'project_id':'test','source_id':'dicom193','state':'RUNNING','published':[]}

def test_realistic_multicohort_history_over_one_mib_remains_readable_and_unchanged(follower):
 q,cid,root=follower;rows={}
 for n in range(7):
  key=f'{n+1:032x}';children=[];receipts={};batches={}
  for i in range(600):
   gid=f'{n*1000+i+1:032x}';children.append({'grant_id':gid,'export_id':f'{i+1:032x}','manifest_sha256':'b'*64});batches[gid]=f'{i+1000:032x}';receipts[gid]={'request_id':f'{i+2000:032x}','state':'CONFIRMED','attempts':1,'next_at':1}
  rows[key]={'cohort_id':key,'state':'ACCEPTED','follow':False,'source_state':'RUNNING','batches':batches,'delivery_receipts':receipts,'source_status':{'published':children}}
 p=root/'cohort-following.json';atomic(p,rows);assert p.stat().st_size>1024**2
 before=p.read_bytes();assert q.cohorts.store()[2]==rows;assert p.read_bytes()==before
 # Snapshot corruption and unsafe paths still fail closed.
 p.chmod(0o666)
 with pytest.raises(CohortDenied):q.cohorts.store()
 p.chmod(0o600)

def test_state_has_a_finite_protocol_budget(follower):
 q,_,root=follower;p=root/'cohort-following.json'
 with p.open('wb') as f:f.truncate(FOLLOW_STATE_LIMIT+1)
 p.chmod(0o600)
 with pytest.raises(CohortDenied):q.cohorts.store()

def test_more_than_three_transport_errors_recover_without_new_intent_or_root(follower,monkeypatch):
 q,cid,root=follower;q.cohorts.call({'operation':'cohort_start','cohort_id':cid});original=q.cohorts.store()[2][cid]['request_id'];now=[time.time()];monkeypatch.setattr(time,'time',lambda:now[0]);calls=[]
 def broken(*args,**kwargs):raise ConnectionError('PRIVATE_CONTEXT_NOT_FOR_REPORTING')
 q.cohorts.request=broken
 for i in range(6):
  q.cohorts.tick();row=q.cohorts.store()[2][cid];assert row['state']=='RETRY_WAIT';assert row['request_id']==original;now[0]+=121
 def good(cid,action=None,rid=None,**kw):calls.append((action,rid));return request(q,cid)
 q.cohorts.request=good;q.cohorts.tick();row=q.cohorts.store()[2][cid]
 assert row['state']=='RUNNING' and row['attempts']==0 and row['request_id']==original
 assert [rid for action,rid in calls if action=='start']==[original]
 assert 'PRIVATE_CONTEXT' not in json.dumps(row)

def test_old_transient_failed_record_recovers_but_tls_denial_stays_blocked(follower):
 q,cid,root=follower;row={'cohort_id':cid,'state':'FAILED','follow':True,'attempts':3,'error':'REQUEST_FAILED','batches':{'old':'job'},'delivery_receipts':{'old':{'state':'CONFIRMED'}}};atomic(root/'cohort-following.json',{cid:row})
 q.cohorts.request=lambda *a,**k:request(q,cid);q.cohorts.tick();after=q.cohorts.store()[2][cid]
 assert after['state']=='RUNNING' and after['batches']==row['batches'] and after['delivery_receipts']==row['delivery_receipts']
 q.cohorts.lease_refresh_at.clear()
 def reject(*a,**k):raise ssl.SSLCertVerificationError('PRIVATE_CERT_TEXT')
 q.cohorts.request=reject;q.cohorts.tick();after=q.cohorts.store()[2][cid];assert after['state']=='BLOCKED' and after['error']=='TLS_CERTIFICATE_ERROR'
 q.cohorts.request=lambda *a,**k:pytest.fail('blocked authorization must not be retried');q.cohorts.tick()

def test_repeated_start_keeps_original_queued_intent_and_completed_history(follower):
 q,cid,root=follower;a=q.cohorts.call({'operation':'cohort_start','cohort_id':cid});b=q.cohorts.call({'operation':'cohort_start','cohort_id':cid});assert a==b
 before=q.cohorts.store()[2];q.cohorts.call({'operation':'cohort_status','cohort_id':cid});assert q.cohorts.store()[2]==before
 q.cohorts.call({'operation':'cohort_cancel','cohort_id':cid})
 with pytest.raises(ValueError,match='operation_denied'):q.cohorts.call({'operation':'cohort_start','cohort_id':cid})

def test_pending_cancel_cannot_be_overwritten_and_keeps_command_id(follower):
 q,cid,_=follower
 f=q.cohorts
 f.call({'operation':'cohort_start','cohort_id':cid})
 command={'operation':'cohort_cancel','cohort_id':cid}
 queued=f.call(command)
 assert queued==f.call(command)
 with pytest.raises(ValueError,match='operation_denied'):
  f.call({'operation':'cohort_resume','cohort_id':cid})
 calls=[]
 f.request=lambda *args,**kwargs:calls.append(args)
 f.tick()
 assert calls==[(cid,'cancel',queued['request_id'])]
 assert f.call(command)['state']=='CANCELLED'

def test_health_is_small_independent_and_has_the_same_caller_boundary(follower):
 q,_,root=follower;q.cohorts.record_health('RETRY_WAIT',error=RuntimeError('PRIVATE_PATIENT_OR_KEY'))
 p=root/'cohort-following.json'
 with p.open('wb') as f:f.truncate(FOLLOW_STATE_LIMIT+1)
 health=q.call({'operation':'health'},os.getuid());assert health['state']=='RETRY_WAIT' and 'diagnostic' in health;assert 'PRIVATE_PATIENT_OR_KEY' not in json.dumps(health)
 with pytest.raises(ValueError,match='caller_denied'):q.call({'operation':'health'},os.getuid()+10000)
 with pytest.raises(ValueError,match='operation_denied'):q.call({'operation':'health','path':'/etc/shadow'},os.getuid())


def review_row(cid):
 grant='d'*32
 return {'cohort_id':cid,'state':'PARTIAL_REVIEW_REQUIRED','source_state':'PARTIAL_REVIEW_REQUIRED',
         'follow':True,'batches':{grant:'e'*32},'delivery_receipts':{grant:{'state':'CONFIRMED'}},
         'source_status':{'state':'PARTIAL_REVIEW_REQUIRED','reason':'REVIEW_OR_RECONCILIATION_REQUIRED',
             'counts':dict.fromkeys(ORDINARY_CASE_STATES,0)|{'HOLD':1,'PUBLISHED':1},
             'published':[{'grant_id':grant}], 'delivery':{'acknowledged_grants':[grant]}}}


@pytest.mark.parametrize('attempts,quarantined,parked', [
 (0,False,False),(1,False,False),(2,False,False),(3,False,True),(1,True,True)])
def test_source_backoff_keeps_original_lease_until_attempts_settle(attempts,quarantined,parked):
 row=review_row('a'*32)
 row['source_status']['incidents']=[dict(state='HOLD',reason='SOURCE_TASK_FAILED',
  requires_action=attempts<3,quarantined_by_operator=quarantined,automatic_retry_limit=3,
  automatic_retries_used=attempts,retry_exhausted=attempts>=3)]
 assert park_review_only(row) is parked
 assert row['follow'] is not parked
 assert not row.get('command')


@pytest.mark.parametrize('change', ['receiving','local_unconfirmed','source_unconfirmed','resource_wait','resume'])
def test_review_only_parking_requires_no_active_work_and_both_acks(change):
 row=review_row('a'*32)
 status=row['source_status']
 if change=='receiving':status['counts']['PENDING']=1
 if change=='local_unconfirmed':row['delivery_receipts']['d'*32]['state']='SUBMITTED'
 if change=='source_unconfirmed':status['delivery']['acknowledged_grants']=[]
 if change=='resource_wait':status['reason']='CAPACITY'
 if change=='resume':row['command']='resume'
 assert not park_review_only(row)
 assert row['follow']


def test_follower_persists_overflow_and_admits_underrepresented_source(follower):
 q,_,root=follower
 ids=[f'{i+1:032x}' for i in range(ACTIVE_FOLLOW_LIMIT+3)]
 config=json.loads(q.config.read_text())
 known={cid:{'project_id':'test','source_id':'dicom193'} for cid in ids}
 known[ids[-2]]['source_id']='dicom136'
 known[ids[-1]]['source_id']='dicoma800'
 config['cohorts']=known
 q.config.write_text(json.dumps(config))
 def start(cid,f=None):return (f or q.cohorts).call({'operation':'cohort_start','cohort_id':cid})
 for cid in ids[:ACTIVE_FOLLOW_LIMIT]:assert start(cid)['state']=='QUEUED'
 past={cid:start(cid) for cid in ids[ACTIVE_FOLLOW_LIMIT:]}
 assert all(row['state']==WAITING_FOR_SLOT and not row['follow'] for row in past.values())
 restarted=type(q.cohorts)(q)
 assert all(start(cid,restarted)==row for cid,row in past.items())
 q.cohorts=restarted

 _,path,rows=q.cohorts.store()
 rows[ids[0]]=review_row(ids[0])
 rows[ids[1]].update(state='BLOCKED',error='TLS_CERTIFICATE_ERROR')
 atomic(path,rows)
 calls=[]
 def source(cid,action=None,rid=None,**kwargs):
  calls.append((cid,action,rid))
  return {'cohort_id':cid,'project_id':'test','source_id':known[cid]['source_id'],
          'state':'RUNNING','published':[]}
 q.cohorts.request=source
 summary=q.cohorts.tick()
 _,_,rows=q.cohorts.store()
 assert summary['active_following']==ACTIVE_FOLLOW_LIMIT and summary['waiting_for_slot']==1
 assert summary['review_only']==1 and summary['blocked']==1
 assert rows[ids[0]]==review_row(ids[0])|{'follow':False,'follow_pause':'REVIEW_ONLY'}
 assert start(ids[0],restarted)==rows[ids[0]]
 assert set(cid for cid,_,_ in calls).isdisjoint({*ids[:2],ids[-3]})
 assert [(cid,rid) for cid,action,rid in calls if action=='start' and cid in ids[-2:]]==[
     (cid,past[cid]['request_id']) for cid in ids[-2:]]
 assert rows[ids[-3]]==past[ids[-3]]
 old=rows[ids[-2]]
 rows[ids[-2]]=review_row(ids[-2])
 atomic(path,rows)
 q.cohorts.tick()
 _,_,rows=q.cohorts.store()
 assert rows[ids[-3]]['state']=='RUNNING' and rows[ids[-3]]['request_id']==past[ids[-3]]['request_id']
 assert not rows[ids[-2]]['follow'] and old['request_id']==past[ids[-2]]['request_id']
