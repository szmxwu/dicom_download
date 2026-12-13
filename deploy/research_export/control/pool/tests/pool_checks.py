"""No production addresses or patient records. Run through real ledger, router and recipient checks."""
import base64
import copy
import json
import os
from pathlib import Path
import runpy
import sqlite3
import time
from types import SimpleNamespace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from approval_core import Store, Denied
from test_direct_runtime import config, Transport
from dicom_adapter import DicomRegisterAdapter, canonical
import dicom_pool as pool
import pool_receiver as sender
from rpc_common import validate_receipt
from research_export.cohorts import validate_spec
import receipt_receiver217 as receiver
import workbook_repair
import plan_policy

CLI=runpy.run_path(str(Path(__file__).resolve().parent.parent/'target217'/'research-pool'))
SITES=CLI['SITES']


class Issuer:
    def __init__(self):
        self.signer=Ed25519PrivateKey.generate()
        self.target=Ed25519PrivateKey.generate()
        self.target_key=self.target.public_key()
        self.calls=[]
        self.acks=set()
        self.outage=set()
        self.decline=set()
        self.success={}
    def register_direct_once(self,wid,spec,selected):
        validate_spec(spec)
        self.calls.append((wid,spec['source_id'],tuple(c['case_id'] for c in spec['cases'])))
        if spec['source_id'] in self.decline:raise pool.SourceAdmissionDeclined()
        # An outage may occur AFTER acceptance.
        assert self.success.setdefault(wid,spec)==spec
        if spec['source_id'] in self.outage:raise TimeoutError()
        r=Transport.receipt(wid,spec,selected,'direct-v1')
        validate_receipt(r,wid,int(time.time()))
        return r
    def confirmed(self,r):return r['request_id'] in self.acks


class Trial:
    def __init__(self,tmp_path,n=47,sites=SITES,approve=True):
        now=int(time.time())
        self.now=now
        self.root=tmp_path
        cases=[{'case_id':format(i,'032x'),'accession':'SYNTHETIC_%d'%i} for i in range(n)]
        raw=CLI['build']('breast_cancer',sites,cases,now)
        self.id=CLI['plan_info'](raw)['request_id']
        data=json.loads(raw)['payload']
        self.data=data
        self.cfg=config(tmp_path/'adapters')
        for key in ['return_inbox','outbox','adapter_state']:
            d=tmp_path/('adapters' if key=='adapter_state' else key);d.mkdir(mode=0o700,exist_ok=True)
            self.cfg[key]=str(d)
        self.cfg.update(case_count_budgeting=True,direct_sources=list(SITES),target_initial_cohorts=[])
        self.delivery=Issuer()
        self.adapter=DicomRegisterAdapter(self.cfg,self.delivery)
        self.store=Store(tmp_path,{'dicom_register':self.adapter})
        self.message=self.store.intake(self.id,'dicom_register',data)
        self.folder=pool.bound(self.cfg,self.id)
        if approve:self.approve()
    def approve(self):
        self.store.decide(self.id,self.message['request_sha256'],'approve','f'*32,'human_web')
        assert self.store.run_once()
        row=self.store.show(self.id)
        assert row['state']=='SUCCEEDED',row.get('result')
        assert row['result']['state']=='POOL_AUTHORIZED'
    def state(self):
        return pool.load(self.folder/'plan.json')
    def advance(self,secs=31,sites=SITES):
        self.now+=secs
        return pool.drive(self.cfg,self.delivery,self.folder,self.now,set(),lambda s:s in sites)
    def message_for(self,w):
        wid=w['receipt']['request_id']
        path=self.root/'outbox'/('approval-cohort-'+wid+'.json')
        doc=json.loads(path.read_bytes())
        assert 'SYNTHETIC' not in path.read_text()
        sender.unsigned(doc,self.delivery.signer.public_key());sender.scope(doc)
        return doc
    def report(self,w,kind='SETTLED',fail=(),reason='SOURCE_TASK_FAILED',quarantine=False):
        envelope=self.message_for(w);r=w['receipt'];cid=r['cohort_id'];n=len(w['keys'])
        self.delivery.acks.add(r['request_id'])
        fail=set(fail)
        done=[pool.grant(cid,k) for k in w['keys'] if k not in fail]
        unfinished=min(2,n-1) if kind=='REFILL' else 0
        if unfinished:done=done[:-unfinished]
        policy=dict(basis='APPROVED_CASE_SET_V1',case_count=n,max_case_bytes=r['max_case_bytes'],state='ACTIVE')
        src=dict(cohort_id=cid,source_id=r['source_id'],project_id=r['project_id'],budget_policy=policy,
            published=[dict(grant_id=g) for g in done],updated_at=self.now,
            counts=dict(PUBLISHED=len(done),HOLD=len(fail),ACQUIRING=unfinished),
            delivery=dict(acknowledged_grants=done),
            outcomes=dict(total=n,succeeded=len(done),failed=len(fail),pending=unfinished,requires_review=0),
            incidents=[dict(case_id=k,state='HOLD',reason=reason,automatic_retry_limit=3,
                       automatic_retries_used=3,retry_exhausted=True,scheduling_window_released=True,
                       requires_action=False,quarantined_by_operator=quarantine,source_failure_code='SOURCE_TASK_FAILED')
                       for k in fail],
            state='RUNNING' if unfinished else 'COMPLETE_WITH_FAILURES' if fail else 'COMPLETE')
        row=dict(cohort_id=cid,updated_at=self.now,follow=bool(unfinished),
            batches={g:g for g in done},delivery_receipts={g:{'state':'CONFIRMED'} for g in done},
            state='RUNNING' if unfinished else 'ACCEPTED_WITH_FAILURES' if fail else 'ACCEPTED',source_status=src)
        event=sender.project(envelope,row,self.now)
        if kind in sender.STOP:event.update(state=kind,grants=[],retry=[])
        assert event['state']==kind
        raw=canonical(pool.sign(SimpleNamespace(signer=self.delivery.target),
                         dict(version=1,kind='pool-report-v1',event=event)))
        p=self.root/'return_inbox'/('a'*32+'__pool-report-'+r['request_id']+'-'+pool.sha(raw)[:16]+'.json')
        p.write_bytes(raw)
        return json.loads(raw)
    def installed(self):
        for w in self.state()['waves']:
            if w.get('receipt'):self.delivery.acks.add(w['receipt']['request_id'])
        self.advance()


def test_end_to_end_idle_sites_drain_no_duplicates(tmp_path):
    t=Trial(tmp_path,254)
    assert t.delivery.calls==[]
    v=t.advance()
    assert len(t.delivery.calls)==3 and v['totals']['unassigned']>0
    t.installed()
    first=t.state()['waves'][0];t.report(first,'REFILL')
    t.advance()
    assert len(t.delivery.calls)==4 and t.delivery.calls[-1][1]==first['site']
    t.advance()
    assert len(t.delivery.calls)==4
    for _ in range(24):
        t.installed()
        active=[w for w in t.state()['waves'] if w.get('event',{}).get('state')!='SETTLED']
        if not active:break
        for w in active:t.report(w)
        v=t.advance()
        if v and v['state']=='COMPLETE':break
    assert t.state()['state']=='COMPLETE'
    assert pool.tally(t.state())==dict(total=254,confirmed=254,unassigned=0,retryable=0,failed=0,in_transit=0)
    items=[k for w in t.delivery.calls for k in w[2]]
    assert len(items)==len(set(items))==254
    assert len(t.delivery.calls)<=15
    assert len(pool.load(t.root/'adapters'/'target-scopes.json')['cohort_ids'])==len(t.delivery.calls)
    assert t.advance() is None
    assert t.adapter.observe(t.data,t.id)==t.store.show(t.id)['result']
    assert t.adapter.execute(t.data,t.id)==t.store.show(t.id)['result']
    assert all('SYNTHETIC_' not in p.read_text() for p in (tmp_path/'outbox').iterdir())


def test_one_retry_per_failed_read_no_format_or_quarantine(tmp_path):
    t=Trial(tmp_path,9)
    t.advance();t.installed()
    one,two,three=t.state()['waves']
    t.report(one,fail=one['keys'][:1])
    t.report(two,fail=two['keys'][:1],reason='SOURCE_FORMAT_VALIDATION_REJECTED')
    t.report(three,fail=three['keys'][:1],quarantine=True)
    t.advance()
    assert len(t.delivery.calls)==4
    child=t.state()['waves'][-1]
    assert child['keys']==one['keys'][:1] and child['site']!=one['site']
    t.installed();t.report(child,fail=child['keys']);v=t.advance()
    assert v['state']=='COMPLETE_WITH_FAILURES'
    assert v['totals']['failed']==3 and v['totals']['confirmed']==6
    assert len(t.delivery.calls)==4
    assert t.advance() is None


def test_campaign_needs_human_and_is_not_a_fixed_plan(tmp_path):
    t=Trial(tmp_path,approve=False)
    assert not t.message['pi_allowed'] and t.message['summary']['dispatch']=='pool-v1'
    assert 'SYNTHETIC' not in str(t.message)
    with pytest.raises(Denied):
        t.store.decide(t.id,t.message['request_sha256'],'approve','e'*32,'pi')
    assert plan_policy.match({'version':1,'expires_at':t.now+100,'project_id':'breast_cancer'},t.message,t.now)==[]
    assert not (t.folder/'plan.json').exists()
    t.approve()
    with sqlite3.connect(t.root/'ledger.sqlite3') as c:c.execute("update decisions set actor='pi'")
    assert t.advance() is None and not t.delivery.calls


def test_mixed_policy_different_deadline_duplicate_identity_fail_closed(tmp_path):
    t=Trial(tmp_path,approve=False)
    for name,val in [('profile','npz-v1'),('expires_at',t.now+200),('max_case_bytes',5)]:
        changed=copy.deepcopy(t.data);changed['sources'][0]['request'][name]=val
        changed['origin_sha256']=pool.digest({k:v for k,v in changed.items() if k!='origin_sha256'})
        with pytest.raises(ValueError):t.adapter.validate(changed)
    with pytest.raises(ValueError):t.adapter.validate(dict(t.data,dispatch='random'))
    with pytest.raises(ValueError):CLI['build']('MR_YOLO',SITES[:2],
        [{'case_id':str(i)*32,'accession':'x' if i else 'X'} for i in range(2)],t.now)
    t.approve()
    with pytest.raises(ValueError,match='DICOM_CASE_SCOPE_OVERLAP'):t.adapter.execute(t.data,'3'*32)


def test_outage_before_and_after_admission(tmp_path):
    t=Trial(tmp_path,64)
    t.delivery.outage.add('dicom193')
    t.advance(sites=SITES[:2])
    pre=t.delivery.calls[:]
    assert len(pre)==2 and all(u[1]!='dicoma800' for u in pre)
    t.delivery.outage.clear()
    t.advance(secs=1)
    assert len(t.delivery.calls)==3
    t.advance(secs=90)
    assert len(t.delivery.calls)==4 and t.delivery.calls[3]==pre[1 if pre[1][1]=='dicom193' else 0]
    t.advance()
    assert len(t.delivery.calls)==4
    groups=[s['cases'] for s in t.delivery.success.values()]
    keys=[x['case_id'] for batch in groups for x in batch]
    assert len(set(keys))==len(keys)


def test_tampered_evidence_and_duplicate_terminal_do_not_release(tmp_path):
    t=Trial(tmp_path,9)
    t.advance();t.installed()
    w=t.state()['waves'][0];doc=t.report(w)
    doc['event']['retry']=[w['keys'][0]]
    with pytest.raises(Exception):pool.accept(t.state(),w,doc,t.delivery.target_key,t.now)
    raw=pool.sign(SimpleNamespace(signer=t.delivery.target),{k:x for k,x in doc.items() if k!='signature'})
    with pytest.raises(ValueError,match='POOL_INCOMPLETE'):pool.accept(t.state(),w,raw,t.delivery.target_key,t.now)
    event=t.report(w,fail=w['keys'][:1])
    event['event']['retry']=[w['keys'][1]]
    raw=pool.sign(SimpleNamespace(signer=t.delivery.target),{k:x for k,x in event.items() if k!='signature'})
    with pytest.raises(ValueError,match='POOL_TERMINAL_OVERLAP'):pool.accept(t.state(),w,raw,t.delivery.target_key,t.now)


def test_revoke_expire_foreign_scope_and_held_ids(tmp_path):
    t=Trial(tmp_path,66)
    for site in SITES:assert not t.delivery.calls
    t.advance()
    (t.folder/'stop').touch()
    assert t.advance()['state']=='REVOKED' and len(t.delivery.calls)==3
    assert len(pool.load(t.root/'adapters'/'target-scopes.json')['cohort_ids'])==3
    assert t.advance() is None


def test_expiry_limits_all_work(tmp_path):
    t=Trial(tmp_path,300)
    assert t.advance(9*86400)['state']=='EXPIRED' and not t.delivery.calls


def test_full_history_fails_before_issuance(tmp_path):
    t=Trial(tmp_path,12,approve=False)
    t.cfg['target_initial_cohorts']=[format(i,'032x') for i in range(255)]
    with pytest.raises(ValueError,match='TARGET_REGISTERED_HISTORY_LIMIT'):t.adapter.execute(t.data,t.id)
    assert not t.delivery.calls and not (t.folder/'plan.json').exists()


def test_trusted_receiver_requires_signed_pool_marker(tmp_path,monkeypatch):
    t=Trial(tmp_path,9);t.advance()
    w=t.state()['waves'][0];envelope=t.message_for(w)
    calls=[]
    monkeypatch.setattr(receiver,'STATE',tmp_path)
    monkeypatch.setattr(receiver.rpc217,'handle',lambda req: calls.append(req) or dict(ok=True,receipt=req['receipt']))
    name='approval-cohort-'+w['receipt']['request_id']+'.json'
    bad=copy.deepcopy(envelope);bad['dispatch']['seq']=10
    with pytest.raises(Exception):receiver.apply(bad,name,t.delivery.signer.public_key(),t.delivery.target)
    assert not calls
    ack=receiver.apply(envelope,name,t.delivery.signer.public_key(),t.delivery.target)
    assert ack['ack']['state']=='INSTALLED' and len(calls)==1
    assert len(list(tmp_path.glob('pool-wave-*.json')))==1


def test_workbook_uses_only_the_final_signed_slice(tmp_path):
    t=Trial(tmp_path,9);t.advance();t.installed()
    w=t.state()['waves'][0]
    t.report(w);t.advance()
    c=w['receipt']['cohort_id']
    origin=pool.workbook_origin(t.cfg,c)
    assert origin[0]==t.id and {v['case_id'] for v in origin[-1]}==set(w['keys'])
    assert len(origin[-1])<9
    r=w['receipt'];policy={k:r[k] for k in ('cohort_id','project_id','source_id','profile','not_before',
                                             'expires_at','max_case_bytes','spec_sha256')}
    policy.update(basis='APPROVED_CASE_SET_V1',case_count=len(w['keys']))
    e=dict(cohort_id=c,issued_at=t.now,source_id=w['site'],project_id='breast_cancer',
           spec_sha256=r['spec_sha256'],budget_sha256=pool.digest(policy),
           missing=[[pool.grant(c,w['keys'][0]),'a'*32,'b'*64]])
    assert workbook_repair.parent(t.cfg,t.delivery,e,t.now)[2]==origin[-1][:1]
    e['missing'][0][0]=pool.grant(c,t.state()['waves'][1]['keys'][0])
    with pytest.raises(ValueError,match='WORKBOOK_OUT_OF_SCOPE'):workbook_repair.parent(t.cfg,t.delivery,e,t.now)


def test_signed_progress_roundtrip_after_reboot(tmp_path,monkeypatch):
    t=Trial(tmp_path,9)
    t.advance();t.installed()
    root=tmp_path/'217';root.mkdir(mode=0o700)
    out=root/'out';out.mkdir(mode=0o700)
    w=t.state()['waves'][0];env=t.message_for(w);receipt=w['receipt'];cid=receipt['cohort_id']
    wid=receipt['request_id']
    mapping={'cohorts':{cid:receipt},'state':str(root)}
    sender.atomic_json(root/'mapping.json',mapping)
    monkeypatch.setattr(sender,'MAPPING',root/'mapping.json')
    follow=root/'cohort-following.json'
    sender.atomic_json(follow,{})
    monkeypatch.setattr(sender.pwd,'getpwnam',lambda _: SimpleNamespace(pw_uid=os.getuid()))
    original=sender.atomic_bytes
    monkeypatch.setattr(sender,'atomic_bytes',lambda p,data,**k:original(p,data))
    monkeypatch.setattr(sender.time,'time',lambda:t.now)
    sender.remember(root,env)
    sender.atomic_json(root/(wid+'.json'),{'ack_sent':True})
    started=[]
    monkeypatch.setattr(sender,'start',lambda cid:started.append(cid) or True)
    def inbox(op,f):
        assert op=='send'
        f=Path(f);b=f.read_bytes()
        assert b'SYNTHETIC' not in b
        (tmp_path/'return_inbox'/('8'*32+'__'+f.name)).write_bytes(b)
        return {'state':'RECEIVED'}
    def relay():
        assert sender.relay(root,out,t.delivery.signer.public_key(),t.delivery.target,inbox)==0
    relay();relay()
    assert started==[cid]
    grants=[pool.grant(cid,k) for k in w['keys']]
    policy=dict(basis='APPROVED_CASE_SET_V1',case_count=len(grants),max_case_bytes=receipt['max_case_bytes'],state='ACTIVE')
    s=dict(cohort_id=cid,state='COMPLETE',project_id='breast_cancer',source_id=w['site'],budget_policy=policy,
           counts=dict(PUBLISHED=len(grants)),published=[dict(grant_id=g) for g in grants],
           outcomes=dict(succeeded=len(grants),total=len(grants),pending=0,failed=0,requires_review=0),
           delivery=dict(acknowledged_grants=grants))
    row=dict(cohort_id=cid,state='ACCEPTED',follow=False,source_status=s,
             batches={g:g for g in grants},delivery_receipts={g:dict(state='CONFIRMED') for g in grants})
    row['delivery_receipts'][grants[0]]['state']='SUBMITTED'
    sender.atomic_json(follow,{cid:row})
    assert sender.relay(root,out,t.delivery.signer.public_key(),t.delivery.target,inbox)==1
    t.advance(100)
    follow.unlink()
    with pytest.raises(FileNotFoundError):relay()
    sender.atomic_json(follow,{})
    relay()
    assert started==[cid]
    t.now+=10
    row['delivery_receipts'][grants[0]]['state']='CONFIRMED'
    sender.atomic_json(follow,{cid:row})
    relay();relay()
    assert len(list(root.glob('closed-pool-wave-*.json')))==1
    v=t.advance()
    assert v['totals']['confirmed']==len(grants)
    assert len(t.delivery.calls)==3


def test_requeue_unsigned_evidence_and_exact_ack_binding(tmp_path):
    t=Trial(tmp_path,20)
    t.advance();t.installed()
    w=t.state()['waves'][0]
    data=t.report(w)
    other=t.state()['waves'][1]
    with pytest.raises(ValueError,match='POOL_EVENT_SCOPE'):
        pool.accept(t.state(),other,data,t.delivery.target_key,t.now)
    assert pool.accept(t.state(),w,data,t.delivery.target_key,t.now) is True
    assert pool.accept(t.state(),w,data,t.delivery.target_key,t.now) is False


def test_cancel_one_stops_future_assignment(tmp_path):
    t=Trial(tmp_path,254)
    t.advance();t.installed()
    w=t.state()['waves'][1];t.report(w,'CANCELLED')
    assert t.advance()['state']=='CANCELLED'
    assert t.advance() is None and len(t.delivery.calls)==3


def test_first_explicit_denial_can_release_but_loss_cannot(tmp_path):
    t=Trial(tmp_path,12)
    t.delivery.decline.add('dicom136')
    t.advance()
    declined,=[w for w in t.state()['waves'] if w.get('declined')]
    assert declined['site']=='dicom136'
    for _ in range(12):
        t.installed()
        for w in t.state()['waves']:
            if not w.get('declined') and not w.get('event'):
                t.report(w)
        t.advance()
        if t.state().get('archived'):break
    assert t.state()['state']=='COMPLETE'
    assert sum(len(item['cases']) for item in t.delivery.success.values())==12


def test_backpressure_refuses_refill_and_retry_must_change_site(tmp_path):
    t=Trial(tmp_path,51);t.advance();t.installed()
    w=t.state()['waves'][0]
    env=t.report(w,'REFILL')
    env['event']['active']=5
    env['event']['published']-=3;env['event']['confirmed']-=3
    bad=pool.sign(SimpleNamespace(signer=t.delivery.target),{k:v for k,v in env.items() if k!='signature'})
    with pytest.raises(ValueError,match='POOL_REFILL'):pool.accept(t.state(),w,bad,t.delivery.target_key,t.now)
    with pytest.raises(ValueError,match='POOL_REFILL'):pool.accept(t.state(),w,t.report(w,'REFILL'),t.delivery.target_key,t.now+300)


def test_signed_status_not_downgraded(tmp_path,monkeypatch):
    t=Trial(tmp_path,20);t.advance();t.installed()
    root=tmp_path/'status';root.mkdir(mode=0o700)
    monkeypatch.setattr(sender,'VISIBLE',root)
    original=sender.atomic_json
    monkeypatch.setattr(sender,'atomic_json',lambda path,value,**kw:original(path,value))
    docs=sorted((tmp_path/'outbox').glob('approval-pool-*'))
    assert len(docs)>1
    for f in reversed(docs):
        sender.store_status(json.loads(f.read_bytes()),f.name,t.delivery.signer.public_key(),root)
    out=pool.load(root/('pool-'+t.id+'.json'))
    assert out['revision']==len(docs)
    assert not any('SYNTHETIC' in p.read_text() for p in docs)


def test_synthetic_collector_and_queue_recovery(tmp_path,monkeypatch):
    t=Trial(tmp_path,32);probes=[]
    monkeypatch.setattr(pool,'clinical_free',lambda site,own:site!='dicom136')
    def health(site,request,attempts):
        probes.append((site,attempts))
        return {'ok':True,'source_id':site,'state':'READY'}
    monkeypatch.setattr(pool,'exchange',health)
    result=pool.tick(t.cfg,t.delivery)
    assert len(result)==1 and len(result[0]['children'])==2
    assert set(probes)=={('dicom193',1),('dicoma800',1)}
    assert all(c[1]!='dicom136' for c in t.delivery.calls)


def test_real_signature_synthetic_workflow_cli(tmp_path,monkeypatch):
    from cryptography.hazmat.primitives.serialization import Encoding,PublicFormat
    t=Trial(tmp_path,35);t.advance()
    key=tmp_path/'issuer.pem'
    key.write_bytes(t.delivery.signer.public_key().public_bytes(Encoding.PEM,PublicFormat.SubjectPublicKeyInfo))
    path=tmp_path/('pool-'+t.id+'.json')
    path.write_bytes(next((tmp_path/'outbox').glob('approval-pool-*.json')).read_bytes());path.chmod(0o600)
    globals_=CLI['status'].__globals__
    for k,x in [('GRANTS',tmp_path),('PUBLIC',key),('APPROVALS',tmp_path)]:monkeypatch.setitem(globals_,k,x)
    assert CLI['status'](t.id)['totals']['total']==35
    st=json.loads(path.read_bytes());st['status']['state']='COMPLETE'
    path.write_bytes(canonical(st))
    with pytest.raises(Exception):CLI['status'](t.id)
    path.unlink()
    assert CLI['status'](t.id)['state']=='NO_RECEIPT_YET'


def test_realistically_unequal_buckets_and_history_limits():
    # Deterministic discrete-event exercise: independent 3-slot sources, no PHI or network.
    for n in (3,4,7,9,10,12,31,59,127,254,778,1000,1841,3000):
        first,retries=pool.limits(n,3)
        p=dict(keys=list(range(n)),sites=list(SITES),waves=[],first=first,retries=retries)
        elapsed=0;complete={}
        while True:
            new=pool.choose(p,SITES,elapsed)
            for w in new:
                assert 1<=len(w['keys'])<=1000
                sec={'dicom193':40,'dicom136':110,'dicoma800':50}[w['site']]
                complete[w['seq']]=elapsed+((len(w['keys'])+2)//3)*sec+10
                p['waves'].append(w)
            if not complete:break
            elapsed=min(complete.values())
            for w in p['waves']:
                i=w['seq']
                if complete.get(i)==elapsed:
                    w['event']=dict(state='SETTLED',confirmed=len(w['keys']),updated=elapsed,retry=[])
                    del complete[i]
            assert len(p['waves'])<=first<=15
        assert pool.groups(p)==([],{}),n
        assert sum(len(w['keys']) for w in p['waves'])==n
        if n==254:assert elapsed<110*((157+2)//3)



def test_fetch_service_config_pins_actual_ssd_directory(tmp_path,monkeypatch):
    monkeypatch.setattr(sender.pwd,'getpwnam',lambda _:SimpleNamespace(pw_uid=os.getuid()))
    d=tmp_path/'actual';d.mkdir(mode=0o700)
    f=tmp_path/'alias';f.symlink_to(d,target_is_directory=True)
    assert sender.state_path(dict(state=str(d)))==d/'cohort-following.json'
    with pytest.raises(OSError):sender.state_path(dict(state=str(f)))
    d.chmod(0o777)
    with pytest.raises(Exception):sender.state_path(dict(state=str(d)))


def test_two_worker_rounds_do_not_need_further_refill(tmp_path):
    t=Trial(tmp_path,17);t.advance()
    assert sorted(len(w['keys']) for w in t.state()['waves'])==[5,6,6]
    assert not pool.groups(t.state())[0]


def test_ack_and_return_event_same_tick(tmp_path):
    t=Trial(tmp_path,230);t.advance()
    wave=t.state()['waves'][0]
    assert not wave.get('installed')
    t.report(wave,'REFILL')
    t.advance()
    assert t.state()['waves'][0]['installed']
    assert len(t.delivery.calls)==4 and t.delivery.calls[-1][1]==wave['site']

def test_real_signer_installation_ack_to_aggregate(tmp_path,monkeypatch):
    # Keep real issuer, approval, signed direct envelope, receiver, installation
    # ACK cache and report consumption. Only remote I/O is substituted.
    import signed_delivery
    from cryptography.hazmat.primitives.serialization import Encoding,PublicFormat,PrivateFormat,NoEncryption
    t=Trial(tmp_path,12)
    key=tmp_path/'test-issuer.pem'
    key.write_bytes(t.delivery.signer.private_bytes(Encoding.PEM,PrivateFormat.PKCS8,NoEncryption()))
    key.chmod(0o600)
    pub=tmp_path/'test-target.pem'
    pub.write_bytes(t.delivery.target_key.public_bytes(Encoding.PEM,PublicFormat.SubjectPublicKeyInfo))
    t.cfg.update(receipt_signing_key=str(key),target_ack_public_key=str(pub))
    real=signed_delivery.SignedTransport(t.cfg)
    seen=[]
    def source(site,doc,attempts):
        assert attempts==1 and doc['operation']=='enroll'
        body=pool.verified(t.delivery.signer.public_key(),doc['approval'])
        assert body['kind']=='direct-research-cohort'
        spec=body['spec']
        validate_spec(spec)
        assert spec['source_id']==site
        seen.extend(c['case_id'] for c in spec['cases'])
        return dict(ok=True,transport='direct-v1',source_id=site,cohort_id=spec['cohort_id'],
                    project_id=spec['project_id'],cases=len(spec['cases']),expires_at=spec['expires_at'],
                    spec_sha256=pool.digest(spec))
    def install(req):
        validate_receipt(req['receipt'],req['request_id'],t.now)
        return dict(ok=True,receipt=req['receipt'])
    monkeypatch.setattr(signed_delivery,'exchange',source)
    monkeypatch.setattr(receiver,'STATE',tmp_path)
    monkeypatch.setattr(receiver.rpc217,'handle',install)
    def advance():
        return pool.drive(t.cfg,real,t.folder,t.now,set(),lambda s:True)
    advance()
    assert len(set(seen))==len(seen)==12
    for w in t.state()['waves']:
        env=t.message_for(w);r=w['receipt']
        name='approval-cohort-'+r['request_id']+'.json'
        a=receiver.apply(env,name,t.delivery.signer.public_key(),t.delivery.target)
        q=tmp_path/'return_inbox'/('a'*32+'__approval-ack-'+r['request_id']+'.json')
        q.write_bytes(canonical(a))
        t.report(w)
    t.now+=10
    status=advance()
    assert status['state']=='COMPLETE' and status['totals']['confirmed']==12
    assert len(pool.installed_cohort_ids(t.cfg))==3
    assert len(pool.load(t.root/'adapters'/'target-scopes.json')['cohort_ids'])==3
    assert len(seen)==12

