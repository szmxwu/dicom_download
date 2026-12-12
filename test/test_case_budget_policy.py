import copy,hashlib,json,os,secrets,threading,time
from pathlib import Path
import pytest
from src.research_export import case_budget_policy as policy
from src.research_export.cohorts import CohortDenied,CohortLedger,CohortControl,atomic,canonical,read_json
from src.research_export.cohort_admin import register
from src.research_export.cohort_worker import CohortWorker
from test_research_cohorts import cohort,start,FakeLegacy
from test_cohort_delivery import rolling,ack,usage

MIB=1024**2


def install(c,s):
 p=Path(c['state'])/'case-budget-policies.json';c['case_budget_policies']=str(p)
 entry=policy._entry(s);atomic(p,{'version':1,'policies':[entry]})
 return entry,p


def ledger(c,s):
 l=CohortLedger(Path(c['state'])/'budget.sqlite');l.register(s);return l


def test_missing_policy_preserves_original_limit(cohort):
 c,s=cohort;l=ledger(c,s)
 assert policy.describe(c,s)['state']=='LEGACY'
 old=policy.effective_limits(c,s)
 l.reserve(s,'source',s['max_source_bytes'],effective_limits=old)
 with pytest.raises(CohortDenied,match='COHORT_BUDGET'):l.reserve(s,'source',1,effective_limits=old)
 install(c,s);atomic(c['case_budget_policies'],{'version':1,'policies':[]})
 assert policy.effective_limits(c,s,False)==old


def test_client_cannot_supply_or_enable_root_policy(cohort):
 c,s=cohort
 with pytest.raises(CohortDenied,match='SPEC_FIELDS'):register(c,dict(s,case_budget_policies='/tmp/client.json'))
 cid,ctl=start(c,s)
 with pytest.raises(CohortDenied,match='OPERATION'):
  ctl.submit(cid,s['certificate_sha256'],'start',{'request_id':secrets.token_hex(16),'case_budget_policies':{'basis':policy.BASIS}})
 assert 'case_budget_policies' not in c


def test_derived_finite_formula_and_scope_hash_are_not_spec_mutation(cohort):
 c,s=cohort;before=canonical(s);entry,p=install(c,s)
 limits=policy.effective_limits(c,s,False);n=len(s['cases']);b=s['max_case_bytes']
 assert limits=={'max_source_bytes':8*n*(b+4*MIB),'max_published_bytes':n*b,'max_download_bytes':n*(3*b+13*MIB)}
 assert canonical(s)==before
 d=policy.describe(c,s,False);assert d['state']=='ACTIVE' and d['policy_sha256']==hashlib.sha256(canonical(entry)).hexdigest()
 assert not any(x in json.dumps(d) for x in ['accession','SYNTHETIC_CASE','/private'])


@pytest.mark.parametrize('field,value',[('spec_sha256','a'*64),('project_id','other'),('source_id','dicom136'),('profile','npz-v1'),('case_count',2),('max_case_bytes',7*MIB),('not_before',1),('expires_at',2),('basis','CLIENT_ALLOWED'),('unexpected',True)])
def test_matching_cid_cannot_change_scope_or_add_fields(cohort,field,value):
 c,s=cohort;entry,p=install(c,s);entry[field]=value;atomic(p,{'version':1,'policies':[entry]})
 with pytest.raises(CohortDenied):policy.effective_limits(c,s,False)
 assert policy.describe(c,s,False)['state']=='REJECTED'


@pytest.mark.parametrize('field,value',[('case_count',True),('case_count',1001),('max_case_bytes',True),('max_case_bytes',8*1024**3+1),('not_before',-1)])
def test_policy_numeric_bounds_are_not_arbitrary_limits(cohort,field,value):
 c,s=cohort;entry,p=install(c,s);entry[field]=value;atomic(p,{'version':1,'policies':[entry]})
 with pytest.raises(CohortDenied):policy.effective_limits(c,s,False)


def test_expiry_is_checked_only_for_selected_cohort(cohort,monkeypatch):
 c,s=cohort;entry,p=install(c,s)
 expired=dict(entry,cohort_id='d'*32,not_before=1,expires_at=100)
 atomic(p,{'version':1,'policies':[entry,expired]})
 assert policy.describe(c,s,False)['state']=='ACTIVE'
 monkeypatch.setattr(policy.time,'time',lambda:s['expires_at'])
 with pytest.raises(CohortDenied,match='EXPIRED'):policy.effective_limits(c,s,False)


@pytest.mark.parametrize('attack',['writable','symlink','hardlink','relative','client_dict','bad_json','duplicate_fields','duplicate_cid','parent_link'])
def test_policy_file_is_not_client_or_untrusted_input(cohort,tmp_path,attack):
 c,s=cohort;entry,p=install(c,s)
 if attack=='writable':p.chmod(0o666)
 elif attack=='symlink':
  p.rename(p.with_suffix('.real'));p.symlink_to(p.with_suffix('.real'))
 elif attack=='hardlink':os.link(p,p.with_suffix('.link'))
 elif attack=='relative':c['case_budget_policies']='relative.json'
 elif attack=='client_dict':c['case_budget_policies']={'policies':[entry]}
 elif attack=='bad_json':p.write_text('{}')
 elif attack=='duplicate_fields':p.write_text('{"version":1,"version":1,"policies":[]}')
 elif attack=='duplicate_cid':atomic(p,{'version':1,'policies':[entry,entry]})
 elif attack=='parent_link':
  alias=tmp_path/'alias';alias.symlink_to(p.parent,target_is_directory=True);c['case_budget_policies']=str(alias/p.name)
 with pytest.raises(CohortDenied):policy.effective_limits(c,s,False)


def test_nonroot_owned_file_rejected_without_test_bypass(cohort,monkeypatch):
 c,s=cohort;entry,p=install(c,s)
 original=policy.os.fstat
 def nonroot(fd):
  st=original(fd)
  class Stat:
   st_uid=1007;st_mode=st.st_mode;st_nlink=st.st_nlink;st_size=st.st_size
  return Stat()
 monkeypatch.setattr(policy.os,'fstat',nonroot)
 with pytest.raises(CohortDenied):policy._read(p,True)


def test_enrollment_requires_root_and_existing_exact_registration(cohort,monkeypatch):
 c,s=cohort;before=canonical(s);register(c,s);p=Path(c['state'])/'enabled-policies.json';c['case_budget_policies']=str(p)
 monkeypatch.setattr(policy.os,'geteuid',lambda:999)
 with pytest.raises(CohortDenied,match='ROOT_CASE_BUDGET'):policy.enroll_from_registered_spec(c,s,False)
 monkeypatch.setattr(policy.os,'geteuid',lambda:0)
 result=policy.enroll_from_registered_spec(c,s,False);assert result['state']=='ACTIVE'
 old=p.read_bytes();assert policy.enroll_from_registered_spec(c,s,False)==result and p.read_bytes()==old
 assert canonical(s)==before and read_json(Path(c['state'])/'specs'/(s['cohort_id']+'.json'))==s
 for field,value in [('max_case_bytes',s['max_case_bytes']+1),('project_id','other'),('cohort_id','e'*32)]:
  with pytest.raises(CohortDenied):policy.enroll_from_registered_spec(c,dict(s,**{field:value}),False)
 assert p.read_bytes()==old
 # A root file with a changed entry is not repaired or silently replaced.
 changed=read_json(p);changed['policies'][0]['case_count']=2;atomic(p,changed);old=p.read_bytes()
 with pytest.raises(CohortDenied):policy.enroll_from_registered_spec(c,s,False)
 assert p.read_bytes()==old


def test_enrollment_serializes_distinct_registered_cohorts(cohort,monkeypatch):
 c,s=cohort;register(c,s);other=copy.deepcopy(s);other['cohort_id']='e'*32;register(c,other)
 c['case_budget_policies']=str(Path(c['state'])/'policies.json');monkeypatch.setattr(policy.os,'geteuid',lambda:0)
 errors=[]
 def enroll(spec):
  try:policy.enroll_from_registered_spec(c,spec,False)
  except Exception as e:errors.append(type(e).__name__)
 ts=[threading.Thread(target=enroll,args=(item,)) for item in [s,other,s,other]]
 for t in ts:t.start()
 for t in ts:t.join()
 assert not errors and len(read_json(c['case_budget_policies'])['policies'])==2


def test_old_100gib_internal_cap_does_not_stop_preapproved_240_case_set(cohort):
 c,s=cohort;s.update(max_case_bytes=600*MIB,max_source_bytes=100*1024**3,max_published_bytes=100*1024**3,max_download_bytes=100*1024**3)
 s['cases']=[{'case_id':f'{i:032x}','accession':f'SYNTHETIC_CASE_{i}'} for i in range(240)]
 original=canonical(s);l=ledger(c,s);l.reserve(s,'source',99*1024**3)
 install(c,s);limits=policy.effective_limits(c,s,False)
 l.reserve(s,'source',2*1024**3,effective_limits=limits)
 for i in range(240):assert l.reserve_publication(s,600*MIB,1801*MIB,f'{i:032x}:{i+1000:032x}',effective_limits=limits)
 state=l.state(s['cohort_id']);assert state['source_bytes']==101*1024**3 and state['transfer_reserved_bytes']==240*1801*MIB
 assert state['transfer_reserved_bytes']>100*1024**3
 assert canonical(s)==original
 reopened=CohortLedger(l.path);reopened.register(s)
 assert reopened.state(s['cohort_id'])==state
 with pytest.raises(CohortDenied,match='COHORT_BUDGET'):
  reopened.reserve_publication(s,1,1,'f'*32+':'+'e'*32,effective_limits=limits)
 assert reopened.state(s['cohort_id'])==state


@pytest.mark.parametrize('which',['published','transfer'])
def test_publication_double_charge_is_atomic_when_either_limit_fails(cohort,which):
 c,s=cohort;l=ledger(c,s);limits={k:s[k] for k in policy.LIMIT_FIELDS};limits['max_published_bytes']=10;limits['max_download_bytes']=20
 before=l.state(s['cohort_id'])
 with pytest.raises(CohortDenied,match='COHORT_BUDGET'):l.reserve_publication(s,11 if which=='published' else 10,21 if which=='transfer' else 20,'a'*32+':'+'b'*32,effective_limits=limits)
 assert l.state(s['cohort_id'])==before
 with l.db() as db:assert db.execute('SELECT COUNT(*) FROM publication_reservations').fetchone()[0]==0


def test_publication_reservation_idempotency_and_unknown_new_export_rejected(cohort):
 c,s=cohort;l=ledger(c,s);token='a'*32+':'+'b'*32
 assert l.reserve_publication(s,10,20,token);state=l.state(s['cohort_id'])
 assert l.reserve_publication(s,10,20,token) is False
 for size,amount in [(11,20),(10,21)]:
  with pytest.raises(CohortDenied,match='ACCOUNTING'):l.reserve_publication(s,size,amount,token)
 with pytest.raises(CohortDenied,match='RECONCILE_REQUIRED'):l.reserve_publication(s,10,20,'a'*32+':'+'c'*32)
 assert l.state(s['cohort_id'])==state


def test_concurrent_publication_reservation_charges_once(cohort):
 c,s=cohort;l=ledger(c,s);results=[];token='a'*32+':'+'b'*32
 ts=[threading.Thread(target=lambda:results.append(l.reserve_publication(s,10,20,token))) for _ in range(8)]
 for t in ts:t.start()
 for t in ts:t.join()
 assert results.count(True)==1 and results.count(False)==7
 assert l.state(s['cohort_id'])['published_bytes']==10 and l.state(s['cohort_id'])['transfer_reserved_bytes']==20


def pub_fixture(c,s):
 start(c,s);w=CohortWorker(c,root_owned=False);w.ingest();row=w.ledger.state(s['cohort_id'])['cases'][0]
 m={'export_id':'b'*32,'artifacts':[{'bytes':10}]};p=Path(c['exports'])/'published'/m['export_id'];p.mkdir(parents=True);atomic(p/'manifest.json',m)
 gid=hashlib.sha256((s['cohort_id']+'\0'+row['case_id']+'\0download-v1').encode()).hexdigest()[:32]
 return w,row,m,Path(c['grant_directory'])/(gid+'.json')


@pytest.mark.parametrize('kind',['existing','dangling_link','prior_reservation'])
def test_unknown_grant_is_neither_recharged_nor_regenerated(cohort,kind):
 c,s=cohort;w,row,m,gp=pub_fixture(c,s)
 if kind=='existing':atomic(gp,{'opaque':'existing unchanged'})
 elif kind=='dangling_link':gp.symlink_to(gp.with_suffix('.missing'))
 else:
  raw=(Path(c['exports'])/'published'/m['export_id']/'manifest.json').read_bytes()
  w.ledger.reserve_publication(s,10,30+3*len(raw)+MIB,row['case_id']+':'+m['export_id'])
 before=w.ledger.state(s['cohort_id'])
 with pytest.raises(CohortDenied,match='RECONCILE_REQUIRED'):w.grant(s,m,row)
 assert w.ledger.state(s['cohort_id'])==before
 if kind=='existing':assert read_json(gp)=={'opaque':'existing unchanged'}
 elif kind=='prior_reservation':assert not gp.exists()


def test_invalid_policy_stops_before_clinical_submit_and_status_is_finite(cohort):
 c,s=cohort;s['backend']='legacy_http';entry,p=install(c,s);entry['source_id']='dicom136';atomic(p,{'version':1,'policies':[entry]})
 cid,ctl=start(c,s);src=FakeLegacy();w=CohortWorker(c,src,root_owned=False);w.tick()
 st=ctl.public(cid,s['certificate_sha256'])
 assert src.submissions==[] and st['counts']['HOLD']==1 and st['budget_policy']['state']=='REJECTED'
 assert st['budget_policy']['reason']=='CASE_BUDGET_POLICY_SCOPE'
 assert 'accession' not in json.dumps(st)


def test_worker_effective_policy_reclaims_ack_without_refunding_or_scope_changes(cohort):
 c,s=cohort;s.update(max_source_bytes=1,max_published_bytes=1,max_download_bytes=1)
 install(c,s);rolling(c,s);cid,ctl=start(c,s);original=canonical(s);w=CohortWorker(c,root_owned=False)
 for _ in range(3):w.tick()
 before=w.ledger.state(cid);row=before['cases'][0];assert row['state']=='PUBLISHED'
 status=ctl.public(cid,s['certificate_sha256']);assert status['budget_policy']['state']=='ACTIVE' and usage(w)>0
 assert status['budget_policy']['case_count']==1 and status['cache']['max_bytes']==64*MIB
 gp=Path(c['grant_directory'])/(row['grant_id']+'.json');grant=read_json(gp)
 ack(ctl,s,row);w.tick();after=w.ledger.state(cid)
 assert after['cases'][0]['cache_reclaimed']
 for k in ['source_bytes','published_bytes','transfer_reserved_bytes']:assert after[k]==before[k] and after[k]>1
 assert canonical(s)==original and read_json(gp)['max_bytes']==grant['max_bytes']
 assert read_json(Path(c['registry']))['cohorts'][cid]['spec_sha256']==hashlib.sha256(original).hexdigest()
