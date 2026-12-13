import json,os,secrets,hashlib,time,copy
from pathlib import Path
import pytest
from src.research_export.cohorts import CohortDenied,CohortControl,read_json,atomic,canonical,CohortLedger
from src.research_export.cohort_worker import CohortWorker
from src.research_export.cohort_delivery import policy,admission,reclaim,usage
from src.research_export.fetch import Fetch
from test_research_cohorts import cohort,start

@pytest.mark.parametrize(('validation','marker'),[
 ('FORMAT_RECOVERY_QC_ONLY','format_recovery'),
 ('FORMAT_PARTIAL_QC_ONLY','partial_publication'),
])
def test_qc_manifest_survives_source_retirement_and_keeps_approval_identity(tmp_path,validation,marker):
 export_id='b'*32;artifact_id='a'*32
 safe={
  'export_id':export_id,'project_id':'breast_cancer',
  'authorization':{'validation':validation,marker:{'requires_project_review':True}},
  'artifacts':[{'artifact_id':artifact_id,'format':'.nii.gz','publication_role':'QC_ONLY'}],
  'excluded_files':[{'reason':'constant_nifti'}],
 }
 full={**safe,'artifacts':[{**safe['artifacts'][0],'file':artifact_id+'.nii.gz'}]}
 raw=(json.dumps(full,sort_keys=True)+'\n').encode()
 row={'manifest_sha256':hashlib.sha256(raw).hexdigest()}
 fetch=Fetch(tmp_path/'config')
 config={'downloads':str(tmp_path)}
 with pytest.raises(ValueError,match='manifest_identity'):
  fetch.archive_qc_manifest(config,row,{**safe,'excluded_files':[]})
 path=tmp_path/export_id/'manifest.qc.json'
 assert not path.exists()
 fetch.archive_qc_manifest(config,row,safe)
 first_inode=path.stat().st_ino
 fetch.archive_qc_manifest(config,row,safe)
 assert path.read_bytes()==raw and path.stat().st_ino==first_inode

def rolling(c,s):c['rolling_cache']={'version':1,'cohorts':[s['cohort_id']],'max_bytes':64*1024**2,'max_pending_cases':1}
def published(c,s):
 rolling(c,s);cid,ctl=start(c,s);w=CohortWorker(c,root_owned=False)
 for _ in range(3):w.tick()
 row=w.ledger.state(cid)['cases'][0];assert row['state']=='PUBLISHED'
 return w,ctl,row

def ack(ctl,s,row,**patch):
 body={'request_id':secrets.token_hex(16),**{k:row[k] for k in ['grant_id','export_id','manifest_sha256']},**patch}
 ctl.submit(s['cohort_id'],s['certificate_sha256'],'delivered',body);return body

def test_unacknowledged_data_is_never_reclaimed(cohort):
 c,s=cohort;w,ctl,row=published(c,s);before=usage(w)
 for _ in range(3):w.tick()
 assert usage(w)==before and not w.ledger.state(s['cohort_id'])['cases'][0].get('cache_reclaimed')
 assert (Path(c['exports'])/'published'/row['export_id']).is_dir()

def test_delivery_reclaims_only_private_copies_and_keeps_audit_and_budget(cohort):
 c,s=cohort;w,ctl,row=published(c,s);before=w.ledger.state(s['cohort_id']);case=w.paths(s,row)
 (case/'source.zip').write_bytes(b'private-copy-only');other=Path(c['state'])/'unrelated-source.zip';other.write_bytes(b'KEEP')
 body=ack(ctl,s,row);w.tick();after=w.ledger.state(s['cohort_id']);r=after['cases'][0]
 assert r['cache_reclaimed'] and r['delivery_ack']['request_id']==body['request_id']
 assert not (case/'source').exists() and not (case/'source.zip').exists() and not (Path(c['exports'])/'published'/row['export_id']).exists()
 assert other.read_bytes()==b'KEEP' and (case/'source-manifest.json').is_file() and (case/'published-manifest.json').is_file()
 assert read_json(case/'reclaim-audit.json')['state']=='RECLAIMED'
 assert read_json(Path(c['grant_directory'])/(row['grant_id']+'.json'))['status']=='DELIVERED'
 assert all(after[k]==before[k] for k in ['source_bytes','published_bytes','transfer_reserved_bytes'])
 assert ctl.public(s['cohort_id'],s['certificate_sha256'])['delivery']['reclaimed']==1

@pytest.mark.parametrize('field,value',[('manifest_sha256','b'*64),('grant_id','b'*32),('export_id','b'*32)])
def test_different_child_or_digest_cannot_enable_deletion(cohort,field,value):
 c,s=cohort;w,ctl,row=published(c,s);ack(ctl,s,row,**{field:value});w.tick()
 assert not w.ledger.state(s['cohort_id'])['cases'][0].get('delivery_ack')
 assert (Path(c['exports'])/'published'/row['export_id']).is_dir()

def test_extra_paths_and_wrong_peer_rejected(cohort):
 c,s=cohort;w,ctl,row=published(c,s)
 with pytest.raises(CohortDenied):ack(ctl,s,row,path='/etc')
 with pytest.raises(CohortDenied):ctl.submit(s['cohort_id'],'b'*64,'delivered',{'request_id':secrets.token_hex(16),**{k:row[k] for k in ['grant_id','export_id','manifest_sha256']}})

@pytest.mark.parametrize('attack',['source_symlink','published_symlink','hardlink'])
def test_reclamation_does_not_escape_managed_tree(cohort,tmp_path,attack):
 c,s=cohort;w,ctl,row=published(c,s);case=w.paths(s,row);victim=tmp_path/'KEEP';victim.write_bytes(b'KEEP')
 if attack=='source_symlink':(case/'source'/'evil').symlink_to(victim)
 elif attack=='hardlink':os.link(victim,case/'source'/'evil')
 else:
  pub=Path(c['exports'])/'published';(pub/row['export_id']).rename(pub/'original');(pub/row['export_id']).symlink_to(tmp_path)
 ack(ctl,s,row);w.tick();r=w.ledger.state(s['cohort_id'])['cases'][0]
 assert victim.read_bytes()==b'KEEP' and not r.get('cache_reclaimed') and r.get('cleanup_error')

def test_replayed_receipt_and_restart_do_not_redelete_or_reset(cohort):
 c,s=cohort;w,ctl,row=published(c,s);body=ack(ctl,s,row);w.tick();first=w.ledger.state(s['cohort_id'])
 ctl.submit(s['cohort_id'],s['certificate_sha256'],'delivered',body);w=CohortWorker(c,root_owned=False);w.tick()
 assert w.ledger.state(s['cohort_id'])==first

def test_enabled_policy_required_for_cleanup(cohort):
 c,s=cohort;w,ctl,row=published(c,s);ack(ctl,s,row);del c['rolling_cache'];w.tick()
 assert not w.ledger.state(s['cohort_id'])['cases'][0].get('cache_reclaimed')

def test_backpressure_blocks_new_case_and_resumes_after_confirmed_cleanup(cohort):
 c,s=cohort;s['cases'].append({'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_1'});rolling(c,s);cid,ctl=start(c,s);w=CohortWorker(c,root_owned=False)
 for _ in range(4):w.tick()
 rows=w.ledger.state(cid)['cases'];done=next(r for r in rows if r['state']=='PUBLISHED');waiting=next(r for r in rows if r['state']=='PENDING')
 assert waiting['reason']=='CACHE_BACKPRESSURE' and ctl.public(cid,s['certificate_sha256'])['state']=='WAITING_FOR_DELIVERY'
 ack(ctl,s,done)
 for _ in range(4):w.tick()
 assert all(r['state']=='PUBLISHED' for r in w.ledger.state(cid)['cases'])

def test_backpressured_older_cohort_does_not_starve_new_source(cohort):
 c,s=cohort;s['cases'].append({'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_1'})
 rolling(c,s);first,ctl=start(c,s);w=CohortWorker(c,root_owned=False)
 for _ in range(4):w.tick()
 before=w.ledger.state(first)
 assert [r['state'] for r in before['cases']].count('PUBLISHED')==1
 assert any(r.get('reason')=='CACHE_BACKPRESSURE' for r in before['cases'])
 other=copy.deepcopy(s);other['cohort_id']=secrets.token_hex(16);other['source_id']='dicom136';other['cases']=[{'case_id':secrets.token_hex(16),'accession':'SYNTHETIC_CASE_2'}]
 c['rolling_cache']['cohorts'].append(other['cohort_id']);second,other_ctl=start(c,other)
 for _ in range(6):w.tick()
 assert w.ledger.state(second)['cases'][0]['state']=='PUBLISHED'
 after=w.ledger.state(first)
 assert after['source_bytes']==before['source_bytes']
 assert any(r.get('reason')=='CACHE_BACKPRESSURE' for r in after['cases'])
 assert not any(r.get('delivery_ack') for r in after['cases'])

@pytest.mark.parametrize('patch',[{'max_bytes':0},{'max_bytes':129*1024**3},{'max_pending_cases':100},{'url':'http://elsewhere'}])
def test_invalid_cache_policy_denied(cohort,patch):
 c,s=cohort;rolling(c,s);c['rolling_cache'].update(patch);w=CohortWorker(c,root_owned=False)
 with pytest.raises(CohortDenied):policy(w,s)

def test_reclamation_resumes_after_crash_with_deleted_publication(cohort,monkeypatch):
 from src.research_export import cohort_delivery as d
 c,s=cohort;w,ctl,row=published(c,s);ack(ctl,s,row);original=d.purge;calls=[]
 def crash(fd,name,uid):
  original(fd,name,uid);calls.append(name)
  if len(calls)==1:raise OSError('simulated worker exit after first tree')
 monkeypatch.setattr(d,'purge',crash);w.tick();assert not w.ledger.state(s['cohort_id'])['cases'][0].get('cache_reclaimed')
 monkeypatch.setattr(d,'purge',original);w=CohortWorker(c,root_owned=False);w.tick();assert w.ledger.state(s['cohort_id'])['cases'][0]['cache_reclaimed']

def client_ready(tmp_path,cohort):
 import pwd
 from src.research_export.queue import DurableFetch
 c,s=cohort;cid=s['cohort_id'];gid='c'*32;eid='d'*32;aid='e'*32
 state=tmp_path/'client';state.mkdir();downloads=tmp_path/'downloads';downloads.mkdir();(downloads/eid).mkdir();file=downloads/eid/(aid+'.nii');file.write_bytes(b'SHA-verified-by-download');file.chmod(0o600)
 cfg=state/'config.json';cfg.write_text(json.dumps({'state':str(state),'downloads':str(downloads),'grants':{},'clients':[pwd.getpwuid(os.getuid()).pw_name],'cohorts':{cid:{'project_id':s['project_id']}}}))
 q=DurableFetch(cfg);batch=q.new_job(gid);batch.update(state='SUCCEEDED',total=1);child=q.new_job(gid,aid,batch['job_id']);child.update(state='SUCCEEDED',path=str(file),sha256=hashlib.sha256(file.read_bytes()).hexdigest(),total_bytes=file.stat().st_size,verified_file=q.durable_identity(file))
 with q.db() as db:q.save(db,batch);q.save(db,child)
 f=q.cohorts;row={'cohort_id':cid,'state':'ACCEPTED','follow':False,'batches':{gid:batch['job_id']},'source_status':{'cache':{'max_bytes':1000},'published':[{'grant_id':gid,'export_id':eid,'manifest_sha256':'f'*64}]}}
 rows={cid:row};path=state/'cohort-following.json';atomic(path,rows);return q,f,row,rows,path,file,child

def test_only_durable_successful_batch_sends_same_receipt_after_retry(cohort,tmp_path):
 q,f,row,rows,path,file,child=client_ready(tmp_path,cohort);calls=[]
 def network(*a,**kw):calls.append((a,kw));raise OSError('offline')
 f.request=network;f.acknowledge_deliveries(row['cohort_id'],row,path,rows);rec=next(iter(row['delivery_receipts'].values()));first=rec['request_id'];assert rec['error']=='SERVICE_UNAVAILABLE'
 # Simulate service restart and replay from the durable receipt record.
 rows=read_json(path);row=rows[row['cohort_id']];next(iter(row['delivery_receipts'].values()))['next_at']=0
 f.acknowledge_deliveries(row['cohort_id'],row,path,rows);assert calls[-1][0][2]==first
 assert calls[-1][1]['delivery']['manifest_sha256']=='f'*64

def test_final_complete_batch_sends_ack_even_if_older_state_said_accepted(cohort,tmp_path):
 q,f,row,rows,path,_,_=client_ready(tmp_path,cohort)
 cid=row['cohort_id'];gid=next(iter(row['batches']))
 row['source_state']='COMPLETE'
 status=row['source_status']
 status['delivery']={'acknowledged_grants':[]}
 atomic(path,rows)
 calls=[]
 def source(cid,action=None,rid=None,delivery=None):
  if action=='delivered':
   calls.append(rid)
   status['delivery']['acknowledged_grants'].append(gid)
  return status
 f.request=source
 assert f.call({'operation':'cohort_status','cohort_id':cid})['state']=='FETCHING'
 f.tick()
 assert calls and read_json(path)[cid]['state']=='FETCHING'
 f.tick()
 assert read_json(path)[cid]['state']=='ACCEPTED'
 assert read_json(path)[cid]['delivery_receipts'][gid]['state']=='CONFIRMED'
 assert len(calls)==1


def test_bad_file_cannot_prevent_receipt_for_a_different_complete_grant(cohort,tmp_path):
 q,f,row,rows,path,_,_=client_ready(tmp_path,cohort)
 good=row['source_status']['published'][0]
 bad={**good,'grant_id':'a'*32}
 row['source_status']['published'].insert(0,bad)
 row['batches'][bad['grant_id']]='b'*32
 original=f.verify_delivery
 def verify(entry,jid,c):
  if entry==bad:raise ValueError('manifest_identity')
  return original(entry,jid,c)
 sent=[]
 f.verify_delivery=verify
 f.request=lambda *a,**kwargs:sent.append(kwargs['delivery']['grant_id'])
 assert f.acknowledge_deliveries(row['cohort_id'],row,path,rows)=='MANIFEST_IDENTITY'
 assert sent==[good['grant_id']] and bad['grant_id'] not in row['delivery_receipts']


@pytest.mark.parametrize('attack',['failed_child','tampered_file','symlink','missing_fingerprint'])
def test_incomplete_or_changed_local_files_never_confirmed(cohort,tmp_path,attack):
 q,f,row,rows,path,file,child=client_ready(tmp_path,cohort);calls=[];f.request=lambda *a,**kw:calls.append((a,kw))
 if attack=='failed_child':
  child['state']='FAILED'
  with q.db() as db:q.save(db,child)
 elif attack=='tampered_file':file.write_bytes(b'SHA-verified-by-download')
 elif attack=='symlink':
  file.unlink();file.symlink_to(tmp_path/'other')
 else:
  child.pop('verified_file')
  with q.db() as db:q.save(db,child)
 try:f.acknowledge_deliveries(row['cohort_id'],row,path,rows)
 except (ValueError,OSError):pass
 assert calls==[]

def test_agent_cannot_submit_delivery_ack_through_cli_protocol(cohort,tmp_path):
 q,f,row,rows,path,file,child=client_ready(tmp_path,cohort)
 with pytest.raises(ValueError):f.call({'operation':'cohort_delivered','cohort_id':row['cohort_id']})

from test_research_export import certificates,source,gateway

def test_tls_delivery_endpoint_is_bound_to_certificate_and_exact_child(gateway,cohort,certificates):
 import ssl,urllib.request,urllib.parse,urllib.error
 get,_,_,_,g,store=gateway;c,s=cohort;s['certificate_sha256']=g['certificate_sha256'];c['exports']=str(store.published.parent)
 w,ctl,row=published(c,s);store.cohorts=ctl;store.cohort_grants=Path(c['grant_directory']);cid=s['cohort_id']
 with get('/v1/cohorts/'+cid) as r:origin='https://'+urllib.parse.urlsplit(r.geturl()).netloc
 ctx=ssl.create_default_context(cafile=certificates/'ca.crt');ctx.load_cert_chain(certificates/'client.crt',certificates/'client.key');opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=ctx))
 def post(body):return opener.open(urllib.request.Request(origin+'/v1/cohorts/'+cid+'/delivered',data=json.dumps(body).encode(),headers={'Content-Type':'application/json'}),timeout=5)
 body={'request_id':secrets.token_hex(16),**{k:row[k] for k in ['grant_id','export_id','manifest_sha256']}}
 with pytest.raises(urllib.error.HTTPError):post(dict(body,path='/etc/passwd'))
 with post(body) as r:assert r.status==202
 w.tick();assert w.ledger.state(cid)['cases'][0]['cache_reclaimed']
 with pytest.raises(Exception):store.grant(row['grant_id'],s['certificate_sha256'])

def test_existing_delivery_receipt_can_finish_cleanup_after_parent_expiry(cohort,monkeypatch):
 c,s=cohort;w,ctl,row=published(c,s);ack(ctl,s,row);w.ingest()
 monkeypatch.setattr('src.research_export.cohorts.time.time',lambda:s['expires_at']+1)
 w.tick();assert w.ledger.state(s['cohort_id'])['cases'][0]['cache_reclaimed']
 with pytest.raises(CohortDenied):ctl.submit(s['cohort_id'],s['certificate_sha256'],'lease',{'request_id':secrets.token_hex(16)})

def test_expansion_budget_reservation_is_idempotent_across_restart(cohort):
 c,s=cohort;l=CohortLedger(Path(c['state'])/'ledger.sqlite');l.register(s);l.reserve(s,'source',7,token='case:expanded');l=CohortLedger(l.path);l.reserve(s,'source',7,token='case:expanded')
 assert l.state(s['cohort_id'])['source_bytes']==7
 with pytest.raises(CohortDenied):l.reserve(s,'source',8,token='case:expanded')

def test_publisher_output_cannot_exceed_its_bound(tmp_path):
 from src.research_export.bounded_output import BoundedOutput,OutputLimit
 p=tmp_path/'bounded'
 with BoundedOutput(p,4) as out:
  out.write(b'1234')
  with pytest.raises(OutputLimit):out.write(b'5')
  with pytest.raises(OutputLimit):out.seek(100)
  with pytest.raises(OutputLimit):out.truncate(100)
 assert p.read_bytes()==b'1234'

def test_committed_source_zip_reused_only_with_prior_same_version(tmp_path):
 from src.research_export.cohort_source import LegacySource
 class Head:
  headers={'ETag':'"same"','Content-Length':'4'}
  def __enter__(self):return self
  def __exit__(self,*args):pass
 class Opener:
  def open(self,request,timeout):assert request.method=='HEAD';return Head()
 p=tmp_path/'source.zip';p.write_bytes(b'KEEP');src=LegacySource();src.opener=Opener();task='a'*32
 with pytest.raises(CohortDenied):src.download(task,p,10,lambda n:pytest.fail('must not charge reused bytes'))
 atomic(p.with_suffix('.version.json'),{'task_id':task,'etag':'"same"','bytes':4})
 assert src.download(task,p,10,lambda n:pytest.fail('must not charge reused bytes'))==4 and p.read_bytes()==b'KEEP'

def test_committed_private_zip_survives_source_url_eviction_but_not_wrong_task(tmp_path):
 from src.research_export.cohort_source import LegacySource
 class Offline:
  def open(self,*args,**kw):pytest.fail('committed snapshot must not need the evicted upstream URL')
 p=tmp_path/'source.zip';p.write_bytes(b'KEEP');task='a'*32;src=LegacySource();src.opener=Offline()
 atomic(p.with_suffix('.version.json'),{'task_id':task,'etag':'"original"','bytes':4})
 assert src.download(task,p,10,lambda n:pytest.fail('must not charge prior transferred bytes'))==4
 with pytest.raises(CohortDenied):src.download('b'*32,p,10,lambda n:None)

def test_worker_finishes_committed_private_copy_without_source_task_api(cohort):
 from test_research_cohorts import FakeLegacy
 class Restored(FakeLegacy):
  def status(self,task):pytest.fail('committed source must not depend on old task API')
  def download(self,task,path,limit,charge):
   if Path(path).exists():return Path(path).stat().st_size
   return super().download(task,path,limit,charge)
 c,s=cohort;s['backend']='legacy_http';s['cases'][0]['accession']='PRIVATE_CASE_NOT_LOGGED';cid,ctl=start(c,s);src=Restored();w=CohortWorker(c,src,root_owned=False);w.tick();row=w.ledger.state(cid)['cases'][0];assert row['state']=='ACQUIRING'
 archive=w.paths(s,row)/'source.zip';src.download(row['source_task_id'],archive,s['max_case_bytes'],lambda n:w.charge_source(s,n))
 w.tick();assert w.ledger.state(cid)['cases'][0]['state']=='VERIFYING' and len(src.submissions)==1
