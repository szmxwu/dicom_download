"""Security boundaries of the project-only publisher; no real PACS, SSH or business restart."""
import base64
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import time

import pytest

if os.name == 'nt':
    pytest.skip('The systemd publisher depends on POSIX fcntl, pwd and resource.', allow_module_level=True)

spec=importlib.util.spec_from_file_location('dicom_project_ops_server',Path(__file__).parents[1]/'deploy/project_ops/server.py')
s=importlib.util.module_from_spec(spec);spec.loader.exec_module(s)


def archive(entries):
    out=io.BytesIO()
    with tarfile.open(fileobj=out,mode='w:gz') as tar:
        for name,data,kind in entries:
            member=tarfile.TarInfo(name);member.size=len(data)
            if kind=='link':member.type=tarfile.SYMTYPE;member.linkname='/etc/shadow';member.size=0
            tar.addfile(member,io.BytesIO(data) if kind!='link' else None)
    return out.getvalue()


@pytest.fixture
def setup(tmp_path):
    web=tmp_path/'web';web.mkdir();(web/'.env').write_text('SYNTHETIC_SECRET=keep-private\n')
    private=tmp_path/'publisher.pem';public=tmp_path/'publisher.pub'
    subprocess.run(['openssl','genpkey','-algorithm','ED25519','-out',str(private)],check=True,capture_output=True)
    subprocess.run(['openssl','pkey','-in',str(private),'-pubout','-out',str(public)],check=True,capture_output=True)
    cfg={'state':str(tmp_path/'state'),'server_id':'synthetic-h193','web_root':str(web),
         'research_root':str(tmp_path/'root-library'),'publisher_public_key':str(public),
         'web_owner':[os.getuid(),os.getgid()],'web_argv':[],'web_guard':{}}
    ctl=s.Controller(cfg,parser=s.inspect_archive);return ctl,web,private


def stage(ctl,entries,component='web'):
    raw=archive(entries);sha=hashlib.sha256(raw).hexdigest()
    for offset in range(0,len(raw),s.MAX_CHUNK):
        ctl.handle({'action':'upload','release':sha,'offset':offset,'data':base64.b64encode(raw[offset:offset+s.MAX_CHUNK]).decode()})
    descriptor=ctl.handle({'action':'seal','release':sha,'component':component})['descriptor'];return sha,descriptor


def grant(private,descriptor,tmp_path):
    now=int(time.time());payload={k:descriptor[k] for k in ['server_id','project','component','archive_sha256','baseline_sha256','manifest_sha256']}
    payload.update(schema=1,issued_at=now,expires_at=now+3600,reason='Synthetic regression test')
    data=tmp_path/'grant-payload';data.write_bytes(s.canonical(payload))
    result=subprocess.run(['openssl','pkeyutl','-sign','-rawin','-inkey',str(private),'-in',str(data)],capture_output=True,check=True)
    return {'payload':payload,'signature':base64.b64encode(result.stdout).decode()}


@pytest.mark.parametrize('path',['../escape.py','/etc/shadow','src/../../etc/shadow','src\\escape.py','src//alias.py','src/./alias.py','.env','src/.env','docs/key.pem','deploy/project_ops/server.py','logs/current.log'])
def test_archive_path_and_secret_boundaries(path):
    with pytest.raises(s.Denied):s.inspect_archive(archive([(path,b'x','file')]),'web')


def test_links_duplicates_and_syntax_are_rejected():
    for entries in [[('docs/link',b'','link')],[('docs/a.md',b'a','file'),('docs/a.md',b'b','file')],[('src/a.py',b'def broken(:','file')]]:
        with pytest.raises((s.Denied,SyntaxError)):s.inspect_archive(archive(entries),'web')


def test_component_cannot_replace_controller_or_other_services():
    for path in ['src/core/convert.py','launch_cohort_worker.py','src/research_export/../../launch.py']:
        with pytest.raises(s.Denied):s.valid_path(path,'research')
    assert s.valid_path('src/research_export/cohorts.py','research')


def test_unknown_actions_and_path_arguments_are_denied(setup):
    ctl,_,_=setup
    for request in [{'action':'exec','command':'id'},{'action':'status','path':'/etc/shadow'},{'action':'restart','unit':'sshd'}]:
        with pytest.raises(s.Denied,match='ACTION_OR_FIELDS_DENIED'):ctl.handle(request)


def test_unsigned_deployment_leaves_credentials_and_host_unchanged(setup):
    ctl,web,_=setup;sha,_=stage(ctl,[('docs/probe.md',b'probe','file')])
    with pytest.raises(s.Denied):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':{}})
    assert not (web/'docs/probe.md').exists();assert (web/'.env').read_text()=='SYNTHETIC_SECRET=keep-private\n'


def test_signed_docs_deploy_is_idempotent_and_rollback_scoped(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path)
    r=ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g});assert r['state']=='APPLIED' and not r['business_restarted']
    assert (web/'docs/probe.md').read_bytes()==b'probe'
    assert ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})['state']=='ALREADY_APPLIED'
    assert ctl.handle({'action':'rollback','release':sha})['state']=='ROLLED_BACK';assert not (web/'docs/probe.md').exists()
    assert (web/'.env').read_text()=='SYNTHETIC_SECRET=keep-private\n'


def test_tampered_grant_and_changed_baseline_fail_closed(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path);g['payload']['reason']='tampered'
    with pytest.raises(s.Denied,match='BAD_SIGNATURE'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    g=grant(key,desc,tmp_path);(web/'docs').mkdir();(web/'docs/probe.md').write_text('External trusted update')
    with pytest.raises(s.Denied,match='BASELINE_OR_MANIFEST_CHANGED'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    assert (web/'docs/probe.md').read_text()=='External trusted update'


def test_payload_change_after_approval_cannot_execute(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path);_,blob,_=ctl.paths(sha);blob.write_bytes(b'changed')
    with pytest.raises(s.Denied,match='PAYLOAD_CHANGED'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    assert not (web/'docs').exists()


def test_symlink_target_cannot_read_or_overwrite_outside_project(setup,tmp_path):
    ctl,web,_=setup;outside=tmp_path/'outside';outside.mkdir();(outside/'probe.md').write_text('private');(web/'docs').symlink_to(outside)
    raw=archive([('docs/probe.md',b'new','file')]);sha=s.digest(raw);ctl.handle({'action':'upload','release':sha,'offset':0,'data':base64.b64encode(raw).decode()})
    with pytest.raises(OSError):ctl.handle({'action':'seal','release':sha,'component':'web'})
    assert (outside/'probe.md').read_text()=='private'


def test_busy_release_keeps_service_and_files_unchanged(setup,tmp_path,monkeypatch):
    ctl,web,key=setup;sha,desc=stage(ctl,[('src/probe.py',b'pass\n','file')]);g=grant(key,desc,tmp_path)
    monkeypatch.setattr(ctl,'queue',lambda:{'running':1,'pending':0});monkeypatch.setattr(ctl,'stop',lambda _:pytest.fail('Must not stop busy service'))
    with pytest.raises(s.Denied,match='SERVICE_BUSY'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    assert not (web/'src').exists()


def test_start_failure_restores_original_code_without_admin_shell(setup,tmp_path,monkeypatch):
    ctl,web,key=setup;(web/'src').mkdir();(web/'src/probe.py').write_text('old = 1\n');sha,desc=stage(ctl,[('src/probe.py',b'new = 1\n','file')]);g=grant(key,desc,tmp_path)
    monkeypatch.setattr(ctl,'check_idle',lambda _:{'running':0,'pending':0});monkeypatch.setattr(ctl,'stop',lambda _:None);calls=[]
    def start(_):
        calls.append(1)
        if len(calls)==1:raise s.Denied('WEB_START_HEALTH_FAILED')
    monkeypatch.setattr(ctl,'start',start)
    with pytest.raises(s.Denied,match='WEB_START_HEALTH_FAILED'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    assert len(calls)==2 and (web/'src/probe.py').read_text()=='old = 1\n'
    assert json.loads(ctl.paths(sha)[2].read_text())['state']=='ROLLED_BACK'


def test_chunk_size_offset_and_storage_are_bounded(setup,monkeypatch):
    ctl,_,_=setup;sha='a'*64
    with pytest.raises(s.Denied,match='BAD_OFFSET'):ctl.handle({'action':'upload','release':sha,'offset':-1,'data':'YQ=='})
    with pytest.raises(s.Denied,match='CHUNK_BUDGET'):ctl.handle({'action':'upload','release':sha,'offset':0,'data':base64.b64encode(b'x'*(s.MAX_CHUNK+1)).decode()})
    ctl.handle({'action':'upload','release':sha,'offset':0,'data':'YQ=='})
    assert ctl.handle({'action':'upload-info','release':sha})['offset']==1
    with pytest.raises(s.Denied,match='OFFSET_CONFLICT'):ctl.handle({'action':'upload','release':sha,'offset':0,'data':'YQ=='})


def test_regular_file_alias_and_member_budget(tmp_path,monkeypatch):
    monkeypatch.setattr(s,'MAX_MEMBER',2)
    with pytest.raises(s.Denied,match='MEMBER_TOO_LARGE'):s.inspect_archive(archive([('docs/a.md',b'abc','file')]),'web')


def test_client_packages_neither_production_env_nor_clinical_runtime(tmp_path):
    spec=importlib.util.spec_from_file_location('dicom_project_ops_client',Path(__file__).parents[1]/'deploy/project_ops/client.py');c=importlib.util.module_from_spec(spec);spec.loader.exec_module(c)
    (tmp_path/'.env').write_text('private');(tmp_path/'download').mkdir();(tmp_path/'download/patient.dcm').write_text('private');(tmp_path/'src').mkdir();(tmp_path/'src/example.py').write_text('pass\n')
    raw=c.package(tmp_path,'web');rows=s.inspect_archive(raw,'web');assert [r['path'] for r in rows]==['src/example.py']


def test_recover_interrupted_docs_release_needs_no_new_grant(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path)
    ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g});_,_,record=ctl.paths(sha);v=json.loads(record.read_text());v['state']='DEPLOYING';s.atomic_json(record,v)
    assert ctl.handle({'action':'recover','release':sha})['state']=='RECOVERED_ORIGINAL_VERSION'
    assert not (web/'docs/probe.md').exists()


def test_async_unknown_releases_cannot_create_unbounded_jobs(setup):
    ctl,_,_=setup
    with pytest.raises(s.Denied,match='RELEASE_NOT_STAGED'):s.submit_job(ctl,{'action':'rollback','release':'a'*64})
    assert not (ctl.state/'jobs').exists()


def test_unpublished_stage_can_be_removed_but_release_history_is_protected(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path)
    ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    with pytest.raises(s.Denied,match='RELEASE_HISTORY_PROTECTED'):ctl.handle({'action':'discard','release':sha})
    other,_=stage(ctl,[('docs/new.md',b'new','file')]);assert ctl.handle({'action':'discard','release':other})['state']=='UNPUBLISHED_STAGE_DISCARDED'


def test_staging_same_source_is_deterministic(tmp_path):
    spec=importlib.util.spec_from_file_location('c_deterministic',Path(__file__).parents[1]/'deploy/project_ops/client.py');c=importlib.util.module_from_spec(spec);spec.loader.exec_module(c)
    (tmp_path/'src').mkdir();(tmp_path/'src/example.py').write_text('pass\n');first=c.package(tmp_path,'web');time.sleep(1.05);assert first==c.package(tmp_path,'web')


def test_update_and_rollback_keep_original_private_permissions(setup,tmp_path):
    ctl,web,key=setup;(web/'docs').mkdir();p=web/'docs/private.md';p.write_text('original private note');p.chmod(0o600)
    sha,desc=stage(ctl,[('docs/private.md',b'reviewed replacement','file')]);g=grant(key,desc,tmp_path)
    ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g});assert p.stat().st_mode&0o777==0o600
    ctl.handle({'action':'rollback','release':sha});assert p.read_text()=='original private note' and p.stat().st_mode&0o777==0o600


def test_research_status_exports_enums_counts_not_arbitrary_database_text(setup,tmp_path):
    import sqlite3
    ctl,_,_=setup;db=tmp_path/'cohorts.sqlite';ctl.config['cohort_db']=str(db)
    with sqlite3.connect(db) as connection:
        connection.execute('CREATE TABLE cases(state TEXT)');connection.executemany('INSERT INTO cases VALUES(?)',[('PENDING',),('ACQUIRING',),('sensitive-unexpected-text',)])
    assert ctl.research_counts()=={'PENDING':1,'ACQUIRING':1,'OTHER':1}


def test_replay_does_not_falsely_report_current_state_after_external_edit(setup,tmp_path):
    ctl,web,key=setup;sha,desc=stage(ctl,[('docs/probe.md',b'probe','file')]);g=grant(key,desc,tmp_path)
    ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g});(web/'docs/probe.md').write_text('external trusted change')
    with pytest.raises(s.Denied,match='DEPLOYED_VERSION_DRIFT'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':g})
    assert (web/'docs/probe.md').read_text()=='external trusted change'


def test_ordinary_web_release_does_not_require_privileged_signature(setup,monkeypatch):
    ctl,web,_=setup;ctl.config['web_release_policy']='ISOLATED_SERVICE';monkeypatch.setattr(ctl,'assert_web_boundary',lambda:None)
    sha,_=stage(ctl,[('docs/ordinary.md',b'ordinary application version','file')])
    result=ctl.handle({'action':'deploy','release':sha,'component':'web','grant':None})
    assert result['state']=='APPLIED' and (web/'docs/ordinary.md').read_bytes()==b'ordinary application version'
    ctl.now=lambda:time.time()+8*86400
    assert ctl.handle({'action':'rollback','release':sha})['state']=='ROLLED_BACK'


def test_ordinary_policy_does_not_authorize_research_code(setup,monkeypatch):
    ctl,_,_=setup;ctl.config['web_release_policy']='ISOLATED_SERVICE';monkeypatch.setattr(ctl,'assert_web_boundary',lambda:None)
    sha,_=stage(ctl,[('src/research_export/example.py',b'VALUE = 1\n','file')],'research')
    with pytest.raises(s.Denied,match='BAD_GRANT'):ctl.handle({'action':'deploy','release':sha,'component':'research','grant':None})


def test_sandbox_drift_blocks_unapproved_web_source(setup,monkeypatch):
    ctl,web,_=setup;ctl.config['web_release_policy']='ISOLATED_SERVICE'
    def reject():raise s.Denied('WEB_SANDBOX_DRIFT')
    monkeypatch.setattr(ctl,'assert_web_boundary',reject);sha,_=stage(ctl,[('docs/drift.md',b'candidate','file')])
    with pytest.raises(s.Denied,match='WEB_SANDBOX_DRIFT'):ctl.handle({'action':'deploy','release':sha,'component':'web','grant':None})
    assert not (web/'docs/drift.md').exists()


@pytest.mark.parametrize('seconds',[-1,901,True,'600'])
def test_maintenance_duration_cannot_be_unbounded(setup,seconds):
    ctl,_,_=setup
    with pytest.raises(s.Denied,match='BAD_MAINTENANCE_DURATION'):ctl.maintenance(seconds)


def test_unconsumed_completed_source_prevents_restart_even_with_empty_queue(setup,tmp_path,monkeypatch):
    import sqlite3
    ctl,_,_=setup;state=tmp_path/'cohorts';state.mkdir();(state/'specs').mkdir();db=state/'cohorts.sqlite';ctl.config['cohort_db']=str(db)
    with sqlite3.connect(db) as connection:
        connection.execute('CREATE TABLE cases(cohort TEXT,state TEXT,body TEXT)')
        for cid,source in [('a'*32,'dicom193'),('b'*32,'dicom136')]:
            (state/'specs'/(cid+'.json')).write_text(json.dumps({'source_id':source}))
            row={'state':'ACQUIRING','source_task_id':'c'*32};connection.execute('INSERT INTO cases VALUES(?,?,?)',(cid,row['state'],json.dumps(row)))
    monkeypatch.setattr(ctl,'queue',lambda:{'running':0,'pending':0})
    assert ctl.pending_web_imports()==1
    with pytest.raises(s.Denied,match='SOURCE_RESULTS_NOT_IMPORTED'):ctl.check_idle('web')
    with sqlite3.connect(db) as connection:connection.execute("UPDATE cases SET state='VERIFYING' WHERE cohort=?",('a'*32,))
    assert ctl.check_idle('web')=={'running':0,'pending':0}


def test_health_url_cannot_redirect_a_root_request():
    import urllib.error,urllib.request,threading
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    hits=[]
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(self.path);self.send_response(302);self.send_header('Location','/target');self.end_headers()
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever);thread.start()
    try:
        opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),s.NoRedirect())
        with pytest.raises(urllib.error.HTTPError):opener.open(f'http://127.0.0.1:{server.server_port}/queue',timeout=2)
        assert hits==['/queue']
    finally:server.shutdown();thread.join(2);server.server_close()


def test_known_failed_read_retry_preserves_history_and_does_not_reset_accounting():
    row={'case_id':'a'*32,'state':'HOLD','reason':'SOURCE_TASK_FAILED','source_task_id':'b'*32,'source_terminal_failed_no_payload':True,'attempts':2,'source_input_version':{'etag':'old'}}
    marker={'case_id':'a'*32,'source_task_id':'b'*32,'source_status':'failed','local_payload_absent':True}
    result=s.retry_known_failed_case(row,marker,True,123)
    assert result['state']=='PENDING' and result['channel_retries']==1 and result['attempts']==2
    assert result['source_attempt_history'][-1]['task_id']=='b'*32
    assert 'source_task_id' not in result and 'source_input_version' not in result
    assert row['state']=='HOLD'


@pytest.mark.parametrize('patch,marker_patch,no_payload',[
    ({},{},False),({'quarantined_by_operator':True},{},True),({'reason':'REVIEW_REQUIRED'},{},True),
    ({'reason':'RECONCILE_REQUIRED'},{},True),({'channel_retries':3},{},True),({'export_id':'c'*32},{},True),
    ({},{'source_status':'cancelled'},True),({},{'source_task_id':'d'*32},True),({'source_terminal_failed_no_payload':False},{},True)])
def test_recovery_does_not_bypass_review_unknown_outcomes_or_retry_limits(patch,marker_patch,no_payload):
    row={'case_id':'a'*32,'state':'HOLD','reason':'SOURCE_TASK_FAILED','source_task_id':'b'*32,'source_terminal_failed_no_payload':True,**patch}
    marker={'case_id':'a'*32,'source_task_id':'b'*32,'source_status':'failed','local_payload_absent':True,**marker_patch}
    with pytest.raises(s.Denied):s.retry_known_failed_case(row,marker,no_payload,123)


def test_recovery_endpoint_does_not_accept_arbitrary_service_or_command(setup):
    ctl,_,_=setup
    with pytest.raises(s.Denied,match='ACTION_OR_FIELDS_DENIED'):ctl.handle({'action':'repair_download','cohort_id':'a'*32,'unit':'ssh.service'})
    with pytest.raises(s.Denied,match='BAD_COHORT_ID'):ctl.handle({'action':'repair_download','cohort_id':'../../etc/shadow'})


@pytest.fixture
def ledgers(setup, tmp_path, monkeypatch):
    import sqlite3
    ctl, web, _ = setup
    ctl.config.update(web_account='dicom-app')
    monkeypatch.setattr(ctl, 'managed_web', lambda **kw: (101, 1_000))
    monkeypatch.setattr(ctl, 'queue', lambda: {'running': 0, 'pending': 0})
    ctl.now = lambda: 2_000
    for key in ('cohort_db', 'web_direct_cohort_db'):
        root = tmp_path / key
        (root/'specs').mkdir(parents=True)
        path = root/'cohorts.sqlite'
        ctl.config[key] = str(path)
        with sqlite3.connect(path) as db:
            db.execute('CREATE TABLE cases(cohort TEXT, state TEXT, body TEXT)')
            db.execute('CREATE TABLE cohorts(id TEXT, cancelled INTEGER)')

    def insert(i, direct=False, expires=3_000, cancelled=0, source='dicom193', **change):
        path = ctl.web_ledgers()[int(direct)]
        cid = f'{i:032x}'
        spec = {'source_id':source, 'expires_at':expires}
        row = {'source_task_id':f'{i:032x}', 'state':'ACQUIRING', **change}
        (path.parent/'specs'/(cid+'.json')).write_text(json.dumps(spec))
        with sqlite3.connect(path) as db:
            db.execute('INSERT INTO cohorts VALUES(?,?)', (cid, cancelled))
            db.execute('INSERT INTO cases VALUES(?,?,?)', (cid,row['state'],json.dumps(row)))
    return ctl, insert


def test_maintenance_pauses_both_sources_and_resumes_without_touching_ledgers(ledgers):
    ctl, insert = ledgers
    insert(1)
    paths = ctl.web_ledgers()
    before = [path.read_bytes() for path in paths]
    for seconds, expected in ((900,2900), (0,0)):
        result = ctl.maintenance(seconds)
        assert result['expires_at'] == expected and result['ledgers'] == 2
        for p in paths:
            marker = json.loads((p.parent/'project-web-maintenance.json').read_text())
            assert marker == {'schema':1, 'expires_at':expected}
    assert [p.read_bytes() for p in paths] == before


def test_sources_bound_by_physical_host_and_old_404_proof(ledgers, monkeypatch):
    ctl, insert = ledgers
    insert(1, acquisition_source_id='dicoma800')
    insert(2, source='dicom136', acquisition_source_id='dicom193', expires=50)
    insert(3, direct=True, cancelled=1)
    insert(4, direct=True, state='HOLD', resume_state='ACQUIRING', expires=200)
    insert(5, direct=True, state='HOLD', resume_state='SUBMITTING', source_task_id=None, expires=100)
    insert(6, direct=True, state='HOLD', resume_state='ACQUIRING', source_terminal_failed_no_payload=True)
    insert(7, state='HOLD', resume_state='VERIFYING')
    calls = []
    monkeypatch.setattr(ctl, 'task_absent', lambda task, deadline: calls.append(task) is None)
    result = ctl.handle({'action':'status'})
    assert result['web_import_summary'] == dict(ledgers=2, pending=0, other_source=1,
        confirmed_absent=3, expired_before_start=1, terminal_no_payload=1)
    assert calls == [f'{i:032x}' for i in (2,3,4)]
    assert ctl.check_idle('web')['running'] == 0
    insert(8, direct=True)
    with pytest.raises(s.Denied, match='SOURCE_RESULTS_NOT_IMPORTED'):
        ctl.check_idle('web')


@pytest.mark.parametrize('change', [
    {'expires':50}, {'cancelled':1}, {'state':'SUBMITTING','source_task_id':None},
    {'state':'HOLD','resume_state':'SUBMITTING','source_task_id':None,'expires':1500},
    {'state':'HOLD','resume_state':'ACQUIRING','source_task_id':None,'expires':50},
    {'state':'HOLD','resume_state':'ACQUIRING','quarantined_by_operator':True},
])
def test_live_or_ambiguous_tasks_block_even_when_queue_is_clear(ledgers, monkeypatch, change):
    ctl, insert = ledgers
    insert(1, direct=True, **change)
    monkeypatch.setattr(ctl, 'task_absent', lambda *_: False)
    with pytest.raises(s.Denied, match='SOURCE_RESULTS_NOT_IMPORTED'):
        ctl.check_idle('web')


@pytest.mark.parametrize('code,body,expected', [
    (404,b'{"error":"Task not found"}',True), (200,b'private body',False),
    (404,b'{"error":"unrelated"}',None), (404,b'bad json',None),
    (500,b'{}',None),(302,b'{}',None),(0,b'',None)])
def test_probe_requires_exact_loopback_404_without_redirects(setup,monkeypatch,code,body,expected):
    ctl,_,_=setup
    tid='acef2400-0000-0000-0000-000000000002'
    class Opener:
        def open(self, url, timeout):
            assert url == 'http://127.0.0.1:5005/api/task/'+tid+'/status'
            assert 0 < timeout <= 2
            if code==0:
                raise TimeoutError
            if code!=200:
                raise s.urllib.error.HTTPError(url,code,'error',{},io.BytesIO(body))
            response=io.BytesIO(body)
            response.status=code
            return response
    def build(proxy, redirect):
        assert proxy.proxies=={} and isinstance(redirect,s.NoRedirect)
        return Opener()
    monkeypatch.setattr(s.urllib.request,'build_opener',build)
    if expected is None:
        with pytest.raises(s.Denied,match='WEB_TASK_STATUS_UNKNOWN'):
            ctl.task_absent(tid,time.monotonic()+10)
    else:
        assert ctl.task_absent(tid,time.monotonic()+10) is expected
    with pytest.raises(s.Denied,match='WEB_TASK_ID_INVALID'):
        ctl.task_absent('bad/../../status',time.monotonic()+1)
    with pytest.raises(s.Denied,match='WEB_TASK_STATUS_UNKNOWN'):
        ctl.task_absent(tid,time.monotonic()-1)


def test_invalid_or_absent_direct_ledger_never_reports_zero(ledgers):
    ctl, insert = ledgers
    insert(1,direct=True,acquisition_source_id='unknown')
    with pytest.raises(s.Denied,match='UNKNOWN_ACQUISITION_SOURCE'):
        ctl.check_idle('web')
    ctl.web_ledgers()[1].unlink()
    assert ctl.handle({'action':'status'})['web_pending_imports'] is None
    with pytest.raises(s.Denied,match='WEB_LEDGER_UNKNOWN'):
        ctl.check_idle('web')
    with pytest.raises(s.Denied,match='WEB_LEDGER_MISSING'):
        ctl.maintenance(900)
    assert not ctl.web_ledgers()[1].exists()


def test_guarded_restart_rechecks_queue_and_process_after_probes(ledgers,monkeypatch):
    ctl,_=ledgers
    for prop,code in [('queue','SERVICE_BUSY'), ('managed_web','PROCESS_IDENTITY_UNCERTAIN')]:
        with monkeypatch.context() as patch:
            responses = iter([{'running':0,'pending':0},{'running':1,'pending':0}]
                             if prop=='queue' else [(101,1000),(102,1001)])
            patch.setattr(ctl,prop,lambda:next(responses))
            with pytest.raises(s.Denied,match=code):
                ctl.check_idle('web')


def test_managed_web_rejects_uid_drift_even_when_no_pid_matches(setup,monkeypatch):
    from types import SimpleNamespace
    ctl,_,_=setup
    ctl.config.update(web_account='app',web_owner=[995,995])
    monkeypatch.setattr(s.pwd,'getpwnam',lambda name:SimpleNamespace(pw_uid=997,pw_gid=973))
    with pytest.raises(s.Denied,match='WEB_ACCOUNT_CHANGED'):
        ctl.web_pids()


def test_guard_updates_static_and_prevents_start_on_drift(setup,monkeypatch):
    ctl, web, _ = setup
    (web/'static').mkdir()
    path = web/'static/app.js'
    path.write_bytes(b'updated')
    ctl.update_guard({'static/app.js':s.digest(b'updated')})
    ctl.check_web_guard()
    path.write_bytes(b'unreviewed')
    monkeypatch.setattr(ctl,'stop',lambda _:pytest.fail('no restart on drift'))
    with pytest.raises(s.Denied,match='UNREVIEWED_RUNTIME_CHANGE'):
        ctl.restart_web()


@pytest.mark.parametrize('change,reason', [
    ({}, None),
    ({'ActiveState': 'activating'}, 'PROCESS_IDENTITY_UNCERTAIN'),
    ({'MainPID': '502'}, 'PROCESS_IDENTITY_UNCERTAIN'),
    ({'Group': 'other'}, 'WEB_UNIT_CHANGED'),
    ({'WorkingDirectory': '/tmp'}, 'WEB_UNIT_CHANGED'),
    ({'NeedDaemonReload': 'yes'}, 'WEB_UNIT_CHANGED'),
    ({'FragmentPath': '/tmp/other.service'}, 'WEB_UNIT_CHANGED'),
    ({'ExecMainStartTimestampMonotonic': '0'}, 'WEB_START_UNKNOWN'),
    ({'ExecMainStartTimestampMonotonic': '11000000'}, 'WEB_START_UNKNOWN'),
])
def test_managed_service_checks_running_unit_and_monotonic_start(setup, monkeypatch, change, reason):
    from types import SimpleNamespace
    ctl, web, _ = setup
    unit = Path('/etc/systemd/system/dicom193-managed.service')
    ctl.config.update(web_account='app', web_owner=[997, 973], web_unit_sha256=s.digest(b'trusted'))
    props = dict(User='app', Group='app', WorkingDirectory=str(web), FragmentPath=str(unit),
                 NeedDaemonReload='no', MainPID='501', ActiveState='active',
                 ExecMainStartTimestampMonotonic='3000000')
    props.update(change)
    def show(command, **kw):
        assert command[:4] == ['/usr/bin/systemctl', 'show', unit.name, '-p']
        assert set(command[4].split(',')) == set(props)
        return SimpleNamespace(stdout=''.join(f'{k}={v}\n' for k,v in props.items()))

    original_stat = Path.stat
    original_read = Path.read_bytes
    def stat(path, *args, **kwargs):
        if path == Path('/proc/501'):
            return SimpleNamespace(st_uid=997, st_gid=973)
        return original_stat(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'stat', stat)
    monkeypatch.setattr(Path, 'read_bytes', lambda path:b'trusted' if path == unit else original_read(path))
    monkeypatch.setattr(s.pwd, 'getpwnam', lambda _:SimpleNamespace(pw_name='app',pw_uid=997,pw_gid=973))
    monkeypatch.setattr(s.subprocess, 'run', show)
    monkeypatch.setattr(s.time, 'monotonic', lambda:10.)
    monkeypatch.setattr(ctl, 'matching_web_pids', lambda:[501])
    ctl.now = lambda:1_000
    if reason:
        with pytest.raises(s.Denied, match=reason):
            ctl.managed_web(allow_down=True)
    else:
        assert ctl.managed_web() == (501,993)
        for pids in ([],[501,502]):
            monkeypatch.setattr(ctl, 'matching_web_pids', lambda:pids)
            with pytest.raises(s.Denied,match='PROCESS_IDENTITY_UNCERTAIN'):
                ctl.managed_web(allow_down=True)
        props.update(MainPID='0',ActiveState='inactive')
        monkeypatch.setattr(ctl, 'matching_web_pids', list)
        assert ctl.managed_web(allow_down=True) == (0,None)
        with pytest.raises(s.Denied,match='PROCESS_IDENTITY_UNCERTAIN'):
            ctl.managed_web()


@pytest.mark.parametrize('change,reason', [
    ({'running':True}, 'QUEUE_UNKNOWN'), ({'pending':-1}, 'QUEUE_UNKNOWN'),
    ({'active_tasks':None}, 'QUEUE_UNKNOWN'), ({'pending_tasks':{}}, 'QUEUE_UNKNOWN'),
    ({'active_tasks':[{'status':'running'}]}, 'SERVICE_BUSY'),
    ({'pending_tasks':[{'status':'pending'}]}, 'SERVICE_BUSY'),
    ({'pending':2}, 'SERVICE_BUSY'),
])
def test_empty_counters_cannot_hide_tasks(setup, monkeypatch, change, reason):
    ctl,_,_=setup
    ctl.config.update(web_account='app')
    data=dict(running=0,pending=0,max_concurrent=3,active_tasks=[],pending_tasks=[])
    data.update(change)
    class Opener:
        def open(self, req, timeout):
            assert req.full_url=='http://127.0.0.1:5005/api/queue/status'
            return io.BytesIO(json.dumps(data).encode())
    monkeypatch.setattr(s.urllib.request,'build_opener',lambda *_: Opener())
    with pytest.raises(s.Denied,match=reason):
        ctl.check_idle('web')


def test_two_names_of_same_ledger_are_rejected(ledgers):
    ctl,_=ledgers
    first,second=ctl.web_ledgers()
    link=second.parent/'alias'
    link.symlink_to(first)
    ctl.config['web_direct_cohort_db']=str(link)
    with pytest.raises(s.Denied,match='DUPLICATE_WEB_LEDGER'):
        ctl.maintenance(60)
    assert not (first.parent/'project-web-maintenance.json').exists()


@pytest.mark.parametrize('state,cancelled,lease,absent,decision', [
    ('ROUTED_DIRECT', 0, 0, False, 'idle'),
    ('ACQUIRING', 1, 0, True, 'idle'),
    ('ACQUIRING', 0, 0, True, 'SOURCE_RESULTS_NOT_IMPORTED'),
    ('ACQUIRING', 1, 0, False, 'SOURCE_RESULTS_NOT_IMPORTED'),
    ('ACQUIRING', 1, 3000, True, 'RESEARCH_SERVICE_BUSY'),
    ('PUBLISHED', 0, 3000, True, 'RESEARCH_SERVICE_BUSY'),
    ('PUBLISHING', 1, 0, True, 'RESEARCH_SERVICE_BUSY'),
    ('VERIFYING', 1, 0, True, 'RESEARCH_SERVICE_BUSY'),
    ('RECEIVING', 1, 0, True, 'RESEARCH_SERVICE_BUSY'),
    ('SUBMITTING', 1, 0, True, 'RESEARCH_SERVICE_BUSY'),
    ('UNKNOWN', 1, 0, True, 'RESEARCH_SERVICE_BUSY'),
])
def test_research_restart_distinguishes_archived_state_from_current_work(
        ledgers, monkeypatch, state, cancelled, lease, absent, decision):
    import sqlite3
    ctl, insert = ledgers
    insert(1, cancelled=cancelled, state=state)
    monkeypatch.setattr(ctl, 'task_absent', lambda *a: absent)
    path = ctl.web_ledgers()[0]
    with sqlite3.connect(path) as db:
        db.execute('ALTER TABLE cohorts ADD COLUMN lease INTEGER DEFAULT 0')
        db.execute('UPDATE cohorts SET lease=?', (lease,))
    before = path.read_bytes()
    if decision == 'idle':
        assert ctl.check_idle('research')['running'] == 0
    else:
        with pytest.raises(s.Denied, match=decision):
            ctl.check_idle('research')
    assert before == path.read_bytes()


def test_research_restart_requires_known_schema_and_both_web_ledgers(ledgers, monkeypatch):
    import sqlite3
    ctl, insert = ledgers
    insert(1, state='ROUTED_DIRECT')
    with pytest.raises(s.Denied, match='RESEARCH_LEDGER_UNKNOWN'):
        ctl.check_idle('research')
    with sqlite3.connect(ctl.web_ledgers()[0]) as db:
        db.execute('ALTER TABLE cohorts ADD COLUMN lease INTEGER DEFAULT 0')
    insert(2, direct=True)
    with pytest.raises(s.Denied, match='SOURCE_RESULTS_NOT_IMPORTED'):
        ctl.check_idle('research')
