"""Finite, explicitly authorized multi-source dispatch. Only the existing issuer signs.
The shared queue is a set difference over an append-only sequence of assignments.
No patient identity or command comes back in a status event.
"""
import base64
from collections import Counter
import http.client
import fcntl
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from contextlib import contextmanager

from dicom_adapter import (ID, PROJECTS, SOURCES, TARGET_HISTORY_LIMIT,
                           atomic, canonical, require, strict_document)
from direct_enrollment import exchange, SourceAdmissionDeclined
from signed_delivery import read_regular, installed_cohort_ids

MODE = 'pool-v1'
MIB = 1024**2
LIVE = {'STARTED', 'PROGRESS', 'REFILL', 'BACKPRESSURE'}
FROZEN = {'CANCELLED', 'EXPIRED', 'REVOKED'}
END = {'COMPLETE', 'COMPLETE_WITH_FAILURES'} | FROZEN
EVENT = re.compile(r'^[a-f0-9]{32}__pool-report-([a-f0-9]{32})-([a-f0-9]{16})\.json$')
MUTABLE = {'not_before','expires_at','max_case_bytes','max_source_bytes','max_download_bytes',
           'max_published_bytes','min_free_bytes','profile'}


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def digest(obj):
    return sha(canonical(obj))


def verified(public, envelope):
    plain = dict(envelope)
    public.verify(base64.b64decode(plain.pop('signature'), validate=True), canonical(plain))
    return plain


def bounded_config(config, payload, decoded):
    """A named opt-in. Single-site, fixed-plan, retained archive and old requests stay fixed."""
    require(payload['dispatch'] == MODE and payload['project_id'] in PROJECTS
            and config.get('case_count_budgeting') is True, 'POOL_NOT_COMMISSIONED')
    require(2 <= len(decoded) <= 3 and digest({k:v for k,v in payload.items() if k!='origin_sha256'})
            == payload['origin_sha256'],'POOL_DOCUMENT')
    sites = {r['source_id'] for r,_,_ in decoded}
    require(sites <= set(config.get('direct_sources',[])) and sites <= SOURCES, 'POOL_DIRECT_ONLY')
    template = decoded[0][0]
    for r,_,_ in decoded:
        require(all(template[f] == r[f] for f in MUTABLE)
                and r['selected_cases_sha256'] not in config.get('existing_cohorts',{}),
                'POOL_MIXED_OR_PINNED_SCOPE')


def names(rid, seq):
    # Names are reserved before the first RPC. Site and members are journalled before use.
    wid = sha(('research-pool-v1/'+rid+'/'+str(seq)).encode())[:32]
    return wid, sha(('cohort:'+wid).encode())[:32]


def limits(n, s):
    first = min(n, s * 5, s + math.ceil(n/9))
    return first, min(n, s)


def bound(config, rid):
    require(type(rid) is str and ID.fullmatch(rid), 'POOL_ID')
    return Path(config['adapter_state'])/'pools'/rid


def _dir(path):
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and not info.st_mode & 0o077, 'POOL_PROTECTION')


@contextmanager
def lock(path):
    fd = os.open(path, os.O_NOFOLLOW|os.O_RDWR|os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def load(p):
    info = p.lstat()
    require(info.st_uid == os.geteuid() and not info.st_mode & 0o077, 'POOL_PROTECTION')
    return strict_document(read_regular(p,8*MIB))


def slot_lock(config):
    return lock(Path(config['adapter_state'])/'target-scopes.lock')


def receipt_result(plan):
    return dict(state='POOL_AUTHORIZED', request_id=plan['id'], cases=len(plan['keys']),
                sources=plan['sites'], dispatch=MODE, cohorts=[], review_required=True,
                training_authorized=False,clinical_tasks_started_by_adapter=0)


def documents(payload):
    index = {}
    for row in payload['sources']:
        data = base64.b64decode(row['cases_base64'], validate=True)
        require(sha(data)==row['request']['selected_cases_sha256'], 'POOL_INPUT_CHANGED')
        for item in strict_document(data)['cases']:
            key = item['case_id']
            require(key not in index, 'DUPLICATE_CASE')
            index[key]=item
    return index


def reserve(adapter, payload, rid, decoded):
    config = adapter.c
    folder = bound(config,rid)
    _dir(folder)
    target=folder/'plan.json'
    sites = sorted(r['source_id'] for r,_,_ in decoded)
    keys = sorted(documents(payload))
    n=len(keys)
    first, retries = limits(n,len(sites))
    result = dict(version=1, id=rid, request_sha256=digest(dict(id=rid,kind='dicom_register',payload=payload)),
                  payload_sha256=digest(payload),sites=sites,project_id=payload['project_id'],
                  keys=keys,first=first,retries=retries,expires=decoded[0][0]['expires_at'],
                  state='READY',waves=[],created=int(time.time()))
    with lock(folder/'queue.lock'):
        if target.exists():
            saved=load(target)
            require(saved['payload_sha256']==digest(payload),'POOL_REQUEST_CHANGED')
            return receipt_result(saved)
        with slot_lock(config):
            registry=Path(config['adapter_state'])/'target-scopes.json'
            data=load(registry) if registry.exists() else dict(version=1,cohort_ids=[])
            require(set(data)=={'version','cohort_ids'} and data['version']==1, 'POOL_SCOPE_INDEX')
            scope=set(data['cohort_ids'])|set(config['target_initial_cohorts'])
            if 'target_ack_public_key' in config:
                scope.update(installed_cohort_ids(config))
            credits={names(rid,k)[1] for k in range(first+retries)}
            require(len(scope|credits)<=TARGET_HISTORY_LIMIT,'TARGET_REGISTERED_HISTORY_LIMIT')
            require(not adapter._cancelled_breast_parent(payload,rid)
                    and not adapter._format_recovery_plan(payload,rid,decoded), 'POOL_PINNED')
            adapter._claim(payload,rid,decoded)
            atomic(registry,{'version':1,'cohort_ids':sorted(scope|credits)})
            atomic(target,result)
    return receipt_result(result)


def observe(config,payload,rid):
    path=bound(config,rid)/'plan.json'
    if not path.exists():
        return None
    saved=load(path)
    require(saved['payload_sha256']==digest(payload),'POOL_REQUEST_CHANGED')
    return receipt_result(saved)


def original(config,plan):
    """Re-read the trusted decision and immutable original, including for crash recovery."""
    database=Path(config['adapter_state']).parent/'ledger.sqlite3'
    with sqlite3.connect(database.as_uri()+'?mode=ro',uri=True,timeout=3) as db:
        row=db.execute("""SELECT r.payload,r.request_sha256,r.result,r.expires
            FROM requests r JOIN decisions d ON d.id=r.id AND d.decision_id=r.decision_id
            WHERE r.id=? AND r.kind='dicom_register' AND r.state='SUCCEEDED'
            AND r.actor='human_web' AND d.actor=r.actor AND d.decision='approve'
            AND d.request_sha256=r.request_sha256""",(plan['id'],)).fetchone()
    if not row:
        return None
    payload=strict_document(row[0])
    require(payload.get('dispatch')==MODE and plan['id'] and payload['project_id']==plan['project_id']
            and plan['project_id'] in PROJECTS and row[3]==plan['expires']
            and digest(dict(id=plan['id'],kind='dicom_register',payload=payload))==row[1]==plan['request_sha256']
            and digest(payload)==plan['payload_sha256'] and strict_document(row[2])==receipt_result(plan)
            and sorted(i['request']['source_id'] for i in payload['sources'])==plan['sites']
            and set(plan['sites'])<=set(config['direct_sources']), 'POOL_APPROVAL_CHANGED')
    entries=documents(payload)
    require(sorted(entries)==plan['keys'] and len(entries)==len(set(plan['keys']))
            and limits(len(entries),len(plan['sites']))==(plan['first'],plan['retries']), 'POOL_KEYS_CHANGED')
    return payload,entries


def ownership(config,rid,cases):
    db=Path(config['adapter_state'])/'case_scopes.sqlite'
    with sqlite3.connect(db.as_uri()+'?mode=ro',uri=True,timeout=3) as con:
        for case in cases:
            token=hmac.new(bytes.fromhex(config['admission_salt']),
                           case['accession'].casefold().encode(),hashlib.sha256).hexdigest()
            require(con.execute('SELECT request_id FROM scopes WHERE member=?',(token,)).fetchone()==(rid,),
                    'POOL_CASE_OWNER_CHANGED')


def spec_for(plan,wave,payload,entries,config):
    r=next(row['request'] for row in payload['sources'] if row['request']['source_id']==wave['site'])
    wid,cid=names(plan['id'],wave['seq'])
    cases=[entries[k] for k in wave['keys']]
    require(1<=len(cases)<=1000 and len(set(wave['keys']))==len(cases),'POOL_SLICE')
    select=digest({'cases':cases})
    spec={**{k:r[k] for k in MUTABLE},'project_id':plan['project_id'],'cohort_id':cid,
          'cases':cases,'source_id':wave['site'],'profile':r['profile'],'backend':'legacy_http',
          'certificate_sha256':config['certificate_sha256'],'version':1}
    # Each subgrant is also bounded by the case-count rule on its own source.
    n,b=len(cases),spec['max_case_bytes']
    for field,ceiling in [('max_source_bytes',8*n*(b+4*MIB)),('max_published_bytes',n*b),
                          ('max_download_bytes',n*(3*b+13*MIB))]:
        spec[field]=min(ceiling,spec[field])
    return wid,spec,select


def groups(plan):
    assigned={}; candidates={}; repeated=set(); seqs=set()
    for w in plan['waves']:
        site=w['site'];seq=w['seq']
        require(site in plan['sites'] and type(seq) is int and seq not in seqs
                and 0<=seq<plan['first']+plan['retries'], 'POOL_ORDER')
        seqs.add(seq)
        if w.get('declined'):
            require('receipt' not in w and 'event' not in w, 'POOL_DECLINE_CHANGED')
            continue
        for k in w['keys']:
            if seq<plan['first']:
                require(k not in assigned,'POOL_DOUBLE_ASSIGNMENT')
                assigned[k]=site
            else:
                require(k in candidates and site!=assigned[k] and k not in repeated,'POOL_RETRY_SCOPE')
                repeated.add(k)
        report=w.get('event',{})
        if seq<plan['first'] and report.get('state')=='SETTLED':
            for key in report['retry']:
                require(key in w['keys'] and key not in candidates,'POOL_RETRY_OUTSIDE')
                candidates[key]=site
    require(set(assigned)<=set(plan['keys']),'POOL_OUTSIDE')
    return [k for k in plan['keys'] if k not in assigned],{k:v for k,v in candidates.items() if k not in repeated}


def grant(wid,key):
    return sha((wid+'\0'+key+'\0download-v1').encode())[:32]


def accept(plan,w,env,key,now):
    data=verified(key,env)
    require(set(data)=={'version','kind','event'} and data['version']==1 and
            data['kind']=='pool-report-v1','POOL_EVENT_TYPE')
    e=data['event'];r=w['receipt']
    require(set(e)=={'parent','request_id','cohort_id','receipt_sha256','updated','state','confirmed',
                     'published','active','pending','failed','retry','grants','problem'}
            and e['parent']==plan['id'] and e['request_id']==r['request_id']
            and e['cohort_id']==r['cohort_id'] and e['receipt_sha256']==digest(r)
            and e['state'] in LIVE|FROZEN|{'SETTLED','BLOCKED'}
            and e['problem'] in ('','WAITING','BACKPRESSURE','SOURCE_REVIEW','ACCESS_DENIED','STALE','START_FAILED')
            and type(e['updated']) is int and w['issued']-120<=e['updated']<=now+120,
            'POOL_EVENT_SCOPE')
    n=len(w['keys'])
    require(all(type(e[k]) is int and 0<=e[k]<=n for k in ('confirmed','published','active','pending','failed'))
            and e['confirmed']<=e['published']
            and e['published']+e['pending']+e['active']+e['failed']<=n,'POOL_EVENT_TOTAL')
    prev=w.get('event',{})
    if prev.get('state') in FROZEN|{'SETTLED'} or prev.get('updated',0)>=e['updated']:
        return False
    require(e['confirmed']>=prev.get('confirmed',0) and e['published']>=prev.get('published',0),
            'POOL_PROGRESS_REGRESSION')
    if e['state']=='SETTLED':
        require(e['active']==e['pending']==0 and e['confirmed']==e['published']==n-e['failed']
                and type(e['grants']) is list and type(e['retry']) is list
                and len(e['grants'])==len(set(e['grants']))==e['confirmed']
                and len(set(e['retry']))==len(e['retry'])<=e['failed'],'POOL_INCOMPLETE')
        expected={grant(r['cohort_id'],k):k for k in w['keys']}
        require(set(e['grants'])<=set(expected)
                and set(e['retry'])<=set(w['keys'])-{expected[g] for g in e['grants']},'POOL_TERMINAL_OVERLAP')
    else:
        require(e['grants']==e['retry']==[],'POOL_PREMATURE_RETRY')
        if e['state']=='REFILL':
            require(e['active']+e['pending']<=3 and e['published']-e['confirmed']<=3
                    and e['confirmed']>=1 and e['problem']=='' and now-e['updated']<=240,'POOL_REFILL')
    w['event']=e
    w['proof_sha256']=digest(env)
    return True


def tally(plan):
    left,retry=groups(plan)
    done=failed=backlog=0
    for w in plan['waves']:
        if w.get('declined'):
            continue
        e=w.get('event',{})
        done+=e.get('confirmed',0)
        backlog+=e.get('published',0)-e.get('confirmed',0)
        failed+=e.get('failed',0)
        if w['seq']>=plan['first']:
            failed-=len(w['keys'])
    return dict(total=len(plan['keys']),confirmed=done,failed=failed,unassigned=len(left),
                retryable=len(retry),in_transit=backlog)


def available(plan,now):
    active=Counter()
    blocked=set()
    speed={}
    for w in plan['waves']:
        event=w.get('event',{})
        site=w['site']
        if w.get('declined'):
            blocked.add(site)
            continue
        total=event.get('confirmed',0)
        if total and event['updated']>w['issued']:
            speed[site]=total/max(10,event['updated']-w['issued'])
        if event.get('state')!='SETTLED':
            active[site]+=1
            if event.get('state')!='REFILL' or now-event['updated']>240:
                blocked.add(site)
    return [s for s in sorted(plan['sites'],key=lambda s:(-speed.get(s,0),s))
            if s not in blocked and active[s]<2],speed


def choose(plan,ready,now):
    """Reserve only unassigned cases. One low-water refill per site per round."""
    unassigned,retries=groups(plan)
    sites,rate=available(plan,now)
    sites=[s for s in sites if s in ready]
    primary=len([w for w in plan['waves'] if w['seq']<plan['first']])
    alternate=len(plan['waves'])-primary
    waves=[]
    def add(site,seq,batch):
        waves.append(dict(seq=seq,site=site,keys=batch,issued=now,attempts=0))
    if unassigned:
        slots=plan['first']-primary
        if not sites or not slots:return []
        eligible=sites[:slots]
        # Start every available worker together. More productive sites return
        # earlier and draw more, without handing a slow site the entire tail.
        count=len(unassigned)
        matched=[r for r in rate.values() if r]
        typical=sum(matched)/len(matched) if matched else 1
        normal=max(3,math.ceil(count/(3*len(plan['sites']))))
        for i,site in enumerate(eligible):
            if not unassigned:break
            n=len(unassigned)
            weight=max(0.6,min(1.6,rate.get(site,typical)/typical))
            take=max(3,math.ceil(normal*weight),math.ceil(n/slots))
            # When the remaining work fits two three-worker rounds, keep
            # one balanced wave per available site, saving a refill cycle.
            if n<=6*(len(eligible)-i) or slots==len(eligible)-i:
                take=math.ceil(n/(len(eligible)-i))
            take=min(1000,n,take)
            add(site,primary+i,unassigned[:take])
            unassigned=unassigned[take:]
            slots-=1
        return waves
    if not retries or alternate>=plan['retries']:
        return []
    # Collect the last confirmed source-read failures together. Earlier
    # successes and format, review and unknown outcomes are never retried.
    if any(not w.get('declined') and w['seq']<plan['first'] and
           w.get('event',{}).get('state')!='SETTLED' for w in plan['waves']):
        return []
    batches={s:[] for s in sites}
    for k,origin in sorted(retries.items()):
        choices=[s for s in sites if s!=origin and len(batches[s])<1000]
        if choices:
            target=min(choices,key=lambda s:len(batches[s]))
            batches[target].append(k)
    for site,batch in batches.items():
        if batch and alternate<plan['retries']:
            add(site,plan['first']+alternate,batch)
            alternate+=1
    return waves


def put(config,name,signed):
    path=Path(config['outbox'])/name
    data=canonical(signed)
    if path.exists():
        require(read_regular(path)==data,'POOL_NOTICE_CONFLICT')
        return
    # No half-written document is ever visible under its final name.
    import tempfile
    fd,tmp=tempfile.mkstemp(prefix='.pool-stage-',dir=path.parent)
    try:
        with os.fdopen(fd,'wb') as stream:
            stream.write(data);stream.flush();os.fsync(stream.fileno())
        os.replace(tmp,path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def sign(transport,body):
    return {**body,'signature':base64.b64encode(transport.signer.sign(canonical(body))).decode()}


def issue(config,transport,plan,w,payload,entries,checkpoint,now):
    if w.get('declined') or w.get('installed') or w.get('retry_at',0)>now:return
    require(not (bound(config,plan['id'])/'stop').exists(),'POOL_STOP_REQUESTED')
    wid,spec,selection=spec_for(plan,w,payload,entries,config)
    require(spec['not_before']<=now<spec['expires_at'],'POOL_EXPIRED')
    ownership(config,plan['id'],spec['cases'])
    require(spec['cohort_id'] in load(Path(config['adapter_state'])/'target-scopes.json')['cohort_ids'],
            'POOL_RESERVATION_MISSING')
    if not w.get('receipt'):
        first=not w['attempts']
        w['attempts']+=1
        w['retry_at']=now+min(300,15*2**min(w['attempts'],5))
        # Persist the intent, exact site and uncertain-attempt flag BEFORE network I/O.
        checkpoint()
        try:
            r=transport.register_direct_once(wid,spec,selection)
        except SourceAdmissionDeclined:
            free=plan['first']-sum(u['seq']<plan['first'] for u in plan['waves'])
            # Only an authenticated rejection of the very first attempt proves
            # no enrollment. Lost responses stay pinned to this exact request.
            if first and w['seq']<plan['first'] and free*1000>=len(groups(plan)[0])+len(w['keys']):
                w['declined']=True;checkpoint()
            return
        require(r['cohort_id']==spec['cohort_id'] and r['request_id']==wid and
                r['source_id']==w['site'] and r['project_id']==plan['project_id']
                and r['selected_cases_sha256']==selection and r['spec_sha256']==digest(spec)
                and r['transport']=='direct-v1' and r['cases']==len(w['keys']),'POOL_SOURCE_RECEIPT')
        w['receipt']=r
        w.pop('retry_at',None)
        checkpoint()
    r=w['receipt']
    require(r['spec_sha256']==digest(spec) and r['selected_cases_sha256']==selection and
            r['request_id']==wid and r['cohort_id']==spec['cohort_id'],'POOL_RECEIPT_CHANGED')
    if transport.confirmed(r):
        w['installed']=True
        checkpoint()
        return
    body=dict(version=1,kind='cohort-registration',receipt=r,
              dispatch=dict(mode=MODE,parent=plan['id'],request_sha256=plan['request_sha256'],
                            seq=w['seq'],total=len(plan['keys']),retry=w['seq']>=plan['first']))
    put(config,'approval-cohort-'+wid+'.json',sign(transport,body))


def import_progress(config,transport,plan,folder,now):
    expected={w['receipt']['request_id']:w for w in plan['waves'] if w.get('installed')
              and w.get('event',{}).get('state') not in FROZEN|{'SETTLED'}}
    if not expected:return
    # Only a signature made by the protected 217 receiver is actionable.
    for p in Path(config['return_inbox']).glob('*__pool-report-*.json'):
        match=EVENT.fullmatch(p.name)
        if not match or match[1] not in expected:continue
        w=expected[match[1]]
        try:
            raw=read_regular(p,128*1024)
            require(sha(raw)[:16]==match[2],'POOL_REPORT_DIGEST')
            env=strict_document(raw)
            if accept(plan,w,env,transport.target_key,now):
                atomic(folder/('proof-'+digest(env)+'.json'),env)
        except Exception:
            continue


def snapshot(plan):
    totals=tally(plan)
    children=[]
    for w in plan['waves']:
        if w.get('declined'):continue
        e=w.get('event',{})
        wid,cid=names(plan['id'],w['seq'])
        children.append(dict(seq=w['seq'],source_id=w['site'],retry=w['seq']>=plan['first'],
                   request_id=wid,cohort_id=cid,cases=len(w['keys']),
                   state=e.get('state','INSTALLED' if w.get('installed') else
                            'TRANSFERRING' if 'receipt' in w else 'REGISTERING'),
                   confirmed=e.get('confirmed',0),failed=e.get('failed',0),
                   issue=w.get('error') or e.get('problem','')))
    return dict(parent=plan['id'],request_sha256=plan['request_sha256'],project_id=plan['project_id'],
                state=plan['state'],expires_at=plan['expires'],totals=totals,children=children)


def release_unused(config,plan):
    used={w['seq'] for w in plan['waves'] if not w.get('declined')}
    untouched={names(plan['id'],i)[1] for i in range(plan['first']+plan['retries']) if i not in used}
    if not untouched:return
    with slot_lock(config):
        registry=Path(config['adapter_state'])/'target-scopes.json'
        entries=load(registry)
        require(not (untouched & (set(config['target_initial_cohorts']) |
                (installed_cohort_ids(config) if 'target_ack_public_key' in config else set()))),'POOL_USED_SLOT')
        entries['cohort_ids']=sorted(set(entries['cohort_ids'])-untouched)
        atomic(registry,entries)


def drive(config,transport,folder,now,occupied,can_use):
    with lock(folder/'queue.lock'):
        path=folder/'plan.json'
        plan=load(path)
        require(folder.name==plan['id'] and folder==bound(config,plan['id']),'POOL_PLAN_ID')
        def save():
            atomic(path,plan)
        if plan.get('archived'):return None
        verified_docs=original(config,plan)
        if not verified_docs:return None
        payload,entries=verified_docs
        # An installation ACK and a low-water event can arrive together.
        # Consume both on this pass to avoid idling the site for another tick.
        for w in plan['waves']:
            if w.get('receipt') and not w.get('installed') and transport.confirmed(w['receipt']):
                w['installed']=True
                w.pop('error',None)
        import_progress(config,transport,plan,folder,now)
        def verified_waves():
            for w in plan['waves']:
                if w.get('event'):
                    proof=load(folder/('proof-'+w['proof_sha256']+'.json'))
                    require(digest(proof)==w['proof_sha256'] and
                            verified(transport.target_key,proof)['event']==w['event'],'POOL_PROOF_CHANGED')
            groups(plan)
        verified_waves()
        stop=next((w['event']['state'] for w in plan['waves']
                   if w.get('event',{}).get('state') in FROZEN),None)
        if stop:plan['state']=stop
        if now>=plan['expires']:plan['state']='EXPIRED'
        if (folder/'stop').exists():plan['state']='REVOKED'
        save()
        if plan['state'] not in END:
            sites,_=available(plan,now)
            left,retries=groups(plan)
            ready=[]
            if left or retries:
                for s in sites:
                    if s in occupied or (not left and not any(r!=s for r in retries.values())):continue
                    if can_use(s):ready.append(s)
            for w in choose(plan,ready,now):
                plan['waves'].append(w)
            verified_waves()
            save()
            for w in plan['waves']:
                if w.get('declined') or w.get('event',{}).get('state')=='SETTLED':continue
                # A blocked download keeps its own assignment but cannot
                # reserve an otherwise idle site for unrelated projects.
                if w.get('event',{}).get('state') not in ('BLOCKED','BACKPRESSURE'):
                    occupied.add(w['site'])
                if w.get('installed'):continue
                try:
                    issue(config,transport,plan,w,payload,entries,save,now)
                    w.pop('error',None)
                except Exception:
                    w['error']='ADMISSION_OR_TRANSFER_PENDING'
                    w['retry_at']=max(w.get('retry_at',0),now+30)
                save()
            left,retries=groups(plan)
            finished=all(w.get('declined') or w.get('event',{}).get('state')=='SETTLED' for w in plan['waves'])
            if not left and not retries and finished:
                plan['state']='COMPLETE_WITH_FAILURES' if tally(plan)['failed'] else 'COMPLETE'
            elif (not ready and finished) or any(w.get('error') or w.get('event',{}).get('state')=='BLOCKED'
                                                 for w in plan['waves']):
                plan['state']='WAITING'
            else:plan['state']='RUNNING'
        view=snapshot(plan)
        if plan.get('last_status')!=digest(view):
            seq=plan.get('revision',0)+1
            message={'version':1,'kind':'pool-status-v1','revision':seq,'status':view}
            put(config,'approval-pool-'+plan['id']+'-'+str(seq)+'.json',sign(transport,message))
            plan.update(revision=seq,last_status=digest(view))
        if plan['state'] in END:
            save()
            release_unused(config,plan)
            plan.update(archived=True,completed_at=now)
        save()
        return view


# Advisory only. A dashboard may delay a wave, but never authorize or
# redirect a read. Final admission, site binding and limits are enforced by
# the signed direct service and each clinical queue.
CLINICAL={'dicom193':'192.0.0.193','dicoma800':'172.21.0.27','dicom136':'172.17.250.136'}


def clinical_free(site,own=0):
    conn=http.client.HTTPConnection(CLINICAL[site],5005,timeout=2.5)
    try:
        conn.request('GET','/api/queue/status',headers={'Connection':'close'})
        r=conn.getresponse()
        if r.status!=200:return False
        raw=r.read(256*1024+1)
        if len(raw)>256*1024:return False
        v=strict_document(raw)
        if not all(type(v.get(k)) is int and v[k]>=0 for k in ('running','pending','max_concurrent')):
            return False
        return (1<=v['max_concurrent']<=128 and v['pending']==0 and
                (v['running']<v['max_concurrent'] or 0<v['running']<=own))
    finally:
        conn.close()


def tick(config,transport):
    """Called on the existing approval collector's reconciliation pass."""
    root=Path(config['adapter_state'])/'pools'
    if not root.is_dir():return []
    occupied=set()
    online={}
    owned=Counter()
    def ready(site):
        cache_key=(site,owned.get(site,0))
        if cache_key not in online:
            try:
                online[cache_key]=clinical_free(*cache_key) and exchange(site,{'operation':'health'},attempts=1)=={
                    'ok':True,'state':'READY','source_id':site}
            except Exception:
                online[cache_key]=False
        return online[cache_key]
    results=[]
    # Do not let a slow/blocked project prevent the others from using idle sites.
    for folder in sorted(root.iterdir(),key=lambda p:(p/'plan.json').stat().st_mtime_ns if (p/'plan.json').exists() else 0):
        if not ID.fullmatch(folder.name) or not (folder/'plan.json').is_file():continue
        try:
            saved=load(folder/'plan.json')
            if saved.get('archived'):
                if saved.get('completed_at',0)>time.time()-3600:results.append(snapshot(saved))
                continue
            owned.clear()
            for item in saved['waves']:
                e=item.get('event',{})
                if e.get('state')=='REFILL' and time.time()-e['updated']<=240:
                    owned[item['site']]+=e['active']
            summary=drive(config,transport,folder,int(time.time()),occupied,ready)
            if summary:results.append(summary)
        except Exception:
            results.append({'parent':folder.name,'state':'RECONCILE_REQUIRED'})
    results.sort(key=lambda item:item.get('state') in END)
    return results

def workbook_origin(config,cid):
    """Recover the original, signed wave slice, never the union as a repair scope."""
    root=Path(config['adapter_state'])/'pools'
    matches=[]
    for p in root.glob('*/plan.json'):
        plan=load(p)
        if plan.get('state') in FROZEN or (p.parent/'stop').exists():continue
        for w in plan['waves']:
            if w.get('receipt',{}).get('cohort_id')!=cid:continue
            require(w.get('installed') and w.get('event',{}).get('state')=='SETTLED',
                    'POOL_NOT_SETTLED')
            docs=original(config,plan)
            require(docs is not None,'POOL_APPROVAL_CHANGED')
            payload,entries=docs
            groups(plan)
            wid,spec,selection=spec_for(plan,w,payload,entries,config)
            receipt=w['receipt']
            require(spec['cohort_id']==cid and receipt['request_id']==wid and
                    receipt['spec_sha256']==digest(spec) and receipt['selected_cases_sha256']==selection,
                    'POOL_RECEIPT_CHANGED')
            ownership(config,plan['id'],spec['cases'])
            req={**next(s['request'] for s in payload['sources'] if s['request']['source_id']==w['site']),
                 **{k:spec[k] for k in MUTABLE},'case_count':len(w['keys']),
                 'selected_cases_sha256':selection}
            matches.append((plan['id'],receipt,wid,req,spec['cases']))
    require(len(matches)==1,'ORIGINAL_APPROVAL_NOT_VERIFIED')
    return matches[0]

