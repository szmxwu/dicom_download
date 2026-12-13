"""217 end of the existing signed drop. Only a signed pool wave authorizes autostart."""
import base64
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import subprocess
import time
from rpc_common import (atomic_bytes,atomic_json,canonical,directory,identifier,read_json,
                        require,sha)

STATUS=re.compile(r'approval-pool-([0-9a-f]{32})-([1-9][0-9]{0,8})\.json$')
VISIBLE=Path('/home/research-dev/ops-status/dicom-cohorts')
MAPPING=Path('/etc/research-fetch/config.json')
# Mount-specific paths come from the root-owned fetch configuration.
# Never follow the historical /var/lib/research-fetch symlink.
def state_path(settings):
    root=Path(settings['state'])
    require(root.is_absolute() and '..' not in root.parts,'POOL_STATE_PATH')
    fd=directory(root)
    try:require(os.fstat(fd).st_uid==pwd.getpwnam('research-fetch').pw_uid
                and not os.fstat(fd).st_mode&0o022,'POOL_STATE_OWNER')
    finally:os.close(fd)
    return root/'cohort-following.json'

SITES={'dicom136','dicom193','dicoma800'}
STOP={'CANCELLED','EXPIRED','REVOKED'}
FINAL={'ACCEPTED','ACCEPTED_WITH_FAILURES'}
FAILED_READ={'SOURCE_TASK_FAILED','NO_IMAGES_RECEIVED','PACS_UNAVAILABLE','SOURCE_TIMEOUT','SOURCE_DISK_FULL'}
ORDINARY=('PENDING','ACQUIRING','SUBMITTING','VERIFYING','PUBLISHING')


def digest(x):
    return hashlib.sha256(canonical(x)).hexdigest()


def unsigned(envelope,key):
    doc=dict(envelope)
    key.verify(base64.b64decode(doc.pop('signature'),validate=True),canonical(doc))
    return doc


def scope(envelope):
    d=envelope['dispatch'];r=envelope['receipt']
    require(set(d)=={'mode','parent','request_sha256','seq','total','retry'} and d['mode']=='pool-v1'
            and type(d['seq']) is int and 0<=d['seq']<18
            and type(d['total']) is int and r['cases']<=d['total']<=3000
            and type(d['retry']) is bool and r.get('transport')=='direct-v1'
            and r['source_id'] in SITES and r['project_id']!='research_agent','POOL_BINDING')
    identifier(d['parent']);sha(d['request_sha256'])
    wid=hashlib.sha256(('research-pool-v1/'+d['parent']+'/'+str(d['seq'])).encode()).hexdigest()[:32]
    cid=hashlib.sha256(('cohort:'+wid).encode()).hexdigest()[:32]
    require(wid==r['request_id'] and cid==r['cohort_id'],'POOL_WAVE_ID')


def remember(root,envelope):
    scope(envelope)
    path=root/('pool-wave-'+envelope['receipt']['request_id']+'.json')
    if path.exists():
        saved,_=read_json(path)
        require(saved['envelope']==envelope,'POOL_WAVE_CONFLICT')
    else:
        atomic_json(path,{'envelope':envelope})


def store_status(envelope,name,public,root):
    match=STATUS.fullmatch(name);doc=unsigned(envelope,public)
    require(match and set(doc)=={'kind','version','revision','status'} and doc['kind']=='pool-status-v1'
            and doc['version']==1 and type(doc['revision']) is int and doc['revision']==int(match[2])
            and doc['status']['parent']==match[1] and len(doc['status']['children'])<=18,'POOL_STATUS')
    marker=root/('pool-status-'+match[1]+'.json')
    if marker.exists():
        prev=read_json(marker)[0]
        if prev['revision']>=doc['revision']:return
    atomic_json(VISIBLE/('pool-'+match[1]+'.json'),envelope,owner=1003,gid=1003)
    atomic_json(marker,dict(revision=doc['revision'],state=doc['status']['state']))


def pending_event(envelope,now):
    r=envelope['receipt']
    return dict(parent=envelope['dispatch']['parent'],request_id=r['request_id'],cohort_id=r['cohort_id'],
                receipt_sha256=digest(r),updated=now,state='STARTED',confirmed=0,published=0,
                active=0,pending=r['cases'],failed=0,retry=[],grants=[],problem='WAITING')


def project(envelope,row,now):
    """Count only matching source and client confirmations. Never include accession, logs or filenames."""
    r=envelope['receipt'];n=r['cases']
    e=pending_event(envelope,now)
    require(row['cohort_id']==r['cohort_id'],'POOL_FOREIGN_COHORT')
    state=row.get('state')
    s=row.get('source_status',{})
    if s:
        require(all(s[f]==r[f] for f in ('cohort_id','project_id','source_id')),'POOL_FOREIGN_SOURCE')
        policy=s.get('budget_policy',{})
        if policy:
            require(policy.get('basis')=='APPROVED_CASE_SET_V1' and policy.get('state')=='ACTIVE'
                    and policy['case_count']==n and policy['max_case_bytes']==r['max_case_bytes'],'POOL_BUDGET')
        pubs={p['grant_id'] for p in s.get('published',[])}
        ack=set(s.get('delivery',{}).get('acknowledged_grants',[]))
        require(len(pubs)==len(s.get('published',[]))<=n and ack<=pubs,'POOL_INVALID_RECEIPTS')
        confirmed={gid for gid in ack if row.get('delivery_receipts',{}).get(gid,{}).get('state')=='CONFIRMED'
                   and gid in row.get('batches',{})}
        e.update(confirmed=len(confirmed),published=len(pubs),pending=n-len(pubs))
    if state in STOP or row.get('command')=='cancel':
        e.update(state=state if state in STOP else 'CANCELLED',problem='')
        return e
    if now>=r['expires_at']:
        e.update(state='EXPIRED',problem='')
        return e
    if state=='PARTIAL_REVIEW_REQUIRED' and row.get('follow'):
        e.update(state='BACKPRESSURE',problem='WAITING')
        return e
    if state in {'BLOCKED','FAILED','PARTIAL_REVIEW_REQUIRED'}:
        e.update(state='BLOCKED',problem='SOURCE_REVIEW' if state=='PARTIAL_REVIEW_REQUIRED' else 'ACCESS_DENIED')
        return e
    if not s or 'counts' not in s or 'budget_policy' not in s:
        return e
    counts=s['counts']
    require(all(type(counts.get(f,0)) is int and counts.get(f,0)>=0 for f in (*ORDINARY,'PUBLISHED','HOLD'))
            and sum(counts.get(f,0) for f in (*ORDINARY,'PUBLISHED','HOLD'))==n
            and not counts.get('ROUTED_DIRECT') and counts.get('PUBLISHED',0)==len(pubs),'POOL_COUNTS')
    outcomes=s['outcomes']
    require(outcomes['total']==n and outcomes['succeeded']==len(pubs)
            and 0<=outcomes['failed']<=counts.get('HOLD',0),'POOL_OUTCOMES')
    pending=counts.get('PENDING',0)
    e.update(active=n-len(pubs)-outcomes['failed']-pending,pending=pending,failed=outcomes['failed'],
             state='PROGRESS',problem='')
    if state in FINAL:
        require(not row.get('follow') and s['state'] in {'COMPLETE','COMPLETE_WITH_FAILURES'}
                and not outcomes['requires_review'] and not outcomes['pending']
                and len(pubs)+e['failed']==n and confirmed==pubs
                and not (set(row.get('batches',{}))-pubs),'POOL_UNSETTLED')
        # A limited incident projection may omit some failures. Never guess missing cases.
        for i in s.get('incidents',[]):
            if (i.get('state')=='HOLD' and i.get('reason')=='SOURCE_TASK_FAILED'
                    and i.get('automatic_retry_limit')==i.get('automatic_retries_used')==3
                    and i.get('retry_exhausted') is True and i.get('requires_action') is False
                    and i.get('scheduling_window_released') is True
                    and i.get('quarantined_by_operator') is False
                    and i.get('source_failure_code') in FAILED_READ and not envelope['dispatch']['retry']):
                identifier(i['case_id']);e['retry'].append(i['case_id'])
        require(len(set(e['retry']))==len(e['retry'])<=e['failed'],'POOL_RETRY_COUNTS')
        e.update(state='SETTLED',grants=sorted(confirmed),retry=sorted(e['retry']))
    elif now-s.get('updated_at',0)>150 or now-row.get('updated_at',0)>150:
        e.update(state='BACKPRESSURE',problem='STALE')
    elif (outcomes['requires_review'] or s['state'] not in ('RUNNING','COMPLETE','COMPLETE_WITH_FAILURES')
          or (not row.get('follow') and state!='FETCHING')
          or len(pubs)-len(confirmed)>3 or s.get('execution',{}).get('source_network_retrying')):
        e.update(state='BACKPRESSURE',problem='BACKPRESSURE')
    elif e['active']+pending<=3 and confirmed:
        e.update(state='REFILL')
    return e


def start(cid):
    identifier(cid)
    p=subprocess.run(['/usr/sbin/runuser','-u','research-dev','--','/usr/local/bin/research-fetch',
                      'cohort_start',cid],capture_output=True,timeout=25)
    return p.returncode==0


def transmit(event,secret,outgoing,inbox):
    body={'version':1,'kind':'pool-report-v1','event':event}
    raw=canonical({**body,'signature':base64.b64encode(secret.sign(canonical(body))).decode()})
    require(len(raw)<=128*1024,'POOL_EVENT_LIMIT')
    path=outgoing/('pool-report-'+event['request_id']+'-'+hashlib.sha256(raw).hexdigest()[:16]+'.json')
    atomic_bytes(path,raw,owner=1003,gid=1003)
    try:
        require(inbox('send',str(path)).get('state')=='RECEIVED','POOL_RETURN_PENDING')
    finally:
        path.unlink(missing_ok=True)


def relay(root,outgoing,public,secret,inbox):
    paths=list(root.glob('pool-wave-*.json'))
    if not paths:return 0
    settings=read_json(MAPPING)[0]
    mapping=settings['cohorts']
    state=state_path(settings)
    uid=pwd.getpwnam('research-fetch').pw_uid
    # Fail closed on an unavailable mount or missing service history.
    rows=read_json(state,128*1024**2,owner=uid)[0]
    require(type(rows) is dict,'POOL_FOLLOW_STATE')
    now=int(time.time());issues=0
    for path in sorted(paths):
        try:
            saved=read_json(path)[0];envelope=saved['envelope']
            unsigned(envelope,public);scope(envelope)
            r=envelope['receipt'];cid=r['cohort_id'];d=envelope['dispatch']
            require(path.name=='pool-wave-'+r['request_id']+'.json' and
                    all(r[f]==mapping[cid][f] for f in ('project_id','source_id','spec_sha256','transport')),
                    'POOL_INSTALL_MISMATCH')
            record=root/(r['request_id']+'.json')
            if not record.exists() or not read_json(record)[0].get('ack_sent'):continue
            marker=root/('pool-status-'+d['parent']+'.json')
            if marker.exists() and read_json(marker)[0]['state'] in STOP:
                path.rename(root/('closed-'+path.name))
                continue
            if saved.get('event',{}).get('state') in STOP|{'SETTLED'}:
                path.rename(root/('closed-'+path.name))
                continue
            row=rows.get(cid)
            if not row or row['state']=='NOT_STARTED':
                event=pending_event(envelope,now)
                if saved.get('observed'):
                    # Never start over when a previously observed durable queue is missing.
                    event.update(state='BLOCKED',problem='SOURCE_REVIEW')
                elif now>=r['expires_at']:
                    event.update(state='EXPIRED',problem='')
                elif now>=r['not_before'] and now-saved.get('last_start',0)>=45:
                    saved['last_start']=now
                    atomic_json(path,saved)
                    if not start(cid):event.update(state='BLOCKED',problem='START_FAILED')
            else:
                if not saved.get('observed'):
                    saved['observed']=True
                    atomic_json(path,saved)
                event=project(envelope,row,now)
            before=saved.get('event',{})
            # Bound feedback traffic. Report changes, low water and final results immediately.
            elapsed=now-before.get('updated',0)
            if (event['state'] in {'STARTED','PROGRESS','BACKPRESSURE'} and
                    before.get('state') in {'STARTED','PROGRESS','BACKPRESSURE'} and elapsed<90):continue
            if event['state']==before.get('state'):
                if event['state']=='REFILL' and elapsed<120:continue
                if event['state']!='REFILL' and (elapsed<180 or all(event[f]==before.get(f)
                       for f in ('confirmed','failed','published','problem'))):continue
            transmit(event,secret,outgoing,inbox)
            saved['event']=event;atomic_json(path,saved)
            if event['state'] in STOP|{'SETTLED'}:
                path.rename(root/('closed-'+path.name))
        except Exception:
            issues+=1
    return issues

