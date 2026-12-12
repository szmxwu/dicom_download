"""Trusted finite case-set authorization for a user-approved multi-wave plan.

This policy authorizes only pre-enumerated selection hashes, not arbitrary
research-dev requests. Consumption is recorded before deciding, so replaying
an old case set under a different request cannot create another cohort.
"""
import hashlib
import time


def match(policy, row, now):
    if (policy.get('version') != 1 or policy.get('expires_at',0) <= now
            or row.get('kind') != 'dicom_register'):
        return []
    s=row.get('summary',{})
    if s.get('project') != policy['project_id']:
        return []
    scopes=s.get('source_scopes',[])
    matches=[]
    for item in scopes:
        expected=next((x for x in policy['scopes'] if all(item.get(k)==x.get(k)
            for k in ['source_id','case_count','selected_cases_sha256'])),None)
        if (not expected or item.get('profile')!='nifti-v1'
                or item.get('max_case_bytes')!=policy['max_case_bytes']
                or item.get('min_free_bytes')!=policy['min_free_bytes']
                or item.get('review_required') is not True
                or item.get('expires_at',0)>policy['expires_at']
                or item.get('expires_at',0)-item.get('not_before',0)>7*86400):
            return []
        matches.append(expected)
    if (not matches or len({m['source_id'] for m in matches})!=len(matches)
            or len({m['wave'] for m in matches})!=1
            or s.get('cases')!=sum(m['case_count'] for m in matches)):
        return []
    return matches


def approve(client, policy, consumption, persist, now=None):
    now=time.time() if now is None else now
    result=[]
    rows=sorted(client.call({'op':'list'})['requests'],key=lambda r:r.get('created',0))
    for row in rows:
        matches=match(policy,row,now)
        if not matches or row['state'] not in {'PENDING','APPROVED','EXECUTING','SUCCEEDED','UNCERTAIN'}:
            continue
        keys=[m['source_id']+':'+m['selected_cases_sha256'] for m in matches]
        if any(k in consumption and consumption[k]!=row['id'] for k in keys):
            continue
        if row['state'] in {'PENDING','UNCERTAIN'} and row.get('expired'):
            continue
        for k in keys:consumption[k]=row['id']
        persist(consumption)
        if row['state']=='UNCERTAIN':
            observed=client.call({'op':'reconcile','id':row['id'],'request_sha256':row['request_sha256']})
            if observed['state']=='UNCERTAIN':
                client.call({'op':'resume-registration','id':row['id'],'request_sha256':row['request_sha256']})
            continue
        if row['state']!='PENDING':continue
        decision=hashlib.sha256(('fixed-download-plan:'+policy['candidate_sha256']+':'+row['id']).encode()).hexdigest()[:32]
        client.call({'op':'decide','id':row['id'],'request_sha256':row['request_sha256'],
                     'decision':'approve','decision_id':decision})
        result.append(row['id'])
    return result
