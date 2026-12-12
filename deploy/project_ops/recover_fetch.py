#!/usr/bin/python3 -I
"""Exact local service recovery, never a root shell or caller-selected command."""
import fcntl,json,os,stat,subprocess,sys,time
from pathlib import Path
UNIT='research-fetch.service'
STATE=Path('/var/lib/research-fetch-recovery')


def require(condition,code):
    if not condition:raise RuntimeError(code)


def run():
    require(os.geteuid()==0 and len(sys.argv)==1,'FIXED_RECOVERY_ONLY')
    STATE.mkdir(mode=0o700,exist_ok=True)
    info=STATE.lstat();require(stat.S_ISDIR(info.st_mode) and info.st_uid==0 and not info.st_mode&0o077,'RECOVERY_STATE_UNSAFE')
    with (STATE/'lock').open('a') as guard:
        try:fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise RuntimeError('RECOVERY_ALREADY_RUNNING')
        record=STATE/'last.json';previous=json.loads(record.read_text()) if record.exists() else {}
        require(time.time()-previous.get('started_at',0)>=60,'RECOVERY_COOLDOWN_60_SECONDS')
        props=subprocess.check_output(['/usr/bin/systemctl','show',UNIT,'-p','User','-p','Group','-p','NoNewPrivileges','-p','ProtectSystem','-p','ProtectHome'],text=True,timeout=10)
        properties=dict(line.split('=',1) for line in props.splitlines() if '=' in line)
        require(all(properties.get(k)==value for k,value in {'User':'research-fetch','Group':'research-fetch','NoNewPrivileges':'yes','ProtectSystem':'strict','ProtectHome':'yes'}.items()),'SERVICE_BOUNDARY_CHANGED')
        config=Path('/etc/research-fetch/config.json');info=config.stat()
        require(info.st_uid==0 and not info.st_mode&0o022,'CONFIGURATION_UNSAFE')
        c=json.loads(config.read_text());require(c['server']=='https://192.0.0.193:8443','SOURCE_BOUNDARY_CHANGED')
        # Do not repair or replace approvals, keys, databases or clinical files.
        record.write_text(json.dumps({'started_at':time.time(),'unit':UNIT}));record.chmod(0o600)
        subprocess.run(['/usr/bin/systemctl','restart',UNIT],check=True,capture_output=True,timeout=110,env={'PATH':'/usr/bin:/bin','LANG':'C.UTF-8'})
        return {'result':'RECOVERED','service':UNIT,'approval_and_queue_preserved':True,'source':'existing-approved-cohorts','requires_211':False}


if __name__=='__main__':
    try:print(json.dumps(run()))
    except Exception as error:
        code=str(error) if isinstance(error,RuntimeError) else 'RECOVERY_FAILED_CHECK_SERVICE_STATUS'
        print(json.dumps({'result':'NOT_RECOVERED','reason':code,'service':UNIT}));raise SystemExit(1)
