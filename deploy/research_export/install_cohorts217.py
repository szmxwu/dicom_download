"""Update the idle research-fetch daemon only. Never rewrites its identity or existing grants."""
import json,os,socket,sqlite3,subprocess,shutil,time,hashlib
from pathlib import Path

def main(files):
 if os.geteuid()!=0 or socket.gethostname()!='wmx-Z11PA-D8':raise RuntimeError('WRONG_HOST_OR_PRIVILEGE')
 if subprocess.check_output(['findmnt','-n','-o','UUID','/srv/research']).decode().strip()!='524c4596-9d32-4f77-90c2-97274cff3c8d':raise RuntimeError('WRONG_RESEARCH_DISK')
 runtime=Path('/opt/research-fetch');cfg=Path('/etc/research-fetch/config.json');config=json.loads(cfg.read_text());dbpath=Path(config['state'])/'queue.sqlite'
 db=sqlite3.connect(str(dbpath));count=db.execute("SELECT COUNT(*) FROM jobs WHERE state IN ('QUEUED','RUNNING','RETRY_WAIT')").fetchone()[0];db.close()
 if count:raise RuntimeError('ACTIVE_FETCH_REQUIRES_RESOURCE_DECISION')
 backup=Path('/var/backups')/('research-fetch-cohort-'+str(time.time_ns()));backup.mkdir(mode=0o700);shutil.copytree(runtime/'research_export',backup/'research_export');shutil.copy2(cfg,backup/'config.json')
 subprocess.run(['systemctl','stop','research-fetch'],check=True)
 try:
  for name,src in files.items():
   if '/' in name or not name.endswith('.py'):raise RuntimeError('PACKAGE_MEMBER')
   compile(src,name,'exec');dest=runtime/'research_export'/name;temp=dest.with_suffix('.new');temp.write_text(src);temp.chmod(0o644);temp.replace(dest)
  config.setdefault('cohorts',{});st=cfg.stat();temp=cfg.with_suffix('.new');temp.write_text(json.dumps(config));os.chown(temp,st.st_uid,st.st_gid);temp.chmod(0o640);temp.replace(cfg)
  subprocess.run(['systemctl','start','research-fetch'],check=True);time.sleep(2);subprocess.run(['systemctl','is-active','--quiet','research-fetch'],check=True)
  return {'status':'COHORT_CLIENT_INSTALLED_NO_NEW_SCOPE','backup':str(backup),'old_grants_preserved':True,'sources':{n:hashlib.sha256(s.encode()).hexdigest() for n,s in files.items()}}
 except BaseException:
  subprocess.run(['systemctl','stop','research-fetch']);shutil.rmtree(runtime/'research_export');shutil.copytree(backup/'research_export',runtime/'research_export');shutil.copy2(backup/'config.json',cfg);subprocess.run(['systemctl','start','research-fetch']);raise
if __name__=='__main__':
 import sys
 print(json.dumps(main(json.load(sys.stdin))))
