"""Root install of the independent cohort worker. Port5005 and clinical code stay running."""
import json,os,pwd,shutil,socket,subprocess,time,hashlib
from pathlib import Path

def main(files):
 if os.geteuid()!=0 or socket.gethostname()!='P3650':raise RuntimeError('WRONG_HOST_OR_PRIVILEGE')
 if subprocess.run(['systemctl','is-active','--quiet','research-cohort-worker']).returncode==0:raise RuntimeError('COHORT_WORKER_ACTIVE_REQUIRES_HANDOVER')
 active=subprocess.check_output(['ss','-Hnt','state','established','sport','=','8443']).decode()
 if active.strip():raise RuntimeError('ACTIVE_EXPORT_STREAM_REQUIRES_RESOURCE_DECISION')
 runtime=Path('/opt/research-export');etc=Path('/etc/research-export');gid=pwd.getpwnam('research-export').pw_gid;uid=pwd.getpwnam('research-export').pw_uid
 backup=Path('/var/backups')/('research-cohort-'+str(time.time_ns()));backup.mkdir(mode=0o700)
 shutil.copytree(runtime/'research_export',backup/'research_export');shutil.copy2(etc/'gateway.json',backup/'gateway.json')
 before=subprocess.check_output(['ss','-lntp','sport','=','5005']).decode()
 def folder(path,mode,owner=0,group=0):
  p=Path(path);p.mkdir(parents=True,exist_ok=True);os.chown(p,owner,group);p.chmod(mode);return p
 root=folder('/srv/research-cohort',0o700)
 for d in ['specs','reviews','work']:folder(root/d,0o700)
 ingress=folder('/var/lib/research-cohort-ingress',0o700,uid,gid);status=folder('/var/lib/research-cohort-status',0o750,0,gid);grants=folder('/var/lib/research-cohort-grants',0o750,0,gid)
 ce=folder('/etc/research-cohort',0o700)
 reg=etc/'cohorts.json'
 if not reg.exists():reg.write_text('{"cohorts":{}}\n');os.chown(reg,0,gid);reg.chmod(0o640)
 c={'state':str(root),'registry':str(reg),'ingress':str(ingress),'status':str(status),'exports':'/srv/research-export','grant_directory':str(grants),'mapping_key':str(etc/'mapping.key'),'export_gid':gid}
 (ce/'config.json').write_text(json.dumps(c));(ce/'config.json').chmod(0o600)
 unit=Path('/etc/systemd/system/research-cohort-worker.service')
 if unit.exists():shutil.copy2(unit,backup/unit.name)
 unit.write_text('''[Unit]
Description=Fixed-scope research cohort acquisition and reviewed publication
After=network-online.target research-export.service
Requires=research-export.service
[Service]
Type=simple
ExecStart=/opt/ia-runtime/bin/python3.12 -I /opt/research-export/launch_cohort_worker.py
WorkingDirectory=/opt/research-export
UMask=0077
Restart=on-failure
RestartSec=10
TimeoutStopSec=40
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ReadWritePaths=/srv/research-cohort /srv/research-export /var/lib/research-cohort-ingress /var/lib/research-cohort-status /var/lib/research-cohort-grants
InaccessiblePaths=-/root -/etc/ssh -/run/docker.sock -/run/systemd/private
ReadOnlyPaths=/etc/research-export /etc/research-cohort /opt/research-export
RestrictAddressFamilies=AF_INET AF_UNIX
IPAddressDeny=any
IPAddressAllow=127.0.0.1
IPAddressAllow=172.17.250.136/32
IPAddressAllow=172.21.0.27/32
CapabilityBoundingSet=CAP_CHOWN CAP_DAC_OVERRIDE CAP_FOWNER
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
RestrictSUIDSGID=yes
MemoryMax=4G
TasksMax=32
CPUQuota=400%
Nice=5
IOSchedulingClass=best-effort
IOSchedulingPriority=4
IOWeight=50
[Install]
WantedBy=multi-user.target
''')
 drop=folder('/etc/systemd/system/research-export.service.d',0o755)
 if (drop/'cohorts.conf').exists():shutil.copy2(drop/'cohorts.conf',backup/'cohorts.conf')
 (drop/'cohorts.conf').write_text('[Service]\nReadWritePaths=/var/lib/research-cohort-ingress\nReadOnlyPaths=/var/lib/research-cohort-status /var/lib/research-cohort-grants\n')
 subprocess.run(['systemctl','stop','research-export'],check=True)
 try:
  for name,src in files.items():
   if not name.endswith('.py') or '/' in name:raise RuntimeError('PACKAGE_MEMBER')
   compile(src,name,'exec');dest=runtime/'research_export'/name;temp=dest.with_suffix('.new');temp.write_text(src);temp.chmod(0o644);temp.replace(dest)
  for name,module in [('launch_cohort_worker.py','cohort_worker'),('launch_cohort_admin.py','cohort_admin')]:
   (runtime/name).write_text("import sys,runpy\nsys.path[:0]=['/opt/research-export/vendor','/opt/research-export']\nrunpy.run_module('research_export."+module+"',run_name='__main__')\n");(runtime/name).chmod(0o644)
  exe=Path('/usr/local/sbin/research-cohort-admin');exe.write_text('#!/bin/sh\nexec /opt/ia-runtime/bin/python3.12 -I /opt/research-export/launch_cohort_admin.py "$@"\n');exe.chmod(0o750)
  cfg=json.loads((etc/'gateway.json').read_text());cfg.update(cohort_registry=str(reg),cohort_ingress=str(ingress),cohort_status=str(status),cohort_grants=str(grants));temp=etc/'gateway.cohort-new';temp.write_text(json.dumps(cfg));os.chown(temp,0,gid);temp.chmod(0o640);temp.replace(etc/'gateway.json')
  subprocess.run(['systemctl','daemon-reload'],check=True)
  subprocess.run(['systemctl','start','research-export'],check=True)
  subprocess.run(['systemctl','enable','--now','research-cohort-worker'],check=True,capture_output=True)
  time.sleep(2)
  for name in ['research-export','research-cohort-worker']:
   subprocess.run(['systemctl','is-active','--quiet',name],check=True)
  after=subprocess.check_output(['ss','-lntp','sport','=','5005']).decode()
  if before!=after:raise RuntimeError('CLINICAL_LISTENER_CHANGED')
  return {'status':'INSTALLED_NO_COHORT_APPROVED','backup':str(backup),'clinical_listener_unchanged':True,'sources':{n:hashlib.sha256(s.encode()).hexdigest() for n,s in files.items()}}
 except BaseException:
  subprocess.run(['systemctl','disable','--now','research-cohort-worker'],capture_output=True)
  if (backup/unit.name).exists():shutil.copy2(backup/unit.name,unit)
  else:unit.unlink(missing_ok=True)
  shutil.rmtree(runtime/'research_export');shutil.copytree(backup/'research_export',runtime/'research_export');shutil.copy2(backup/'gateway.json',etc/'gateway.json')
  if (backup/'cohorts.conf').exists():shutil.copy2(backup/'cohorts.conf',drop/'cohorts.conf')
  else:(drop/'cohorts.conf').unlink(missing_ok=True)
  subprocess.run(['systemctl','daemon-reload']);subprocess.run(['systemctl','start','research-export']);raise
if __name__=='__main__':
 import sys
 print(json.dumps(main(json.load(sys.stdin))))
