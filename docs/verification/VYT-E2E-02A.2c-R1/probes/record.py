from pathlib import Path
import hashlib,datetime,subprocess,json,sys,os
where=Path(__file__).resolve().parent
def git(*a):return subprocess.check_output(['git',*a]).decode().strip()
def sha(b):return hashlib.sha256(b.replace(b'\r\n',b'\n')).hexdigest()
def record(stage,status,out,next_action):
 paths=sorted(k for k in set(git('ls-files','--cached','--others','--exclude-standard').splitlines()) if k.startswith(('rust/','src/','flink-datalake/src/','.mvn/')) or k in ('pom.xml','flink-datalake/pom.xml'))
 data=''.join(sha(Path(k).read_bytes())+'  '+k+'\n' for k in paths).encode()
 assert len(paths)>=1124
 fp=sha(data)
 if not (where/(fp+'.inputs')).exists():(where/(fp+'.inputs')).write_bytes(data)
 r=dict(stage=stage,status=status,location=out,next=next_action,time=datetime.datetime.now().astimezone().isoformat(),sha=git('rev-parse','HEAD'),changes=git('status','--porcelain'),fingerprint=fp)
 r['outputs']={}
 for p in where.glob(stage+'.*'):
  if p.is_file():
   with p.open('r+b') as f:
    r['outputs'][p.name]=hashlib.file_digest(f,'sha256').hexdigest()
    os.fsync(f.fileno())
 with (where/'stage-log.jsonl').open('a') as f:
  f.write(json.dumps(r)+'\n')
  f.flush()
  os.fsync(f.fileno())
 print(stage,len(paths),fp,status)
if __name__=='__main__':record(*sys.argv[1:])
