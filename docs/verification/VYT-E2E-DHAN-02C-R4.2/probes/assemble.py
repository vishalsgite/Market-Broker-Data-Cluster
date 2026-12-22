from pathlib import Path as P
import sys, csv, json, hashlib
if sys.flags.optimize:
 raise SystemExit("Do not disable assertions")
work=P(sys.argv[1])
ev=P(sys.argv[2])
ev.mkdir(parents=True,exist_ok=False)
def rt(p):return p.read_text(encoding='utf8')
def sha(b):return hashlib.sha256(b).hexdigest()
def log(n):return (work/(n+'.log')).read_text('utf16')
def table(n,cols,rows):
 with (ev/n).open('w',encoding='utf8',newline='') as out:
  w=csv.writer(out)
  w.writerow(cols.split('|'))
  for r in rows:
   assert len(r)==len(cols.split('|')),n
   w.writerow(r)
processes=["control","screen","open1","open2","open3","open4","open5","syncOpen1","syncOpen2","syncOpen3","run1","run2","run3","long","syncLong","syncStress","stress","startHot","startFour"]
from collections import Counter,defaultdict
import math,itertools,bisect
oracle=P(__file__).resolve().parent.parent/'oracle.py'
ns={'__file__':str(oracle)}
exec(rt(oracle),ns)
ns['negatives']()
def details(proc):
 dataset={}
 for line in log(proc).splitlines():
  row=line.split()
  if not row:continue
  k=row[0]
  if k in ['EFFECTIVE','BOOT','PROCESS','CONFIG']:dataset[k]=line[len(k)+1:]
  if k in ['STORE','INGRESS','PROOF','START','LOAD','STAGES','LOCAL','LAG','COST','DETAIL','GROW']:dataset[k]=row[1:]
  if k=='DIST' and row[1]=='sql':
   dataset['DIST']=row[2:]
   yield dataset
   dataset={k:dataset[k] for k in ('BOOT','EFFECTIVE','PROCESS','CONFIG')}
def traces(raw,run,key,fields):
 path=work/(raw+'.'+key)
 data=[]
 with path.open() as f:
  for v in csv.reader(f):
   if key=="csv" and v[0]=="index":continue
   assert len(v)==len(fields.split('|')),(key,v)
   data.append(dict(zip(fields.split('|'),v)))
   streams[key].writerow([run,*v])
 return data
headers={'ranges':'first|end|observedNs','types':'index|scope|code','samples':'atNs|received|submitted|durable|verified|retired|returned|observed|offsetSample|queued|pending|oldestMs|gcMs|jitMs|classes|queryNs|ipcUs|flushNs|selectionNs|poolActive|heap','transactions':'offset|size|pollNs|listenerReturnNs','checkpoints':'atNs|WALbytes|timed|requested|buffers','early':'index|scheduledNs|offerSkewNs|receiveSkewNs|callbackNs|sqlNs','csv':'index|scope|scheduledNs|offerSkewNs|arrivalSkewNs|sqlNs'}
streams={}; handles=[]
for k,h in headers.items():
 out=(ev/(("misses" if k=='csv' else k)+'.csv')).open('w',encoding='utf8',newline='')
 streams[k]=csv.writer(out);handles.append(out);streams[k].writerow(['run']+h.split('|'))
results=[];scope=[];lane=[];lags=[];incidents=[];startup=[];usage=[];host=[];dbrows=[];stages=[];peaks=[]
for proc in (sys.argv[3:] or processes):
 h=(work/(proc+'.host')).read_text('utf16').strip().split('|')
 h[10]=sha(h[10].encode())[:12]
 host.append(h)
 previous=[0]*9
 for j,t in enumerate(details(proc),1):
  run=proc+'-'+str(j)
  mode=t['LOAD'][0]
  lanes,rate,n,received,accepted,refused,acks,sql,typed,offset,on,miss,total,high,peak,errors,bad,flushes,io,cpu,alloc,gc,admit,replay,txn,during,dropped,pending=map(int,t['LOAD'][1:])
  seconds=n//rate
  ingress,submitted,durable,rejected,unconfirmed,gap=t['INGRESS']
  assert int(ingress)==received and int(durable)==accepted and int(rejected)==refused
  offered,verified,retired,returned,drain=map(int,t.get('PROOF',[n,acks,acks,sql,(total-seconds*1000)*1000000]))
  v=None;missed=None
  v={k:traces(run,run,k,fields) for k,fields in headers.items()}
  tx=v['transactions'];sample=v['samples']
  assert sum(int(x['size']) for x in tx)==returned
  record=dict(run=run,mode=mode,lanes=lanes,rate=rate,seconds=seconds,scheduled=n,offered=offered,received=received,submitted=submitted,durable=accepted,refused=refused,verified=verified,retired=retired,sql=sql,returned=returned,offset=offset,typed=typed,order=errors,duplicates=sql-len(range(n)),pending=pending,quarantine=bad,gap=gap,dropped=dropped,drainNs=max(0,drain),misses=miss)
  cfg=t['EFFECTIVE'].split('|')
  record.update(fsync=cfg[1],sync=cfg[2],fpw=cfg[3])
  stats,lag,sc,la=ns['recalc'](record,v['ranges'],v['types'],v['csv'])
  assert lag==json.loads(t['LAG'][0]) and typed==stats['typed'] and stats['sqlLate']==sql-on and stats['misses']==miss
  record.update(stats)
  record['gate']='PASS' if ns['numeric'](record) else 'FAILED'
  ns['validate'](record,stats)
  results.append(record)
  dbrows.append([run,*cfg])
  for i,b in enumerate(lag,1):
   due=ns['due'](i*10**9,rate,mode,n)
   lags.append((run,i,due,due-b,b,i*rate-due+b))
  for collection,group in [(sc,scope),(la,lane)]:
   for k,a in sorted(collection.items()):
    a.sort()
    group.append([run,k,len(a),len(a),ns['percentile'](a,950),ns['percentile'](a,990),a[-1],sum(t>250000000 for t in a)])
  detail=list(map(int,t['DETAIL']))
  first=lambda k:next((x['atNs'] for x in sample if int(x[k])>0),'unknown')
  startup.append([run,t['PROCESS'],t['CONFIG'],*t['BOOT'].split(),*t.get('START',['unknown']),*[first(k) for k in ('received','submitted','durable','verified','retired')],tx[0]['pollNs'],tx[0]['listenerReturnNs'],stats['firstNs'],int(t['COST'][5])*1000])
  for size in [1,32,64,256,512,1024]:
   a=sorted(int(x['sqlNs']) for x in v['early'][:size]);stages.append([run,size,ns['percentile'](a,500),ns['percentile'](a,990),a[-1],sum(x>250000000 for x in a)])
  usage.append([run,flushes,io,cpu,alloc,gc,admit,replay,txn,*t['STAGES'],*t['LOCAL'],*t['COST'],*[a-b for a,b in zip(detail,previous)],unconfirmed,peak,*t['STORE'][:3]])
  previous=detail
  def maxobs(k):return max(int(x[k]) for x in sample)
  def diff(a,b):return max([0]+[int(x[a])-int(x[b]) for x in sample])
  growing=longest=0
  for x,y in zip(lag,lag[1:]):
   growing=growing+1 if y>x else 0
   longest=max(growing,longest)
  peakDue=max(ns['due'](int(x['atNs']),rate,mode,n)-int(x['observed']) for x in sample)
  peaks.append([run,lag[0],max(lag),peakDue,high,maxobs('pending'),diff('verified','returned'),diff('returned','observed'),diff('submitted','durable'),maxobs('queued'),maxobs('oldestMs'),lag[-1],max(0,drain),longest,sum(b>64 for b in lag),maxobs('poolActive')])
  stamps=[int(x['atNs']) for x in sample]
  missed=v['csv']
  for _,incident in itertools.groupby(enumerate(missed),lambda pair:int(pair[1]['index'])-pair[0]):
   a=[m for _,m in incident];start=int(a[0]['scheduledNs']);end=int(a[-1]['scheduledNs'])
   last=max(int(m['scheduledNs'])+int(m['sqlNs']) for m in a)
   around=sample[bisect.bisect_left(stamps,start-100000000):bisect.bisect_right(stamps,last+100000000)]
   def peakof(k):return max([int(x[k]) for x in around] or [0])
   def change(k):return int(around[-1][k])-int(around[0][k]) if around else ''
   incidents.append([run,start,end,end-start,len(a),len(set(x['scope'] for x in a)),max(int(m['sqlNs']) for m in a),last,peakof('queued'),peakof('pending'),peakof('oldestMs'),peakof('queryNs'),change('gcMs'),change('jitMs'),change('ipcUs'),max([int(x['verified'])-int(x['returned']) for x in around] or [0]),sum(int(x['sqlNs'])-int(x['arrivalSkewNs'])>250000000 for x in a)])
 print(proc,j,record['p99ns'],record['gate'])
for h in handles:h.close()
def resultfile(name,data):table(name,'|'.join(results[0]),[r.values() for r in data])
resultfile('capacity.csv',results)
resultfile('10-OPENING-REPEATABILITY.csv',[r for r in results if r['run'].startswith(('open','syncOpen','start'))])
resultfile('13-DURABLE-CAPACITY-RESULTS.csv',[r for r in results if r['run'].startswith('sync')])
table('12-DATABASE-DURABILITY-SETTINGS.csv','run|serverVersion|fsync|synchronousCommit|fullPageWrites|maxWal|walLevel|isolation|checkpoint|buffers|poolMax|connectionTimeoutMs',dbrows)
table('host.csv','run|OS|version|cpu|logical|freeKiB|diskFree|filesystem|batteryStatus|charge|planHash|cpuPercent|MHz|ACPI|localStart',host)
for a,name in [(scope,'15-PER-INSTRUMENT-RESULTS.csv'),(lane,'lanes.csv')]:table(name,'run|id|offers|observed|p95ns|p99ns|maxns|late',a)
table('lag.csv','run|second|scheduled|observed|backlog|linearBacklog',lags)
table('14-STAGE-LEVEL-LATENCY.csv','run|prefix|p50ns|p99ns|maxns|misses',stages)
table('startup.csv','run|mainUptimeMs|configNs|brokerMs|postgresMs|wiringMs|sidecarMs|mappingMs|assignedMs|scheduledUptimeNs|firstReceiveSampleNs|firstSubmitSampleNs|firstDurableSampleNs|firstVerifiedSampleNs|firstRetiredSampleNs|firstPollNs|firstReturnNs|firstSqlNs|firstPositiveOffsetSampleNs',startup)
table('11-SUSTAINED-LATENCY-INCIDENTS.csv','run|startNs|endNs|spanNs|count|scopes|maxNs|lastVisibilityNs|queuePeak|pendingPeak|oldestMs|queryMaxNs|gcMs|jitMs|ipcUs|verifiedLessReturnedPeak|receiveToSqlMisses',incidents)
table('18-RESOURCE-CONSUMPTION.csv','run|forces|flushUs|cpuMs|callbackBytesPer|gcMs|admitUs|replayUs|sqlUs|ipcUs|nativeUs|selectionUs|validationUs|retireUs|reads|queries|observerUs|ageMs|queue|offsetLag|firstOffsetUs|jitMs|walBytes|firstSQLus|prefixNs|fileReadNs|shaNs|serializeNs|forceNs|moveNs|retireWaitNs|queueFirstNs|collectNs|peakUnconfirmed|peakSpoolBytes|nativeRelationBytes|typedRelationBytes|heap',usage)
table('backlogs.csv','run|first|peakSecond|peakSample|peakDurableLessSql|pending|verifiedLessReturned|returnLessObserved|memory|queue|ageMs|end|drainNs|longestGrowthSeconds|samplesOver64|activePoolPeak',peaks)

import itertools
p=ev/'misses.csv'
if p.stat().st_size>16000000:
 with p.open('r',newline='') as fp:
  head=fp.readline()
  for i in range(100):
   l=fp.readline()
   if not l: break
   with (ev/('misses-%03d.csv'%i)).open('w',newline='') as out:
    out.write(head);out.write(l);out.writelines(itertools.islice(fp,199999))
 p.unlink()
