from pathlib import Path as P
import sys, csv, json, hashlib
sys.dont_write_bytecode=True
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
processes=[x['process'] for x in csv.DictReader((P(__file__).resolve().parents[1]/'commands.csv').open())]
processes.extend(x['process'] for x in csv.DictReader((P(__file__).resolve().parents[1]/'supplement.csv').open()))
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
  for size in [1,16,32,64,128,256,512,1024]:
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
resultfile('13-COLD-OPENING-REPEATABILITY.csv',[r for r in results if r['run'].startswith(('open','syncOpen','before','profileBefore','screen','trace'))])
resultfile('15-DURABLE-CAPACITY.csv',[r for r in results if r['run'].startswith('sync')])
table('database.csv','run|serverVersion|fsync|synchronousCommit|fullPageWrites|maxWal|walLevel|isolation|checkpoint|buffers|poolMax|connectionTimeoutMs',dbrows)
table('host.csv','run|OS|version|cpu|logical|freeKiB|diskFree|filesystem|batteryStatus|charge|planHash|cpuPercent|MHz|ACPI|localStart',host)
for a,name in [(scope,'16-PER-INSTRUMENT-LATENCY.csv'),(lane,'lanes.csv')]:table(name,'run|id|offers|observed|p95ns|p99ns|maxns|late',a)
table('lag.csv','run|second|scheduled|observed|backlog|linearBacklog',lags)
table('06-FIRST-USE-TRANSACTION-RESULTS.csv','run|prefix|p50ns|p99ns|maxns|misses',stages)
table('startup.csv','run|mainUptimeMs|configNs|brokerMs|postgresMs|wiringMs|sidecarMs|mappingMs|assignedMs|scheduledUptimeNs|firstReceiveSampleNs|firstSubmitSampleNs|firstDurableSampleNs|firstVerifiedSampleNs|firstRetiredSampleNs|firstPollNs|firstReturnNs|firstSqlNs|firstPositiveOffsetSampleNs',startup)
table('incidents.csv','run|startNs|endNs|spanNs|count|scopes|maxNs|lastVisibilityNs|queuePeak|pendingPeak|oldestMs|queryMaxNs|gcMs|jitMs|ipcUs|verifiedLessReturnedPeak|receiveToSqlMisses',incidents)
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

def read(p):
 with p.open(newline='',encoding='utf8') as f:return list(csv.DictReader(f))

power=[]; observations=[]
for monitor in (['controlWatch'] if sys.argv[3:] else ['controlWatch','monitor1','monitor2','monitor3']):
 for line in log(monitor).splitlines():
  if not line:continue
  if line.startswith('POWER,'):power.append(line.split(',')[1:])
  else:observations.append(line.split(','))
table("process.csv","run|elapsedS|process|rssBytes|peakKiB|cpuMs|writeBytes",observations)
table("power.csv","run|elapsedS|power|fraction",power)

coord=[];stages=[]; hist=[]; physical=[]; permutations=[]; calls=[]
for name in (sys.argv[3:] or processes):
 for l in log(name).splitlines():
  x=l.split()
  if not x: continue
  if x[0] in ('CLAIM','OBSERVE'):coord.append([name,*x] if x[0]=='OBSERVE' else [name,*x,'true'])
  if x[0]=='PHYSICAL':physical.append([name+'-'+x[1],x[2]])
 for suffix,items in [('intervals',stages),('hist',hist)]:
  file=work/(name+'.'+suffix)
  if file.exists():
   for x in csv.reader(file.open()):items.append([name+'-'+x[0],*x[1:]])
 bundle=[r for r in results if r['run'].rsplit('-',1)[0]==name]
 for r in bundle:
  path=work/(r['run']+'.permutation')
  if int(r['lanes'])>1:
   for x in csv.reader(path.open()):permutations.append([r['run'],*x])
 file=work/(name+'.rust')
 if not file.exists():continue
 i=0
 raw=file.read_text().splitlines()
 for r in bundle:
  j=0
  while j<int(r['scheduled']):
   prefix,pos,size,ready,send,end,ok=raw[i].split()
   i+=1
   assert prefix=='GROUP_NS' and ok=='1' and 0<int(ready)<=int(send)<=int(end)
   calls.append([r['run'],pos,size,ready,int(send)-int(ready),int(end)-int(send)])
   j+=int(size)
  assert j==int(r['scheduled'])
 if name=='syncLong1':
  # The completed warmup is separate. The measured offer window failed at the
  # post-drain assertion, before SQL visibility export. Never merge trials.
  incomplete=[]
  assert len(bundle)==1 and bundle[0]['mode']=='warm'
  for line in raw[i:]:
   prefix,pos,size,ready,send,end,ok=line.split()
   assert prefix=='GROUP_NS' and ok=='1' and 0<int(ready)<=int(send)<=int(end)
   incomplete.append([pos,size,ready,int(send)-int(ready),int(end)-int(send)])
  assert sum(int(v[1]) for v in incomplete)==926764
  table('failed-native.csv','firstFrame|count|decodeNs|prepareSendNs|sendAndConfirmNs',incomplete)
 else:
  assert i==len(raw)

table("coordination.csv","process|boundary|generation|elapsedNs|accepted",coord)
table("intervals.csv","run|phase|startNs|elapsedNs|coordinate|queueNs",stages)
table("histograms.csv","run|phase|count|sumNs|maxNs|le100us|le500us|le1ms|le2ms|le5ms|le10ms|le20ms|le50ms|le100ms|le250ms|le500ms|over500ms",hist)
table("native.csv","run|firstFrame|count|decodeNs|prepareSendNs|sendAndConfirmNs",calls)
table("physical.csv","run|endMinusBase",physical)
table("permutations.csv","run|offset|index",permutations)
table("14-SUSTAINED-CAPACITY.csv",'|'.join(results[0]),[r.values() for r in results if r['seconds']==900])

def groupRows(file):
 groups=defaultdict(list)
 for row in read(ev/(file+'.csv')):groups[row['run']].append(row)
 return groups
span=groupRows('ranges'); batches=groupRows('transactions')
perm=defaultdict(dict)
for run,offset,index in permutations:perm[run][int(offset)]=int(index)
breakdown=[]
for row in read(ev/'capacity.csv'):
 run=row['run']
 n=int(row['scheduled']);rate=int(row['rate'])
 observed=[0]*n
 for segment in span[run]:
  a,b=int(segment['first']),int(segment['end'])
  observed[a:b]=[int(segment['observedNs'])]*(b-a)
 windows=[[0]*10 for _ in range(int(row['seconds']))]
 for batch in batches[run]:
  poll=int(batch['pollNs']);ret=int(batch['listenerReturnNs']);idx=int(batch['offset'])
  for offset in range(idx,idx+int(batch['size'])):
   i=perm[run].get(offset,offset)
   due=(i-i%64 if row['mode']=='burst' else i)*10**9//rate
   late=observed[i]-due>250000000
   w=windows[due//10**9]
   w[0]+=1
   w[1]+=late
   if late:w[2 if poll-due>250000000 else 3 if ret-due>250000000 else 4]+=1
   for k,t in enumerate([poll-due,ret-poll,ret-due,observed[i]-ret,observed[i]-due],5):w[k]=max(w[k],t)
 assert sum(x[1] for x in windows)==int(row['misses'])
 breakdown.extend([run,i,*w] for i,w in enumerate(windows))
table("attribution.csv","run|secondFromZero|scheduled|misses|lateByPoll|lateByReturnOnly|lateAfterReturnOnly|maxToPollNs|maxListenerNs|maxToReturnNs|maxPositiveReturnToVisibleNs|maxToVisibleNs",breakdown)
