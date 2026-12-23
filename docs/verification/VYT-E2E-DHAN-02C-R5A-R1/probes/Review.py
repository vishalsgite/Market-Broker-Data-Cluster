from collections import Counter
from pathlib import Path
import csv
base=Path(__file__).resolve().parents[2] if '__file__' in globals() and __file__!='<stdin>' else Path('docs/verification')
a,b=[base/('VYT-E2E-DHAN-02C-'+x) for x in ('R4.2','R5A')]
def get(name,run=None,d=b):
 with (d/(name+'.csv')).open(newline='') as f:
  return [r for r in csv.DictReader(f) if run is None or r['run']==run]
for run in ['open1-1','syncOpen1-1','run1-2']:
 c,=get('capacity',run)
 samples=get('samples',run)
 scopes=get('scopes',run)
 early=get('early',run)
 attr=get('attribution',run)
 groups=get('ranges',run)
 misses=get('misses',run)
 types=get('types',run)
 tx=get('transactions',run)
 bounds={}
 origin=int(tx[0]['offset'])
 for t in tx:
  i=int(t['offset'])-origin
  for j in range(i,i+int(t['size'])): bounds[j]=(int(t['pollNs']),int(t['listenerReturnNs']))
 lat=[];hits=[];why=Counter()
 for g in groups:
  for i in range(int(g['first']),int(g['end'])):
   at=(i//64*64 if c['mode']=='burst' else i)*10**9//int(c['rate'])
   v=int(g['observedNs'])-at
   k=int(types[i%144]['scope'])
   if i<len(early):assert v==int(early[i]['sqlNs'])
   lat.append(v)
   if v>250000000:
    p,r=bounds[i]
    why['poll' if p>at+250000000 else 'listener' if r>at+250000000 else 'after']+=1
    hits.append((i,k,at,v))
 assert hits==[tuple(int(row[x]) for x in ('index','scope','scheduledNs','sqlNs')) for row in misses]
 assert [why[x] for x in ('poll','listener','after')]==[sum(int(row[x]) for row in attr) for x in ('lateByPoll','lateByReturnOnly','lateAfterReturnOnly')]
 print(run,len(lat),sorted(lat)[(99*len(lat)+99)//100-1],max(lat),len(hits),hits[0][2],hits[-1][2],len({h[1] for h in hits}),why,'scope p99 failures',sum(int(s['p99ns'])>250000000 for s in scopes))
 if run=='run1-2':
  prev=0
  for x in samples:
   if 48100000000<int(x['atNs'])<49000000000:print(*(x[k] for k in ['atNs','durable','verified','pending','gcMs','jitMs']),int(x['selectionNs'])-prev)
   prev=int(x['selectionNs'])
for d in (a,b):
 print(d.name,[(s['run'],s['p99ns'],s['misses'],s['growth']) for s in get('capacity',d=d) if 'open' in s['run'].lower() or s['run']=='syncLong-2'])
 print([(s['process'],s.get('batteryStatus')) for s in get('host',d=d) if 'Long' in str(s)] if 'process' in get('host',d=d)[0] else get('host',d=d)[-1])
r,=get('20-RESOURCE-CONSUMPTION','syncLong-2')
print(r['forces'],r['selectionUs'],r['fileReadNs'],int(r['fileReadNs'])/int(r['selectionUs'])/1000)
