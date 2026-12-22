from pathlib import Path
import csv,sys,hashlib,subprocess,math,bisect
from collections import Counter, defaultdict
here=Path(__file__).resolve().parent
def rows(file):
    for path in (sorted(here.glob('misses*.csv')) if file=='misses.csv' else [here/file]):
        with path.open(encoding='utf-8',newline='') as f:
            yield from csv.DictReader(f)

def byrun(file):
    return {r['run']:r for r in rows(file)}

def percentile(a,n):
    return a[(len(a)*n+999)//1000-1]

def check(v,label):
    if not v:
        raise ValueError(label)

def coordinate(i,rate,mode):
    index=i-i%64 if mode=='burst' else i
    return index*1_000_000_000//rate

def due(t,rate,mode,n):
    # ceil converts exclusive nanosecond cutoff to number of nominal coordinates
    k=(t*rate+999_999_999)//1_000_000_000
    return min(n,64*((k+63)//64) if mode=='burst' else k)

def growth(a):
    w=min(10,len(a)//2)
    if not w:
        return None
    return (sum(a[-w:])-sum(a[:w]))/w

def numeric(r):
    return (int(r['p99ns'])<=250_000_000 and r['growth']!='INSUFFICIENT'
            and float(r['growth'])<=64)

def validate(r,stats):
    n=int(r['scheduled'])
    check(n==int(r['rate'])*int(r['seconds']),'coordinates')
    for key in ('received','offered','submitted','durable','verified','retired','sql','offset','returned'):
        check(int(r[key])==n,key)
    for key in ('refused','order','quarantine','pending','dropped','duplicates'):
        check(int(r[key])==0,key)
    check(r['gap']=='false','coverage')
    for key in ('p50ns','p95ns','p99ns','p999ns','maxns','misses','typed','windows','growth','scopes','sqlLate'):
        check(str(r[key])==str(stats[key]),key)
    check(stats['scopes']==48,'missing instrument')
    check(stats['windows']>0 and 2*stats['windows']<=int(r['seconds']),'overlapping windows')
    if r['run'].startswith('sync'):
        for key in ('fsync','sync','fpw'):
            check(r[key]=='on',key)
    check(r['gate']==('PASS' if numeric(r) else 'FAILED'),'gate')

def recalc(r,groups,types,missed):
    n,rate,seconds=[int(r[k]) for k in ('scheduled','rate','seconds')]
    mode=r['mode']
    pattern=[]
    cycle=defaultdict(list)
    raw={}
    for t in types:
        i,k,c=[int(t[key]) for key in ('index','scope','code')]
        if i<144:
            pattern.append(k)
        cycle[k].append(c)
        raw[i]=(k,c)
    check(len(pattern)==144 and len(cycle)==48,'incomplete roster')
    order=sorted(cycle)
    check(order==list(range(1,49)),'roster')
    for codes in cycle.values():
        check(len(codes)>=16 and codes[:16].count(6)==1,'transitions')
    visits=Counter()
    scopes=defaultdict(list)
    lanes=defaultdict(list)
    lag=[]
    all_times=[]
    times=[]
    end=seconds*1_000_000_000
    typed=late=0
    hits=[]
    for g in groups:
        begin,stop,at=[int(g[k]) for k in ('first','end','observedNs')]
        check(begin==len(times) and begin<stop<=n,'order or duplicate range')
        for i in range(begin,stop):
            if mode in ('dominant','shift'):
                k=(i//5)%48+1 if i%5==4 else (1 if mode=='dominant' else i//(rate*2)%48+1)
            else:
                k=pattern[i%144]
            code=cycle[k][visits[k]%16]
            if i in raw:
                check(raw[i]==(k,code),'schedule pattern')
            visits[k]+=1
            typed+=1+(code==6)
            scheduled=coordinate(i,rate,mode)
            latency=at-scheduled
            check(latency>=0,'future credit')
            times.append(at)
            all_times.append(latency)
            scopes[k].append(latency)
            lanes[i%int(r['lanes'])].append(latency)
            if latency>250_000_000:
                hits.append((i,k,scheduled,latency))
            late+=at>=end
    check(len(times)==n,'missing SQL')
    check(hits==[tuple(int(x[k]) for k in ('index','scope','scheduledNs','sqlNs')) for x in missed],'misses')
    times.sort()
    for j in range(1,seconds+1):
        cut=j*1_000_000_000
        lag.append(due(cut,rate,mode,n)-bisect.bisect_left(times,cut))
    p=sorted(all_times)
    stats=dict(zip(('p50ns','p95ns','p99ns','p999ns','maxns'),[percentile(p,t) for t in (500,950,990,999,1000)]))
    stats.update(misses=len(hits),typed=typed,scopes=len(scopes),windows=min(10,seconds//2),
                 growth=growth(lag),sqlLate=late,firstNs=all_times[0],endBacklog=lag[-1],
                 recoveryNs=max(0,times[-1]-end))
    return stats,lag,scopes,lanes

def negatives():
    stats=dict(p50ns=1,p95ns=2,p99ns=250000000,p999ns=4,maxns=5,misses=1,typed=100,
               windows=5,growth=0.0,scopes=48,sqlLate=1)
    r=dict(stats,run='sync-test',scheduled=100,rate=10,seconds=10,gate='PASS',gap='false',
           fsync='on',sync='on',fpw='on')
    for k in ('received','offered','submitted','durable','verified','retired','sql','offset','returned'):
        r[k]=100
    for k in ('refused','order','quarantine','pending','dropped','duplicates'):
        r[k]=0
    validate(r,stats)
    for key in ('scheduled','misses','scopes','p99ns','typed','sql','offset','growth','windows','fpw','sync','fsync','duplicates'):
        try:
            validate(dict(r,**{key:-1}),stats)
        except ValueError:
            continue
        raise AssertionError(key)
    check(not numeric(dict(r,p99ns=250000001)),'rounding')
    check(growth([7]) is None and growth([0]*5+[65]*5)==65,'short comparison')
    check(due(10**9,1030,'burst',10300)==1088!=1030,'burst negative')
