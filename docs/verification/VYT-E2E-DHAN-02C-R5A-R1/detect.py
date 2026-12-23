"""Reconstruct all misses using SQL visibility intervals, including a passed-p99 control."""
from pathlib import Path
from collections import Counter, defaultdict
import argparse, bisect, csv, itertools, sys
sys.dont_write_bytecode=True
from oracle import check, coordinate

HERE=Path(__file__).resolve().parent
OLD=HERE.with_name('VYT-E2E-DHAN-02C-R5A')
def data(base,file):
    with (base/(file+'.csv')).open(newline='',encoding='utf8') as f:
        yield from csv.DictReader(f)

def group(base,file):
    out=defaultdict(list)
    for r in data(base,file):
        out[r['run']].append(r)
    return out

def clusters(hits,gap):
    current=[]
    for point in hits:
        if current and point[0]-current[-1][0]>gap:
            yield current
            current=[]
        current.append(point)
    if current:
        yield current

def kind(items):
    if len(items)==1:
        return 'isolated'
    if len(set(p[2] for p in items))==1:
        return 'single_scope'
    if items[-1][0]==items[0][0]:
        return 'same_burst'
    return 'shared'

def crossing(due,entry,returned,threshold):
    if entry-due>threshold:
        return 'preConsumer'
    if returned-due>threshold:
        return 'listener'
    return 'postReturn'

def tests():
    check(list(clusters([],1))==[],'empty')
    a=[(1,0,1),(1,1,2),(3,2,1),(10,3,1),(11,4,1),(20,5,3)]
    check([kind(v) for v in clusters(a,2)]==['shared','single_scope','isolated'],'cluster')
    check([kind(v) for v in clusters(a,0)][:2]==['same_burst','isolated'],'burst')
    check([crossing(1,p,q,250) for p,q in [(252,253),(251,252),(251,251)]]==
          ['preConsumer','listener','postReturn'],'boundary')

def generate(base,limit,gap,history=False):
    samples=group(base,'samples')
    trace=defaultdict(list) if history else group(base,'intervals')
    entries=group(base,'transactions')
    types=group(base,'types')
    maps=defaultdict(dict)
    if not history:
        for v in data(base,'permutations'):
            maps[v['run']][int(v['index'])]=int(v['offset'])
    names={v['run']:v for v in data(base,'capacity')}
    for run,spans in itertools.groupby(data(base,'ranges'),lambda r:r['run']):
        if history and run not in ('run1-2','open1-1','syncOpen1-1'):
            continue
        r=names[run]
        rate=int(r['rate'])
        batches=entries[run]
        cut=[int(t['offset']) for t in batches]
        pattern=[int(t['scope']) for t in types[run][:144]]
        perm=maps[run]
        multi=int(r['lanes'])>1
        if multi:
            check(bool(perm) and set(perm)==set(perm.values()),'missing or invalid permutation')
        def hits():
            for span in spans:
                at=int(span['observedNs'])
                lo=int(span['first'])
                if at-coordinate(lo,rate,r['mode'])<=limit:
                    continue
                for i in range(lo,int(span['end'])):
                    scheduled=coordinate(i,rate,r['mode'])
                    if at-scheduled<=limit:
                        break
                    b=batches[bisect.bisect_right(cut,perm.get(i,i))-1]
                    scope=pattern[i%144]
                    if r['mode'] in ('dominant','shift'):
                        scope=i//5%48+1 if i%5==4 else (1 if r['mode']=='dominant' else i//(2*rate)%48+1)
                    stage=crossing(scheduled,int(b['pollNs']),int(b['listenerReturnNs']),limit)
                    yield scheduled,at,scope,stage,i
        seen=0
        for incident in clusters(hits(),gap):
            seen+=len(incident)
            start,end=incident[0][0],incident[-1][0]
            vis=max(p[1] for p in incident)
            stages=Counter(p[3] for p in incident)
            relevant=[s for s in samples[run] if start-120000000<=int(s['atNs'])<=vis+120000000]
            peak=lambda k:max((int(s[k]) for s in relevant),default=-1)
            diff=lambda k:int(relevant[-1][k])-int(relevant[0][k]) if relevant else -1
            jumps=[int(y['selectionNs'])-int(x['selectionNs']) for x,y in zip(relevant,relevant[1:])]
            subset=[v for v in trace[run] if int(v['startNs'])<=vis and int(v['startNs'])+int(v['elapsedNs'])>=start]
            def detail(keys):
                return max((int(x['elapsedNs']) for x in subset if x['phase'] in keys),default='UNKNOWN')
            label='R5A/'+run if history else run
            yield [label,start,end,end-start,len(incident),len(set(p[2] for p in incident)),kind(incident),
                   max(p[1]-p[0] for p in incident),incident[0][3],stages['preConsumer'],stages['listener'],
                   stages['postReturn'],vis,vis-end,peak('pending'),peak('queued'),peak('queryNs'),
                   max(jumps,default=-1),diff('gcMs'),diff('jitMs'),detail({'SAFEPOINT_BEGIN'}),
                   detail({'READ_OPEN','READ_SIZE','READ_CONTENT','READ_CLOSE','FILE_CREATE','FORCE','RENAME','DELETE'}),
                   detail({'REGISTRATION','BATCH_CHECK'}),detail({'TX_TOTAL'}),r['pending'],r['sql'],r['offset'],
                   'no_proven_cause']
        if limit==250000000:
            check(seen==int(r['misses']),run+' deadline completeness')

HEADER='run,startNs,endNs,spanNs,count,scopes,shape,maxNs,firstLateBoundary,byEntry,byReturn,afterReturn,lastVisibilityNs,recoveryFromLastDueNs,peakPending,peakQueue,peakQueryNs,maxSelectionStepNs,gcMs,jitMs,safepointBeginMaxNs,fileMaxNs,ownershipMaxNs,transactionMaxNs,finalPending,finalSQL,finalOffset,attribution'.split(',')

def verify(base,limit=250000000,gap=20000000,write=False):
    tests()
    rows=list(generate(OLD,limit,gap,True))+list(generate(base,limit,gap))
    if limit==250000000 and gap==20000000:
        ref=[r for r in rows if r[0]=='R5A/run1-2']
        check(len(ref)==1 and ref[0][4:6]==[113,48] and ref[0][9:12]==[104,7,2] and ref[0][17]==518761400,'R5A incident')
    name='17-CORRELATED-INCIDENTS'
    if write:
        with (base/(name+'.csv')).open('w',newline='') as f:
            w=csv.writer(f)
            w.writerow(HEADER)
            w.writerows(rows)
    elif limit==250000000 and gap==20000000:
        check(list(data(base,name))==[dict(zip(HEADER,map(str,r))) for r in rows],'incident mismatch')
    else:
        out=csv.writer(sys.stdout)
        out.writerow(HEADER)
        out.writerows(rows)
    return len(rows)

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--threshold-ns',type=int,default=250000000)
    parser.add_argument('--gap-ns',type=int,default=20000000)
    parser.add_argument('--assemble',type=Path)
    args=parser.parse_args()
    check(args.threshold_ns>0 and args.gap_ns>=0,'negative cutoff')
    if args.assemble and (args.assemble.resolve()==HERE or args.threshold_ns!=250000000 or args.gap_ns!=20000000):
        raise ValueError('Use a separate output path with the frozen thresholds')
    print('clusters',verify(args.assemble or HERE,args.threshold_ns,args.gap_ns,bool(args.assemble)),file=sys.stderr)
