"""Offline evidence and numerical qualification. Neither mode executes services."""
import sys
sys.dont_write_bytecode=True
from oracle import *
from itertools import groupby

root=here.parents[2]
def git(*args):
    return subprocess.check_output(['git',*args],cwd=root).decode().strip()

def digest(p):
    return hashlib.sha256(p.read_bytes().replace(b'\r\n',b'\n')).hexdigest()

def manifest(file,source):
    files=set()
    for line in (here/file).read_text().splitlines():
        key,name=line.split('  ',1)
        check(name not in files and digest(source/name)==key,name)
        files.add(name)
    return files

def test_cases(items):
    return Counter((x['Suite'].replace('\\','/'),x['Case'],x['Occurrence']) for x in items)

def retained(old,new):
    check(not old-new,'missing occurrence')

def streams(file):
    for n,g in groupby(rows(file),lambda x:x['run']):
        yield n,list(g)

def verify():
    check(not sys.flags.optimize,'Python optimization disabled')
    pin=(here/'baseline.txt').read_text().strip()
    check(pin=='81d5c3bd55ba245c380972619bfd994a37e44584' and git('rev-list','--count','HEAD..'+pin)=='0','baseline')
    check(manifest('checksums.sha256',here)=={p.relative_to(here).as_posix() for p in here.rglob('*')
          if p.is_file() and p.name!='checksums.sha256' and '__pycache__' not in p.parts},'inventory')
    check(manifest('inputs.sha256',root)=={p for p in git('ls-files').splitlines() if p.startswith(
        ('rust/','src/','flink-datalake/src/','.mvn/')) or p in ('pom.xml','flink-datalake/pom.xml')},'input list')
    fingerprint='0527ca86a6007a9b49676f803535ceb81b9b0bc2a6377908bb961807ea79a980'
    check(digest(here/'inputs.sha256')==fingerprint,'source fingerprint')
    delta={r['Path']:r['SHA256'] for r in rows('23-CHANGED-FILE-INVENTORY.csv')}
    check(set(delta)==set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines()),'paths')
    check(all(digest(root/p)==v for p,v in delta.items()),'implementation hash')
    check(not git('diff','--name-only',pin,'HEAD','docs/verification',':(exclude)'+here.relative_to(root).as_posix()),'historical changes')
    print('Source integrity VERIFIED',fingerprint)
    cases=list(rows('20-COMPLETE-TEST-INVENTORY.csv'))
    for module in ['main','flink','rust']:
        file=module+'-tests.csv'
        old=test_cases(rows('../VYT-E2E-DHAN-02C-R5A/'+file))
        new=test_cases(rows(file))
        retained(old,new)
        check(new==test_cases(x for x in cases if x['Module']==module),'occurrences')
        print(module, sum(old.values()),'retained, total',sum(new.values()))
    check(len(cases)==1450 and all(x['Status']=='PASS' for x in cases),'test outcomes')
    negatives()
    for invalid in [lambda: retained(Counter(a=2),Counter(a=1)),
                    lambda: check(hashlib.sha256(b'changed').hexdigest()==fingerprint,'tamper')]:
        try:
            invalid()
        except ValueError:
            continue
        raise AssertionError('invalid evidence accepted')
    observed=(here/'observed.txt').read_text()
    for marker in ['RECEIPTS originals=315 negatives=16973','RESULT kite=127 mutations=121 prefixes=207 dhan=7 byte_mutations=154',
                   'CUSTODY frames=6 physical=12 duplicate=3 sql=9 components=8 offset=12 pending=0']:
        check(marker in observed,marker)
    print('Inventory integrity and negative controls VERIFIED')
    prior=list(rows('../VYT-E2E-DHAN-02C-R5A/24-REQUIREMENT-TRACEABILITY.csv'))
    current=list(rows('21-REQUIREMENT-TRACEABILITY.csv'))
    check(current[:len(prior)]==prior and len(current)==len(prior)+12,'traceability')
    check([r['ID'] for r in current[len(prior):]]==[f'R5A-R1-{i:02}' for i in range(1,8)]+
          [f'P{i:02}' for i in range(1,6)],'R1 requirements')
    rotations=list(rows('rotations.csv'))
    check(len(rotations)==101,'rotation count')
    for i,x in enumerate(rotations,1):
        check(int(x['generation'])==i and int(x['contenders'])==(10 if i<=5 else 1)
              and int(x['winnerNs'])>0,'rotation')
    commands={x['process']:x for x in rows('commands.csv')}
    check(digest(here/'commands.csv')=='1508aa33edd2846c1a94ab4d6a1170b9f9d036f0384626247d652c0b2f47bf41','command freeze')
    for x in rows('freeze.csv'):
        check(digest(here/x['file'])==x['normalizedSHA256'],x['file'])
    checks=list(rows('coordination.csv'))
    commands.update({x['process']:x for x in rows('supplement.csv')})
    check(digest(here/'freeze.csv')=='ac5ce57c455ec85a9fe7ebde107cf4b3c6342682865881a74b90a935c75df4ff','freeze')
    check([r['process'] for r in rows('supplement.csv')]==['syncLong1Retry'],'separate fresh retry')
    for n,proc in commands.items():
        if proc['phase']=='R4.2':
            continue
        calls=[c for c in checks if c['process']==n]
        check(len(calls)>1 and calls[0]['boundary']=='CLAIM' and all(c['generation']=='1' and
              int(c['elapsedNs'])>0 and c['accepted']=='true' for c in calls),'coordination '+n)
    for build in ['R5A','R1']:
        cache=[x for x in rows('11-REDIS-COORDINATION-RESULTS.csv') if x['build']==build]
        check(len(cache)==8 and {r['reader'] for r in cache}==
             {k+str(f) for k in ('cold','warm') for f in (240,500,1000,1030)},'cache matrix')
        for r in cache:
            n=int(r['rate'])*5
            check(n==int(r['scheduled'])==int(r['pins'])==int(r['batchChecks'])==
                 int(r['accepted'])+int(r['stale']) and int(r['errors'])==0,'cache preflights')
        trials=[x for x in rows('faults.csv') if x['build']==build]
        check(len({x['barrier'] for x in trials})==len(trials)==14 and all(int(x['pendingEnd'])==0 and
              int(x['cumulativePhysical'])==(i+1)*126 for i,x in enumerate(trials)),'injection reconciliation')
    def controls(source):
        for r in rows(source+'.csv'):
            yield r
    raw={k:list(controls(k)) for k in ('buffers','reads','opens','codecs')}
    for x in rows('storage-costs.csv'):
        field=x['phase']+'Ns'
        if x['source']=='buffers':
            field=dict(seal='writeForceCloseNs',combined='readTotalNs',size='sizeBeforeNs',
                       secondSize='sizeAfterNs').get(x['phase'],field)
        elif x['source']=='reads' and x['phase']=='total':
            field='totalAfterSealNs'
        v=sorted(int(r[field]) for r in raw[x['source']] if
                  r.get('fixture',r.get('build'))==x['fixture'] and
                  r.get('mode',r.get('method','paired'))==x['method'])
        check(len(v)==int(x['count']) and all(percentile(v,p)==int(x[k]) for p,k in
              [(500,'p50ns'),(950,'p95ns'),(990,'p99ns'),(1000,'maxns')]),'storage')
    print('Recorded ownership, storage, counterexamples and cache accounting VERIFIED')
    capacity=byrun('capacity.csv')
    ms=iter(rows('misses.csv'))
    head=next(ms,None)
    tasks={r['process']+'-'+str(j):spec for r in commands.values()
           for j,spec in enumerate(r['args'].split()[1:],1)}
    failure=list(rows('failed-drain.csv'))
    check(len(failure)==1 and failure[0]['run']=='syncLong1-2' and failure[0]['gate']=='FAILED','adverse trial retained')
    check(tasks.pop('syncLong1-2')=='mixed/1030/900/1','failed workload')
    for r in commands.values():
        check(r['args'].startswith('48 '),'roster command')
    failure=failure[0]
    check(int(failure['scheduled'])==int(failure['offered'])==927000 and
          all(failure[k]=='926764' for k in ('verified','retired','consumerCompleted')) and
          int(failure['refused'])==236 and failure['observedP99']=='UNAVAILABLE','adverse accounting')
    blocks=list(rows('failed-native.csv'))
    check(sum(int(r['count']) for r in blocks)==926764,'failed acknowledgement record')
    cursor=2501
    jumps=[]
    for b in blocks:
        if int(b['firstFrame'])!=cursor:
            jumps.append((cursor,int(b['firstFrame'])))
        cursor=int(b['firstFrame'])+int(b['count'])
    check(jumps==[(105491,105727)] and cursor==929501,'failed group discontinuity')
    check([int(x['frame']) for x in rows('refusal-window.csv')]==list(range(*jumps[0])),'inferred missing range')
    check(any(r['run']=='syncLong1-2' and r['phase']=='WRITE_CLOSE' and
              int(r['elapsedNs'])==732597000 and int(r['coordinate'])==104947 for r in rows('intervals.csv')),'stall')
    check([r['process'] for r in rows('supplement.csv')]==['syncLong1Retry'] and
          tasks.get('syncLong1Retry-2')=='mixed/1030/900/1','recovery attempt')
    check(set(capacity)==set(tasks),'trial inventory')
    proof=(here/'aborted-observations.txt').read_text().splitlines()
    check(any(s.startswith('EFFECTIVE 14.10|on|on|on|') for s in proof)
          and any(s.startswith('PROOF 927000 926764 926764 926764 ') for s in proof)
          and proof[-1].endswith('unexpected physical log end'),'incomplete attempt')
    # Conditional on a single consecutive input gap, never impute a SQL time.
    pattern=[r['scope'] for r in rows('types.csv') if r['run']=='syncLong1-1' and int(r['index'])<144]
    check(len(pattern)==144,'roster cycle')
    for slot in rows('refusal-window.csv'):
        i=int(slot['frame'])-2501
        check(int(slot['index'])==i and int(slot['scheduledNs'])==i*10**9//1030 and
              slot['scope']==pattern[i%144],'refusal coordinates')
    batches=list(rows('failed-listener.csv'))
    offsets=[int(q['startOffset']) for q in batches]+[2500+int(failure['consumerCompleted'])]
    check(len(batches)==34087 and offsets[0]==2500,'failed listener inventory')
    lower=[]
    for batch,a,b in zip(batches,offsets,offsets[1:]):
        check(0<b-a<=64 and int(batch['elapsedNs'])>0,'failed listener offsets')
        t=int(batch['entryNs'])
        for off in range(a,b):
            i=off-2500+(236 if off>=105490 else 0)
            scheduled_ns=i*10**9//1030
            if t-scheduled_ns>250000000:
                lower.append([str(i),str(off),pattern[i%144],str(scheduled_ns),str(t),str(t-scheduled_ns)])
    check(len(lower)==657 and lower==[list(r.values()) for r in rows('failed-late-by-entry.csv')],
          'late by entry lower bound')
    print('Incomplete attempt: refusal count inferred from drain, conditional entry bounds VERIFIED')
    db=byrun('database.csv')
    physical=byrun('physical.csv')
    native=Counter()
    for call in rows('native.csv'):
        check(1<=int(call['count'])<=64 and int(call['firstFrame'])>0 and
              all(int(call[k])>=0 for k in ['decodeNs','prepareSendNs','sendAndConfirmNs']),'native')
        native[call['run']]+=int(call['count'])
    for file,keep in [('13-COLD-OPENING-REPEATABILITY.csv', lambda x:x['mode']=='burst' and x['seconds']=='10'),
                      ('14-SUSTAINED-CAPACITY.csv', lambda x:x['seconds']=='900'),
                      ('15-DURABLE-CAPACITY.csv', lambda x:x['run'].startswith('sync'))]:
        check(list(rows(file))==[r for r in capacity.values() if keep(r)],file)
    early=streams('early.csv')
    grouped=streams('06-FIRST-USE-TRANSACTION-RESULTS.csv')
    lane=streams('lanes.csv')
    def check_group(group,oracle):
        check(len(group)==len(oracle) and set(int(r['id']) for r in group)==set(oracle),'ids')
        for a in group:
            times=sorted(oracle[int(a['id'])])
            check(len(times)==int(a['offers'])==int(a['observed']) and percentile(times,990)==int(a['p99ns'])
                  and percentile(times,950)==int(a['p95ns']) and times[-1]==int(a['maxns'])
                  and sum(t>250000000 for t in times)==int(a['late']),'scope or lane')
    ranges=streams('ranges.csv')
    types=streams('types.csv')
    tx=streams('transactions.csv')
    scope=streams('16-PER-INSTRUMENT-LATENCY.csv')
    lags=streams('lag.csv')
    failed=['syncLong1-2']
    measured=[]
    preferences=[]
    for n,r in capacity.items():
        spec='/'.join(r[k] for k in ('mode','rate','seconds','lanes'))
        if n in tasks:
            check(tasks[n]==spec,'command')
        g,t,b,s,l=[next(i) for i in (ranges,types,tx,scope,lags)]
        check(all(pair[0]==n for pair in (g,t,b,s,l)),'trace order')
        pending=[]
        while head and head['run']==n:
            pending.append(head)
            head=next(ms,None)
        stats,lag,sc,la=recalc(r,g[1],t[1],pending)
        del pending
        validate(r,stats)
        check([int(x['backlog']) for x in l[1]]==lag,'lag')
        for x in l[1]:
            scheduled=due(int(x['second'])*10**9,int(r['rate']),r['mode'],int(r['scheduled']))
            check(scheduled==int(x['scheduled'])==int(x['backlog'])+int(x['observed']),'cutoff')
        check(len(s[1])==48 and len(sc)==48,'roster')
        check_group(s[1],sc)
        l1,initial,prefix=next(lane),next(early),next(grouped)
        check(all(q[0]==n for q in [l1,initial,prefix]),'run order')
        check_group(l1[1],la)
        times=[]
        for item in g[1]:
            times.extend([int(item['observedNs'])]*(min(int(item['end']),1024)-int(item['first'])))
            if len(times)>=1024:
                break
        check(len(initial[1])==len(times)==1024,'missing opening trace')
        for i,item in enumerate(initial[1]):
            q=coordinate(i,int(r['rate']),r['mode'])
            check(int(item['index'])==i and int(item['scheduledNs'])==q and
                  int(item['sqlNs'])==times[i]-q,'early coordinate')
        check([int(item['prefix']) for item in prefix[1]]==[1,16,32,64,128,256,512,1024],'prefix')
        for item in prefix[1]:
            v=sorted(int(t['sqlNs']) for t in initial[1][:int(item['prefix'])])
            check(percentile(v,500)==int(item['p50ns']) and percentile(v,990)==int(item['p99ns'])
                  and v[-1]==int(item['maxns']) and int(item['misses'])==sum(t>250000000 for t in v),'first use')
        proc=commands[n.rsplit('-',1)[0]]
        if proc['phase'] not in ('R4.2','R5A'):
            check(int(physical[n]['endMinusBase'])==int(r['offset']),'physical')
            if proc['profile']=='trace':
                check(native[n]==int(r['sql']),'native accounting')
        k=0
        for batch in b[1]:
            check(k==int(batch['offset']) and int(batch['pollNs'])<=int(batch['listenerReturnNs']),'consumer batch')
            k+=int(batch['size'])
        check(k==int(r['offset']),'offset reconciliation')
        check([db[n][k] for k in ['fsync','synchronousCommit','fullPageWrites']]==[r[k] for k in ['fsync','sync','fpw']],'effective settings')
        if proc['phase']=='mandatory' and r['mode']!='warm':
            if not numeric(r):
                failed.append(n)
            scopes=sum(int(x['p99ns'])>250000000 for x in s[1])
            measured.append([n,r['scheduled'],r['sql'],r['typed'],r['misses'],str(scopes),r['p99ns'],
                             r['growth'],'VERIFIED' if numeric(r) else 'FAILED'])
            def goal(k,limit):
                preferences.append([n,k,r[k],str(limit),'VERIFIED' if int(r[k])<=limit else 'FAILED'])
            if r['seconds']=='10':
                goal('p99ns',100000000)
            elif r['seconds']=='900' and r['fsync']=='on':
                goal('p99ns',100000000)
                goal('p999ns',150000000)
                goal('maxns',250000000)
            elif r['mode'] in ('hot','burst') or r['lanes']=='4':
                goal('p99ns',75000000)
            elif r['mode']=='mixed':
                goal('p50ns',25000000)
                goal('p95ns',50000000)
                goal('p99ns',50000000)
            if r['seconds']=='900':
                goal('misses',0)
    measured.append([failure['run'],failure['scheduled'],failure['consumerCompleted']]+['UNAVAILABLE']*5+['FAILED'])
    check([list(x.values()) for x in rows('mandatory.csv')]==measured,'mandatory attempt verdicts')
    check([list(x.values()) for x in rows('preferred.csv')]==preferences,'separate optimization objectives')
    check(head is None,'extra miss rows')
    for trace in (ranges,types,tx,scope,lags,early,grouped,lane):
        check(next(trace,None) is None,'extra evidence')
    import detect
    print('Clusters including three historic controls',detect.verify(here))
    print('Evidence completeness FAILED for the recorded syncLong1-2 export. Retained mandatory failure.')
    print('Recomputed exported measurements VERIFIED. Mandatory failures',failed)
    print('Other failed gates', [n for n,r in capacity.items() if n not in failed and not numeric(r)])
    print('Offline only. Runtime not executed. Production qualification BLOCKED.')
    return failed

if __name__=='__main__':
    if sys.argv[1:] not in ([],['integrity'],['qualification']):
        raise SystemExit('use integrity or qualification')
    failures=verify()
    if sys.argv[1:]==['qualification']:
        print('Mandatory qualification', 'FAILED' if failures else 'VERIFIED')
        print('Live deployment BLOCKED by external fencing and independent-host gaps')
        raise SystemExit(2 if failures else 3)
