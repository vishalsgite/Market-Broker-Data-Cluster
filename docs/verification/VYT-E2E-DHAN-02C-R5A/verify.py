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
    check(pin=='f2cf6b6879d9267f81992bbbfbb39a97c5b00d34' and git('rev-list','--count','HEAD..'+pin)=='0','baseline')
    check(manifest('checksums.sha256',here)=={p.relative_to(here).as_posix() for p in here.rglob('*')
          if p.is_file() and p.name!='checksums.sha256' and '__pycache__' not in p.parts},'inventory')
    check(manifest('inputs.sha256',root)=={p for p in git('ls-files').splitlines() if p.startswith(
        ('rust/','src/','flink-datalake/src/','.mvn/')) or p in ('pom.xml','flink-datalake/pom.xml')},'input list')
    fingerprint='9868906d4abe42607f946a0dc44e04edd0a76b40860f567804d8f744167abd2d'
    check(digest(here/'inputs.sha256')==fingerprint,'source fingerprint')
    delta={r['Path']:r['SHA256'] for r in rows('26-CHANGED-FILE-INVENTORY.csv')}
    check(set(delta)==set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines()),'paths')
    check(all(digest(root/p)==v for p,v in delta.items()),'implementation hash')
    check(not git('diff','--name-only',pin,'HEAD','docs/verification',':(exclude)'+here.relative_to(root).as_posix()),'historical changes')
    print('Source integrity VERIFIED',fingerprint)
    cases=list(rows('23-COMPLETE-TEST-INVENTORY.csv'))
    for module in ['main','flink','rust']:
        file=module+'-tests.csv'
        old=test_cases(rows('../VYT-E2E-DHAN-02C-R4.2/'+file))
        new=test_cases(rows(file))
        retained(old,new)
        check(new==test_cases(x for x in cases if x['Module']==module),'occurrences')
        print(module, sum(old.values()),'retained, total',sum(new.values()))
    check(len(cases)==1444 and all(x['Status']=='PASS' for x in cases),'test outcomes')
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
    prior=list(rows('../VYT-E2E-DHAN-02C-R4.2/20-REQUIREMENT-TRACEABILITY.csv'))
    current=list(rows('24-REQUIREMENT-TRACEABILITY.csv'))
    check(current[:len(prior)]==prior and len(current)==len(prior)+14,'traceability')
    check(len(list(rows('16-CROSS-PROCESS-FAILURE-MATRIX.csv')))==40,'scenario list')
    stress=list(rows('17-CONCURRENT-OWNERSHIP-STRESS.csv'))
    for run in ['targeted','smoke5','final']:
        trials=[x for x in stress if x['series']==run]
        check([int(x['generation']) for x in trials]==list(range(1,102)),'monotonic generation')
        for i,x in enumerate(trials):
            check(int(x['applicants'])==(10 if i<5 else 1) and int(x['acquired'])==1
                  and int(x['blocked'])+1==int(x['applicants']) and int(x['winnerNs'])>0,'contention')
    final={x['event']:x['observation'] for x in rows('18-FAILOVER-AND-RECOVERY-RESULTS.csv') if x['exercise']=='handoverFinal'}
    check(final['HANDOVER'].startswith('scheduled=102 old=2 withheld=10 recovered=10 new=90 physical=104 offset=104 sql=102 typed=102 duplicates=2 pending=0 unresolved=1 '),'late recovery')
    for r in ('handover','handoverFinal'):
        got=[(int(x['index']),x['outcome']) for x in rows('obligations.csv') if x['exercise']==r]
        check(got==[(i,'withheld') for i in range(4,14)]+[(i,'recovered' if i<14 else 'confirmed') for i in range(4,104)],'cutover obligations')
    tape=list(rows('paced.csv'))
    check(len(tape)==1200 and Counter(x['admission'] for x in tape)==Counter(original=400,withheld=77,successor=723),'paced accounting')
    for i,x in enumerate(tape):
        check(int(x['index'])==i and int(x['scheduledNs'])==i*10**9//240 and
              int(x['scheduledNs'])<=int(x['offerNs'])<=int(x['confirmedNs']),'paced coordinates')
    check('TRANSFER sql=1200 typed=1200 offset=1200 orderErrors=0 pending=0' in (here/'transfer.txt').read_text(),'transfer')
    checks=list(rows('coordination.csv'))
    for proc in rows('commands.csv'):
        n=proc['process']
        calls=[c for c in checks if c['process']==n]
        check(len(calls)>1 and calls[0]['boundary']=='CLAIM' and all(c['generation']=='1' and
              int(c['elapsedNs'])>0 and c['accepted']=='true' for c in calls),'coordination')
    print('Ownership records VERIFIED. Cross-host failover BLOCKED.')
    capacity=byrun('capacity.csv')
    ms=iter(rows('misses.csv'))
    head=next(ms,None)
    tasks={r['process']+'-'+str(j):spec for r in rows('commands.csv')
           for j,spec in enumerate(r['args'].split()[1:],1)}
    check(set(capacity)==set(tasks),'trial inventory')
    db=byrun('database.csv')
    old=byrun('../VYT-E2E-DHAN-02C-R4.2/capacity.csv')
    pairs=list(rows('19-PERFORMANCE-COMPARISON.csv'))
    check([p['series'] for p in pairs]==list(capacity),'matched runs')
    for p in pairs:
        for prefix,data in [('previous',old),('candidate',capacity)]:
            for name,field in [('P99ns','p99ns'),('Growth','growth'),('Misses','misses'),('Gate','gate')]:
                check(p[prefix+name]==data[p['series']][field],'comparison')
    ranges=streams('ranges.csv')
    types=streams('types.csv')
    tx=streams('transactions.csv')
    scope=streams('scopes.csv')
    lags=streams('lag.csv')
    failed=[]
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
        for a in s[1]:
            times=sorted(sc[int(a['id'])])
            check(len(times)==int(a['offers'])==int(a['observed']) and percentile(times,990)==int(a['p99ns']),'scope')
        k=0
        for batch in b[1]:
            check(k==int(batch['offset']) and int(batch['pollNs'])<=int(batch['listenerReturnNs']),'consumer batch')
            k+=int(batch['size'])
        check(k==int(r['offset']),'offset reconciliation')
        check([db[n][k] for k in ['fsync','synchronousCommit','fullPageWrites']]==[r[k] for k in ['fsync','sync','fpw']],'effective settings')
        if n in tasks and r['mode']!='warm' and not numeric(r):
            failed.append(n)
    check(head is None,'extra miss rows')
    for trace in (ranges,types,tx,scope,lags):
        check(next(trace,None) is None,'extra evidence')
    print('Recomputed measurements VERIFIED. Recorded trial failures',failed)
    print('Offline only. Runtime not executed. Production qualification BLOCKED.')
    return failed

if __name__=='__main__':
    if sys.argv[1:] not in ([],['integrity'],['qualification']):
        raise SystemExit('use integrity or qualification')
    failures=verify()
    if sys.argv[1:]==['qualification']:
        print('Numerical qualification', 'FAILED' if failures else 'VERIFIED')
        print('Overall qualification BLOCKED by external fencing and independent-host gaps')
        raise SystemExit(2 if failures else 3)
