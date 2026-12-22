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
    check(pin=='74ba9dc86e7b57fd18980b27fe5c06bfc7a15f12' and git('rev-list','--count','HEAD..'+pin)=='0','baseline')
    check(manifest('checksums.sha256',here)=={p.relative_to(here).as_posix() for p in here.rglob('*')
          if p.is_file() and p.name!='checksums.sha256' and '__pycache__' not in p.parts},'inventory')
    check(manifest('inputs.sha256',root)=={p for p in git('ls-files').splitlines() if p.startswith(
        ('rust/','src/','flink-datalake/src/','.mvn/')) or p in ('pom.xml','flink-datalake/pom.xml')},'input list')
    fingerprint='b4a51bd1636fe8179f0a3b7df54223c2c4748ee5f2ea4877d226556fad256bb6'
    check(digest(here/'inputs.sha256')==fingerprint,'source fingerprint')
    delta={r['Path']:r['SHA256'] for r in rows('22-CHANGED-FILE-INVENTORY.csv')}
    check(set(delta)==set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines()),'paths')
    check(all(digest(root/p)==v for p,v in delta.items()),'implementation hash')
    check(not git('diff','--name-only',pin,'HEAD','docs/verification',':(exclude)'+here.relative_to(root).as_posix()),'historical changes')
    print('Source integrity VERIFIED',fingerprint)
    cases=list(rows('19-COMPLETE-TEST-INVENTORY.csv'))
    for module in ['main','flink','rust']:
        file=module+'-tests.csv'
        old=test_cases(rows('../VYT-E2E-DHAN-02C-R4.1/'+file))
        new=test_cases(rows(file))
        retained(old,new)
        check(new==test_cases(x for x in cases if x['Module']==module),'occurrences')
        print(module, sum(old.values()),'retained, total',sum(new.values()))
    check(len(cases)==1433 and all(x['Status']=='PASS' for x in cases),'test outcomes')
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
    capacity=byrun('capacity.csv')
    ms=iter(rows('misses.csv'))
    head=next(ms,None)
    tasks={r['process']+'-'+str(j):spec for r in rows('commands.csv')
           for j,spec in enumerate(r['args'].split()[1:],1)}
    check(set(capacity)==set(tasks)|{'control-1','screen-1'},'trial inventory')
    db=byrun('12-DATABASE-DURABILITY-SETTINGS.csv')
    ranges=streams('ranges.csv')
    types=streams('types.csv')
    tx=streams('transactions.csv')
    scope=streams('15-PER-INSTRUMENT-RESULTS.csv')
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
        raise SystemExit(2 if failures else 0)
