"""Run on the recorded revision with Python 3.10+, Git and no network."""
from pathlib import Path
import csv, hashlib, subprocess, sys
from collections import Counter

here = Path(__file__).resolve().parent
root = here.parents[2]
def git(*args):
    return subprocess.check_output(['git', *args], cwd=root).decode().strip()

def digest(path):
    return hashlib.sha256(path.read_bytes().replace(b'\r\n', b'\n')).hexdigest()

def rows(name):
    with (here / name).open(encoding='utf-8', newline='') as f:
        return list(csv.DictReader(f))

def verify(name, base):
    found = set()
    for line in (here / name).read_text().splitlines():
        sha, path = line.split('  ', 1)
        assert path not in found and digest(base / path) == sha, path
        found.add(path)
    return found

assert not sys.flags.optimize
manifest = verify('checksums.sha256', here)
assert manifest == {p.relative_to(here).as_posix() for p in here.rglob('*')
                    if p.is_file() and p.name!='checksums.sha256' and '__pycache__' not in p.parts}
inputs = verify('inputs.sha256', root)
assert inputs == {p for p in git('ls-files').splitlines()
                  if p.startswith(('rust/','src/','flink-datalake/src/','.mvn/'))
                  or p in ('pom.xml','flink-datalake/pom.xml')}
pin = (here/'baseline.txt').read_text().strip()
assert git('rev-list','--count','HEAD..'+pin) == '0'
inventory = rows('22-CHANGED-FILE-INVENTORY.csv')
assert {r['Path'] for r in inventory} == set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines())
for entry in inventory:
    assert digest(root / entry['Path']) == entry['SHA256']
def cases(items):
    return Counter((x['Suite'].replace('\\','/'),x['Case'],x['Occurrence']) for x in items)
for module in ('main','flink','rust'):
    name = module + '-tests.csv'
    before = rows('../VYT-E2E-DHAN-02C-R4/' + name)
    now = rows(name)
    assert all(t['Status']=='PASS' for t in now)
    assert not cases(before) - cases(now)
    print(module, len(now), 'retained', len(before))
results = (here/'observed.txt').read_text()
for expected in ('CHECK diagnostics leaks=0','CHECK owner forwarded=0 activity=0 reasons=[] closed=0',
                 'CHECK forged accepted=false result=withheld','CHECK malformed=[]',
                 'scale=withheld venue=withheld','CUSTODY frames=6 physical=12 duplicate=3 sql=9 components=8 offset=12 pending=0',
                 'RESULT kite=127 mutations=121'):
    assert expected in results, expected
print('Offline evidence and source verified', pin, len(inputs))

assert 'SEGMENT physical=6 offset=6 sql=3 typed=3 pending=0 duplicates=3' in results
assert 'BACKLOG halted=64 retainedOffline=64' in results and 'finalOffset=132 sql=130 typed=130' in results
assert len(rows("19-COMPLETE-TEST-INVENTORY.csv"))==sum(len(rows(m+'-tests.csv')) for m in ('main','flink','rust'))


assert pin=='4d1bbcd89d0d3c1066783e6dc95dbf10be4e8613'
assert digest(here/'inputs.sha256')=='cfb96d045e03bf89a35b3ac5e7ee1c289c234ec31d40dd2e6836afb9ffb80288'
assert len(inputs)==1113
assert git('diff','--name-only',pin,'HEAD','docs/verification',':(exclude)'+here.relative_to(root).as_posix())==''
all_cases=rows('19-COMPLETE-TEST-INVENTORY.csv')
assert len(all_cases)==1421 and sum(r['Baseline']=='retained' for r in all_cases)==1402
for m in ('main','flink','rust'):
    assert cases(x for x in all_cases if x['Module']==m)==cases(rows(m+'-tests.csv'))
assert 'RECEIPTS originals=315 negatives=16973' in results
assert 'prefixes=207 dhan=7 byte_mutations=154' in results
assert results.count('PROBE QFAE')==6
proof=(here/'interruptions.txt').read_text()
for i in 'ABCDEFGHI':
    assert f'STOP {i} ' in proof
for s in ['CUT J pending=2 physical=2','CUT K pending=2 physical=4','CUT L typed=1 offset=0 physical=6',
          'DBRESTORE offset=106 sql=106 typed=102 unmapped=4','blockedOffset=0 physical=2 offset=2 typed=2']:
    assert s in proof
lock=rows('05-CROSS-PROCESS-LOCK-VERIFICATION.csv')
for os in ('Linux','Windows'):
    for revision in ('R4','R4.1'):
        lines=[r['Observation'] for r in lock if r['Revision']==revision and r['Runtime'].startswith(os)]
        assert sum(l.startswith('OWNER ') for l in lines)==9
        overlap=revision=='R4' and os=='Linux'
        assert sum('second=EXCLUDED' in l for l in lines)==(0 if overlap else 9)
        if revision=='R4.1':
            assert 'FOREIGN retained=true' in lines and 'RETRY from=2 pending=0 ack=2' in lines
            assert sum(l.startswith('RACE ') and l.endswith('successor=true') for l in lines)==3
        else:
            assert 'FOREIGN retained=false' in lines and 'RETRY from=2 pending=0 ack=1' in lines
runs=rows('13-SUSTAINED-CAPACITY.csv')
index={r['Run']:r for r in runs}
assert len(runs)==len(index)
latency={r['Run']:r for r in rows('12-STAGE-LEVEL-LATENCY.csv') if r['Boundary']=='sql'}
ingress={r['Run']:r for r in rows('ingress.csv')}
scopes=rows('14-HOT-INSTRUMENT-AND-BURST-RESULTS.csv')
lag={}
for r in rows('lag.csv'):
    a=lag.setdefault(r['Run'],[])
    assert len(a)+1==int(r['Second'])
    a.append(int(r['Scheduled less SQL']))
misses=Counter()
with (here/'misses.csv').open(encoding='utf-8',newline='') as f:
    last={}
    for r in csv.DictReader(f):
        n=r['Run']
        assert last.get(n,-1)<int(r['Index'])<int(index[n]['Offered']) and int(r['SQL ns'])>250000000
        last[n]=int(r['Index'])
        misses[n]+=1
for n,r in index.items():
    assert int(r['Over 250ms'])==misses[n]
    assert r['SQL p99 us']==latency[n]['p99 us']
    assert int(r['SQL late'])+int(r['SQL in window'])==int(r['SQL'])
    assert r['Received']==ingress[n]['Relay received']
    assert r['Durable']==ingress[n]['Durable']
    for src,dest in [('Offered','Offered'),('Observed','SQL')]:
        assert sum(int(x[src]) for x in scopes if x['Run']==n)==int(r[dest])
    l=lag[n]
    assert len(l)==int(r['Seconds'])
    assert round((sum(l[-10:])-sum(l[:10]))/min(len(l),10),2)==float(r['Lag delta'])
main_runs=[r for r in runs if r['Set'] in ('primary','long')]
assert Counter((int(r['Rate']),int(r['Seconds'])) for r in main_runs)==Counter({
    (240,60):3,(500,60):3,(1000,60):3,(1030,60):3,(1030,900):1})
assert sum(int(r['Offered']) for r in main_runs)==1425600
assert index['repeat-2']['Offered']=='927000' and index['repeat-2']['Seconds']=='900'
def passed(r):
    n=r['Run']
    return (all(r[k]==r['Offered'] for k in ('Received','Durable','Acknowledged','SQL','Offset'))
            and ingress[n]['Gap']=='false' and ingress[n]['Submitted']==r['Offered']
            and all(int(r[k])==0 for k in ('Refused','Order errors','Quarantine','Pending'))
            and int(r['SQL p99 us'])<=250000 and float(r['Lag delta'])<=64)
print('Integrity checks only. No runtime workloads were executed.')
for group in ('primary','long','pressure','opening','concentrated','syncdb','repeat'):
    subset=[r for r in runs if r['Set']==group]
    assert subset
    failed=[r['Run'] for r in subset if not passed(r)]
    print(group,'FAILED '+str(failed) if failed else 'within recorded numerical gates')
print('Production readiness and distributed ownership remain unverified.')
