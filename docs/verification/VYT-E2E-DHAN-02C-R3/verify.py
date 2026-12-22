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
    before = rows('../VYT-E2E-DHAN-02C-R2/' + name)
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

assert pin=='a81f84f1db3ccc308bee68a63562722334f062dd'
assert git('rev-list','--count','HEAD..b47d664e8c905f3c74f187b203e0d273e5871a47')=='0'
assert digest(here/'methodology.md')=='78b1b012417c7c340a96c10261c67def3e2f4f98d947ffcaef97196df63086bc'
controls=rows('14-BASELINE-BENCHMARKS.csv')
assert Counter(int(r['Rate']) for r in controls if r['Seconds']=='60')=={240:3,500:3,1000:3,1030:3}
for r in controls:
    assert int(r['Durable'])+int(r['Refused'])==int(r['Offered'])
    assert r['Durable']==r['Acknowledged']==r['SQL']==r['Typed']
    assert int(r['SQL in window'])+int(r['SQL late'])==int(r['SQL'])

before=[set() for _ in range(48)]
for i in range(61800):
    before[i%48].add((5,2,4,8)[i%4])
assert all(len(x)==1 for x in before)
edges=rows('transitions.csv')
cycle=[6,2,2,4,4,4,8,8,8,5,2,8,4,5,8,2,6]
for k in range(1,49):
    counts={(int(e['From']),int(e['To'])):int(e['Count']) for e in edges if int(e['Security'])==k}
    assert sum(counts.values()) in (1287,1288)
    assert all(counts.get(pair,0)>0 for pair in zip(cycle,cycle[1:]))
assert sum(int(e['Count']) for e in edges)==61800

tests=rows('19-COMPLETE-TEST-INVENTORY.csv')
for mod in ('main','flink','rust'):
    assert cases(t for t in tests if t['Module']==mod)==cases(rows(mod+'-tests.csv'))
assert sum(t['Baseline']=='retained' for t in tests)==1361
probe=(here/'counterexamples.txt').read_text()
for expected in ('PREFIX limit=2 last=3','PREFIX limit=64 last=65',
                 'BAD pending=2 quarantined=0','prefixEnd=2 discrepancies=0',
                 'prefixEnd=64 discrepancies=0','ISOLATED valid=1 bad=1 pending=0'):
    assert expected in probe
capacity=rows('15-OPTIMIZED-BENCHMARKS.csv')
latency={(r['Run'],r['Boundary']):r for r in rows('17-LATENCY-DISTRIBUTIONS.csv')}
resources={r['Run']:r for r in rows('18-RESOURCE-CONSUMPTION.csv')}
lags={}
for r in rows('lag.csv'):
    seq=lags.setdefault(r['Run'],[])
    assert int(r['Second'])==len(seq)+1
    seq.append(int(r['Scheduled less SQL']))
seen=Counter()
for r in capacity:
    key=r['Run']
    get=lambda name:int(r[name])
    n=get('Offered')
    assert n==get('Received')==get('Rate')*get('Seconds')==get('Durable')+get('Refused')
    assert get('Durable')==get('Acknowledged')==get('SQL')==get('Offset')
    assert get('SQL')==get('SQL in window')+get('SQL late')
    assert get('SQL')<=get('Typed')<=2*get('SQL')
    assert len(lags[key])==get('Seconds') and max(lags[key])==get('Peak scheduled less SQL')
    for stage in ['sql','callback','offer','receive']:
        m=latency[key,stage]
        samples=int(m['Samples'])
        assert samples==(get('SQL') if stage=='sql' else n)
        values=[int(m[x+' us']) for x in ('p50','p95','p99','p999','max')]
        assert sorted(values)==values
    assert latency[key,'sql']['p99 us']==r['SQL p99 us']
    if r['Set'] in ('primary','long'):
        assert resources[key]['Frame attempts']==r['Durable']
        seen[get('Rate'),get('Seconds')]+=1
        assert get('Lanes')==1 and r['Mode']=='mixed'
        assert not any(get(x) for x in ('Order errors','Quarantine','Pending'))
assert seen==Counter({(240,60):3,(500,60):3,(1000,60):3,(1030,60):3,(1030,900):1})
print('Verified R3 counterexamples, transition coverage, occurrence inventory and measured denominators')

summary=rows('16-END-TO-END-CAPACITY.csv')
assert len(summary)==5
for s in summary:
    trial=[r for r in capacity if r['Set'] in ('primary','long') and
           s['Rate']==r['Rate'] and s['Seconds per trial']==r['Seconds']]
    assert len(trial)==int(s['Trials'])
    for col in ('Offered','Received','Durable','Refused','Acknowledged','SQL','Typed','Offset','SQL late','Over 250ms','Order errors','Pending'):
        assert int(s[col])==sum(int(r[col]) for r in trial)
    for r in trial:
        assert int(r['SQL p99 us'])<=250000 and int(r['Refused'])==0
        a=lags[r['Run']]
        assert sum(a[-10:])-sum(a[:10])<=640
    for name in ('p50','p95','p99','p999','max'):
        col=name+' us'
        assert int(s['Worst '+col])==max(int(r['SQL '+col]) for r in trial)
assert 'NEIGHBOUR Kite price=120.01 reconstructed=1' in probe
assert all('R3-0'+str(i) in {r['ID'] for r in rows('20-REQUIREMENT-TRACEABILITY.csv')} for i in range(1,8))
assert not git('diff','--name-only',pin,'HEAD','docs/verification/VYT-E2E-DHAN-02C',
               'docs/verification/VYT-E2E-DHAN-02C-R1','docs/verification/VYT-E2E-DHAN-02C-R2')
print('Qualification counts, receipt reconciliation and preserved histories verified')
