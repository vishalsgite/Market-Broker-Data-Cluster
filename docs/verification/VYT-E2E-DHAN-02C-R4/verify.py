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
inventory = rows('17-CHANGED-FILE-INVENTORY.csv')
assert {r['Path'] for r in inventory} == set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines())
for entry in inventory:
    assert digest(root / entry['Path']) == entry['SHA256']
def cases(items):
    return Counter((x['Suite'].replace('\\','/'),x['Case'],x['Occurrence']) for x in items)
for module in ('main','flink','rust'):
    name = module + '-tests.csv'
    before = rows('../VYT-E2E-DHAN-02C-R3/' + name)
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
assert len(rows("14-COMPLETE-TEST-INVENTORY.csv"))==sum(len(rows(m+'-tests.csv')) for m in ('main','flink','rust'))


assert pin=='030b6ca350b6a4213eea576b57bd6d9148cc9fb2'
assert digest(here/'../VYT-E2E-DHAN-02C-R3/inputs.sha256')=='2a2ef159ebe4a8ad8ca5e24f97d2874a4bc08b2d72fbb3636ee256ab47e9cb1f'
assert digest(here/'inputs.sha256')=='4eaef80e27dd15fc57ed4c58fc22ff2f04cb792054a8f43a29cd62744fa7971e'
assert len(inputs)==1109
for suffix in ('','-R1','-R2','-R3'):
    assert not git('diff','--name-only',pin,'HEAD','--','docs/verification/VYT-E2E-DHAN-02C'+suffix)
cases_all=rows('14-COMPLETE-TEST-INVENTORY.csv')
assert sum(x['Baseline']=='retained' for x in cases_all)==1382
for module in ('main','flink','rust'):
    assert cases(x for x in cases_all if x['Module']==module)==cases(rows(module+'-tests.csv'))
proof=(here/'counterexamples.txt').read_text()
assert proof.count('Existing quarantine pending=2')==6
for line in ('REPEAT admitted=1 neighbour=0','REPEAT admitted=0 neighbour=6',
             'Restore original frame limit','LIMIT count=2 selected=2',
             'CUT J pending=2 physical=2 uncertain=true','CUT K pending=2 physical=4 uncertain=true',
             'CUT L typed=1 offset=0 physical=6','offset=6 sql=2 typed=2 duplicates=5 price=120.01'):
    assert line in proof,line
for stage in 'ABCDEFGHI':
    pending=2 if stage in 'GHI' else 0
    bad=1 if stage in 'DEF' else 0
    for state in ('untracked','true'):
        assert f'STOP {stage} {pending} {bad} {state}' in proof
runs=rows('12-END-TO-END-CAPACITY.csv')
ingress={x['Run']:x for x in rows('ingress.csv')}
times={(x['Run'],x['Boundary']):x for x in rows('13-LATENCY-AND-RESOURCE-MEASUREMENTS.csv')}
checks=Counter()
for x in runs:
    name=x['Run']
    n=int(x['Offered'])
    assert n==int(x['Rate'])*int(x['Seconds'])
    admitted=int(x['Durable'])
    assert int(x['Received'])==n==admitted+int(x['Refused'])
    assert all(int(x[k])==admitted for k in ('Acknowledged','SQL','Offset'))
    assert all(int(x[k])==0 for k in ('Order errors','Pending','Quarantine'))
    assert int(x['Typed'])>=admitted and int(x['SQL in window'])+int(x['SQL late'])==admitted
    assert int(ingress[name]['Relay received'])==n
    assert n>=int(ingress[name]['Submitted'])>=int(ingress[name]['Durable'])==admitted
    assert ingress[name]['Refused']==x['Refused']
    if x['Set'] in ('primary','long'):
        assert ingress[name]['Gap']=='false' and admitted==n
    for k in ('sql','callback','offer','receive'):
        assert int(times[name,k]['Samples'])==(admitted if k=='sql' else n)
    assert x['SQL p99 us']==times[name,'sql']['p99 us']
    if x['Set'] in ('primary','long'):
        checks[int(x['Rate']),int(x['Seconds'])]+=1
        if x['Set']=='primary':
            assert int(x['SQL p99 us'])<=250000
        else:
            assert int(x['SQL p99 us'])==705471>250000 and int(x['Over 250ms'])==118611
            print("FAILED sustained p99 benchmark",name,x['SQL p99 us'])
assert checks==Counter({(240,60):3,(500,60):3,(1000,60):3,(1030,60):3,(1030,900):1})
assert len([x for x in runs if x['Mode']=='warm'])==5
for row in rows('aggregate.csv'):
    group=[x for x in runs if x['Set'] in ('primary','long') and x['Rate']==row['Rate'] and x['Seconds']==row['Seconds per trial']]
    assert len(group)==int(row['Trials'])
    for k in ('Offered','Received','Durable','Refused','Acknowledged','SQL','Typed','Offset','SQL late','Over 250ms'):
        assert sum(int(x[k]) for x in group)==int(row[k])
    assert max(int(x['SQL p99 us']) for x in group)==int(row['Worst p99 us'])
print('Verified R4 inventories, interruptions and independent counter reconciliation',len(cases_all),len(runs))

for line in ('OVERLAP killedBeforeForce=1 recovered=1 reconnect=1 blockedOffset=0 physical=2 offset=2 typed=2',
             'TORN partialBytes=511 confirmed=0 recovered=0 diagnostic=1 neighbour=1 gap=true',
             'DBRESTORE offset=106 sql=106 typed=102 unmapped=4','TIMEOUT unresolved=true pending=6'):
    assert line in proof,line
assert all('R4-0'+str(i) in {r['ID'] for r in rows('15-REQUIREMENT-TRACEABILITY.csv')} for i in range(1,8))
assert len(cases_all)==1402
assert len(runs)==26
assert sum(int(r['Over 250ms']) for r in runs if r['Mode']=='warm' and r['Run']!='pressure-1')==255
assert git('rev-list','--count','HEAD..f4efa774925f123f9e46ebf90fd6826007529d27')=='0'
lag=[int(x['Scheduled less SQL']) for x in rows('lag.csv') if x['Run']=='long-2']
assert len(lag)==900 and sum(lag[-10:])-sum(lag[:10])==1433>640
print('FAILED sustained lag screen. All completed counts reconciled.')
