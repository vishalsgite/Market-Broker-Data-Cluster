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
    before = rows('../VYT-E2E-DHAN-02C-R1/' + name)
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
assert len(rows("18-COMPLETE-TEST-INVENTORY.csv"))==sum(len(rows(m+'-tests.csv')) for m in ('main','flink','rust'))
assert len(rows('git.csv'))==6
for r in rows("git.csv"):
    assert r["Local"]==r["Remote"] and r["Branch"]=="main" and r["Local after"]==r["Remote after"]=="1"
seen = Counter()
for r in rows("14-END-TO-END-CAPACITY.csv"):
    dur = int(r["Durable"])
    assert dur==int(r["Acknowledged"])==int(r["SQL"])==int(r["Typed"])
    assert dur==int(r["SQL in window"])+int(r["SQL late"])
    assert int(r["Offered"])==dur+int(r["Refused"])==int(r["Rate"])*int(r["Seconds"])
    if r["Seconds"]=="60" and r["Run"].startswith("run-"):
        seen[int(r["Rate"])]+=1
assert seen==Counter({240:3,500:3,1000:3,1030:3})
assert len(rows("backlog.csv"))==12
print('Sustained workloads reconciled',seen)
