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
inventory = rows('16-CHANGED-FILE-INVENTORY.csv')
assert {r['Path'] for r in inventory} == set(git('diff','--name-only',pin,'HEAD','.',':(exclude)'+here.relative_to(root).as_posix()).splitlines())
for entry in inventory:
    assert digest(root / entry['Path']) == entry['SHA256']
def cases(items):
    return Counter((x['Suite'].replace('\\','/'),x['Case'],x['Occurrence']) for x in items)
for module in ('main','flink','rust'):
    name = module + '-tests.csv'
    before = rows('../VYT-E2E-DHAN-02C/' + name)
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

assert len(rows('10-FAULT-INJECTION-RESULTS.csv'))==20
assert results.count('ROUTE ')==8 and 'RECEIPTS originals=315 negatives=16973' in results
assert 'STORAGE writeFault=refused originalV3=held restarts=2 sends=0' in results
for row in rows('serial.csv'):
    assert int(row['Offered'])==int(row['On time'])+int(row['Late'])
    assert int(row['Pending after drain'])==0
