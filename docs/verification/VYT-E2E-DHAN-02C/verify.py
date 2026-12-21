"""Verify the committed offline ledger. For execution see 20-REPRODUCTION-AND-ROLLBACK.md."""
from pathlib import Path
from collections import Counter
from hashlib import sha256
import csv, subprocess, re, json

if not __debug__:
    raise SystemExit('Assertions must be enabled')
here = Path(__file__).resolve().parent
root = here.parents[2]
previous = here.with_name('VYT-E2E-DHAN-02AB-R2')
merge = 'adb00e4ff4cc561eb6f360982ad89342e02864e9'
impl = '116105b0b883ade56f2e293b46af0221a7edeba3'
left = '34835c1c5e7d2ed8d81c7732c9c6f1a77072fda5'
right = '7254ad54489f0edbab602f8551ab6ed5fa473925'

def git(*args):
    return subprocess.check_output(['git',*args],cwd=root).decode().strip()

def digest(path):
    return sha256(path.read_bytes().replace(b'\r\n',b'\n')).hexdigest()

def scan(path):
    return list(csv.DictReader(path.open(encoding='utf-8-sig',newline='')))

def manifest(name,base):
    files=set()
    for line in (here/name).read_text(encoding='utf8').splitlines():
        h,rel=line.split('  ',1)
        p=(base/rel).resolve()
        assert p.is_relative_to(base) and rel not in files and digest(p)==h,rel
        files.add(rel)
    return files

assert git('show','-s','--format=%P',merge)==left+' '+right
assert git('rev-parse',impl+'^')==merge
git('merge-base','--is-ancestor',impl,'HEAD')
assert git('merge-base',left,right)=='2848f328398d19dd9c618e625675df09a1915b8c'
branches=scan(here/'branches.csv')
for label,a,b,n in [('main',right,left,9),('dev',left,right,153)]:
    actual=git('diff','--name-status',a+'...'+b).splitlines()
    assert len(actual)==n and actual==[r['Change']+'\t'+r['Path'] for r in branches if r['Side']==label]
assert manifest('checksums.sha256',here)=={p.relative_to(here).as_posix() for p in here.rglob('*')
    if p.is_file() and p.name!='checksums.sha256' and '__pycache__' not in p.parts}
assert digest(here/'inputs.sha256')=='20d02dc860c915ccc402c812c7575da00bb49d4082461d4b3fc51420765f24a4'
inputs=manifest('inputs.sha256',root)
assert len(inputs)==1102
assert inputs=={p for p in git('ls-tree','-r','--name-only',impl).splitlines()
    if p.startswith(('rust/','src/','flink-datalake/src/','.mvn/')) or p in ('pom.xml','flink-datalake/pom.xml')}
changed=scan(here/'21-CHANGED-FILE-INVENTORY.csv')
assert [x['Path'] for x in changed]==sorted(git('diff','--name-only',merge,impl).splitlines())
for row in changed:
    assert digest(root/row['Path'])==row['LF SHA256']
assert {p.name[:2] for p in here.glob('[0-9][0-9]-*')}=={f'{i:02}' for i in range(1,23)}
for module,old,total in [('main',1105,1108),('flink',103,103),('rust',113,119)]:
    rows=scan(here/(module+'-tests.csv'))
    assert len(rows)==total and all(r['Final']=='PASS' for r in rows)
    cases=Counter()
    prev=Counter()
    for row in rows:
        key=row['Suite'],row['Case']
        cases[key]+=1
        assert cases[key]==int(row['Occurrence'])
        if row['Baseline']=='PASS':
            prev[key]+=1
        else:
            assert row['Baseline']=='NEW'
    assert sum(prev.values())==old
    if module!='rust':
        historical=scan(previous/(module+'-tests.csv'))
        assert prev==Counter((x['Class'],x['Individual test']) for x in historical)
    print(module,total,'passed, retained',old)
ids=[r['Requirement'] for r in scan(here/'17-DHAN-CAPABILITY-CROSSWALK.csv')]
assert sorted(ids)==[f'DH-{n:04}' for n in range(1,819)]
assert len(scan(here/'18-REQUIREMENT-TRACEABILITY.csv'))==20
assert len(scan(here/'12-FAULT-INJECTION-RESULTS.csv'))==20
assert len(re.findall(r'^C\d\d\|',(here/'05-PRE-REMEDIATION-COUNTEREXAMPLES.md').read_text(encoding='utf8'),re.M))==30
gold=scan(here/'13-GOLDEN-VECTOR-RESULTS.csv')
assert len(gold)==127 and sum(r['Mutation offset']!='-4' for r in gold)==121
for row,ref,sample in zip(gold,scan(previous/'golden-digests.csv'),scan(here/'probes/corpus.csv'),strict=True):
    assert row['Result']=='MATCH'
    assert row['SHA256']==ref['Frame SHA256']==sha256(bytes.fromhex(sample['frame'])).hexdigest()
    assert sha256(sample['expected'].encode()).hexdigest()==ref['JSON SHA256 sorted compact without delivery']
observed=(here/'observed.txt').read_text(encoding='utf8')
assert 'BASE OI 1 0 0 0 0 False' in observed and 'STEP 7 127 11000 700 LATE' in observed
assert 'CUSTODY frames=6 physical=12 duplicate=3 sql=9 components=8 offset=12 pending=0' in observed
assert 'SPRING binder=ok' in observed and observed.count('LIFECYCLE ')==3
assert 'CRASH childExit=19 pendingAfterKill=1 physical=2 replayWinners=1 pending=0' in observed
for row in scan(here/'timing.csv'):
    assert int(row['Offered'])==int(row['On time'])+int(row['Late'])
print('Lineage, inventories, LF fingerprints, recorded controls and evidence checks passed.')
