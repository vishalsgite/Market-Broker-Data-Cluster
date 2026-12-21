"""Offline source and evidence checks. Run from a clone containing the review commits."""
import csv
import hashlib
from pathlib import Path
import subprocess
from collections import Counter

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
BASE = '2848f328398d19dd9c618e625675df09a1915b8c'
if not __debug__:
    raise RuntimeError("Run without Python optimization")

def git(*args):
    return subprocess.check_output(['git', *args], cwd=ROOT).decode().strip()

def digest(raw):
    return hashlib.sha256(raw.replace(b'\r\n', b'\n')).hexdigest()

def rows(name):
    with (HERE/name).open(encoding='utf-8-sig', newline='') as file:
        return list(csv.DictReader(file))

def index(name):
    return dict((name, key) for key, name in
                (line.split('  ', 1) for line in (HERE/name).read_text().splitlines()))

def verify_sources(revision, files):
    with subprocess.Popen(['git','cat-file','--batch'], cwd=ROOT,
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE) as stream:
        for path, expected in files.items():
            stream.stdin.write((revision + ':' + path + '\n').encode())
            stream.stdin.flush()
            fields=stream.stdout.readline().split()
            assert len(fields)==3 and fields[1]==b'blob',path
            contents=stream.stdout.read(int(fields[2]))
            assert stream.stdout.read(1)==b'\n'
            assert digest(contents)==expected,path
        stream.stdin.close()
        assert stream.wait()==0

def run():
    sums=index('checksums.sha256')
    names={p.relative_to(HERE).as_posix() for p in HERE.rglob('*') if p.is_file()
           and '__pycache__' not in p.parts and p.name!='checksums.sha256'}
    assert names==set(sums)
    for path in names:
        assert digest((HERE/path).read_bytes())==sums[path],path
    assert sums['r1-inputs.sha256']=='ec78fdda6467f9fe2289172816d415a7e75aa3ae5144014d12bf27f5d4f3cb7d'
    assert sums['r2-inputs.sha256']=='001a29a84df80fa33f1a6ad604374a9b5b896d601379219705d1ac6a79aed8aa'
    r1=index('r1-inputs.sha256')
    r2=index('r2-inputs.sha256')
    assert (len(r1),len(r2))==(1057,1061)
    before=git('rev-parse',(HERE/'R1.commit').read_text().strip()+'^{commit}')
    after=git('rev-parse',(HERE/'R2.commit').read_text().strip()+'^{commit}')
    assert git('rev-parse',before+'^')==BASE and git('rev-parse',after+'^')==before
    inventory=rows('14-CHANGED-FILE-INVENTORY.csv')
    paths={x['Path'] for x in inventory}
    assert len(paths)==len(inventory)==109
    assert set(git('diff','--name-only',BASE,after).splitlines())==paths
    assert len(git('diff','--name-only',BASE,before).splitlines())==97
    changed={x['Path'] for x in inventory if x['R2 delta']!='preserved'}
    assert set(git('diff','--name-only',before,after).splitlines())==changed
    assert len(changed)==25
    for x in inventory:
        p=x['Path']
        assert x['R1 bytes']==r1.get(p,'') and x['R2 bytes']==r2[p]
    normalized=rows('build-input-lf.csv')
    for stage, name, manifest in [(before,'R1 LF',r1),(after,'R2 LF',r2)]:
        files={x['Path']:x[name] for x in normalized if x[name]}
        assert set(files)==set(manifest)
        verify_sources(stage,files)
    prior_digests={'main': 'c16f2ad7ad3e3d950a4ff7af2f5767a9f4c8577bc38f2adb9800fa0edc21c462', 'flink': 'a21380f0bfcf6b134398e23fef0fa700a9ede7c881f0fe1cf766c3feb2c2398f'}
    for suite,total,classes,old in [('main',1105,193,1080),('flink',103,16,103)]:
        tests=rows(suite+'-tests.csv')
        assert len(tests)==total and len({x['Class'] for x in tests})==classes
        assert sum(x['R1 occurrence']=='preserved' for x in tests)==old
        pairs=sorted((x['Class'],x['Individual test']) for x in tests if x['R1 occurrence']=='preserved')
        identity_bytes=''.join(c+'\t'+n+'\n' for c,n in pairs).encode()
        assert hashlib.sha256(identity_bytes).hexdigest()==prior_digests[suite]
        seen=Counter()
        for t in tests:
            key=t['Class'],t['Individual test']
            seen[key]+=1
            assert int(t['Occurrence'])==seen[key] and t['Result']=='PASS'
        assert f'Tests run: {total}, Failures: 0, Errors: 0, Skipped: 0' in (HERE/'results'/(suite+'.txt')).read_text()
    prior=(HERE/'results/Spre.txt').read_text()
    final=(HERE/'results/recovery.txt').read_text()
    for token in ['nullCut=NullPointerException','mode=open result=true sends=0 spool=0',
                  'mode=sync result=IllegalStateException sends=1 spool=0','cache=[true, true, true, true]']:
        assert token in prior,token
    for token in ['nullCut=false','mode=open result=true sends=0 spool=1','mode=sync result=true sends=1 spool=1',
                  'cache=[true, false, false, false]','offsets=0,1','nextOffset=5','winnerHotCold=104',
                  'sessions=500','steps=12000','generated=5000','rewrite=true persisted=2','rewrite=false persisted=2']:
        assert token in final,token
    orders=rows('08-VOLUME-PERMUTATION-RESULTS.csv')
    assert len(orders)==7
    for row in orders:
        seq=row['Capture positions in processing order']
        assert 'permutation='+seq+' first=40 close=140 second=10 combined=50' in final
    assert len(rows('05-KAFKA-AND-SPOOL-FAULT-MATRIX.csv'))==20
    assert len(rows('golden-digests.csv'))==127
    print('Verified review files, source revisions, input hashes, negative controls and recorded test inventories.')

if __name__=='__main__':
    run()
