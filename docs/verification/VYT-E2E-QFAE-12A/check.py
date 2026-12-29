"""From MBDC, snapshot before clean verify then compare a fresh candidate with the saved row inventory."""
import hashlib,subprocess,sys,zipfile,collections,xml.etree.ElementTree as ET
from pathlib import Path
assert __debug__
reports=list(Path('target/surefire-reports').glob('TEST-*.xml'))
ids=[]
for file in reports:
    for case in ET.parse(file).findall('testcase'):
        assert case.find('failure') is None and case.find('error') is None
        ids.append(case.attrib['classname']+'\t'+case.attrib['name']+'\t'+('skip' if case.find('skipped') is not None else 'pass'))
print('reports',len(reports),'tests',len(ids),'skips',sum(r.endswith('\tskip') for r in ids))
before=Path(sys.argv[1])
if sys.argv[2:]==['save']:
    with before.open('x',encoding='utf8') as f:
        f.write('\n'.join(sorted(ids))+'\n')
    sys.exit()
old=collections.Counter(before.read_text(encoding='utf8').splitlines())
assert len(ids)>0 and not old-collections.Counter(ids),old-collections.Counter(ids)
print('retained',sum(old.values()),'new',collections.Counter(ids)-old)
def sha(data):
    return hashlib.sha256(data).hexdigest()
files=sorted(p for p in subprocess.check_output(['git','ls-files'],text=True).splitlines()
             if p.startswith(('src/','.mvn/','flink-datalake/src/','rust/')) or p in ('pom.xml','flink-datalake/pom.xml'))
lines=[sha(Path(p).read_bytes().replace(b'\r\n',b'\n'))+'  '+p+'\n' for p in files]
actual=sha(''.join(lines).encode())
print('normalized',len(lines),actual)
assert len(lines)==1215 and actual=='8c52e82d631cda44f65227709869fc0bf4c2450b845132422d39d3ac408ec752'
jar,=Path('target').glob('*.jar')
prefix='BOOT-INF/classes/'
with zipfile.ZipFile(jar) as jf:
    entries=[n for n in jf.namelist() if n.startswith(prefix) and not n.endswith('/')]
    assert entries
    for name in entries:
        assert jf.read(name)==(Path('target/classes')/name[len(prefix):]).read_bytes(),name
print('packaged',len(entries),sha(jar.read_bytes()))
