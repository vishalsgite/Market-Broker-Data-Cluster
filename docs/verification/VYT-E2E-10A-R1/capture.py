"""Collect synthetic consumer inputs from the packaged Spring fixture after rehearsal/run.py.
Run from repository root with the rehearsal output directory, BSS test jar and a NEW work directory.
"""
import os
from pathlib import Path
import subprocess
import sys

base, bss, out = map(lambda p: Path(p).resolve(), sys.argv[1:])
root = Path.cwd()
if out.is_relative_to(root) or not (base/'BOOT-INF/classes').is_dir() or not bss.is_file():
    raise ValueError('Use an isolated rehearsal and scratch directory')
out.mkdir(parents=True, exist_ok=False)
options = out/'args'
cp = (base/'args').read_text()
assert cp.startswith('-cp "' + base.as_posix() + os.pathsep)
options.write_text(cp.replace('-cp "', '-cp "' + out.as_posix() + os.pathsep))
allow = set(('USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE HOMEPATH HOMEDRIVE '
             'TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS OS PATHEXT WINDIR COMSPEC').split())
env = {k:v for k,v in os.environ.items() if k.upper() in allow}
tests = root/'src/test/java/com/marketdata'
sources = [Path(__file__).resolve().parents[1]/'VYT-E2E-10A/rehearsal/Audit.java']
cases = []
def observe(file, observations):
    text = (tests/file).read_text(encoding='utf-8')
    for anchor, extra in observations:
        assert text.count(anchor) == 1, anchor
        text = text.replace(anchor, anchor + '\n' + extra)
    path = out/Path(file).name
    path.write_text(text, encoding='utf-8')
    sources.append(path)
    cases.append('com.marketdata.' + file[:-5].replace('/','.'))

def save(name, value):
    return f'''java.nio.file.Files.writeString(java.nio.file.Path.of(System.getProperty("capture"),"{name}.jsonl"),
             {value}.toString()+"\\n",java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.APPEND);'''

observe('HybridGatewayTest.java',[
    ('@SpringBootTest(properties = {','"marketdata.review.enabled=true","marketdata.review.policy=fixture-v1",'),
    ('checkDhanDelivery(event);',save('dhan','event')),
    ('assertEquals("KITE",choice.at("/selected/VOLUME/source").asText());', '''
      var path2="/api/v1/calendar/contract/"+key+"?token="+token+"&date="+
          start.atZone(java.time.ZoneId.of("Asia/Kolkata")).toLocalDate()+"&cutoff="+Instant.now();
      var answer=http.perform(get(path2).header("Authorization","Bearer "+FIXTURE)).andExpect(status().isOk())
          .andExpect(jsonPath("$.canonical").value(key.toString())).andReturn();
      '''+save('calendar','json.readTree(answer.getResponse().getContentAsString())')+save('selection','doc'))
])
observe('dhan/DhanAcquisitionTest.java',[
    ('assertTrue(legs.remove(delivery));', save('option','msg.value()'))
])
cases[-1] += '#configuredSocketToSqlKafkaAndRestArchive'
observe('historical/archive/MarketReviewTest.java',[
    ('assertEquals(2,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));',
     '''for (String value:db.queryForList("SELECT payload::text FROM market_notice ORDER BY recorded_at",String.class)) '''
     +save('history','JSON.readTree(value)')),
    ('assertEquals(45,event.at("/bar/volume").intValue());',save('quarantine','event')),
    ('assertEquals(1,GatewayGenerationTest.fence(db,f.owner.executionId(),f.owner.generation()));',
     save('interruption','JSON.readTree(db.queryForObject("SELECT payload::text FROM market_notice WHERE stream LIKE \'gateway/%\'",String.class))'))
])
observe('historical/coverage/ContractSessionsTest.java',[
    ('assertEquals(4,db.queryForObject("SELECT count(*) FROM market_notice",Integer.class));',
     '''for(String value:db.queryForList("SELECT payload::text FROM market_notice ORDER BY recorded_at",String.class)) '''
     +save('status','new com.fasterxml.jackson.databind.ObjectMapper().readTree(value)'))
])
subprocess.run(['javac','-proc:none','-encoding','UTF-8','-d',out,'@'+str(options),*sources],check=True,env=env)
subprocess.run(['java','-Xmx900m','-Dapi.version=1.44','-Djava.net.preferIPv4Stack=true','-Duser.timezone=UTC',
                '-Disolated.test.infrastructure=true','-Dmbdc.recovery.kafka-test=true','-Dphase9.bss='+str(bss),
                '-Dcapture='+str(out),'@'+str(options),'Audit',*cases],check=True,env=env)
for name in ('dhan','option','interruption','history','status','quarantine','calendar','selection'):
    rows = (out/(name+'.jsonl')).read_text(encoding='utf8').splitlines()
    if not rows or any('accessToken' in s or 'brokerSession' in s for s in rows):
        raise ValueError('Review fixture membership')
    print(name,len(rows))
