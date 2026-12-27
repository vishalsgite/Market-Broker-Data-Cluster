"""Run in a disposable, compiled Windows MBDC project directly under a fresh scratch directory."""
from pathlib import Path
import os,sys,xml.etree.ElementTree as ET
repo = Path.cwd()
scratch = repo.parent
assert not (repo/".git").exists(), "Use a disposable source copy"
assert Path(__file__).resolve().parent == scratch/"extra"
p = repo/"docs/verification"
if sys.argv[1] == "java":
    gate = (p/"VYT-E2E-02A.2d/probes/ArchiveGate.java").read_text("utf-8")
    gate = gate.replace("send(String topic, String key, Object event)",
                        "send(org.apache.kafka.clients.producer.ProducerRecord<String,Object> event)")
    gate = gate.replace("return super.send(topic,key,event).thenApply", """
                        assertEquals("UNVERIFIED_V1",new String(event.headers().lastHeader("mbdc-candle-scope").value(),
                            java.nio.charset.StandardCharsets.US_ASCII));
                        return super.send(event).thenApply""".strip())
    gate = gate.replace('"+TOPIC,"test")','"+TOPIC,"org.apache.maven.plugins:maven-clean-plugin:3.3.2:clean","test")')
    with (scratch/"ArchiveGate.java").open("x",encoding="utf-8") as target:
        target.write(gate)
    module, name = repo, "cp"
elif sys.argv[1] == "flink":
    module, name = repo/"flink-datalake", "flink"
elif sys.argv[1] == "native":
    import shutil,runpy,json
    old = p/"VYT-E2E-02A.2e"
    oracle = scratch/"native10-oracle"
    (oracle/"logs").mkdir(parents=True)
    shutil.copyfile(old/"logs/linked.txt",oracle/"logs/linked.txt")
    entries=(scratch/"native10.log").read_text("utf-16").splitlines()
    (oracle/"logs/shadow.txt").write_text("".join(s+"\n" for s in entries if s.startswith("S ")), encoding="utf-8")
    script=(old/"oracle.py").read_text("utf-8").replace('assert typ=="CreateTime" and int(stamp)==-1','assert typ=="CreateTime" and int(stamp)>0')
    (oracle/"oracle.py").write_text(script, encoding="utf-8")
    checks=runpy.run_path(str(oracle/"oracle.py"))
    checks["require_native_timestamps"]()
    (oracle/"ledger.json").write_text(json.dumps(checks["native_check"]()),encoding="utf-8")
    sys.exit(0)
else:
    raise ValueError("java, flink or native")
xml = next((module/"target/surefire-reports").glob("TEST-*.xml"))
classpath=ET.parse(xml).find('.//property[@name="java.class.path"]').get('value')
paths=[scratch]+[Path(p) for p in classpath.split(os.pathsep)]
assert all(p.exists() for p in paths)
with (scratch/(name+".args")).open("x",encoding="utf-8") as f:
    f.write('-classpath "'+os.pathsep.join(p.as_posix() for p in paths)+'"')
