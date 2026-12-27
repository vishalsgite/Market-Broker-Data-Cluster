"""Execute the opt-in dual application case from MBDC with a clean local build."""
from pathlib import Path
import argparse
import os
import subprocess
import sys
import xml.etree.ElementTree as ET
import zipfile

here = Path(__file__).resolve().parent
parser = argparse.ArgumentParser()
parser.add_argument("kind", choices=["base", "boundary", "slots", "outage"])
parser.add_argument("bss", type=Path)
parser.add_argument("out", type=Path, help="A fresh disposable directory outside the checkout")
args = parser.parse_args()
scratch = args.out.resolve()
jar = args.bss.resolve(strict=True)
repo = Path.cwd().resolve()
if scratch.is_relative_to(repo) or not jar.is_file():
    parser.error("Use the packaged BSS test jar and an external work directory")
classes = repo / "target"
artifacts = list(classes.glob("*.jar"))
reports = sorted((classes / "surefire-reports").glob("TEST-*.xml"))
if not reports or len(artifacts) != 1:
    parser.error("Run the clean MBDC verification first")
cp = ET.parse(reports[0]).find(".//property[@name='java.class.path']").get("value")
paths = [Path(p).resolve(strict=True) for p in cp.split(os.pathsep) if p.strip()]
if paths[:2] != [classes / "test-classes", classes / "classes"] or any(
        p.suffix != ".jar" for p in paths[2:]):
    parser.error("Unexpected local Surefire classpath")
scratch.mkdir(parents=True, exist_ok=False)
with zipfile.ZipFile(artifacts[0]) as z:
    for entry in z.namelist():
        if entry.startswith("BOOT-INF/classes/") and ".." not in Path(entry).parts:
            z.extract(entry, scratch)
paths[1] = scratch / "BOOT-INF/classes"
options = scratch / "args"
options.write_text('-cp "' + os.pathsep.join(p.as_posix() for p in [scratch, *paths]) + '"\n')
sources = repo / "src/test/java/com/marketdata/MarketDayIT.java"
allowed = set(("USERPROFILE LOCALAPPDATA APPDATA PATH JAVA_HOME SYSTEMROOT SYSTEMDRIVE "
               "HOMEPATH HOMEDRIVE TEMP TMP USERNAME PROGRAMFILES NUMBER_OF_PROCESSORS "
               "OS PATHEXT WINDIR COMSPEC").split())
env = {k:v for k,v in os.environ.items() if k.upper() in allowed}
if args.kind != "base":
    subprocess.run([sys.executable, here / (args.kind + ".py"), scratch], check=True, env=env)
    sources = scratch / "MarketDayIT.java"
subprocess.run(["javac", "-proc:none", "-encoding", "UTF-8", "-d", scratch, "@" + str(options),
                here / "Audit.java", sources], check=True, env=env)
subprocess.run(["java", "-Xmx900m", "-Dapi.version=1.44", "-Djava.net.preferIPv4Stack=true",
                "-Duser.timezone=UTC", "-Disolated.test.infrastructure=true",
                "-Dmbdc.recovery.kafka-test=true", "-Dphase9.bss=" + str(jar),
                "@" + str(options), "Audit", "com.marketdata.MarketDayIT"], check=True, env=env)
