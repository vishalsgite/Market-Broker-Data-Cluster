"""AUTH-13 against two packaged BSS deployments, test peers and managed MBDC consumers.

Run after clean verify, from the MBDC directory. Requires Java 21, JAVA_HOME and Python.
python path/to/auth13.py path/to/verified-bss.jar path/to/new-local-results
"""
from pathlib import Path
import argparse
import hashlib
import os
import subprocess
import tempfile
import xml.etree.ElementTree as xml

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("jar", type=Path)
parser.add_argument("output", type=Path)
parser.add_argument("--frozen", type=Path, help="Optional Java fixture classpath argfile from a frozen local test run")
args = parser.parse_args()
here = Path(__file__).resolve().parent
jar = args.jar.resolve(strict=True)
out = args.output.resolve()
out.mkdir(parents=True)
java = Path(os.environ["JAVA_HOME"]) / "bin"
env = {k:v for k,v in os.environ.items() if k.upper() in {
    "PATH","TEMP","TMP","HOME","USERPROFILE","SYSTEMROOT","WINDIR","JAVA_HOME","COMSPEC",
    "HOMEPATH","HOMEDRIVE","APPDATA","LOCALAPPDATA","SYSTEMDRIVE","PROGRAMDATA","PUBLIC"
}}
print("BSS sha256", hashlib.sha256(jar.read_bytes()).hexdigest(), flush=True)
with tempfile.TemporaryDirectory() as d:
    temp = Path(d)
    # Expose only the synthetic peer and existing issuance helper to coordinate replies.
    t = Path("src/test/java/com/marketdata/dhan/PackagedSessions.java").read_text("utf8")
    t = t.replace("private final HttpServer broker;", "public final HttpServer broker;")
    t = t.replace("    JsonNode issue(", "    public JsonNode issue(")
    t = t.replace("-Xmx240m", "-Xmx156m")
    peer = temp / "PackagedSessions.java"
    peer.write_text(t, "utf8")
    if args.frozen:
        cp = args.frozen.read_text("utf8").split('"')[1]
    else:
        report = next(Path("target/surefire-reports").glob("TEST-*.xml"))
        cp = xml.parse(report).find('.//property[@name="java.class.path"]').get("value")
    paths = [temp, *[Path(p).resolve(strict=True) for p in cp.split(os.pathsep) if p]]
    af = temp / "classes.args"
    af.write_text('-classpath "' + os.pathsep.join(p.as_posix() for p in paths) + '"\n', "utf8")
    subprocess.run([java / "javac", "-J-Xmx128m", "-encoding", "UTF-8", "-d",temp,
                    "@"+str(af), peer, here / "Auth13.java"],check=True,env=env)
    with (out/"driver.log").open("xb") as f:
        subprocess.run([java / "java","-Xmx128m","-XX:ActiveProcessorCount=2","-Duser.timezone=UTC",
                        "-Djava.net.preferIPv4Stack=true","-Dphase9.bss="+str(jar),"@"+str(af),
                        "com.marketdata.connectivity.session.Auth13",out],check=True,env=env,
                       stdout=f,stderr=subprocess.STDOUT,cwd=out)
    print("PASS AUTH-13")
