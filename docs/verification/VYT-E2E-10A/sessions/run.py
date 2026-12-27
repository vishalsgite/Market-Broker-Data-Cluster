"""Run from the MBDC root after both builds. See README.md."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import xml.etree.ElementTree as xml

from variants import generate


RUNS = {
    "cold": ("connectivity.session.ColdJoin", 220, 0),
    "one": ("dhan.Ceiling", 185, 1),
    "two": ("dhan.Ceiling", 185, 2),
    "four": ("dhan.BudgetBridge", 260, 4),
    "five": ("dhan.BudgetBridge", 260, 5),
    "rotation": ("historical.dhan.HistoryRotation", 220, 0),
    "chart": ("historical.archive.ChartBridge", 220, 0),
    "grid": ("historical.archive.GridBridge", 220, 0),
    "retry": ("historical.archive.RestartBridge", 220, 0),
}


def classpath(project, frozen):
    if frozen:
        return frozen.read_text("utf8").split('"')[1]
    target = project / "target"
    report = next((target / "surefire-reports").glob("TEST-*.xml"))
    cp = xml.parse(report).find('.//property[@name="java.class.path"]').get("value")
    paths = [Path(x).resolve(strict=True) for x in cp.split(os.pathsep) if x]
    if paths[:2] != [target / "test-classes", target / "classes"]:
        raise ValueError("Use a local MBDC build")
    if any(p.suffix != ".jar" for p in paths[2:]):
        raise ValueError("Unexpected dependency on MBDC classpath")
    return os.pathsep.join(p.as_posix() for p in paths)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bss", type=Path, help="Local BSS checkout")
    parser.add_argument("output", type=Path, help="New, private scratch directory")
    parser.add_argument("groups", choices=[*RUNS, "all", "compile"], nargs="+")
    parser.add_argument("--frozen", type=Path, help="Isolated trusted classpath argfile for retained tests")
    parser.add_argument("--jar", type=Path, help="Use this local, trusted BSS package")
    args = parser.parse_args()
    if len(set(args.groups)) != len(args.groups) or (
            len(args.groups) > 1 and {"compile", "all"}.intersection(args.groups)):
        parser.error("Request individual groups once, or only all or compile")
    project = Path.cwd().resolve()
    bss = args.bss.resolve(strict=True)
    jar = (args.jar or bss / "target/broker-session-service-1.0.0.jar").resolve(strict=True)
    jdk = Path(os.environ["JAVA_HOME"]) / "bin"
    env = {k: v for k, v in os.environ.items() if k.upper() in {
        "JAVA_HOME", "PATH", "TEMP", "TMP", "HOME", "USERPROFILE", "SYSTEMROOT",
        "HOMEDRIVE", "HOMEPATH", "COMSPEC", "WINDIR", "PROGRAMDATA", "LOCALAPPDATA",
        "SYSTEMDRIVE", "APPDATA", "PROGRAMFILES", "PUBLIC"
    }}
    sources = generate(project, bss)
    out = args.output.resolve()
    out.mkdir(parents=True)
    manifest = dict(
        bssJar=hashlib.sha256(jar.read_bytes()).hexdigest(),
        sources={k: hashlib.sha256(v.encode("utf8")).hexdigest() for k,v in sources.items()})
    (out / "inputs.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), "utf8")
    print("Exact generated Java sources", len(sources), "BSS SHA256", manifest["bssJar"], flush=True)
    with tempfile.TemporaryDirectory() as folder:
        temp = Path(folder)
        cp = temp / "classpath.args"
        cp.write_text('-classpath "' + temp.as_posix() + os.pathsep
                      + classpath(project, args.frozen) + '"\n', encoding="utf8")
        for name, source in sources.items():
            (temp / (name + ".java")).write_text(source, encoding="utf8", newline="\n")
        subprocess.run([jdk / "javac", "-encoding", "UTF-8", "-J-Xmx160m", "-d", temp,
                        "@" + str(cp), *sorted(temp.glob("*.java"))], check=True, env=env)
        print("compile PASS", flush=True)
        groups = RUNS if args.groups == ["all"] else args.groups
        for group in groups:
            if group == "compile":
                return
            label, heap, slots = RUNS[group]
            stage = out / group
            stage.mkdir()
            args_jvm = [jdk / "java", "-Xmx" + str(heap) + "m", "-XX:ActiveProcessorCount=2",
                        "-Dphase9.bss=" + str(jar), "-Duser.timezone=UTC",
                        "-Djava.net.preferIPv4Stack=true"]
            if slots:
                args_jvm.append("-Dslots=" + str(slots))
            with (stage / "driver.log").open("xb") as log:
                subprocess.run([*args_jvm, "@" + str(cp), "com.marketdata." + label, stage],
                               stdout=log, stderr=subprocess.STDOUT, env=env, check=True)
            print(group, "PASS", flush=True)


if __name__ == "__main__":
    main()
