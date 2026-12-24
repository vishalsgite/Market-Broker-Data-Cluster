"""Offline Git and evidence audit. This does not run application services."""
import csv
import hashlib
import subprocess
import sys
from collections import Counter
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run without -O")
here = Path(__file__).resolve().parent
root = here.parents[2]
pin = "c81b55f11c59ed01f9927b6ff0f0054a9cc52fd4"
source = "8540c3b3b793a0f61ae6bdfd44da1787e121460f34cdd598fd9d5b6c2d5a8e5f"
prior = here.with_name("VYT-E2E-02A.2d-R1")


def git(*args):
    return subprocess.check_output(["git", *args], cwd=root).decode().strip()


def digest(path):
    return hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def rows(file, directory=here):
    with (directory/file).open(encoding="utf-8-sig", newline="") as data:
        return list(csv.DictReader(data))


def manifest(file, directory):
    result = set()
    for entry in (here/file).read_text(encoding="utf-8").splitlines():
        sig, name = entry.split("  ", 1)
        assert name not in result and sig == digest(directory/name), name
        result.add(name)
    return result


def check():
    assert not git("rev-list", "HEAD.." + pin)
    assert git("rev-parse", "HEAD^") == (here/"implementation.txt").read_text().strip()
    assert git("rev-parse", "HEAD^^") == pin
    files = {p.relative_to(here).as_posix() for p in here.rglob("*")
             if p.is_file() and p.name != "checksums.sha256" and "__pycache__" not in p.parts}
    assert files == manifest("checksums.sha256", here)
    assert len(list(here.glob("[0-9][0-9]-*"))) == 3
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("changes.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("tests.csv", prior)
    tests = rows("tests.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "flink", "rust"}
    assert len(tests) == 1573
    assert len(sources) == 1151
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all(r["Execution"] == "executed" for r in tests)
    old = rows("requirements.csv", prior)
    requirements = rows("requirements.csv")
    assert requirements[:len(old)] == old and len(requirements) == 309
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert digest(prior/"inputs.sha256")=="d20fab78b360cbc331cf55dd7d2e838a0ab58e2475dd5db8a2ffca59ae3b50b1"
    assert len(old)==286 and len(current)==1563
    assert not any("/db/migration/" in p for p in changes)
    scope = rows("scope.csv")
    assert {r["path"] for r in scope} == {p for p in changes if not p.startswith("docs/")}
    for name, script in probes().items():
        assert hashlib.sha256(script.encode()).hexdigest()==dict(
            (item["name"],item["digest"]) for item in rows("tools.csv"))[name],name
    expected = {x["name"]:x["digest"] for x in rows("red-tests.csv")}
    assert expected == {k:hashlib.sha256(v.encode()).hexdigest() for k,v in red_overlay().items()}


def red_overlay():
    # These Java tests are appended at EOF. The original red assertion compared
    # array identity. Reproduce that attempt exactly and retain the corrected
    # element comparisons in the final permanent test.
    import re
    out = {}
    for name in ("DhanHistoricalClientTest","CommittedTickPersistenceTest","CommittedCandleReconstructionPostgresTest"):
        p = next((root/"src/test").rglob(name+".java"))
        text = p.read_text(encoding="utf-8")
        if name=="CommittedTickPersistenceTest":
            text = re.sub(r"assertThat\(row.marketDepth\(\).bids\(\).*?;\s*assertThat\(row.marketDepth\(\).asks\(\).*?;",
                          "assertThat(row.marketDepth()).isEqualTo(original.marketDepth());",text)
        out[p.relative_to(root).as_posix()] = text
    n = "rust/sidecar/src/legacy_controls.rs"
    src = (root/n).read_text(encoding="utf-8")
    tests = src[src.index("\n#[test]\nfn index_evidence_must_be_distinct"):]
    tests = re.sub(r"            let mapper = .*?(?=            seen.push)", "", tests, flags=re.S)
    tests = re.sub(r"    assert_eq!\(quote.last_traded.*?(?=\n})", "", tests, flags=re.S).replace("None);\n\n}", "None);\n}")
    out[n] = git("show",pin+":"+n).replace("\r\n","\n")+"\n"+tests
    return out


def bridge(source, runner):
 start=source.index('    static String event(')
 end=source.index('    public static void main',start)
 source=source[:start]+source[end:]
 source=source.replace('"V50","V52"','"V50","V51","V52"').replace('"V54","V58"','"V54","V55","V58"').replace('events.add(event(i))','events.add(FieldRoute.event(i))')
 hook='                assertEquals(3,db.queryForObject("SELECT count(*) FROM historical_archive_outbox",Integer.class));'
 assert hook in source
 source=source.replace(hook,hook+'''
                FieldRoute.verify(db,ticks,owner,admin,sender,properties,topics,provider,manager,
                        topicId.toString(),bootstrap,physical,Path.of(args[0]));
                var pg=(io.zonky.test.db.postgres.embedded.EmbeddedPostgres)ReflectionTestUtils.getField(fixture,"postgres");
                var command=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                        "-Xmx512m","-Duser.timezone=UTC","@"+Path.of(args[0]).getParent().resolve("cp.args"),
                        FieldRoute.class.getName(),Integer.toString(pg.getPort()));
                assertEquals(0,command.inheritIO().start().waitFor());''')
 runner=runner.replace('"$c/CandleBridge.java" "$c/ClockFence.java"','"$c/CandleBridge.java" "$c/FieldRoute.java"').replace('writer.CandleBridge *>>','writer.CandleBridge "$c/$Stage-artifacts" *>>')
 runner=runner[:runner.index('if ($exit -eq 0)')]+runner[runner.index('python "$c/record.py" $Stage "java-'):]
 return source, runner


def probes():
    import runpy
    files = runpy.run_path(str(prior/"verify.py"))["probes"]("final")
    files["CandleBridge.java"],files["bridge.ps1"]=bridge(files["CandleBridge.java"],files["bridge.ps1"])
    shadow = files["bridge.ps1"].replace('"$c/CandleBridge.java" "$c/FieldRoute.java"','"$c/ShadowFields.java"')
    shadow = shadow.replace('com.marketdata.persistence.writer.CandleBridge "$c/$Stage-artifacts"',
            'com.marketdata.rustsidecar.nativefeed.ShadowFields "$c/$Stage-data" "docs/verification/VYT-E2E-02A.2e/logs/linked.txt"')
    shadow = shadow.replace("java -Xmx1400m", """Push-Location -LiteralPath rust
try { cargo build --locked --offline -p sidecar *>> "$c/$Stage.log" } finally { Pop-Location }
if ($LASTEXITCODE -ne 0) {exit 2}
java -Xmx950m""").replace('inspect bridge','inspect shadow')
    files["shadow.ps1"]=shadow
    for p in (here/"probes").iterdir():
        files[p.name]=p.read_text(encoding="utf-8")
    return files


def prepare(folder):
    folder.mkdir(parents=True, exist_ok=False)
    for name,body in probes().items():
        assert Path(name).name==name
        (folder/name).write_bytes(body.encode())
    for name,body in red_overlay().items():
        path=folder/"red-tests"/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(body.encode())


def lines(name):
    return (here/"logs"/(name+".txt")).read_text(encoding="utf8").splitlines()


def execution():
    import runpy
    attempts={r["id"]:r for r in rows("attempts.csv")}
    for n,status in [("redE","maven-1"),("redHttpE","maven-1"),("redDhanE","cargo-101"),
                     ("redRustE","cargo-101"),("focusE","maven-1")]:
        assert attempts[n]["exit"]==status
    # One test-only OS lease barrier was added after the first full pass stopped.
    # Verify the precise input delta. No Cargo, production or focused test changes.
    inputs = (here/"inputs.sha256").read_text(encoding="utf8")
    path = "src/test/java/com/marketdata/rustsidecar/nativefeed/AdmissionContinuityTest.java"
    prior_test = dict((s[66:],s[:64]) for s in (prior/"inputs.sha256").read_text().splitlines())[path]
    old_inputs = inputs.replace(digest(root/path)+"  "+path,prior_test+"  "+path)
    before = hashlib.sha256(old_inputs.encode()).hexdigest()
    assert inputs!=old_inputs
    for n,status in [("nativeE","cargo-0"),("focus2E","maven-0"),("finalE","maven-1")]:
        assert attempts[n]["exit"]==status and attempts[n]["inputs"]==before,n
    assert "java.io.IOException: Native spool already owned" in lines("finalE")
    assert sum(l.startswith("D2 KILL ") for l in lines("finalE2"))==8
    for n,status in [("lockE","maven-0"),("finalE2","maven-0"),
                     ("flinkE","maven-0"),("bridgeE","java-0"),("fieldLakeE","java-0"),("shadowE","java-0")]:
        assert attempts[n]["exit"]==status and attempts[n]["inputs"]==source,n
    tests=rows("tests.csv")
    counts=Counter(r["Module"] for r in tests)
    for module,name in [("main","finalE2"),("flink","flinkE")]:
        assert "[INFO] BUILD SUCCESS" in lines(name)
        assert f"[INFO] Tests run: {counts[module]}, Failures: 0, Errors: 0, Skipped: 0" in lines(name)
    native=rows("rust-results.csv")
    assert sum(int(r["passed"]) for r in native)==counts["rust"]==126
    assert sum(l.startswith("PASS ") for l in lines("nativeE"))==126
    assert any("lost 12 for 28" in l for l in lines("redRustE"))
    assert "FIELDS exact historical transport 25000.15" in lines("redHttpE")
    assert "FIELDS exact historical transport 25000.1499999999999999" in lines("finalE2")
    for flag in ["true","false"]:
        start=f"FIELDS rewrite={flag} rows=2 receipt=2026-12-15T04:30:00.250000789Z trade=2026-12-15T04:29:58."
        assert start+"123457Z" in lines("redE")
        assert start+"123456789Z" in lines("finalE2")
    main, lake = lines("finalE2"),lines("flinkE")
    for previous,observed,prefixes in [
        ("finalDR",main,("D1 WIDTH ","D1 CASE ","C1 EDGE ","C1 RACE ","D2 HALT ","D2 V57 ","D2 KITE ",
                         "R2 CRASH ","R2 CACHE ","R22 ROSTER ","R22 MAP ","R22 SPEC ","ORDER ","D2 KILL ",
                         "R23 ORACLE ","R23 TRANSITION ","R23 FAMILY ")),
        ("flinkDR2",lake,("D1 FLINK ","C1 ICE ","C1 CHECKPOINT ","C1 QUERY ","C1 TIMEOUT ","C1 ROW "))]:
        history=(prior/"logs"/(previous+".txt")).read_text(encoding="utf8").splitlines()
        for prefix in prefixes:
            expected=Counter(l for l in history if l.startswith(prefix))
            assert expected and expected==Counter(l for l in observed if l.startswith(prefix)),prefix
    assert rows("replay.csv")==rows("replay.csv",prior)
    receipts={r["export"]:r for r in rows("replay.csv")}
    earlier=here.with_name("VYT-E2E-02A.2d")
    runpy.run_path(str(earlier/"oracle.py"))["audit"]()
    archive=here.with_name("VYT-E2E-02A.2c-R1")
    values=runpy.run_path(str(archive/"oracle.py"))["verify"](archive)
    data="".join("|".join(t)+"\n" for t in values).encode()
    assert len(values)==7500 and hashlib.sha256(data).hexdigest()==receipts["archive-revisions.psv"]["sha256"]
    assert digest(earlier/"observed.csv")==receipts["custody-packets.csv"]["sha256"]
    assert "A2 LEDGER 20261224,10000,7500,7500,10000,e1a548948b6e03c6e2611f10938cb065b5e6a00aaa3581afafd7500ab28e9dca" in main
    assert sum(l.startswith("C1 EDGE ") for l in main)==36
    assert sum(l.startswith("SATURATION ") and "refused=0 recovered=781 unique=781" in l for l in main)==2
    assert sum(l.startswith("ORDER ") for l in main)==12
    assert len(rows("sources.csv"))==15
    assert len(rows("scope.csv"))==26
    assert len(rows("fields.csv"))==82 and len(rows("consumers.csv"))==4
    for restart in ("true","false"):
        assert f"E KNOWN restart={restart} before=0 equal=1 after=1 11IST=1" in lines("linked")
    tests = runpy.run_path(str(here/"oracle.py"))
    tests["run"]()
    assert attempts["transportE"]["exit"]=="python-1"
    try:
        tests["require_native_timestamps"]()
    except AssertionError as err:
        assert str(err)=="Missing native Kafka creation timestamp"
    else:
        raise AssertionError("Recorded native timestamp failure no longer reproduced")
    print("FAIL native creation clock gate. See KI-104.")
    print("PASS recorded execution consistency. No brokers, tests or services started.")


if __name__ in ("__main__","staged"):
    mode = "execution" if __name__=="staged" or len(sys.argv)==1 else sys.argv[1]
    if mode not in ("integrity","execution","correctness","production","prepare"):
        raise SystemExit("Use integrity, execution, correctness, production or prepare <new-directory>")
    check()
    if mode=="prepare":
        prepare(Path(sys.argv[2]))
    elif mode!="integrity":
        execution()
    if mode=="correctness":
        raise SystemExit("PARTIAL. Independent live coverage and legacy adoption remain open. See 03-REPRODUCTION-AND-GAPS.md.")
    if mode=="production":
        raise SystemExit("BLOCKED. Source, downstream and operational gates remain open.")
