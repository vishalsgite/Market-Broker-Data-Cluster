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
pin = "29c465acc502190c7736e8e40a5a9b308c04c401"
source = "d20fab78b360cbc331cf55dd7d2e838a0ab58e2475dd5db8a2ffca59ae3b50b1"
prior = here.with_name("VYT-E2E-02A.2d")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 5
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
    old = rows("22-TEST-INVENTORY.csv", prior)
    tests = rows("tests.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "flink", "rust"}
    assert len(tests) == 1563
    assert len(sources) == 1151
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all(r["Execution"] == "executed" for r in tests)
    old = rows("23-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("requirements.csv")
    assert requirements[:len(old)] == old and len(requirements) == 286
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert digest(prior/"inputs.sha256")=="e7fa354678fd5f9018860b164a64661482910bbc6259cfbc4b9cf1e0c88d47cb"
    assert not any(p.startswith(("rust/",".mvn/")) for p in changes)


    assert len(old)==265 and len(current)==1546
    assert [Path(p).name for p in changes if "/db/migration/" in p]==["V60__candle_coverage_evidence.sql"]
    # The two standalone builds carry identical validation code. Independent wire tests exercise both.
    frames = sorted(root/p for p in sources if p.endswith(("/model/TimeFrame.java","/derive/TimeFrame.java")))
    assert len(frames)==2
    left, right = (p.read_text(encoding="utf8").split("public static TimeFrame declared(",1)[1] for p in frames)
    assert left==right
    overlay()
    for phase in ("baseline","final"):
        probes(phase)


def overlay():
    """The first failing builds added tests only. Reconstitute their precise manifest."""
    old = {p:s for s,p in (l.split("  ",1) for l in (prior/"inputs.sha256").read_text().splitlines())}
    tests = {}
    for test in ("ArchiveRecordDeserializationSchemaTest","HistoricalArchiveOutboxPostgresTest"):
        path, = (p for p in old if p.endswith("/"+test+".java"))
        source_text = (root/path).read_text(encoding="utf8")
        red = source_text.split("\n    @org.junit.jupiter.api.Test\n    void intervalV1Compatibility")[0].rstrip()+"\n}\n"
        before = git("show",pin+":"+path).replace("\r\n","\n")
        assert red.startswith(before.rstrip()[:-1])
        tests[path] = red
        old[path] = hashlib.sha256(red.encode()).hexdigest()
    manifest = "".join(f"{old[p]}  {p}\n" for p in sorted(old))
    assert hashlib.sha256(manifest.encode()).hexdigest()==RED
    return tests


RED = "f6ebf9db46a5ac11cc86396f1a72daafd9d92290d5d39efe02e1831d1ade573c"


def probes(phase):
    # Reuse prior audited wrappers and apply only the recorded line replacements.
    import json
    files = {p.name:p.read_text(encoding="utf8") for p in (prior/"probes").iterdir()
             if p.suffix in (".java",".ps1",".py")}
    edits = [r for r in rows("probe-edits.csv") if r["Phase"]==phase]
    for dest in sorted({r["File"] for r in edits}):
        changes = [r for r in edits if r["File"]==dest]
        assert Path(dest).name==dest
        text = files[changes[0]["Base"]].splitlines(True)
        for item in reversed(changes):
            text[int(item["From"]):int(item["To"])] = [json.loads(item["Replacement"])]
        files[dest] = "".join(text)
        assert hashlib.sha256(files[dest].encode()).hexdigest()==changes[0]["SHA256"]
    return files


def prepare(folder):
    """Write only to a new scratch directory. No changes to any existing working tree."""
    folder.mkdir(parents=True,exist_ok=False)
    for phase in ("baseline","final"):
        for name,body in probes(phase).items():
            (folder/phase).mkdir(exist_ok=True)
            (folder/phase/name).write_bytes(body.encode())
    for name,body in overlay().items():
        path = folder/"red-tests"/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_bytes(body.encode())


def lines(name):
    return (here/"logs"/(name+".txt")).read_text(encoding="utf8").splitlines()


def intervals(java, lake):
    # Only compare like boundaries. An early DTO rejection also stops requireCompletedAt.
    def group(log, prefix):
        for line in log:
            if line.startswith(prefix):
                name, *fields = line[len(prefix):].split()
                yield name,dict(field.split("=",1) for field in fields)
    for name, state in group(java, "D1 WIDTH "):
        yield ("known-java",name,state["model"],state["outbox"],state["sql"])
    for name, state in group(java, "D1 NULL "):
        yield ("null-java",name,state["dto"],state["completed"],state["archive"])
    for name, state in group(lake, "D1 FLINK "):
        yield ("known-lake" if state["known"]=="true" else "null-lake",
               name,state["model"],state["decoded"],"-")


def candle_oracle():
    # Independent synthetic capture and eligibility expectations. A seed supplies cumulative 100.
    prices = [100,102,105,115,103,104]
    for case, token, state in (
            ("legacy",1,"UNKNOWN_PROVIDER"),("A",1,"COMPLETE_LOCAL"),("D",2,"COMPLETE_LOCAL"),
            ("mutated",1,"INVALID"),("G-independent",2,"COMPLETE_LOCAL"),("mapping",1,"MAPPING_MISSING"),
            ("B",1,"ADMISSION_REFUSED"),("G",2,"COMPLETE_LOCAL"),("I",1,"ADMISSION_REFUSED"),
            ("J",1,"ADMISSION_REFUSED"),("missingDespiteClaim",1,"ADMISSION_REFUSED"),("E",1,"QUARANTINED"),("H",1,"ADMISSION_REFUSED"),
            ("H",2,"ADMISSION_REFUSED"),("mappedGap",1,"MAPPING_MISSING"),("unaffected",2,"COMPLETE_LOCAL"),
            ("C-before",1,"OBSERVATION_MISSING"),("F-before",1,"OBSERVATION_MISSING"),
            ("replayOnly",1,"OBSERVATION_MISSING"),("replayOnly",1,"OBSERVATION_MISSING"),
            ("C",1,"RECOVERED_ORIGINAL"),("F",1,"RECOVERED_ORIGINAL")):
        lost = case in ("B","E","I","J","missingDespiteClaim","C-before","F-before")
        capture = [(i,p,102+2*i,500+i) for i,p in enumerate(prices) if not (lost and i==3)]
        if case=="D":
            capture.append(capture[3])
        unique = {i:(p,v,o) for i,p,v,o in capture}
        values = [unique[i][0] for i in sorted(unique)]
        revision = int(case in ("replayOnly","C","F"))
        allow = state in ("COMPLETE_LOCAL","RECOVERED_ORIGINAL")
        yield (case,str(token),f"{values[0]}/{max(values)}/{min(values)}/{values[-1]}",
               str(len(values)),str(unique[5][1]-100),str(unique[5][2]),str(revision),state,str(allow).lower())


def observed_candles(log):
    for line in log:
        if line.startswith("D1 CASE "):
            _,_,case,*fields = line.split()
            yield case,*(item.split("=",1)[1] for item in fields)


def local_checks(main, lake):
    before = sorted(intervals(lines("redJava"),lines("redFlink")))
    after = sorted(intervals(main,lake))
    assert len(before)==len(after)==33
    summary = []
    for old, current in zip(before,after,strict=True):
        assert old[:2]==current[:2]
        path, name = old[:2]
        if path=="known-java":
            assert current[2:]==("false","false","CONFLICT")
            assert old==current if name=="ONE_MINUTE" else old[2:]==("true","true","AVAILABLE")
        elif path=="null-java":
            assert current[2:]==("false",)*3 and old[2:]==("true",)*3
        else:
            assert current[2:]==("false","false","-")
            assert old==current if path=="known-lake" else old[2:]==("true","true","-")
        summary.append((*old,*current[2:]))
    assert summary==[tuple(row.values()) for row in rows("counterexamples.csv")]
    assert "D1 VECTORS aliases=27 dhan=4 invalid=8" in main and "D1 VECTORS aliases=27 dhan=4 invalid=8" in lake
    measured = Counter(observed_candles(main))
    assert measured==Counter(candle_oracle())==Counter(tuple(r.values()) for r in rows("financial-ledger.csv"))
    for event in ("D1 EXECUTION overlap=withheld before=0 after=0",
                  "D1 LATE child=76 highBefore=105 highAt=115 corrections=1 rows=7",
                  "D1 LATE child=0 highBefore=105 highAt=115 corrections=1 rows=7",
                  "D1 ROLLUP constituents=5 ticks=30 high=117 low=97 volume=60 oi=529",
                  "D1 REOPEN stage=0 exact=1 next=0","D1 REOPEN stage=1 exact=1 next=0",
                  "D1 UPGRADE V59=1 gap=true V60=0 inferred=0",
                  "D1 SESSION full=7 closed=3 special=1 hourTail=PARTIAL daily=UNVERIFIED",
                  "D1 GATEWAY causes=2 samples=2 successor=UNRESOLVED",
                  "D1 SCOPED retry=1 mapping=withheld unrelated=qualified synthetic=withheld outage=latched"):
        assert event in main,event
    old, current = lines("baseBridge"),lines("bridgeDR")
    for line in ("D1 VIEW nanoseconds=-1 status=BEFORE_KNOWLEDGE high=null",
                 "D1 VIEW nanoseconds=0 status=AVAILABLE high=105",
                 "D1 VIEW nanoseconds=59999999999 status=AVAILABLE high=105",
                 "D1 VIEW nanoseconds=60000000000 status=AVAILABLE high=115",
                 "D1 BRIDGE stage=1 physical=8 offset=8 sql=7 ticks=6 high=115.00 vol=12 oi=505 coverage=UNRESOLVED"):
        assert line in old and line in current
    assert "D1 BRIDGE stage=0 physical=6 offset=6 sql=6 ticks=5 high=105.00 vol=12 oi=505 coverage=UNRESOLVED" in old
    assert "D1 BRIDGE stage=0 physical=7 offset=6 sql=6 ticks=5 high=105.00 vol=12 oi=505 coverage=UNRESOLVED" in current
    for ns in (-1,0,59999999999,60000000000):
        status = "OBSERVATION_MISSING" if ns<0 else "UNKNOWN_PROVIDER"
        assert f"D1 GATE nanoseconds={ns} status={status} eligible=false" in current
    assert "D2 CLOCK evicted=6 expiredHead=true expiredClock=true rejected=99 price=105 oi=2500 vol=500 prior=null" in current


def execution():
    import runpy
    attempts = {r["id"]:r for r in rows("attempts.csv")}
    for stage, code in (("redJava","maven-1"),("redFlink","maven-1"),("baseBridge","java-0")):
        assert attempts[stage]["inputs"]==RED and attempts[stage]["exit"]==code
    assert attempts["intervalMain"]["exit"]==attempts["flinkDR"]["exit"]=="maven-1"
    for tag, step in (("main","finalDR"),("flink","flinkDR2"),("rust","nativeDR"),("probe","bridgeDR")):
        assert attempts[step]["inputs"]==source
        assert attempts[step]["exit"]=={"rust":"cargo-0","probe":"java-0"}.get(tag,"maven-0")
        if tag in ("main","flink"):
            count=sum(t["Module"]==tag for t in rows("tests.csv"))
            assert f"[INFO] Tests run: {count}, Failures: 0, Errors: 0, Skipped: 0" in lines(step)
            assert "[INFO] BUILD SUCCESS" in lines(step)
    native = Counter()
    for line in lines("nativeDR"):
        if line.startswith("PASS "):
            native[(suite,line[5:])] += 1
        else:
            suite = line
    assert native==Counter((r["Suite"],r["Case"]) for r in rows("tests.csv") if r["Module"]=="rust")
    main, lake = lines("finalDR"),lines("flinkDR2")
    local_checks(main,lake)
    # The large observation ledgers already exist in version control.
    # Match the new complete exports by content before invoking the independent reference checks.
    receipts = {r["export"]:r for r in rows("replay.csv")}
    runpy.run_path(str(prior/"oracle.py"))["audit"]()
    archive = here.with_name("VYT-E2E-02A.2c-R1")
    values = runpy.run_path(str(archive/"oracle.py"))["verify"](archive)
    data = "".join("|".join(t)+"\n" for t in values).encode()
    assert hashlib.sha256(data).hexdigest()==receipts["archive-revisions.psv"]["sha256"]
    assert digest(prior/"observed.csv")==receipts["custody-packets.csv"]["sha256"]
    assert len(values)==7500
    assert "A2 LEDGER 20261224,10000,7500,7500,10000,e1a548948b6e03c6e2611f10938cb065b5e6a00aaa3581afafd7500ab28e9dca" in main
    assert "D2 KITE frames=1250 packets=11250 unsupported=1250 valid=10000 replay=10000 truncated=1250" in main
    for previous, observed, starts in (("finalD", main, ("C1 EDGE ","C1 RACE ","D2 HALT ","D2 V57 ",
                                          "D2 BOUNDS ","R2 CRASH ","R22 ROSTER ","ORDER ")),
                                        ("flinkD",lake, ("C1 ICE ","C1 CHECKPOINT ","C1 QUERY ","C1 TIMEOUT ","C1 ROW "))):
        history = (prior/"logs"/(previous+".txt")).read_text(encoding="utf8").splitlines()
        for prefix in starts:
            expected = Counter(l for l in history if l.startswith(prefix))
            assert expected and expected==Counter(l for l in observed if l.startswith(prefix)),prefix
    assert sum(l.startswith("C1 EDGE ") for l in main)==36
    print("PASS recorded comparisons, bounded recovery and reference ledgers. No services started.")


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
        raise SystemExit("PARTIAL. Independent live coverage and legacy adoption remain open. See 04-VERIFICATION-AND-GAPS.md.")
    if mode=="production":
        raise SystemExit("BLOCKED. Source, downstream and operational gates remain open.")
