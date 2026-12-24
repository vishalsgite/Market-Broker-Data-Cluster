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
pin = "39a88dc0739cd8d878f83fd5653d776f97a139c4"
source = "e7fa354678fd5f9018860b164a64661482910bbc6259cfbc4b9cf1e0c88d47cb"
prior = here.with_name("VYT-E2E-02A.2c-R1")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 28
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("25-CHANGED-FILE-INVENTORY.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("19-TEST-INVENTORY.csv", prior)
    tests = rows("22-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "flink", "rust"}
    assert len(tests) == 1546
    assert len(sources) == 1144
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all(r["Execution"] == "executed" for r in tests)
    old = rows("20-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("23-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 265
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert digest(prior/"inputs.sha256")=="e8715aa4958320c223fcefa3a20cf1d917d2214cbc17ceed494a1c364eba0a05"
    assert not any(p.startswith(("rust/","flink-datalake/","src/main/resources/db/")) for p in changes)


def execution():
    import runpy
    import re
    runpy.run_path(str(here/"before.py"))["overlay"]()
    runpy.run_path(str(here/"oracle.py"))["audit"]()
    attempts = {r["id"]:r for r in rows("attempts.csv")}
    def log(name):
        return (here/"logs"/(name+".txt")).read_text(encoding="utf-8").splitlines()
    main, flink, red = (log(x) for x in ("finalD","flinkD","beforeD"))
    assert attempts["beforeD"]["exit"]=="maven-1" and attempts["ringBefore"]["exit"]=="maven-1"
    assert "D2 V57 older=true retry=true lower=true {frame=1, incidents=3}" in red
    assert "D2 REFUSAL attempts=4 identities=1 rows=4" in red
    assert "D2 REFUSAL attempts=4 identities=1 rows=1" in main
    assert "D2 V57 older=false retry=false lower=false {frame=2, incidents=1}" in main
    assert "D2 BOUNDS receipt=2.000000002 floor=5 position=2/1/2 staleRepair=0 committed=106" in main
    for cut in ("mapping","queued","mutated"):
        for expiry in ("false","true"):
            event = f"D2 HALT {cut} expired={expiry} exit=87 v57=0 reads="
            assert event+"[false, false, false, false] price=null prior=null" in main
            if cut!="mutated":
                assert event+("[false, false, false, false] price=null prior=null" if expiry=="false"
                              else "[true, true, true, true] price=103.00 prior=null") in red
    assert "D2 SOCKET bytes=[2]" in log("ringBefore") and "D2 SOCKET bytes=[1, 2]" in main
    assert "D2 RING offers=2 refused=1 queued=0 persisted=true current=UNRESOLVED inherited=UNRESOLVED" in main
    for cut in "ABCDEFGM":
        assert f"D2 KILL {cut} replay={int(cut in 'GM')} quarantine={int(cut in 'DEF')} pending=0 gap=true" in main
    for cut,code in zip(("H","I","recover","J","K"),(72,73,0,74,75)):
        assert f"D2 MESSAGE {cut} exit={code} sql={int(cut=='K')}" in main
    assert "D2 DELIVERY physical=2 offset=2 raw=1 typed=1 oi=105 duplicateRaw=0" in main
    assert "R2 CRASH durable=1 replayed=1 unconfirmed=3 pending=0 gap=true" in main
    for fault in "create permission write partial force close rename".split():
        assert f"R2 IO {fault} recovered=1 confirmedFailed=0 gap=true" in main
    for route in ("direct","socket"):
        line, = [v for v in main if v.startswith("SATURATION "+route+" ")]
        assert "held=32 queue=512 additional=236 next=1 refused=0 recovered=781 unique=781 last=781 gap=false" in line
        assert int(line.split("stallNs=")[1]) >= 732597000
    for delay in (0,1):
        assert any(l.startswith(f"D2 BAR delayed={str(bool(delay)).lower()} duplicate=1 count=5 ohlc=100/105/100/104 vol=10 oi=504 revision={delay} ") for l in main)
    assert "D2 KITE frames=1250 packets=11250 unsupported=1250 valid=10000 replay=10000 truncated=1250" in main
    loads = rows("20-CORRECTNESS-WORKLOADS.csv")
    assert len(loads)==4
    for r,rate in zip(loads,[300,700,1000,0]):
        n = rate or 300
        start = int(r["during"])
        assert r["rate"]==str(rate) and 0<=start<=n
        assert [int(r[k]) for k in ("total","retained","offered","received","valid","admitted","durable","after","recovered")]==[n,32,n-32,n-32,n-32,n-32,n-32,n-start,32]
        assert all(r[k]=="0" for k in ("pending","refused","missing","incorrect","duplicate","gap"))
        assert f"D2 LOAD rate={rate} total={n} old=32 live={n-32} byLastOffer={start} tail={n-start} pending=0 gap=false" in main
    for route in ("managed","validator"):
        for order in ("123","132","213","231","312","321"):
            line, = [l for l in main if l.startswith(f"ORDER {route},{order},")]
            assert "103.00|3|" in line and "04:30:02Z|null|null|null|1000|200|101.00|106.00|92.00|100.00|" in line
            assert line.endswith(",103.00,105.00")
    assert "REVOKE submitted=48 queuedVisible=0 authorized=24 redis=24 revoked=0 bound=0 aggregate=0 cold=0 successor=0" in main
    assert any(l.startswith("R22 ROSTER 30001,") for l in main)
    assert "R22 WIDE 1024,501,1024,0,0,1" in main
    assert "R23 KAFKA 3,4,3,3,COMMITTED,REPLAYED" in main
    assert "CUSTODY frames=6 physical=12 duplicate=3 sql=9 components=8 offset=12 pending=0" in main
    assert "C1 RACE [PUBLISHED/0/-, PUBLISHED/9/-, PENDING/3/successor, DISPATCHING/3/-]" in main
    assert "C1 CHECKPOINT interrupted,restarted,1" in flink
    assert "C1 QUERY 7,5,3,2,1,101,CONFLICT,DLQ_1" in flink
    assert any(l.startswith("C1 ICE [") and l.count("conflict")==15 for l in flink)
    historical=rows("observed.csv",prior)
    assert len(historical)==7500
    data="".join("|".join(v.values())+"\n" for v in historical).encode()
    assert hashlib.sha256(data).hexdigest()=="2687c1a5c8a7465fb11d883486a6958b02cb9f8e12ec6d071bafbfc36f0fa141"
    assert "A2 LEDGER 20261224,10000,7500,7500,10000,e1a548948b6e03c6e2611f10938cb065b5e6a00aaa3581afafd7500ab28e9dca" in main
    assert Counter(l for l in main if l.startswith("C1 EDGE "))==Counter(
        l for l in (prior/"logs"/"finalR1.txt").read_text().splitlines() if l.startswith("C1 EDGE "))
    for mod, name, lines in (("main","finalD",main),("flink","flinkD",flink)):
        assert attempts[name]["exit"]=="maven-0" and attempts[name]["inputs"]==source
        total=sum(r["Module"]==mod for r in rows("22-TEST-INVENTORY.csv"))
        assert f"[INFO] Tests run: {total}, Failures: 0, Errors: 0, Skipped: 0" in lines
        assert "[INFO] BUILD SUCCESS" in lines
    assert attempts["nativeD"]["exit"]=="cargo-0" and attempts["bridgeD"]["exit"]=="java-0"
    assert attempts["nativeD"]["inputs"]==attempts["bridgeD"]["inputs"]==source
    assert log("bridgeD")==[
        "D2 BRIDGE stage=0 physical=5 offset=5 sql=5 ticks=4 high=104.00 vol=10 oi=504 coverage=UNRESOLVED",
        "D2 BRIDGE stage=1 physical=7 offset=7 sql=6 ticks=5 high=105.00 vol=10 oi=504 coverage=UNRESOLVED",
        "D2 VIEW nanoseconds=-1 status=BEFORE_KNOWLEDGE high=null",
        "D2 VIEW nanoseconds=0 status=AVAILABLE high=104",
        "D2 VIEW nanoseconds=59999999999 status=AVAILABLE high=104",
        "D2 VIEW nanoseconds=60000000000 status=AVAILABLE high=105",
        "D2 CLOCK evicted=6 expiredHead=true expiredClock=true rejected=99 price=105 oi=2500 vol=500 prior=null"
    ]
    native = Counter()
    for line in log("nativeD"):
        if line.startswith("PASS "):
            native[(suite,line[5:])] += 1
        else:
            suite = line
    assert native==Counter((r["Suite"],r["Case"]) for r in rows("22-TEST-INVENTORY.csv")
                           if r["Module"]=="rust")
    print("PASS recorded test, crash, ledger and historical reconciliation. Services were not started.")


if __name__ in ("__main__","staged"):
    mode = "execution" if __name__=="staged" or len(sys.argv)==1 else sys.argv[1]
    if mode not in ("integrity","execution","correctness","production"):
        raise SystemExit("Use integrity, execution, correctness or production")
    check()
    if mode!="integrity":
        execution()
    if mode=="correctness":
        raise SystemExit("PARTIAL. Historical obligations and unknown coverage remain. See 24-REMAINING-GAPS.md.")
    if mode=="production":
        raise SystemExit("BLOCKED. Live, independent-host and source coverage gates remain open.")
