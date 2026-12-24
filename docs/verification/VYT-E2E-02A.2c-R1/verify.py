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
pin = "a1d4debdd28a544e9c615106aac153fea327a677"
source = "e8715aa4958320c223fcefa3a20cf1d917d2214cbc17ceed494a1c364eba0a05"
prior = here.with_name("VYT-E2E-02A.2c")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 24
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("22-CHANGED-FILE-INVENTORY.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("19-TEST-INVENTORY.csv", prior)
    renamed = [r for r in old if r["Case"]=="replaceAllowsOverwriteWhenBothCommittedAndIncomingAreLegacyWithNoSequenceInfo"]
    assert len(renamed)==1 and renamed[0]["Module"]=="flink"
    renamed[0]["Case"]="replaceRejectsConflictWhenBothCommittedAndIncomingAreLegacyWithNoSequenceInfo"
    tests = rows("19-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "flink"}
    assert len(tests) == 1534
    assert len(sources) == 1144
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all((r["Module"] == "rust") == (r["Execution"] == "02A.2c unchanged module") for r in tests)
    old = rows("20-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("20-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 236
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert rows("attempts.csv")[-1]["inputs"] == source
    assert rows("attempts.csv")[-1]["exit"] == "java-0"





def module(script):
    scope = {"__file__":str(here/script), "__name__":"evidence"}
    exec(compile((here/script).read_text(),script,"exec"),scope)
    return scope


def execution():
    import datetime
    import uuid
    attempts = {r["id"]:r for r in rows("attempts.csv")}
    def output(stage):
        return (here/"logs"/(stage+".txt")).read_text(encoding="utf8").splitlines()
    for red in ("redSQL","redIce"):
        calculated, files = module("before.py")["build"](root,red)
        assert attempts[red]["inputs"] == calculated
        assert attempts[red]["exit"] == "maven-1" and "Failures: 2, Errors: 0" in attempts[red]["surefire"]
        assert all("/test/java/" in p for p in files)
    assert "C1 CLOCK [BEFORE_KNOWLEDGE/-, AVAILABLE/100, AVAILABLE/100, AVAILABLE/100, AVAILABLE/100]" in output("redSQL")
    assert "C1 VALIDATE Optional.empty" in output("redIce")
    assert "C1 RACE [PENDING/1/late, FAILED/10/late, PUBLISHED/3/successor, PUBLISHED/3/-]" in output("redSQL")
    assert [x for x in output("redIce") if x.startswith("C1 ICE ")][0].count("silent")==9
    tests = rows("19-TEST-INVENTORY.csv")
    for m,tag in (("main","finalR1"),("flink","flinkR1")):
        n = sum(r["Module"] == m for r in tests)
        assert attempts[tag]["inputs"] == source and attempts[tag]["exit"]=="maven-0"
        assert f"[INFO] Tests run: {n}, Failures: 0, Errors: 0, Skipped: 0" in output(tag)
        assert "[INFO] BUILD SUCCESS" in output(tag)
    def rust(folder):
        return [x for x in (folder/"inputs.sha256").read_text().splitlines() if "  rust/" in x]
    assert rust(here)==rust(prior) and rust(prior)
    assert "C1 LIFETIME reopened,1,rejected,5,duplicate,1,unchanged" in output("lifetime")
    assert len(rows("04-PRE-FIX-COUNTEREXAMPLES.csv"))==25
    assert sum(int(x["submissions"]) for x in rows("14-HISTORICAL-REPLAY-RESULTS.csv"))==10000
    assert len(rows("13-CROSS-SINK-RECONCILIATION.csv"))==5
    main, flink = output("finalR1"),output("flinkR1")
    assert "C1 RACE [PUBLISHED/0/-, PUBLISHED/9/-, PENDING/3/successor, DISPATCHING/3/-]" in main
    assert "C1 CLOCK [CONFLICT/-, CONFLICT/-, CONFLICT/-, CONFLICT/-, CONFLICT/-]" in main
    assert "C1 UPGRADE 5,2,PENDING+expired,origin+conflict-preserved" in main
    assert "C1 TIMEOUT lost-reply,2,1,published" in flink
    assert "C1 CHECKPOINT interrupted,restarted,1" in flink
    assert "C1 QUERY 7,5,3,2,1,101,CONFLICT,DLQ_1" in flink and "C1 BROKER 8,5-regular,2-conflicting,1-impossible" in flink
    assert [x for x in flink if x.startswith("C1 ICE ")][0].count("conflict")==15
    schedules = [l for l in main if l.startswith("ORDER ")]
    assert len(schedules)==12 and all("|1000|200|101.00|106.00|92.00|100.00|" in x and x.endswith("02Z,"+("false" if x.startswith("ORDER validator,") else "true")+",103.00,105.00") for x in schedules)
    oracle = module("oracle.py")
    data = oracle["verify"](here)
    assert len(data)==7500
    edges = rows("06-POINT-IN-TIME-BOUNDARIES.csv")
    assert len(edges)==36
    for e in edges:
        second,_,frac=e["utc_cutoff"][:-1].partition(".")
        value = (datetime.datetime.fromisoformat(second)-oracle["BASE"]).seconds*10**9+int(frac.ljust(9,"0"))
        close = ("-" if value<62123456789 else "100" if value<300*10**9 else "102" if value<600*10**9 else "101")
        assert close==e["expected_close"]==e["observed_close"]
        assert main.count("C1 EDGE "+e["utc_cutoff"]+","+close)==3
    keyed=Counter()
    for r in data[:3]:
        key="|".join(r[i] for i in (0,1,6,7,12,13))
        logical=uuid.UUID(bytes=hashlib.md5(key.encode(),usedforsecurity=False).digest(),version=3)
        assert f"C1 SQL {r[13]},{logical},published,generation2" in flink
        keyed["C1 ROW "+",".join([r[13],r[9],r[20][11:-1],r[17]])]=[2,2,1][int(r[13])]
    assert Counter(l for l in flink if l.startswith("C1 ROW "))==keyed
    print("PASS recorded execution, baseline counterexamples, 7500-row oracle, clocks and transport reconciliation")
    print("No services started. Production qualification remains blocked.")


if __name__ in ("__main__", "staged"):
    mode = ("execution" if __name__=="staged" or len(sys.argv)==1 else sys.argv[1])
    if mode not in ("integrity","execution","production"):
        raise SystemExit("Use integrity, execution or production")
    check()
    if mode!="integrity":
        execution()
    if mode=="production":
        raise SystemExit("BLOCKED. See 21-REMAINING-GAPS.md.")
