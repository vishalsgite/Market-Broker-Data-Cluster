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
pin = "5a0e52fb016dcc8b79e0c02ca937030626a40c99"
source = "7177befa8fb59a2218bfc64a2e61d683fa5f92eafbd6f86af27d4e5c7e83b87b"
prior = here.with_name("VYT-E2E-DHAN-02C-R5A-R2.3")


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


def require_files(actual, expected):
    assert actual == expected, "evidence package changed"


def check():
    assert not git("rev-list", "HEAD.." + pin)
    assert git("rev-parse", "HEAD^") == (here/"implementation.txt").read_text().strip()
    assert git("rev-parse", "HEAD^^") == pin
    files = {p.relative_to(here).as_posix() for p in here.rglob("*")
             if p.is_file() and p.name != "checksums.sha256" and "__pycache__" not in p.parts}
    expected = manifest("checksums.sha256",here)
    require_files(files,expected)
    assert "13-HISTORICAL-REPLAY-RECONCILIATION.csv" in files
    try:
        require_files(files - {"13-HISTORICAL-REPLAY-RECONCILIATION.csv"},expected)
    except AssertionError:
        pass
    else:
        raise AssertionError("missing-file control was accepted")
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
    old = rows("17-TEST-INVENTORY.csv", prior)
    tests = rows("19-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "flink"}
    assert len(tests) == 1521
    assert len(sources) == 1143
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all((r["Module"] == "rust") == (r["Execution"] == "R2.3 unchanged module") for r in tests)
    old = rows("18-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("20-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 214
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert rows("attempts.csv")[-1]["inputs"] == source
    assert rows("attempts.csv")[-1]["exit"] == "maven-0"





def reference():
    """Independent 48-bit Random generator and reference version sequence."""
    state = (20261224 ^ 0x5DEECE66D) & ((1 << 48)-1)

    def draw(n):
        nonlocal state
        while True:
            state = (state * 0x5DEECE66D + 11) & ((1 << 48)-1)
            top = state >> 17
            if n & (n-1) == 0:
                return n * top >> 31
            if top - top % n + (n-1) < (1 << 31):
                return top % n

    for i in range(2500):
        if i == 0:
            slot, price, nanos = 4, 100, 0
        else:
            slot, price, nanos = draw(8), 100+draw(4096), draw(1000)
        volume = 0 if i % 13 == 0 else 5000+i
        oi = "null" if slot < 3 else (0 if i % 11 == 0 else 1000+i)
        for revision, close in enumerate((price, price+2, price+1)):
            yield f"{i}|{slot}|{revision}|{close}|{volume}|{oi}|{nanos}\n"


def compare(ledger, candidate):
    missing = Counter(ledger) - Counter(candidate)
    extra = Counter(candidate) - Counter(ledger)
    return sum(missing.values()), sum(extra.values())


def reconcile(ledger):
    numbers = []
    for s in range(8):
        matches = [r.split("|") for r in ledger if r.split("|")[1] == str(s)]
        v = len(matches)
        assert v % 3 == 0
        n = v // 3
        numbers.append([s,n,n*4,n,v,v,4*n,
                        sum(x[4]=="0" for x in matches),sum(x[5]=="0" for x in matches),
                        sum(x[5]=="null" for x in matches)])
    return numbers

def execution():
    import runpy
    before = runpy.run_path(str(here/"before.py"))
    attempts = rows("attempts.csv")
    for stage in ("redVintage","redEvidence"):
        fp, _ = before["build"](root,stage)
        attempt = next(x for x in attempts if x["id"]==stage)
        assert attempt["inputs"]==fp and attempt["exit"]=="maven-1"
    raw = (here/"main.log.txt").read_text().splitlines()
    old = (here/"baseline.log.txt").read_text().splitlines()
    lake = (here/"flink.log.txt").read_text().splitlines()
    assert [x for x in old if x.startswith("A2 ")] == [
        "A2 CORRECTION claimById,markPublished",
        "A2 INTERVAL AMBIGUOUS_MULTIPLE_IDENTITIES,false,1",
        "A2 CONFLICT 0,1", "A2 SESSION [findPendingReprocess]", "A2 DHAN false,1",
        "A2 PROVIDER null", "A2 LEGACY false,KITE"]
    assert old.count("[INFO] BUILD FAILURE")==2
    assert "A2 ICEBERG COMMITTED_2,ABORTED_1,SOURCE_SYSTEM,KNOWN_NS,INGESTED" in lake
    assert "[INFO] Tests run: 105, Failures: 0, Errors: 0, Skipped: 0" in lake
    assert "[INFO] BUILD SUCCESS" in lake
    assert "[INFO] BUILD SUCCESS" in raw
    assert f"[INFO] Tests run: {1521-227}, Failures: 0, Errors: 0, Skipped: 0" in raw
    for s in ["CORRECTION claimById,markFailed", "VINTAGE CE,PE,CE,EXACT_END,PLUS_NS_DENIED,LATE_GAP_DENIED",
              "INTERVAL AMBIGUOUS_MULTIPLE_IDENTITIES,true,0","LEGACY false,KITE",
              "SESSION [findPendingReprocess, beginReprocessing]", "DHAN true,0","PROVIDER KITE",
              "CONFLICT 4,1","CONCURRENT 8,1,3,4","SPOOL 2,1,1,0",
              "COLD CORRUPT_REFUSED,MISSING_REFUSED,0_UPLOAD","QUOTE_MAPPING 4,3,3,3,GZIP_FIELDS",
              "CHART SAME_NUMBER,EFFECTIVE_ONLY,REUSED_DENIED,SEGMENT_DENIED"]:
        assert raw.count("A2 "+s)==1,s
    assert raw.count("A2 PIN MISSING_ROLLBACK,MISMATCH_ROLLBACK")==1
    assert (here/"edges.log.txt").read_text().splitlines() == [
        "EDGE C_REMOVAL 2,CE,PE,ABSENT,OUTAGE_0,RECOVERED_1",
        "EDGE ACK 1_PENDING,1_RETRY,2_PHYSICAL,1_LOGICAL,PE,OI_ZERO",
        "EDGE TIE 100,101,101,ORDER_201"]
    assert len(rows("fixture-errors.csv"))==6
    by_id = {r["id"]:r for r in attempts}
    assert by_id["edges"]["exit"]=="java-0" and by_id["edges"]["inputs"]==source
    assert by_id["pinHistory"]["exit"]=="maven-0" and by_id["pinHistory"]["inputs"]==source
    assert by_id["finalHistory"]["exit"]=="maven-1" and "Errors: 6" in by_id["finalHistory"]["surefire"]
    assert by_id["flinkGate"]["exit"]=="maven-0"
    assert raw.count("A2 CLOCK absent,100,102,101,9-BOUNDARIES")==3
    inherited = (prior/"results.txt").read_text().splitlines()
    stable = [s for s in inherited if not s.startswith(("[INFO]", "SATURATION "))]
    assert not (Counter(stable) - Counter(raw))
    assert sum(x.startswith("ORDER ") for x in raw)==12
    assert sum(x.startswith("R22 MAP ") for x in raw)==10
    for path, minimum in (("socket",1500000000), ("direct",732597000)):
        expected = f"SATURATION {path} held=32 queue=512 additional=236 next=1 refused=0 recovered=781 unique=781 last=781 gap=false stallNs="
        measured = [int(s[len(expected):]) for s in raw if s.startswith(expected)]
        assert len(measured)==1 and measured[0]>=minimum
    ledger = list(reference())
    assert len(ledger)==len(set(ledger))==7500
    sig = hashlib.sha256("".join(ledger).encode()).hexdigest()
    assert "A2 LEDGER 20261224,10000,7500,7500,10000,"+sig in raw
    assert compare(ledger,ledger[::-1]) == (0,0)
    assert compare(ledger,ledger[:-1]) == (1,0)
    assert compare(ledger,ledger[:-1]+[ledger[0]]) == (1,1)
    assert compare(ledger,[ledger[0].replace("|100|","|105|")]+ledger[1:]) == (1,1)
    slots = rows("13-HISTORICAL-REPLAY-RECONCILIATION.csv")
    assert [list(map(int,list(row.values())[:10])) for row in slots] == reconcile(ledger)
    assert [x["symbol"] for x in slots] == ["NIFTY","INDIA VIX","EQUITY","FUT-E1",
                                            "25000CE-E1","25000PE-E1","25500PE-E2","25500CE-E2"]
    def subset(stage,folder):
        items = (stage/"inputs.sha256").read_text().splitlines()
        return [s for s in items if s.split("  ",1)[1].startswith(folder)]
    assert subset(here,"rust/")==subset(prior,"rust/")
    assert subset(here,"flink-datalake/")== (here/"flink.sha256").read_text().splitlines()
    print("PASS recorded execution checks and missing, changed and equal-count substitution controls")
    print("Independent version digest",sig,"No services started.")


if __name__ in ("__main__", "staged"):
    mode = ("execution" if __name__ == "staged" or len(sys.argv)==1 else sys.argv[1])
    if mode not in ("integrity", "execution", "production", "ledger"):
        raise SystemExit("Use integrity, execution, ledger or production")
    check()
    if mode != "integrity":
        execution()
    if mode == "ledger":
        sys.stdout.writelines(reference())
    if mode == "production":
        raise SystemExit("BLOCKED. See 21-REMAINING-GAPS.md.")
