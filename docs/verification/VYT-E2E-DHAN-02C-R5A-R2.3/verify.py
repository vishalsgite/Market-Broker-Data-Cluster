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
pin = "23336a7da863aaa8237f5c9a2d4315a7f5828a42"
source = "0e547f3b292076d53c3e4680d5628742b0aec7bba61e69e5dc4fbdb4e48c32b2"
prior = here.with_name("VYT-E2E-DHAN-02C-R5A-R2.2")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 22
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("20-CHANGED-FILE-INVENTORY.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("16-TEST-INVENTORY.csv", prior)
    tests = rows("17-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main"}
    assert len(tests) == 1501
    assert len(sources) == 1139
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all((r["Module"] != "main") == (r["Execution"] == "R2.2 unchanged module") for r in tests)
    old = rows("17-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("18-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 178
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert rows("attempts.csv")[-1]["inputs"] == source
    assert rows("attempts.csv")[-1]["exit"] == "maven-0"




def reference():
    # Independent stream enumeration including the Exact Java Random.nextInt(3) rejection rule.
    mask = (1 << 48) - 1
    state = (230031 ^ 0x5DEECE66D) & mask

    def draw(limit):
        nonlocal state
        while True:
            state = (state * 0x5DEECE66D + 11) & mask
            sample = state >> 17
            if limit == 4:
                return sample >> 29
            if sample - sample % limit + limit - 1 < 2**31:
                return sample % limit

    controls = {2: "MAPPING_UNAVAILABLE", 6: "INDETERMINATE", 10: "DEPENDENCY_UNAVAILABLE",
                15: "RETRYABLE", 19: "IDENTITY_CONFLICT", 20: "IDENTITY_CONFLICT", 26: "IDENTITY_CONFLICT"}
    for run in range(1, 401):
        missing = False
        for i in range(1, 31):
            if i in (3, 7, 11, 16, 28):
                size = 8
            elif i in (4, 8, 12, 17):
                size = 44
            elif i in (1, 2, 6, 10, 15, 19, 20, 23, 25, 26, 27, 30):
                size = 184
            else:
                size = (8, 44, 184)[draw(3)]
            volume = "null" if size == 8 else 100 * i if draw(4) else 0
            oi = "null" if size != 184 else 500 * i if draw(4) else 0
            if i == 29:
                disposition = "STALE"
            elif i == 24:
                disposition = "DUPLICATE"
            elif missing and (size < 184 or i == 21):
                disposition = "UNRESOLVED_PREDECESSOR"
            else:
                missing = i in controls
                disposition = controls.get(i, "COMMITTED")
            yield f"{run}/{i}|{size}|{volume}|{oi}|{disposition}|{str(missing).lower()}\n"


def execution():
    attempts = {r["id"]: r for r in rows("attempts.csv")}
    before = (here/"before/results.txt").read_text().splitlines()
    for tag in ("red23", "red23b", "red23c"):
        restored = (prior/"inputs.sha256").read_text().splitlines()
        test = "src/test/java/com/marketdata/connectivity/ownership/QuoteRecoveryTest.java"
        restored.append(digest(here/"before"/tag/"QuoteRecoveryTest.java")+"  "+test)
        body = "".join(line+"\n" for line in sorted(restored, key=lambda x: x.split("  ")[1]))
        assert hashlib.sha256(body.encode()).hexdigest() == attempts[tag]["inputs"]
        assert attempts[tag]["exit"] == "maven-1"
    canonical = "67711a02-a470-32a7-a6af-0abea6e1f2e7"
    assert f"red23c R23 MAP {canonical},null,103.00,500,100,2025-06-12T04:30:01Z,IDLE,0" in before
    assert "red23c R23 PRICES 99.00,105.00" in before
    log = (here/"results.txt").read_text().splitlines()
    identity = {r["id"] for r in rows("attempts.csv") if r["inputs"] == source and r["exit"] == "maven-0"}
    assert "final23" in identity
    for line in (f"MAP {canonical},{canonical},103.00,1000,200,2025-06-12T04:30:02Z,IDLE,0",
                 "PRICES 103.00,105.00", "KAFKA 3,4,3,3,COMMITTED,REPLAYED",
                 "RESTART PENDING,OLD_FENCED,REGRESSION_WITHHELD,REPAIRED",
                 "UPGRADE V56,V57,UNCHANGED_BINDING,NO_INFERRED_REPAIR",
                 "SUCCESSOR IDLE,true", "BARRIER MISSING,UNAVAILABLE,CONFLICT,RECOVERED_3",
                 "TOKEN SAME_MASTER_CONTENT,MOVED,SPEC_CHANGE,FUTURE_OI_ZERO,NO_HISTORY",
                 "ABA REBOUND,PRIOR_ABSENT,OLD_WITHHELD,PROCESS_SOURCE,DELAYED_REJECTED",
                 "CONFLICT ZERO,LOST_REPLY,PARTIAL_WITHHELD,DUPLICATE,STALE,REPAIRED"):
        assert log.count("R23 "+line) == 1, line
    for i in range(1, 4):
        assert f"red23b R23 FAMILY 6000{i},UNCERTAIN,false" in before
        assert f"R23 FAMILY 6000{i},IDLE,true" in log
    for k in ("stable", "index", "master", "new", "generation"):
        a = "100,IDLE,true" if k == "stable" else "0,UNCERTAIN,false"
        b = "100,IDLE,true" if k in ("stable", "index") else "0,UNCERTAIN,false"
        assert f"red23b R23 CALLBACK {k},{a}" in before
        assert f"R23 CALLBACK {k},{b}" in log
    replay = list(reference())
    checksum = hashlib.sha256("".join(replay).encode()).hexdigest()
    assert len(replay) == 12000 and "R23 ORACLE 230031,12000," + checksum in log
    counts = Counter(r.split("|")[4] for r in replay)
    assert counts == {r["disposition"]: int(r["count"]) for r in rows("15-RANDOMIZED-ORACLE-RESULTS.csv")}
    assert all(f"R23 TRANSITION {k},{n}" in log for k,n in counts.items())
    assert sum(x.startswith("R23 DEPENDENCY ") and x.endswith(",WITHHELD,REPAIRED") for x in log)==3
    assert sum(x.startswith("ORDER ") for x in log) == 12
    assert sum(x.startswith("R22 MAP ") for x in log) == 10
    for previous in (prior/"results.txt").read_text().splitlines():
        if previous.startswith(("R22 ", "ORDER ", "REVOKE ", "R2 CACHE", "R2 CRASH", "MIXED ", "ROLLBACK ", "REDIS ")):
            assert previous in log, previous[:60]
    for path, floor in (("socket",1500000000), ("direct",732597000)):
        fixed = f"SATURATION {path} held=32 queue=512 additional=236 next=1 refused=0 recovered=781 unique=781 last=781 gap=false stallNs="
        stalls = [int(x[len(fixed):]) for x in log if x.startswith(fixed)]
        assert len(stalls) == 1 and stalls[0] >= floor
    assert "BUILD SUCCESS" in "\n".join(log)
    assert f"[INFO] Tests run: {1501-225}, Failures: 0, Errors: 0, Skipped: 0" in log
    print("PASS recorded execution and replay ledger", checksum, "No services started.")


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
        raise SystemExit("BLOCKED. See remaining gaps and inherited obligations.")
