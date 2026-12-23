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
pin = "a808e7bc3b15aa536907eeabdf59c376cb7ca31b"
source = "bdfbae4e83e5c3f92dd4a4220ea8802f20c92c2cb912838116e374468ed1d5bb"
prior = here.with_name("VYT-E2E-DHAN-02C-R5A-R2.1")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 21
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("19-CHANGED-FILE-INVENTORY.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("12-TEST-INVENTORY.csv", prior)
    tests = rows("16-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main", "rust"}
    assert len(tests) == 1490
    assert len(sources) == 1135
    current = {key(t) for t in tests if t["Baseline"] == "retained"}
    assert current == set(map(key, old))
    assert all((r["Module"] == "flink") == (r["Execution"] == "R2 unchanged module") for r in tests)
    old = rows("13-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("17-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 154
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert rows("attempts.csv")[-1]["inputs"] == source
    assert rows("attempts.csv")[-1]["exit"] == "maven-0"




def canonical(key):
    import uuid
    data = hashlib.md5(key.encode("utf-8"), usedforsecurity=False).digest()
    return str(uuid.UUID(bytes=data, version=3))


def option(index):
    from datetime import date, timedelta
    expiry = date(2027, 1, 5) + timedelta(weeks=index-1)
    strike = 24500 + index*500
    side = "CE" if index % 2 else "PE"
    symbol = f"NIFTY{expiry:%Y%m%d}{strike}{side}"
    return canonical(f"NFO|NFO-OPT|OPTION|NIFTY|{expiry}|{strike}|{side}|{symbol}")


def roster():
    total = hashlib.sha256()
    index = {1: "NIFTY 50", 2: "NIFTY BANK", 3: "INDIA VIX"}
    for token in range(1, 30002):
        if token in index:
            key = f"NSE|INDICES|INDEX|{index[token]}||||{index[token]}"
        elif token == 30001:
            key = "NFO|NFO-OPT|OPTION|SYN|2026-12-29|125.123456|CE|SYNCE"
        else:
            key = f"NSE|NSE|EQUITY|SYN||||EQ{token}"
        total.update(f"{token}|{canonical(key)}\n".encode("ascii"))
    return total.hexdigest()


def lines(name):
    return (here/name).read_text(encoding="utf-8").splitlines()


def occurrences():
    actual = rows("16-TEST-INVENTORY.csv")
    assert Counter(x["Module"] for x in actual) == {"main": 1265, "rust": 122, "flink": 103}
    assert Counter(x["Module"] for x in actual if x["Baseline"] == "retained") == {
        "main": 1251, "rust": 121, "flink": 103}
    # The Rust run used identical Rust inputs. Flink results came from R2.
    rust = [x for x in lines("inputs.sha256") if x[66:].startswith("rust/")]
    assert lines("rust.sha256") == rust
    native = rows("rust-attempts.csv")
    assert [r["stage"] for r in native] == ["native", "release", "debug"]
    for run in native:
        assert run["module"] == digest(here/"rust.sha256") and run["exit"] == "cargo-0"
    suites = rows("rust-results.csv")
    assert len(suites) == 13
    assert Counter(t["Suite"] for t in actual if t["Module"] == "rust") == {
        r["suite"]: int(r["passed"]) for r in suites if int(r["passed"])}
    assert not any(int(r[k]) for r in suites for k in ("failed", "ignored", "filtered", "measured"))
    old = (prior/"inputs.sha256").read_text(encoding="utf-8").splitlines()
    assert [x for x in lines("inputs.sha256") if x[66:].startswith("flink-datalake/")] == [
        x for x in old if x[66:].startswith("flink-datalake/")]
    case = "src/test/java/com/marketdata/instrument/service/MasterOverlapTest.java"
    historical = old + [digest(here/"before/MasterOverlapTest.java")+"  "+case]
    red = "".join(x+"\n" for x in sorted(historical, key=lambda x:x[66:]))
    assert hashlib.sha256(red.encode()).hexdigest() == rows("attempts.csv")[0]["inputs"]
    attempts = rows("attempts.csv")
    assert len(attempts) == len({a["id"] for a in attempts}) == 11
    import re
    issues = Counter((i["attempt"], i["status"]) for i in rows("failed-cases.csv"))
    expected_issues = Counter()
    for attempt in attempts:
        stats = re.fullmatch(r"Tests run: (\d+), Failures: (\d+), Errors: (\d+), Skipped: (\d+)", attempt["surefire"])
        run, fails, errors, skipped = (int(v) for v in stats.groups())
        assert run > 0
        assert attempt["exit"] == ("maven-1" if fails + errors else "maven-0")
        for field, n in [("failure", fails), ("error", errors), ("skipped", skipped)]:
            if n:
                expected_issues[(attempt["id"], field)] = n
    assert issues == expected_issues
    assert attempts[-1]["tests"] == "clean verify" and run == 1265 and skipped == 0
    cases = {x["Case"] for x in actual}
    for check_name in ("committedRosterAndRollbackReachActualSidecar",
                       "interruptedWideRosterReconcilesAfterFirstSnapshotBatch", "activationOrderRollbackFailureAndRestart", "qualifyAsynchronousRoster",
                       "populatedUpgradeAndConflictingIncumbents", "activationAndRedisPublicationAreOrdered",
                       "missingPartialWrongAndReplacedAcknowledgementsCannotAuthorize",
                       "realSnapshotDeltaAndSupervisorReplacement", "equivalentProviderContractAndConflictingSpecifications",
                       "refreshDuringDownloadIsNotForgotten", "syntheticSegmentsAndMatchingDoNotUseSymbolSimilarity",
                       "anotherProcessAndRetryCeilingAreObservable", "independentNormalizedContractKeys",
                       "tests::acknowledgement_checks_installed_identities_not_cardinality"):
        assert any(c.split("(")[0] == check_name for c in cases), check_name


def compare():
    expected = dict(A=2, B=2, C=4, D=1, E=1, G1=5, G2=6, G3=7, H=8, F=9)
    baseline = rows("04-PRE-FIX-COUNTEREXAMPLES.csv")
    final = rows("07-ACTIVATION-AND-ROLLBACK.csv")
    for table, file, corrected in [(baseline, "before/results.txt", False), (final, "results.txt", True)]:
        raw = [s.split(" ", 2)[2].split(",") for s in lines(file) if s.startswith("R22 MAP ")]
        assert [list(r.values())[:9] for r in table] == raw
        assert [r["case"] for r in table] == list(expected)
        for r in table:
            idx = expected[r["case"]]
            assert int(r["target"]) == idx and r["expected"] == option(idx)
            ok = (r["actual"] == option(idx) and int(r["lot"]) == idx
                  and int(r["missing"]) == int(r["extra"]) == 0)
            assert str(ok).lower() == r["matched"] and ok == corrected
    assert "R22 CHILD activeBeforeRestart=8" in lines("before/results.txt")
    actual = lines("results.txt")
    assert "R22 CHILD activeBeforeRestart=3" in actual
    assert "R22 WIDE 1024,501,1024,0,0,1" in actual
    mirrored = [line.split(" ", 2)[2].split(",") for line in actual if line.startswith("R22 MIRROR ")]
    assert [(r[0], r[3]) for r in mirrored] == [(str(i), option(i)) for i in [1, 2, 1]]
    for left, right in zip(mirrored, mirrored[1:]):
        assert int(left[1]) < int(right[1]) and int(left[2]) < int(right[2])
    assert "R22 SPEC EQUIVALENT,LOT_CONFLICT,TICK_CONFLICT,PREDECESSOR_PRESERVED" in actual
    assert "R22 UPGRADE V55,V56,CONFLICT_ROLLED_BACK,QUALIFIED_ON_RESTART,1" in actual
    assert lines("before/rebind.txt") == ["R22 REBIND 99.00"]
    assert "R22 REBIND WITHHELD" in actual
    assert "R22 QUOTE 103,1000,200,101,106,92,100,10:00:02,ABA,RESTART" in actual
    assert "R22 NATIVE " + ",".join(f"{i},{option(i)}" for i in (1,2,3)) in actual
    assert "R22 DHAN 50001," + canonical("NSE|NSE_FNO|OPTION|NIFTY|2027-01-05|25000|CE|NIFTY-SYN-25000-CE") in actual
    assert "R22 BATCH 8,0,8" in actual
    digest_value = roster()
    assert f"R22 ROSTER 30001,{digest_value}" in actual
    partitions = rows("10-FULL-ROSTER-RECONCILIATION.csv")
    assert sum(int(r["eligible"]) for r in partitions) == 30001
    for r in partitions:
        assert r["eligible"] == r["mapped"] and r["verdict"] == "PASS"
        assert not any(int(r[k]) for k in ("outside", "unsupported", "equivalent", "invalid",
                                            "ambiguous", "failed", "pending", "missing", "wrong"))
    previous = (prior/"results.txt").read_text(encoding="utf-8").splitlines()
    def stable(data):
        return sorted(x.split(" stallNs=")[0] for x in data
                      if x.startswith(("ORDER ", "SATURATION ", "REVOKE ", "R2 CACHE ", "R2 CRASH ", "MIXED ")))
    assert stable(actual) == stable(previous)
    assert len([l for l in actual if l.startswith("ORDER ")]) == 12
    assert "[INFO] Tests run: 1265, Failures: 0, Errors: 0, Skipped: 0" in actual
    assert "[INFO] BUILD SUCCESS" in actual
    print("PASS 10 activation comparisons, roster", digest_value, "and R2.1 controls")
    print("Production BLOCKED. See 18-REMAINING-GAPS.md.")


if __name__ in ("__main__", "staged"):
    check()
    occurrences()
    compare()
