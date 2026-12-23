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
pin = "452448f0df8160aaec00e93a56dab46eca7aba83"
source = "3e689666a2449d90b59a7809a5a61668eae6bf06ec15f7f17baa704b392fb4a8"
prior = here.with_name("VYT-E2E-DHAN-02C-R5A-R2")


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
    assert len(list(here.glob("[0-9][0-9]-*"))) == 17
    assert digest(here/"inputs.sha256") == source
    sources = manifest("inputs.sha256", root)
    assert sources == {p for p in git("ls-files").splitlines()
                       if p.startswith(("src/", "rust/", ".mvn/", "flink-datalake/src/"))
                       or p in ("pom.xml", "flink-datalake/pom.xml")}
    changes = {r["Path"]: r["SHA256"] for r in rows("15-CHANGED-FILE-INVENTORY.csv")}
    package = here.relative_to(root).as_posix() + "/"
    assert set(changes) == {p for p in git("diff", "--name-only", pin, "HEAD").splitlines()
                            if not p.startswith(package)}
    for path, sig in changes.items():
        assert not path.startswith("docs/verification/") and digest(root/path) == sig, path
    old = rows("17-COMPLETE-TEST-INVENTORY.csv", prior)
    tests = rows("12-TEST-INVENTORY.csv")
    def key(r):
        return tuple(r[k] for k in ("Module", "Suite", "Case", "Occurrence"))
    identities = Counter(map(key, tests))
    assert not (Counter(map(key, old)) - identities)
    assert len(identities) == len(tests) and all(t["Status"] == "PASS" for t in tests)
    assert {r["Module"] for r in tests if r["Execution"] == "executed"} == {"main"}
    assert len(tests) == 1475
    old = rows("18-REQUIREMENT-TRACEABILITY.csv", prior)
    requirements = rows("13-REQUIREMENT-TRACEABILITY.csv")
    assert requirements[:len(old)] == old and len(requirements) == 127
    print("PASS", len(sources), "inputs", len(files), "files", len(requirements), "decisions")
    print("Occurrences", Counter(r["Module"] for r in tests))
    print("Open", [r["ID"] for r in requirements[len(old):] if r["Scoped status"] != "PASS"])
    assert rows("attempts.csv")[-1]["inputs"] == source
    assert rows("attempts.csv")[-1]["exit"] == "maven-0"


def ordering():
    base = rows("04-PRE-FIX-COUNTEREXAMPLES.csv")
    final = rows("after.csv")
    comparisons = rows("06-BEFORE-AFTER-PERMUTATIONS.csv")
    assert len(base) == len(final) == len(comparisons) == 12
    from itertools import permutations
    assert {(r["Route"], r["Attempt"]) for r in base} == {
        (path, "".join(order)) for path in ("managed", "validator") for order in permutations("123")}
    def verify(r, order, count):
        assert r["Dispatchable"] == count and r["Submitted"] == "123"
        # Independent reducer. An older arrival cannot affect an already newer receipt.
        high = 0
        last_full = 0
        for frame in map(int, order):
            if frame > high:
                high = frame
                if frame < 3:
                    last_full = frame
        assert high == 3
        assert (r["Price"], r["Frame"], r["Receipt"], r["Source"]) == (
            "103.00", "3", "2025-06-12T04:30:03.000000003Z", "MISSING")
        assert all(r[k] == "null" for k in ("Exchange", "CurrentOI", "CurrentVolume", "CurrentOpen"))
        assert all(r[k] == "equal" for k in ("SQL", "TokenAlias", "CanonicalAlias", "Aggregate", "Cold"))
        assert r["F4forwarded"] == str(r["Route"] == "managed").lower()
        assert r["After4"] == ("99.00" if last_full < 2 and r["Route"] == "managed" else "103.00")
        assert r["After5"] == "105.00"
        assert r["Verdict"] == ("PASS" if last_full == 2 else "FAIL")
        n = last_full
        if n:
            assert r["Floor"] == r["PriorExchange"] == f"2025-06-12T04:30:0{n}Z"
            assert r["PriorReceipt"] == r["OiReceipt"] == f"2025-06-12T04:30:0{n}.00000000{n}Z"
            assert r["PriorDelivery"] == r["OiDelivery"] == f"v1:KITE:00000000-0000-0028-0000-000000000003:{n}:0:0"
            assert r["PriorSource"] == "EXCHANGE_WIRE"
            assert (r["PriorOI"], r["PriorVolume"]) == (str(500*n), str(100*n))
            assert [r[k] for k in ("Open", "High", "Low", "Close")] == [
                f"{v}.00" for v in (99+n, 104+n, 94-n, 98+n)]
        else:
            assert r["PriorOI"] == r["PriorReceipt"] == "absent" and r["Floor"] == "null"
    for a, b, c in zip(base, final, comparisons):
        for k in ("Route", "Attempt"):
            assert a[k] == b[k] == c[k]
        verify(a, a["Attempt"], "3")
        verify(b, b["Submitted"], "1")
        for k in ("Floor", "OI", "Volume"):
            field = "Prior"+k if k != "Floor" else k
            assert a[field] == c["Before"+k]
            assert b[field] == c["After"+k] == c["Expected"+k]
        assert a["After4"] == c["BeforeAfter4"] and b["After4"] == c["After4"]
    text = (here/"results.txt").read_text()
    assert text.count("recovered=781 unique=781") == 2
    assert "REVOKE submitted=48 queuedVisible=0 authorized=24 redis=24 revoked=0 bound=0 aggregate=0 cold=0 successor=0" in text
    assert "MIXED accepted=50 repeatedOrOld=100 discrepancies=0" in text
    print("PASS 12 red and 12 final route/schedule results reconciled")


check()
ordering()
print("Integrity PASS. Production BLOCKED.")
