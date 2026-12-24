"""Recreate the initial red tests in a clean disposable checkout. Never edits main."""
import hashlib
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIN = "39a88dc0739cd8d878f83fd5653d776f97a139c4"


def sha(b):
    return hashlib.sha256(b.replace(b"\r\n",b"\n")).hexdigest()


def overlay():
    prior = HERE.with_name("VYT-E2E-02A.2c-R1")/"inputs.sha256"
    entries = {p:s for s,p in (line.split("  ",1) for line in prior.read_text(encoding="utf-8").splitlines())}
    assert sha(prior.read_bytes())=="e8715aa4958320c223fcefa3a20cf1d917d2214cbc17ceed494a1c364eba0a05"
    changes = {}
    for name in ("QuoteRecoveryTest","AdmissionContinuityTest"):
        path, = [p for p in entries if p.endswith("/"+name+".java")]
        raw = subprocess.check_output(["git","show",PIN+":"+path],cwd=HERE)
        assert sha(raw)==entries[path] and raw.rstrip().endswith(b"}")
        suffix = (HERE/"probes"/(name+".txt")).read_bytes().replace(b"\r\n",b"\n")
        changes[path] = raw.rstrip()[:-1].rstrip() + b"\n\n" + suffix
        entries[path]=sha(changes[path])
    manifest="".join(entries[p]+"  "+p+"\n" for p in sorted(entries)).encode()
    assert sha(manifest)=="287a6ddebe73a42d9cd9fa6c3bb22498f86085ca3998b94d9f9cc4247dcc432d"
    return changes


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Do not use -O")
    changes=overlay()
    if len(sys.argv)==2:
        repo=Path(sys.argv[1]).resolve()
        def git(*args):
            return subprocess.check_output(["git",*args],cwd=repo).decode().strip()
        assert git("rev-parse","HEAD")==PIN and not git("branch","--show-current")
        assert not git("status","--porcelain")
        for path in changes:
            assert sha((repo/path).read_bytes())==sha(subprocess.check_output(["git","show","HEAD:"+path],cwd=repo))
        for path,body in changes.items():
            (repo/path).write_bytes(body)
        print("Baseline test overlay applied in detached checkout")
    else:
        print("PASS baseline overlay fingerprint")
