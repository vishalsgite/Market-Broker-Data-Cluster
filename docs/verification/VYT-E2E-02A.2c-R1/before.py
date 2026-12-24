"""Apply only to a clean, disposable, detached 02A.2c checkout. No code is executed."""
import hashlib
import json
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIN = "a1d4debdd28a544e9c615106aac153fea327a677"


def git(repo, *args):
    return subprocess.check_output(["git", *args], cwd=repo).decode()


def sha(data):
    return hashlib.sha256(data.replace(b"\r\n", b"\n")).hexdigest()


def build(repo, stage):
    prior = repo / HERE.parent.relative_to(HERE.parents[2]) / "VYT-E2E-02A.2c/inputs.sha256"
    entries = {path: sig for sig, path in (v.split("  ", 1) for v in prior.read_text().splitlines())}
    files = {}
    for path, suffix in json.loads((HERE/(stage+".txt")).read_text()).items():
        assert path.startswith(("src/test/java/","flink-datalake/src/test/java/")) and ".." not in path and path.endswith("Test.java")
        old = git(repo, "show", PIN+":"+path).replace("\r\n","\n") if path in entries else ""
        assert not old or sha(old.encode()) == entries[path]
        body = (old.rstrip()[:-1].rstrip() if old else "") + suffix
        files[path] = body.encode("utf8")
        entries[path] = sha(files[path])
    fp = sha("".join(entries[k]+"  "+k+"\n" for k in sorted(entries)).encode())
    return fp, files


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O")
    repo = Path.cwd()
    assert git(repo, "rev-parse", "HEAD").strip() == PIN
    assert not git(repo, "branch", "--show-current").strip() and not git(repo, "status", "--porcelain")
    stage = sys.argv[1]
    assert stage in ("redSQL", "redIce")
    fp, files = build(repo,stage)
    import csv
    with (HERE/"attempts.csv").open(newline="") as f:
        assert fp == next(r["inputs"] for r in csv.DictReader(f) if r["id"] == stage)
    for name, data in files.items():
        (repo/name).write_bytes(data)
    print(stage,fp)
