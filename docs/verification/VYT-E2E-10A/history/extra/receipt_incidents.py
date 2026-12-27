"""REC-25. From MBDC run python receipt_incidents.py [audit-output]. Read-only, no trial reruns."""
import csv, hashlib, io, json, subprocess, sys
from pathlib import Path

if not __debug__:
    raise RuntimeError("Run with assertions enabled")
root = Path("docs/verification")
one, two = [root/("VYT-E2E-DHAN-02C-R5A-R"+n) for n in "12"]
digest = {}
def checked(p):
    data = p.read_bytes().replace(b"\r\n",b"\n")
    sha = hashlib.sha256(data).hexdigest()
    assert sha+"  "+p.name in (p.parent/"checksums.sha256").read_text().splitlines(), p
    digest[p.name] = sha
    return data.decode("utf-8")
def rows(p):
    return csv.DictReader(io.StringIO(checked(p)))

trial, = rows(one/"failed-drain.csv")
assert trial["run"]=="syncLong1-2" and trial["gate"]=="FAILED"
assert trial["physicalDelta"]=="UNEQUAL" and trial["typed"]=="UNAVAILABLE"
assert int(trial["scheduled"])==int(trial["offered"])==927000
proof = checked(one/"aborted-observations.txt")
assert "PROOF 2500 2500 2500 2500 " in proof and "PROOF 927000 926764 926764 926764 " in proof
assert "unexpected physical log end" in proof
# Source capture positions begin at 1. Offset 2500 is the first post-warmup Kafka coordinate.
cursor, offset, absent, groups = 2501,2500,[],0
for span, listener in zip(rows(one/"failed-native.csv"), rows(one/"failed-listener.csv"), strict=True):
    first, count = int(span["firstFrame"]), int(span["count"])
    assert first>=cursor and count>0 and first+count<=929501
    assert int(listener["startOffset"])==offset
    absent.extend(range(cursor,first))
    cursor,offset,groups=first+count,offset+count,groups+1
absent.extend(range(cursor,929501))
assert groups==34087 and offset-2500==926764
assert all(int(trial[field])==926764 for field in ("verified","retired","consumerCompleted"))
ledger = list(rows(one/"refusal-window.csv"))
assert absent==[int(r["frame"]) for r in ledger]==list(range(105491,105727))
assert int(trial["refused"])==len(absent)==236
assert len({r["scope"] for r in ledger})==48
for row in ledger:
    index=int(row["frame"])-2501
    assert int(row["index"])==index and int(row["scheduledNs"])==index*10**9//1030
    assert row["status"]=="inferred consecutive refusal"
close, = [r for r in rows(one/"intervals.csv") if r["run"]==trial["run"]
          and r["phase"]=="WRITE_CLOSE" and r["coordinate"]=="104947"]
assert (int(close["startNs"]),int(close["elapsedNs"]))==(99496794600,732597000)
assert 104947+32+512==absent[0]
witness="R2 CRASH durable=1 replayed=1 unconfirmed=3 pending=0 gap=true"
assert checked(two/"before-after.txt").splitlines().count(witness)==2
assert "3 memory remain uncertain" in checked(two/"13-STORAGE-FAULT-INJECTION.csv")
record,=[r for r in rows(two/"14-RESTART-AND-RECOVERY-RESULTS.csv") if r["evidence"]=="R2 CRASH"]
assert record["uncertainty"]=="true" and record["confirmedBefore"]=="1"
assert record["fault"]=="halt during second seal" and "3 memory unconfirmed" in record["outcome"]
if Path(".git").exists():
    rev="08cda87a9e31c0aeffd153edc39c118c7067ed30"
    for cls, expected in {
        "NativeContractTest":['new Delivery.Capture(new UUID(3,4),index)','"dhan","synthetic"'],
        "AdmissionContinuityTest":["frame(cfg,1,oi(1))","frame(cfg,2,oi(2))","for(int i=3;i<=4;i++)",
                                   "R2 CRASH durable=1 held=1 queued=2",witness]
    }.items():
        path="src/test/java/com/marketdata/rustsidecar/nativefeed/"+cls+".java"
        source=subprocess.check_output(["git","show",rev+":"+path])
        sha=hashlib.sha256(source).hexdigest()
        assert sha+"  "+path in (two/"inputs.sha256").read_text().splitlines()
        assert all(pattern in source.decode() for pattern in expected)
        digest[cls]=sha
if len(sys.argv)==2:
    raw=Path(sys.argv[1])
    for logfile,original in [("assembled/failed-native.csv","failed-native.csv"),
                             ("syncLong1-consumer.csv","failed-listener.csv")]:
        assert hashlib.sha256((raw/one.name/logfile).read_bytes().replace(b"\r\n",b"\n")).hexdigest()==digest[original]
    for origin,name,tag in [(one,"syncLong1.log","PROOF 927000 926764 926764 926764 41558300"),
                            (one,"syncLong1.intervals","2,WRITE_CLOSE,99496794600,732597000,104947,0"),
                            (two,"crashes.log",witness),(two,"fresh.log",witness)]:
        b=(raw/origin.name/name).read_bytes()
        assert tag in b.decode("utf-16" if b.startswith(b"\xff\xfe") else "utf-8-sig").splitlines()
        digest[name]=hashlib.sha256(b).hexdigest()
print(json.dumps({"id":"REC-25","r1_unresolved_capture_range":[absent[0],absent[-1]],
                  "r1_unresolved":len(absent),"r1_scopes":48,"r1_gate":trial["gate"],
                  "r2_fixture_held":[2],"r2_fixture_queued":[3,4],"r2_unconfirmed":3,
                  "r2_one_replayed":True,"cross_population_link":"UNESTABLISHED",
                  "lf_sha256_text_or_raw_local_log":digest},indent=2))
