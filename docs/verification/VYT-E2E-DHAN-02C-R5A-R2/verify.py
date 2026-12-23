"""Offline audit on a detached R2 checkout. No runtime test is launched."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import hashlib,csv,subprocess
from collections import Counter,defaultdict
here=Path(__file__).resolve().parent
sys.path.insert(0,str(here/'probes'))
import history,oracle
root=here.parents[2]
prior=history.root
if not __debug__:raise RuntimeError("enable assertions")

def git(*args):
    return subprocess.check_output(["git",*args],cwd=root).decode().strip()
def sha(p):
    return hashlib.sha256(p.read_bytes().replace(b"\r\n",b"\n")).hexdigest()
def read(name,base=here):
    with (base/name).open(encoding="utf-8-sig") as f:return list(csv.DictReader(f))
def manifest(file,base):
    files=set()
    for l in (here/file).read_text().splitlines():
        sig,k=l.split('  ',1)
        assert k not in files and sha(base/k)==sig,k
        files.add(k)
    return files
def source():
    pin="2f047cd36ff02823e232d37f34b0ee1744f84d90"
    assert (here/"baseline.txt").read_text().strip()==pin
    assert not git("rev-list","HEAD.."+pin)
    package=here.relative_to(root).as_posix()+"/"
    expected={p.relative_to(here).as_posix() for p in here.rglob("*") if p.is_file()
              and p.name!="checksums.sha256" and "__pycache__" not in p.parts}
    assert manifest("checksums.sha256",here)==expected
    assert len(list(here.glob("[0-9][0-9]-*")))==23
    paths=manifest("inputs.sha256",root)
    assert len(paths)==1127 and paths=={s for s in git("ls-files").splitlines()
        if s.startswith(("rust/","src/","flink-datalake/src/",".mvn/")) or s in ("pom.xml","flink-datalake/pom.xml")}
    assert sha(here/"inputs.sha256")=="8d271ffcda80b4714f73d6137a379e1690ec20c42d894dfcb4d9adb3b72ee6a9"
    files={r["Path"]:r["SHA256"] for r in read("20-CHANGED-FILE-INVENTORY.csv")}
    assert set(files)=={k for k in git("diff","--name-only",pin,"HEAD").splitlines() if not k.startswith(package)}
    assert not any(k.startswith("docs/verification/") for k in files)
    assert all(sha(root/k)==v for k,v in files.items())
    print("Source and package integrity VERIFIED",len(paths),"inputs",len(expected),"evidence files")

def inventory():
    old=read("21-REQUIREMENT-TRACEABILITY.csv",prior)
    now=read("18-REQUIREMENT-TRACEABILITY.csv")
    assert len(old)==90 and old==now[:90] and len(now)>90
    assert len({r["ID"] for r in now})==len(now)
    combined=[]
    for m,previous in (("main",1226),("flink",103),("rust",121)):
        name=m+"-tests.csv"
        def key(x):return x["Suite"].replace("\\","/"),x["Case"],x["Occurrence"]
        old=Counter(map(key,read(name,prior)))
        current=read(name)
        a=Counter(map(key,current))
        assert len(current)=={"main":1244,"flink":103,"rust":121}[m]
        assert len(a)==len(current) and sum(old.values())==previous and not old-a
        for r in current:
            assert r["Status"]=="PASS" and (r["Baseline"]=="retained")==bool(old[key(r)])
            combined.append(dict(Module=m,**r))
    assert combined==read("17-COMPLETE-TEST-INVENTORY.csv")
    print("Occurrence inventory VERIFIED",len(combined),"including 1450 retained")
    head=(here/"before-after.txt").read_text()
    for text in ("refused=236 recovered=545","queuedVisible=48 authorized=24 redis=24 revoked=48 bound=48 aggregate=48 cold=24 successor=24",
                 "queuedVisible=0 authorized=24 redis=24 revoked=0 bound=0 aggregate=0 cold=0 successor=0",
                 "durable=1 replayed=1 unconfirmed=3 pending=0 gap=true","HARD received=4 queued=2 refused=1 drained=3 retained=1 owners=3"):
        assert text in head,text
    assert head.count("refused=0 recovered=781 unique=781 last=781 gap=false")>=2
    observations=(here/"observed.txt").read_text()
    assert "kite=127 mutations=121 prefixes=207 dhan=7 byte_mutations=154" in observations
    assert "negatives=16973" in observations and observations.count("PROBE QFAE")==6

def ordered(data):
    s=sorted(data)
    return tuple(s[(len(s)*p+99)//100-1] for p in (50,95,99,100))
def asserted(row,*keys):return tuple(int(row[key]) for key in keys)
def keyed(name):
    data=read(name)
    assert len(data)==len(set(r["name"] for r in data))
    return {r["name"]:r for r in data}
def validate():
    plan=keyed("workload-plan.csv")
    assert {k:(r["mode"],int(r["rate"]),int(r["seconds"]),r["sync"]=="true") for k,r in plan.items()}=={"golden":("golden",0,0,True),"pressure":("stall",1030,12,True),"link":("reconnect",700,30,True),"flow300":("mixed",300,60,False),"flow700":("mixed",700,60,False),"flow1000":("mixed",1000,120,False),"flow1030":("mixed",1030,120,False),"sync300":("mixed",1030,300,True)}
    results=keyed("15-CORRECTNESS-WORKLOADS.csv")
    counts=keyed("11-OBSERVATION-RECONCILIATION.csv")
    db=keyed("database.csv")
    fp=keyed("fingerprints.csv")
    assert counts.keys()==plan.keys()==db.keys()==fp.keys()
    assert results.keys()==plan.keys()-{"golden"}
    raw=(here/"raw-results.txt").read_text().splitlines()
    detail=read("field-counts.csv")
    instruments=read("instrument-audit.csv")
    late=read("late.csv")
    assert len(instruments)==48*len(results) and {r["name"] for r in detail}==plan.keys()
    assert all(r["name"] in results for r in late)
    phases=0
    for k,r in plan.items():
        c=counts[k]
        def one(tag):
            prefix=k+" "+tag+" "
            [line]=[line[len(prefix):] for line in raw if line.startswith(prefix)]
            return line
        if r["sync"]=="true":
            assert all(db[k][i]=="on" for i in ("fsync","synchronous_commit","full_page_writes"))
        assert list(db[k].values())[1:]==one("EFFECTIVE").split("|")
        assert one("ROSTER")==fp[k]["roster"]
        assert one("FIELD").split()[-1]==fp[k]["wireSHA256"]
        assert asserted(c,"incorrectFields","missingFields","quarantine","pending","refused","duplicateEffects")== (0,)*6
        if k=="golden":
            assert oracle.frames()==(here/"probes/golden.csv").read_text()
            with (here/"golden-evidence.txt").open() as f:
                totals,digest,components=oracle.solution(f,fp[k]["roster"])
            assert digest==fp[k]["wireSHA256"] and components==12
            assert asserted(c,"received","confirmedPackets","physical","offset","unique","raw","typed","transportDuplicates")== (2,13,26,26,13,13,12,13)
            continue
        rate,seconds=asserted(r,"rate","seconds")
        n=rate*seconds
        phases+=n
        assert all(int(c[t])==n for t in ("scheduledFrames","offered","received","validPackets","submittedFrames","admittedFrames","durableFrames",
            "confirmedPackets","physical","unique","offset","raw"))
        assert c["transportDuplicates"]=="0"
        row=results[k]
        assert asserted(row,"frames","raw")== (n,n)
        proof=list(map(int,one("PROOF").split()))
        assert proof[:4]==[n]*4 and int(one("PHYSICAL").split()[-1])==n
        assert one("INGRESS").split()[:4]==[str(n)]*3+["0"]
        assert one("INGRESS").split()[-1]==c["coverageGap"]==row["coverageGap"]
        end=list(map(int,one("ENDSTATE").split()))
        assert end[:4]==[0,0,0,n] and end[-2]==0
        if k=="pressure":
            holds=[line.split() for line in raw if line.startswith("pressure HOLD ")]
            assert [int(h[3]) for h in holds]==[800,1500]
            assert all(int(h[4])>=int(h[3])*10**6 for h in holds)
        if k=="link":assert one("RECONNECT")
        with (here/"measurements"/(k+"-types.csv")).open() as f:sched=oracle.schedule(f)
        order,phase=sched
        with (here/"measurements"/(k+"-ranges.csv")).open() as f:
            elapsed=[]
            due=0
            misses=[]
            for a,b,time in csv.reader(f):
                assert int(a)==len(elapsed)<int(b)<=n
                if int(time)<seconds*10**9:due+=int(b)-int(a)
                for i in range(int(a),int(b)):
                    scheduled=i*10**9//rate
                    ns=int(time)-scheduled
                    assert ns>=0
                    elapsed.append(ns)
                    if ns>250000000:misses.append((i,order[i%48],scheduled,ns))
        assert n==len(elapsed)
        assert asserted(c,"withinOffer","afterOfferByDrain")== (due,n-due)
        assert misses==[asserted(x,"index","scope","scheduledNs","sqlNs") for x in late if x["name"]==k]
        assert asserted(row,"p50Ns","p95Ns","p99Ns","maxNs")==ordered(elapsed)
        assert len(misses)==int(row["over250ms"])
        actual=[x for x in instruments if x["name"]==k]
        assert len(actual)==48
        for j,x in enumerate(actual):
            observed=elapsed[j::48]
            assert asserted(x,"scope","packets","over250ms")== (order[j],len(observed),sum(t>250000000 for t in observed))
            assert asserted(x,"p50Ns","p95Ns","p99Ns","maxNs")==ordered(observed)
        wire=hashlib.sha256()
        expected=Counter()
        forms={2:"LAST_PRICE",4:"QUOTE",5:"OI_ONLY",6:"REFERENCE",8:"FULL"}
        for i in range(n):
            data=oracle.tape(i,rate,sched)
            wire.update(len(data).to_bytes(4,"big")+data)
            expected[(order[i%48],forms[data[0]])]+=1
        assert wire.hexdigest()==fp[k]["wireSHA256"],k
        bykey={(int(x["security"]),x["form"]):int(x["packets"]) for x in detail if x["name"]==k}
        assert bykey==expected
        children=n+sum(v for (_,form),v in expected.items() if form=="REFERENCE")
        assert children==end[-1]==int(c["typed"])==int(c["journalEffects"])==int(row["typed"])
        print(k,n,children,len(misses),"late")
    print("Recomputed timing, packet and component evidence VERIFIED FOR TESTED SCOPE",phases)

def recovery_checks():
    rotations=read("rotations.csv")
    assert [int(r["generation"]) for r in rotations]==list(range(1,102))
    assert sum(int(r["contenders"])==10 for r in rotations)==5
    stops=(here/"interruptions.txt").read_text().splitlines()
    assert {l.split()[1] for l in stops if l.startswith(("STOP ","CUT "))}==set("ABCDEFGHIJKL")
    assert sum(l.startswith("ORDER ") and "discrepancies=0" in l for l in stops)>=2
    outcomes=(here/"recovery.txt").read_text().splitlines()
    assert [int(l.split()[1]) for l in outcomes if l.startswith("PACED ")]==list(range(1200))
    assert any("TRANSFER sql=1200 typed=1200 offset=1200 orderErrors=0 pending=0" in l for l in outcomes)
    assert any("sql=102 typed=102 duplicates=2 pending=0 unresolved=1" in l for l in outcomes)
    assert "SUCCESSOR generation=2 staleWrites=0 currentWrites=1" in outcomes
    assert "RACE applicants=2 active=1 rejected=1" in outcomes
    assert "PARTITION suspended=1 resumedSame=1" in outcomes
    assert "AMBIGUOUS claimCommitted=1 activeClient=0 secondBlocked=1" in outcomes
    assert [int(l.split()[1]) for l in (here/"projection.txt").read_text().splitlines()]==[8,28,32,44,184,188]
    assert "INTERRUPTED raw=681 firstOffset=0 lastOffset=680 identities=681 typed=721" in (here/"interrupted.txt").read_text()
    assert all(r["status"] in {"FAILED","INTERRUPTED"} for r in read("failed-attempts.csv"))
    print("Recovery and counterexample inventory VERIFIED")

if __name__=="__main__":
    if sys.argv[1:] not in ([],["integrity"],["qualification"]):
        raise SystemExit("use integrity or qualification")
    source()
    history.evaluate()
    inventory()
    recovery_checks()
    validate()
    print("Integrity VERIFIED. Offline checks did not execute runtime services.")
    if sys.argv[1:]==["qualification"]:
        rows=read("18-REQUIREMENT-TRACEABILITY.csv")[90:]
        blocked=[r["ID"] for r in rows if r["Scoped status"] not in {"VERIFIED","VERIFIED FOR TESTED SCOPE"}]
        failed=[r["ID"] for r in rows if r["Scoped status"]=="FAILED"]
        print("Open obligations",blocked)
        print("Production activation BLOCKED. Historical latency findings remain deferred.")
        raise SystemExit(2 if failed else 3)
