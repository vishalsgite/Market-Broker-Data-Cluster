"""Independent source fixture decoder expectations and custody checks. No application imports."""
from collections import Counter
import csv
import hashlib
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parent
OLD = BASE.with_name("VYT-E2E-DHAN-02C-R5A-R1")
HEAD = "provider,generation,frame,packet,component,master,token,width,scale,price,ltq,avg,volume,buy,sell,oi,oiHigh,oiLow,open,high,low,close,change,extension,exchange,lastTrade,receiptNs,clock,depth".split(",")
MASTER = "00000000-0000-000c-0000-000000000022"
GENERATION = "00000000-0000-0038-0000-00000000004e"
NULL = "null"


def price(delta):
    paise = 12000 + delta
    return f"{paise//100}.{paise%100:02}"


def fixture():
    # Java Random seed recurrence. Independent of packet decoding and of MBDC.
    mask = (1 << 48) - 1
    state = (20261224 ^ 25214903917) & mask
    book = "/".join(f"{20+n}:{price(-n if n<5 else n)}:{2+n}" for n in range(10))
    for frame in range(1, 1251):
        for j, (token, size) in enumerate(((265,32),(521,28),(257,44),(258,184),
                                             (514,184),(770,184),(1026,188),(514,8))):
            while True:
                state = (state * 25214903917 + 11) & mask
                bits = state >> 17
                if bits - bits % 12 + 11 < 2**31:
                    break
            packet = j + (j >= 4)
            quote = size >= 44
            full = size >= 184
            index = size in (28, 32)
            exchange = full or size == 32
            row = ["KITE", GENERATION, frame, packet, 0, MASTER, token, size, 2, price(bits % 12)]
            row.extend([33, "114.51", 0 if frame % 11 == 0 else frame + 100, 300, 301] if quote else [NULL]*5)
            row.extend([0 if frame % 7 == 0 else 1400+j, 1800, 1400] if full else [NULL]*3)
            row.extend(["110.00","130.00","90.00","100.00"] if size != 8 else [NULL]*4)
            row.extend([-77 if index else NULL, -17 if size == 188 else NULL,
                        1749999999 if exchange else NULL, 1749999988 if full else NULL, 123456789+frame,
                        "EXCHANGE_WIRE" if exchange else "MISSING", book if full else ""])
            yield tuple(map(str,row))


def read(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        return list(csv.DictReader(f))


def packets(path):
    with path.open(encoding="utf-8-sig",newline="") as f:
        stream = csv.reader(f)
        assert next(stream)==HEAD
        return list(map(tuple,stream))


def reconcile(expected, observed):
    want = Counter(expected)
    got = Counter(observed)
    assert want == got, (list((want-got).keys())[:1],list((got-want).keys())[:1])
    ids = Counter(row[:5] for row in observed)
    assert len(ids) == 10000 and set(ids.values()) == {1}
    return [(i//8+1, digest(expected[i:i+8]), digest(observed[i:i+8])) for i in range(0,10000,8)]


def digest(rows):
    return hashlib.sha256("".join(",".join(r)+"\n" for r in rows).encode()).hexdigest()


def incident():
    result, = read(OLD/"failed-drain.csv")
    start = 2501
    frames = int(result["scheduled"])
    assert frames == int(result["offered"]) == 927000
    marks = bytearray(frames)
    batches = read(OLD/"failed-native.csv")
    for batch in batches:
        lo = int(batch["firstFrame"])-start
        n = int(batch["count"])
        assert 0<=lo<lo+n<=frames and not any(marks[lo:lo+n])
        marks[lo:lo+n] = bytes([1])*n
    missing = [start+i for i,b in enumerate(marks) if b==0]
    named = read(OLD/"refusal-window.csv")
    assert missing==[int(r["frame"]) for r in named]==list(range(105491,105727))
    assert len({r["scope"] for r in named})==48
    assert all(int(r["index"])==int(r["frame"])-start and
               int(r["scheduledNs"])==int(r["index"])*10**9//1030 for r in named)
    assert sum(marks)==int(result["verified"])==int(result["retired"])==int(result["consumerCompleted"])==926764
    assert result["gate"]=="FAILED" and result["physicalDelta"]=="UNEQUAL"
    assert "unexpected physical log end" in (OLD/"aborted-observations.txt").read_text()
    with (OLD/"intervals.csv").open() as f:
        closes=[r for r in csv.DictReader(f) if r["run"]==result["run"] and r["phase"]=="WRITE_CLOSE"
                and r["coordinate"]=="104947"]
    assert len(closes)==1 and int(closes[0]["elapsedNs"])==732597000
    assert 104947+32+512==missing[0]
    return len(batches), sum(marks), len(missing)


def controls(rows):
    # Seven fixture bindings. Contract metadata is external to the packet.
    metadata = {r["token"]:(r["kind"],r["expiry"]) for r in read(BASE/"bindings.csv")}
    binding = {"265":("INDEX",""), "521":("INDEX",""), "257":("EQ",""),
               "258":("FUT","2025-06-26"), "514":("CE","2025-06-19"),
               "770":("PE","2025-06-19"), "1026":("CE","2025-06-26")}
    assert metadata==binding
    def enrich(row, master):
        return row+master[row[6]]
    base = [enrich(r,binding) for r in rows[:8]]
    total = Counter(base)
    mutations = {"remove":base[1:], "duplicate":base+[base[2]], "replace_id":base[1:]+[base[3]]}
    for name, field, value, index in [
        ("price","price","105.00",4), ("oi","oi","0",4), ("volume","volume","991",4),
        ("timestamp","receiptNs","123456789",4), ("depth","depth",base[4][-3].replace("20:","21:",1),4),
        ("absence","oi","0",7)]:
        r=list(base[index])
        r[HEAD.index(field)]=value
        mutations[name]=base[:index]+[tuple(r)]+base[index+1:]
    mutations["option_side"]=[enrich(r,dict(metadata,**{"514":metadata["770"],"770":metadata["514"]})) for r in rows[:8]]
    mutations["expiry"]=[enrich(r,dict(metadata,**{"514":metadata["1026"]})) for r in rows[:8]]
    assert all(Counter(bad)!=total for bad in mutations.values())
    # Independently check a bar, evidence preceding retirement and surviving coverage.
    # These negative controls test reconciliation, not a live business path.
    def custody(contributions, receipts, retired, gaps):
        return Counter(contributions)==Counter(range(1,6)) and set(retired)<=set(receipts) and gaps=={2,3,4}
    assert custody(range(1,6),[1],[1],{2,3,4})
    assert not custody([1,2,3,3,4,5],[1],[1],{2,3,4})
    assert not custody(range(1,6),[1],[1,2],{2,3,4})
    assert not custody(range(1,6),[1],[1],set())
    return sorted([*mutations,"duplicate_contribution","premature_retirement","erased_gap"])


def audit():
    expected=list(fixture())
    observed=packets(BASE/"observed.csv")
    ledger=reconcile(expected,observed)
    assert all(a==b for _,a,b in ledger)
    assert [(int(r["frame"]),r["expected"],r["observed"]) for r in read(BASE/"frames.csv")]==ledger
    assert controls(observed)==[r["mutation"] for r in read(BASE/"mutations.csv")]
    groups, confirmed, missing=incident()
    print("PASS",len(ledger),"frames",len(observed),"packets, 14 mutations")
    print("Historical group spans",groups,"represented",confirmed,"still unresolved",missing)


if __name__=="__main__":
    if not __debug__:
        raise RuntimeError("Do not use -O")
    if sys.argv[1:]==["expected"]:
        csv.writer(sys.stdout,lineterminator="\n").writerows([HEAD,*fixture()])
    else:
        audit()
