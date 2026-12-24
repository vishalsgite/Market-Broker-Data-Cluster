"""Independent closed-form fixtures for the ordered PostgreSQL export. No application imports."""
from collections import Counter
from datetime import datetime, timedelta
import uuid
import csv
import sys
from pathlib import Path

HEADER = "canonical|provider|token|symbol|exchange|segment|frame|start|end|record|job|chunk|source|revision|open|high|low|close|volume|oi|known|ingested"
SYMBOLS = ["NIFTY", "INDIA VIX", "EQUITY", "FUT-E1", "25000CE-E1", "25000PE-E1", "25500PE-E2", "25500CE-E2"]
SEGMENTS = ["INDICES", "INDICES", "NSE", "NFO-FUT"] + ["NFO-OPT"] * 4
BASE = datetime(2026, 11, 11, 4, 30, 0)


def timestamp(second, nanos=0):
    fraction = "" if not nanos else "." + str(nanos).zfill(9)
    while fraction.endswith("000"):
        fraction = fraction[:-3]
    return (BASE+timedelta(seconds=second)).isoformat() + fraction + "Z"


def uid(hi, lo):
    return str(uuid.UUID(int=(hi << 64)+lo))


def coordinates():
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
        yield i, slot, price, volume, oi, nanos


def expected():
    for i, slot, price, volume, oi, epsilon in coordinates():
        b = 86400*(i//240) + 60*(i%240)
        authority = "NSE" if slot < 3 else "NFO"
        changes = [(0, 62, 123456789, price), (1, 300, 0, price+2), (2, 600, 0, price+1)]
        for r, delay, frac, close in changes:
            delivery = uid(4,3*i+r)
            row = [uid(2026,slot),"KITE",50000+slot,SYMBOLS[slot],authority,SEGMENTS[slot],"ONE_MINUTE",
                   timestamp(b),timestamp(b+60),delivery,uid(9,1+bool(r)),delivery,
                   "S1-LIVE-CORRECTION" if r else "S1-LIVE-NORMAL",r,price,price+10,price-10,close,
                   volume,oi,timestamp(b+delay,frac+epsilon),timestamp(b+900,i)]
            yield tuple(map(str,row))


def delta(a,b):
    return sum((a-b).values()),sum((b-a).values())


def verify(folder):
    with (folder/"observed.csv").open(newline="",encoding="utf8") as f:
        data = csv.reader(f)
        assert next(data)==HEADER.split("|")
        actual=list(map(tuple,data))
    truth=Counter(expected())
    observed=Counter(actual)
    assert len(actual)==len(truth)==7500 and delta(truth,observed)==(0,0)
    mutations={"substitution":actual[2],"price":(17,"99"),"clock":(20,timestamp(1)),
               "provider":(1,"DHAN"),"duplicated revision":actual[0],"missing":None,
               "zero into null":(19,"null"),"identity":(0,uid(1,8))}
    for name, edit in mutations.items():
        changed=observed.copy()
        if name!="duplicated revision":
            changed[actual[0]]-=1
        if edit:
            if len(edit)==2:
                row=list(actual[0])
                row[edit[0]]=edit[1]
                edit=tuple(row)
            changed[edit]+=1
        expected_delta=(1,0) if not edit else (0,1) if name=="duplicated revision" else (1,1)
        assert delta(truth,changed)==expected_delta, name
    return actual


if __name__=="__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    if "expected" in sys.argv:
        out=csv.writer(sys.stdout,lineterminator="\n")
        out.writerow(HEADER.split("|"))
        out.writerows(expected())
    else:
        print("PASS",len(verify(Path(__file__).resolve().parent)),"identities with full multiplicity, eight negative controls")
