"""Standalone, standard-library packet oracle. Never imports the broker decoder."""
from base64 import b64decode
from collections import Counter,defaultdict
from decimal import Decimal as D
from pathlib import Path
from struct import pack,unpack_from
from uuid import UUID
from datetime import datetime,timedelta,timezone
import csv,hashlib,gzip,json,sys

if not __debug__:
    raise RuntimeError("assertions required")
HERE=Path(__file__).resolve().parent
IST=timezone(timedelta(hours=5,minutes=30))
def uid(a,b):
    return str(UUID(int=(a<<64)|b))

def golden():
    def dhan(kind,fmt="",*values):
        body=pack("<"+fmt,*values)
        return pack("<BHBI",kind,len(body)+8,2,1)+body
    def kite(*values):
        return pack(">I"+"i"*len(values),257,*values)
    quote=(12499,200,12000,777,55000,44000,12100,13000,11900,11888)
    full=kite(*quote,1749999900,510000,514000,492000,1749999990)
    for i in range(10):
        full+=pack(">IIHH",i*2,12445+i,11+i,0)
    k=[kite(12001),kite(12021,12111,11888,12000,12044,-23),
       kite(12021,12111,11888,12000,12044,-23,1749999991),
       kite(*quote),full,full+pack(">i",-167)]
    common=(121.125,65535,1749999987,118.375,150000,78000,80000)
    deep=dhan(8,"fHIfIIIIIIffff",*common,510000,523000,0,100.,0.,130.,97.)
    ranks=b"".join(pack("<IIHHff",j+2,j+7,j,65535-j,120.5-j,121.5+j) for j in range(4))+bytes(20)
    deep=deep[:1]+pack("<H",162)+deep[3:]+ranks
    d=[dhan(2,"fI",120.25,0),dhan(4,"fHIfIIIffff",*common,100.,121.,130.,97.),
       dhan(5,"I",0),dhan(6,"fI",118.125,555000),deep,dhan(7),dhan(50,"H",805)]
    assert list(map(len,k))==[8,28,32,44,184,188] and list(map(len,d))==[16,50,12,16,162,8,10]
    return k,d

def frames():
    k,d=golden()
    return "kite,"+(pack(">H",len(k))+b"".join(pack(">H",len(x))+x for x in k)).hex()+"\ndhan,"+b"".join(d).hex()+"\n"

CYCLE=(6,2,2,4,4,4,8,8,8,5,2,8,4,5,8,2)
def schedule(types):
    # The fixture visits a fixed permutation of 48 scopes. Infer its phase
    # independently using the single reference packet per sixteen visits.
    rows=[tuple(map(int,r)) for r in csv.reader(types)]
    assert [x[0] for x in rows]==list(range(768))
    order=[x[1] for x in rows[:48]]
    assert sorted(order)==list(range(1,49))
    phase={k:(-(i//48))%16 for i,k,c in rows if c==6}
    for i,k,c in rows:
        assert k==order[i%48] and c==CYCLE[(phase[k]+i//48)%16]
    return order,phase

def tape(index,rate,sched):
    order,phase=sched
    token=order[index%48]
    turns,slot=divmod(index//48+phase[token],16)
    code=CYCLE[slot]
    before=1750046400+max(0,(index-min(slot,8)*48)//rate)-5*(slot==15)
    price=120.25+.25*(slot>=2)
    if code==6:
        data=pack("<fI",119,490)
    elif code==5:
        data=pack("<I",500+turns)
    elif code==2:
        data=pack("<fI",price,before)
    else:
        data=pack("<fHIfIII",price,1,before,120,100+2*turns+(slot>=4),50,60)
        if code==8:
            data+=pack("<III",500+turns,600+turns,0)
        data+=pack("<ffff",110,0,130+turns+(slot>=5),90)
        if code==8:
            for level in range(5):
                data+=pack("<IIHHff",1+(level==0 and slot>=7),2,1,1,119-level,121+level)
    return pack("<BHBI",code,len(data)+8,2,token)+data

PRICE=set("PRICE AVERAGE OPEN HIGH LOW PRIOR_CLOSE DAY_CLOSE".split())
def parse(raw,dhan):
    fields={}
    def take(labels,offset,fmt=None):
        labels=labels.split()
        values=unpack_from(("<" if dhan else ">")+(fmt or "I"*len(labels)),raw,offset)
        assert len(labels)==len(values)
        fields.update(zip(labels,values))
    n=len(raw)
    if dhan:
        code,size,segment,token=unpack_from("<BHBI",raw)
        assert size==n and segment==2 and n=={2:16,4:50,5:12,6:16,7:8,8:162,50:10}[code]
        kind={2:"LAST_PRICE",4:"QUOTE",5:"OI_ONLY",6:"REFERENCE",7:"STATUS",8:"FULL",50:"DISCONNECT"}[code]
        if code==2:take("PRICE last_trade",8)
        if code==5:take("OI",8)
        if code==6:take("PRIOR_CLOSE PRIOR_OI",8)
        if code==50:take("reason",8,"H")
        if code in (4,8):
            take("PRICE LAST_QUANTITY last_trade AVERAGE VOLUME SELL_TOTAL BUY_TOTAL",8,"IHIIIII")
            if code==8:take("OI OI_HIGH OI_LOW",34)
            take("OPEN DAY_CLOSE HIGH LOW",34 if code==4 else 46)
    else:
        token=unpack_from(">I",raw)[0]
        code=segment=None
        kind={8:"LAST_PRICE",28:"INDEX",32:"INDEX",44:"QUOTE",184:"FULL",188:"FULL"}[n]
        take("PRICE",4)
        if n in (28,32):
            take("HIGH LOW OPEN PRIOR_CLOSE INDEX_CHANGE",8,"IIIIi")
            if n==32:take("exchange",28)
        if n>=44:take("LAST_QUANTITY AVERAGE VOLUME BUY_TOTAL SELL_TOTAL OPEN HIGH LOW PRIOR_CLOSE",8)
        if n>=184:take("last_trade OI OI_HIGH OI_LOW exchange",44)
        if n==188:take("extension",184,"i")
    if kind=="FULL":
        bids,asks=[],[]
        if dhan:
            for level in range(5):
                b,a,bn,an,bp,ap=unpack_from("<IIHHII",raw,62+level*20)
                bids.append([b,bp,bn])
                asks.append([a,ap,an])
        else:
            for level in range(10):
                (bids if level<5 else asks).append(list(unpack_from(">IIH",raw,64+level*12)))
        fields.update(BIDS=bids,ASKS=asks)
    return token,kind,code,segment,fields

def physical_price(word,dhan):
    if not dhan:return D(word)/100
    # All fixture prices have exact short decimal representations.
    return D.from_float(unpack_from("<f",pack("<I",word))[0])

def projection(kind,words,dhan):
    if kind in ("DISCONNECT","STATUS"):return []
    values={}
    for name,word in words.items():
        if name in ("last_trade","exchange","extension"):continue
        if name in ("BIDS","ASKS"):
            values[name]=[dict(quantity=q,orderCount=n,price=physical_price(p,dhan)) for q,p,n in word]
        elif name=="DAY_CLOSE" and word==0:values[name]="UNKNOWN"
        elif name in PRICE:values[name]=physical_price(word,dhan)
        else:values[name]=word
    if kind=="REFERENCE":
        return [(k,{f:values[f]}) for k,f in (("PREVIOUS_CLOSE","PRIOR_CLOSE"),("PREVIOUS_OI","PRIOR_OI"))]
    return [(kind,values)]

def solution(rows,authority,count=0,rate=0,sched=None,mode=None):
    # Ordered first-insert offsets are unique. Combining offset, packet and
    # generation checks with an independently generated ticket for every ordinal
    # catches holes, extras, duplicates and cross-symbol substitutions.
    expected=golden()
    digest=hashlib.sha256()
    scopes=defaultdict(Counter)
    admission=transactions=components=0
    epoch=None
    for i,line in enumerate(rows):
        offset,topic,partition,key,sec,ns,p,t,u,aid,bid,joined,joined2=json.loads(line,parse_float=D)
        c=p["capture"]
        if not count:
            dhan=i>=6
            packet=i-6 if dhan else i
            seq=2 if dhan else 1
            assert offset==(i+6 if dhan else i)
            raw=expected[int(dhan)][packet]
            assert c["generation"]==uid(3,4)
            assert (c["receipt_seconds"],c["receipt_nanos"],c["monotonic"])==(1750000000,123456789,seq)
            connection="synthetic"
        else:
            assert i<count and offset==i
            dhan,packet,seq=True,0,i+1
            raw=tape(i,rate,sched)
            connection="synthetic-0/"+("2" if mode=="reconnect" and i>=count//2 else "1")
        provider="DHAN" if dhan else "KITE"
        if epoch is None:epoch=c["generation"]
        assert c["generation"]==epoch and c["frame"]==seq and p["packet"]==packet,(i,c)
        assert p["delivery"]==key==f"v1:{provider}:{epoch}:{seq}:{packet}:0"
        assert b64decode(p["raw"],validate=True)==raw,(i,key)
        digest.update(pack(">I",len(raw))+raw)
        assert c["provider"]==provider and c["mapping"]==1 and c["master"]==uid(2,3)
        assert c["connection"]==hashlib.sha256(connection.encode()).hexdigest(),(i,c["connection"])
        assert c["authority"]==authority and c["schema"]==p["schema"]==3
        assert topic==c["topic"]=="offline-native" and partition==0
        assert 0<=c["receipt_nanos"]<10**9 and 0<=ns<10**9
        session=datetime.fromtimestamp(c["receipt_seconds"],IST).date()
        assert c["session"]==session.isoformat()
        receipt=D(c["receipt_seconds"])+D(c["receipt_nanos"])/10**9
        known=D(sec)+D(ns)/10**9
        assert known>=receipt
        token,kind,code,segment,fields=parse(raw,dhan)
        typed=projection(kind,fields,dhan)
        canonical=uid(1,token) if typed else None
        assert (p["security"],p["kind"],p.get("code"),p.get("segment"),p.get("canonical"),p["quality"],p["length"])==(
            token,kind,code,segment,canonical,"OBSERVED",len(raw)),(i,key)
        assert fields==p["fields"],(i,key,fields,p["fields"])
        row=scopes[provider,token,kind]
        row["packets"]+=1
        row["native_fields"]+=len(fields)
        assert (t is not None)==bool(typed) and (u is not None)==(len(typed)==2)
        for j,(k,values) in enumerate(typed):
            x,aid0,ok=(t,aid,joined) if not j else (u,bid,joined2)
            assert ok and aid0>admission,(key,aid0,admission)
            admission=aid0
            assert x["delivery"]==dict(provider=provider,generation=epoch,frame=seq,packet=packet,component=j)
            assert x["kind"]==k and x["shape"]==provider+"/"+str(len(raw)) and x.get("revises") is None
            assert x["scope"]==dict(provider=provider,generation=epoch,venue="X",segment="S",
                securityId=token,canonical=canonical,master=uid(2,3),session=[session.year,session.month,session.day],role="SHADOW")
            clocks=x["clocks"]
            assert clocks["receipt"]==receipt and clocks["knownAt"]==known
            assert clocks.get("providerUpdate") is None
            assert clocks.get("lastTrade")== (fields.get("last_trade") or None)
            assert clocks.get("exchange")== (fields.get("exchange") or None)
            assert set(x["fields"])==set(values)
            for name,expected_value in values.items():
                v=x["fields"][name]
                if isinstance(expected_value,list):
                    assert v["type"]=="side" and v["levels"]==expected_value,(key,name)
                    row["levels"]+=len(expected_value)
                elif expected_value=="UNKNOWN":
                    assert v["type"]=="missing" and v["presence"]=="UNKNOWN"
                else:
                    assert v["type"]=="number" and v["number"]==expected_value,(key,name,expected_value,v)
            row["typed"]+=1
            row["projected_fields"]+=len(values)
            components+=1
        transactions+=1
    assert transactions==(count or 13)
    assert len({token for _,token,_ in scopes})==(48 if count else 2)
    return scopes,digest.hexdigest(),components

def audit(base,mode,rate,seconds,roster):
    n=rate*seconds
    sched=None
    if n:
        with open(base+"-1.types") as f:sched=schedule(f)
    with gzip.open(base+"-1.proof.gz","rt",encoding="utf8") as f:
        totals,digest,typed=solution(f,roster,n,rate,sched,mode)
    with open(base+".fields","w",newline="") as f:
        w=csv.writer(f)
        header="packets native_fields typed projected_fields levels".split()
        w.writerow(["provider","security","form"]+header)
        for k,v in sorted(totals.items()):w.writerow([*k,*[v[field] for field in header]])
    print("FIELD",mode,n or 13,typed,digest)

if __name__=="__main__":
    if sys.argv[1]=="generate":
        (HERE/"golden.csv").write_text(frames(),encoding="ascii",newline="\n")
    else:
        _,base,mode,rate,seconds,roster=sys.argv
        audit(base,mode,int(rate),int(seconds),roster)
