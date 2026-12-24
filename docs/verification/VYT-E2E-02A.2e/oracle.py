"""Standalone field oracle. No MBDC or provider library imports."""
import base64
import csv
import json
import struct
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone, timedelta
from decimal import Decimal as D, ROUND_HALF_UP
from pathlib import Path
from uuid import UUID

if not __debug__:
    raise RuntimeError("Do not disable assertions")
here = Path(__file__).resolve().parent
start = datetime(2026, 12, 15, 10, tzinfo=timezone(timedelta(hours=5, minutes=30)))
prices = [99, 100, 102, 105, 115, 103, 104]
increments = [100, 0, 250, 150]
oi = [1000, 1200, 0, None, 1500]
signed = [11, 12, -77, 0, 77, -2147483648, 2147483647]


def uid(high, low):
    return str(UUID(int=(high << 64) + low))


def clock(seconds, nanos=0):
    time = (start + timedelta(seconds=seconds)).astimezone(timezone.utc)
    frac = ".%09d" % nanos if nanos else ""
    while frac.endswith("000"):
        frac = frac[:-3]
    return time.strftime("%Y-%m-%dT%H:%M:%S") + frac + "Z"


def fixture(i):
    """Independent exchange words and logical observations, including explicit absences."""
    idx = 7 <= i < 21
    future = i < 7
    width = 28 if 7 <= i < 14 else 32 if idx else 44 if i == 24 else 184
    token = 258 if future else 265 if i < 14 else 521 if idx else 514
    t = [59, 70, 71, 72, 73, 74, 75][i] if future else 0 if idx else i - 21
    nanos = 123456789 if future else 250000000 + ((i-7) % 7 if idx else 0)
    exchange = width in (32, 184)
    full = width == 184
    sec = int(start.timestamp()) + t
    px = prices[i]*100 if future else 12001 if idx else 2500015
    avg = 11451 if future else 2500005
    o, h, l, c = (10000, 11500, 9900, 9800) if future else (
        (11000, 13000, 9000, 10000) if idx else (2500000, 2501000, 2499000, 2499900))
    vol = 100 + 2*i if future else None if idx else 10000 + sum(increments[:t])
    current = 499+i if future else None if idx else oi[t]
    change = signed[(i-7) % 7] if idx else None
    high = 510 if future else 1500 if full else None
    low = 450 if future else 0 if full else None
    body = struct.pack(">II", token, px)
    if idx:
        body += struct.pack(">IIIIi", h, l, o, c, change)
        if exchange:
            body += struct.pack(">I", sec)
    else:
        body += struct.pack(">9I", 33, avg, vol, 300, 301, o, h, l, c)
    book = None
    if full:
        body += struct.pack(">5I", sec-2, current, high, low, sec)
        book = dict(bids=[], asks=[])
        for side, sign in [("bids", -1), ("asks", 1)]:
            for rank in range(1, 6):
                j = rank-1 + (5 if sign == 1 else 0)
                quantity = 2147483647 if i == 25 and j == 9 else 20+j
                level = px + sign*rank*5
                book[side].append(dict(quantity=quantity, price=D(level)/100, orderCount=j+2))
                body += struct.pack(">IIHxx", quantity, level, j+2)
    assert len(body) == width
    fields = dict(packetLength=width, divisorPowerOfTen=2, dayOpen=D(o)/100, dayHigh=D(h)/100,
                  dayLow=D(l)/100, close=D(c)/100, indexChangeRaw=change, extensionRaw=None,
                  exchangeSeconds=sec if exchange else None, lastTradeSeconds=sec-2 if full else None)
    delivery = dict(provider="KITE", generation=uid(40, 72), frame=i+1, packet=0, component=0)
    wire = dict(protocol="KITE_V3", masterVersion=uid(11, 12), packetIndex=0, fields=fields, delivery=delivery)
    value = dict(instrumentToken=token, systemIngressTimestamp=clock(t, nanos), lastPrice=D(px)/100,
                 lastTradedQuantity=None if idx else 33, totalVolume=vol, averagePrice=None if idx else D(avg)/100,
                 openInterest=current, oiDayHigh=high, oiDayLow=low, exchangeTimestamp=clock(t) if exchange else None,
                 timestampSource="EXCHANGE_WIRE" if exchange else "MISSING", marketDepth=book,
                 totalBuyQuantity=None if idx else 300, totalSellQuantity=None if idx else 301,
                 lastTradedTimestamp=clock(t-2) if full else None, wireObservation=wire)
    return struct.pack(">HH", 1, width)+body, uid(55, 72 if future else token), value


def verify(want, actual, where):
    if isinstance(want, dict):
        assert isinstance(actual, dict), (where, actual)
        for k, v in want.items():
            assert k in actual or v is None, (where, k, "missing")
            verify(v, actual.get(k), where+"."+k)
    elif isinstance(want, list):
        assert isinstance(actual, list) and len(actual) == len(want), where
        for n, (a, b) in enumerate(zip(want, actual)):
            verify(a, b, f"{where}[{n}]")
    else:
        assert want == actual and (type(want) is bool) == (type(actual) is bool), (where, want, actual)


def transaction(i, tick, canonical):
    stored = tick.copy()
    for a, b in [("totalVolume", "volumeTraded"), ("oiDayHigh", "openInterestDayHigh"),
                 ("oiDayLow", "openInterestDayLow"), ("averagePrice", "averageTradedPrice")]:
        stored[b] = stored.pop(a)
    stored["provenance"] = dict(receipt=tick["systemIngressTimestamp"], effectiveExchange=tick["exchangeTimestamp"],
                                source=stored.pop("timestampSource"), wire=stored.pop("wireObservation"))
    stored["canonicalInstrumentId"] = canonical
    stored["time"] = tick["exchangeTimestamp"] or tick["systemIngressTimestamp"]
    stored["candleProvider"] = "KITE" if tick["exchangeTimestamp"] else None
    return stored


def snapshot(i, tick, canonical):
    wire = tick["wireObservation"]
    fields = wire["fields"]
    prior = fields["close"]
    pct = ((tick["lastPrice"]-prior)*100/prior).quantize(D("0.01"), rounding=ROUND_HALF_UP)
    index = 7 <= i < 21
    evidence = dict(masterVersion=wire["masterVersion"], exchangeTime=tick["exchangeTimestamp"],
                    source=tick["timestampSource"], delivery=wire["delivery"], indexChangeRaw=fields["indexChangeRaw"],
                    venue="NSE" if index else "NFO", segment="INDICES" if index else "NFO-FUT")
    out = dict(instrumentToken=tick["instrumentToken"], canonicalInstrumentId=canonical, lastPrice=tick["lastPrice"],
               lastUpdated=tick["systemIngressTimestamp"], volume=tick["totalVolume"], openInterest=tick["openInterest"],
               openPrice=fields["dayOpen"], lowPrice=fields["dayLow"], highPrice=fields["dayHigh"], closePrice=prior,
               changePercent=pct, evidence=evidence)
    evidence["unavailable"] = False
    evidence["exchangeFloor"] = clock(2) if i==24 else tick["exchangeTimestamp"]
    out["prior"] = None
    if i==24:
        prior = clock(2,250000000)
        origin = fixture(23)[2]["wireObservation"]["delivery"]
        prior_evidence = dict(evidence,source="EXCHANGE_WIRE",exchangeTime=clock(2),delivery=origin)
        out["prior"] = dict(receipt=prior,evidence=prior_evidence,high=25010,low=24990,
                            open=25000,close=24999,volume=10100,oi=0,oiReceipt=prior,oiEvidence=prior_evidence)
    return out


def lines():
    for line in (here/"logs"/"linked.txt").read_text().splitlines():
        if line.startswith("E "):
            yield line[2:].split(" ", 1)


def parse(text):
    return json.loads(text, parse_float=D)


def tick_check():
    ledger = []
    send_order = [0, 1, 2, 3, 5, 6, 4, 4, *range(7, 26), 7, 24]
    seen = Counter()
    versions = {}
    for dest, line in lines():
        if dest not in ("FRAME", "BROKER", "SQL", "GZIP", "REPLAY", "REDIS", "PIN"):
            continue
        num, data = line.split(" ", 1)
        i = int(num)
        assert 0 <= i < 26
        b, key, tick = fixture(i)
        where = f"{dest}/{i}"
        if dest == "FRAME":
            assert base64.b64decode(data) == b, where
        elif dest == "BROKER":
            offset, kind, stamp, message = data.split(" ", 3)
            assert kind == "CreateTime" and int(stamp) > 0 and i == send_order[int(offset)]
            assert int(offset) == sum(n for (d, _), n in seen.items() if d == dest)
            want = dict(metadata=dict(instrumentToken=tick["instrumentToken"], canonicalInstrumentId=key,
                                      eventType="TICK_NORMALIZED"), payload=tick)
            want["metadata"].update(schemaVersion=1,sourceInstanceId="isolated/kite/accepted-live-v1")
            packet = parse(message)
            verify(want, packet, where)
            metadata = packet["metadata"]
            UUID(metadata["eventId"])
            assert datetime.fromisoformat(metadata["timestamp"])>=start
            assert isinstance(metadata["producerEpochNanos"],int)
            assert versions.setdefault((dest, i), message) == message
        elif dest == "PIN":
            binding, value = data.split(" ", 1)
            assert binding == key
            verify(tick, parse(value), where)
        elif dest == "REDIS":
            verify(snapshot(i, tick, key), parse(data), where)
        else:
            row = parse(data)
            verify(transaction(i, tick, key), row, where)
            assert versions.setdefault(("stored", i), row) == row
        seen[dest, i] += 1
    for i in range(26):
        _, key, t = fixture(i)
        ds = ["FRAME","BROKER","SQL","REDIS","GZIP","REPLAY","PIN"]
        counts = [seen[d, i] for d in ds]
        assert counts == [1,send_order.count(i),1,1,1,1,1], (i,counts)
        w = t["wireObservation"]["fields"]
        ledger.append([i+1,key,t["instrumentToken"],w["packetLength"],t["lastPrice"],t["openInterest"],t["totalVolume"],
                       w["indexChangeRaw"],t["exchangeTimestamp"],t["lastTradedTimestamp"],t["systemIngressTimestamp"],
                       *counts,"MATCH"])
    assert len({parse(v.split(" ",4)[4])["metadata"]["eventId"] for k,v in lines() if k=="BROKER"})==26
    assert [v for k, v in lines() if k=="CONFLICT"] == ["end=30 committed=29 rows=26 oi=503"]
    return ledger


def candles():
    import hashlib
    key = uid(55,72)
    for seconds, seq, indexes in [(0,0,[0]),(60,0,[1,2,3,5,6]),(60,1,[1,2,3,4,5,6])]:
        values = [prices[i] for i in indexes]
        coordinate = f"mbdc-committed-candle-v1/KITE/{key}/258/{clock(seconds)}/1m/{seq}"
        ident = str(UUID(bytes=hashlib.md5(coordinate.encode(), usedforsecurity=False).digest(),version=3))
        yield dict(schemaVersion=2, recordId=ident, canonicalInstrumentId=key, provider="KITE",
                   providerInstrumentToken=258, exchange="NFO", segment="NFO-FUT", tradingSymbol="SYNFUT",
                   interval="ONE_MINUTE", bucketStartTime=clock(seconds), bucketEndTime=clock(seconds+60),
                   open=values[0], high=max(values), low=min(values), close=values[-1], volume=0 if seconds==0 else 12,
                   openInterest=499 if seconds==0 else 505, sourceJobId=uid(0,0xc07 if seq else 0xc08),
                   sourceChunkId=ident, sourceSystem="S1-LIVE-CORRECTION" if seq else "S1-LIVE-NORMAL",
                   archiveSequence=seq, knownAt=clock(960+seq*60))


def archive_check():
    import re
    expected = list(candles())
    versions = [parse(line) for dest,line in lines() if dest=="ARCHIVE"]
    verify(expected, versions, "outbox")
    for v in versions:
        assert datetime.fromisoformat(v["ingestedAt"]) >= datetime.fromisoformat(v["knownAt"])
    ids = [v["recordId"] for v in expected]
    order = [0,2,1,2]
    assert [v for k,v in lines() if k=="SEND"] == [f"{a} {i} {ids[i]}" for a,i in enumerate(order)]
    physical = [parse(line) for dest,line in lines() if dest=="ICE"]
    assert Counter(r["record_id"] for r in physical) == Counter(ids[i] for i in order)
    for row in physical:
        v = versions[ids.index(row["record_id"])]
        assert datetime.fromisoformat(row["ingested_at"])==datetime.fromisoformat(v["ingestedAt"])
        for field, value in v.items():
            name = {"interval":"candle_interval","ingestedAt":"ingested_at_iso","knownAt":"known_at_iso"}.get(
                field, re.sub("([A-Z])", r"_\1", field).lower())
            if field in ("bucketStartTime","bucketEndTime"):
                assert datetime.fromisoformat(value) == datetime.fromisoformat(row[name])
            elif isinstance(value,(int,D)):
                assert D(row[name]) == value, (name, value, row[name])
            else:
                verify(value,row[name],"lake."+name)
    stamp = int(start.timestamp())*1000
    want = dict(bucketStartEpochMillis=stamp+60000, bucketEndEpochMillis=stamp+120000, open=100,high=115,
                low=100,close=104,volume=12,openInterest=505,provider="KITE",timeframe="ONE_MINUTE")
    verify([want], [parse(v) for k,v in lines() if k=="SELECT"],"query")
    assert "D1 GATE nanoseconds=60000000000 status=UNKNOWN_PROVIDER eligible=false" in (
        here/"logs"/"linked.txt").read_text()


def negatives():
    # Mutate actual boundary outputs one field at a time. Reference-only option
    # dimensions and an explicit eligibility bit also exercise the comparator.
    rows = [(n, parse(b.split(" ",1)[1])) for n,b in lines() if n=="GZIP"]
    assert len(rows)==26
    by_frame = {v["provenance"]["wire"]["delivery"]["frame"]-1:v for _,v in rows}
    single = lambda k: next(parse(line) for name,line in lines() if name==k)
    wanted = dict(candle=next(candles()), option=dict(expiry="2026-12-29",strike=25000,side="CE"),
                  eligible=False)
    actual = dict(candle=single("ARCHIVE"),option=dict(expiry="2026-12-29",strike=25000,side="CE"),eligible=False)
    for i,k in [(7,"index"),(0,"tick")]:
        _, key, t = fixture(i)
        wanted[k] = transaction(i,t,key)
        actual[k] = by_frame[i]
    wanted["duplicate"] = [wanted["candle"]]
    actual["duplicate"] = [actual["candle"]]
    verify(wanted,actual,"control")
    changes = {
        "tick.instrumentToken":521, "tick.canonicalInstrumentId":uid(55,522),
        "tick.provenance.wire.masterVersion":uid(11,13), "tick.provenance.wire.delivery.provider":"DHAN",
        "candle.exchange":"BSE", "candle.segment":"NFO-OPT", "option.expiry":"2026-12-22",
        "option.strike":25500, "option.side":"PE", "tick.provenance.wire.fields.divisorPowerOfTen":4,
        "tick.lastPrice":100, "tick.openInterest":0, "tick.volumeTraded":101,
        "tick.marketDepth.bids.0.price":10, "tick.marketDepth.asks.0.price":10,
        "tick.marketDepth.asks.4.quantity":123, "tick.marketDepth.bids.2.orderCount":9,
        "tick.marketDepth.bids":actual["tick"]["marketDepth"]["asks"],
        "tick.provenance.wire.delivery.packet":1, "tick.provenance.wire.delivery.component":1,
        "index.provenance.wire.fields.indexChangeRaw":12, "tick.exchangeTimestamp":clock(58),
        "tick.lastTradedTimestamp":clock(56), "tick.systemIngressTimestamp":clock(59,123456788),
        "candle.knownAt":clock(961), "index.openInterest":0, "duplicate":actual["duplicate"]*2, "eligible":True
    }
    for name, bad in changes.items():
        mutated = deepcopy(actual)
        ptr = mutated
        *path, leaf = name.split(".")
        for part in path:
            ptr = ptr[int(part) if part.isdigit() else part]
        ptr[leaf] = bad
        try:
            verify(wanted,mutated,name)
        except AssertionError:
            surface = "reference control only" if name.startswith("option.") or name=="eligible" else "archived fixture"
            yield [name,surface,"DETECTED"]
        else:
            raise AssertionError("Mutation survived: "+name)



def native_roster():
    import hashlib
    # Version-one ordinary shadow manifest. Synthetic identifiers and unqualified terms.
    rows = [
        ("DHAN", 514, 1, 1002, "NSE", "NSE-EQ", 0),
        ("DHAN", 514, 2, 1001, "NFO", "NFO-FUT", 0),
        ("KITE", 258, -1, 72, "NFO", "NFO-FUT", 2),
        ("KITE", 265, -1, 265, "NSE", "INDICES", 2),
        ("KITE", 514, -1, 514, "NFO", "NFO-FUT", 2),
        ("KITE", 521, -1, 521, "NSE", "INDICES", 2)]
    def string(text):
        return struct.pack(">H", len(text)) + text.encode("ascii")
    body = string("MBDC-ordinary-1|packet-3|IST-date|unsigned|binary32|pow10|prior-close|day-zero-unknown")
    body += string(uid(11,12)) + struct.pack(">qi",1,len(rows))
    roster = {}
    for p,t,s,key,venue,segment,scale in rows:
        body += string(p) + struct.pack(">qi",t,s) + string(uid(55,key)) + string(venue) + string(segment)
        body += struct.pack(">i",scale)
        body += b"".join(map(string,("unqualified","unqualified","wire","unqualified","unqualified",
                                    "IST-date","unqualified")))
        roster[p,t,None if s<0 else s] = (uid(55,key),venue,segment)
    return hashlib.sha256(body).hexdigest(), roster


def native_words():
    # Generate packets from financial inputs, checking both raw words and projected units.
    pxkeys = ("OPEN","HIGH","LOW","DAY_CLOSE","PRIOR_CLOSE","PRICE","AVERAGE")
    def binary32(number):
        return struct.unpack("<I",struct.pack("<f",float(number)))[0]
    def encode(units, word):
        out = {}
        for k,x in units.items():
            if k in ("BIDS","ASKS"):
                out[k] = [[q,word(p),n] for q,p,n in x]
            elif k in pxkeys:
                out[k] = word(x)
            else:
                out[k] = x
        return out
    for i in range(27):
        frame, _, v = fixture(i if i<26 else 21)
        raw = frame[4:]
        fields = v["wireObservation"]["fields"]
        data = {"PRICE":v["lastPrice"], "OPEN":fields["dayOpen"], "HIGH":fields["dayHigh"],
                "LOW":fields["dayLow"], "PRIOR_CLOSE":fields["close"]}
        if fields["indexChangeRaw"] is not None:
            kind = "INDEX"
            data["INDEX_CHANGE"] = fields["indexChangeRaw"]
        else:
            kind = "QUOTE"
            data.update(LAST_QUANTITY=33,AVERAGE=v["averagePrice"],BUY_TOTAL=300,SELL_TOTAL=301,VOLUME=v["totalVolume"])
        if v["marketDepth"]:
            kind = "FULL"
            data.update(OI=v["openInterest"],OI_HIGH=v["oiDayHigh"],OI_LOW=v["oiDayLow"])
            for side, ranks in v["marketDepth"].items():
                data[side.upper()] = [[r["quantity"],r["price"],r["orderCount"]] for r in ranks]
        words = encode(data, lambda n: int(n*100))
        if fields["exchangeSeconds"]: words["exchange"]=fields["exchangeSeconds"]
        if fields["lastTradeSeconds"]: words["last_trade"]=fields["lastTradeSeconds"]
        if i==26:
            raw += struct.pack(">i",-77)
            words["extension"]=-77
        yield v["instrumentToken"],None,None,kind,raw,words,data,"OBSERVED"

    def dh(code,kind,body,data,quality="OBSERVED",segment=2,stamp=None):
        words = encode(data,binary32)
        if stamp is not None: words["last_trade"]=stamp
        raw = struct.pack("<BHBI",code,len(body)+8,segment,514)+body
        return 514,segment,code,kind,raw,words,data,quality

    last = int(start.timestamp())-2
    top = 4294967295
    yield dh(6,"REFERENCE",struct.pack("<fI",101.25,top),dict(PRIOR_CLOSE=D("101.25"),PRIOR_OI=top))
    yield dh(5,"OI_ONLY",bytes(4),dict(OI=0))
    yield dh(2,"LAST_PRICE",struct.pack("<fI",100.05,0),dict(PRICE=D("100.05")),stamp=0)
    for mode in range(5):
        data = dict(PRICE=D("100.05"),LAST_QUANTITY=65535,AVERAGE=D("100.25"),VOLUME=top,
                    SELL_TOTAL=101,BUY_TOTAL=2147483648,OPEN=100,HIGH=105,LOW=99,DAY_CLOSE=D("100.5") if mode else 0)
        body = struct.pack("<fHIfIII",100.05,65535,last,100.25,top,101,2147483648)
        if mode:
            body += struct.pack("<III",1000,1200,0)
            data.update(OI=1000,OI_HIGH=1200,OI_LOW=0,BIDS=[],ASKS=[])
        body += struct.pack("<4f",100,100.5 if mode else 0,105,99)
        if mode:
            tail = [105,500,top,0][mode-1]
            for i in range(5):
                bid = [90+i,D(100)-D(i)/4,81+i]
                ask = [101+i if i<4 else tail,D(100)+D(i+1)/4,91+i]
                if mode==4 and i==4:
                    bid = [0,0,0]
                    ask = [0,0,0]
                data["BIDS"].append(bid)
                data["ASKS"].append(ask)
                body += struct.pack("<IIHHff",bid[0],ask[0],bid[2],ask[2],float(bid[1]),float(ask[1]))
        yield dh(8 if mode else 4,"FULL" if mode else "QUOTE",body,data,
                 "DEPTH_WIDTH" if mode==3 else "OBSERVED",stamp=last)
    yield dh(2,"LAST_PRICE",struct.pack("<fI",181.75,last),dict(PRICE=D("181.75")),segment=1,stamp=last)


def require_native_timestamps():
    records = (here/"logs"/"shadow.txt").read_text().splitlines()
    stamps = [(s.split()[3],s.split()[4]) for s in records if s.startswith("S KAFKA ")]
    assert len(stamps)==45
    unavailable = sum(int(stamp)==-1 for _,stamp in stamps)
    print(f"Native timestamps. Physical {len(stamps)}, NO_TIMESTAMP {unavailable}")
    for typ,stamp in stamps:
        assert typ=="CreateTime" and int(stamp)>0, "Missing native Kafka creation timestamp"


def native_check():
    import hashlib
    records = (here/"logs"/"shadow.txt").read_text().splitlines()
    raws = [(int(s.split(" ",3)[2]),parse(s.split(" ",3)[3])) for s in records if s.startswith("S RAW ")]
    typed = [parse(s[8:]) for s in records if s.startswith("S TYPED ")]
    transport = [s.split()[2:] for s in records if s.startswith("S KAFKA ")]
    assert len(raws)==len(typed)==36 and len(transport)==45
    assert records[-1]=="S COUNT received=28 unique=36 physical=45 offset=45 replay=9 evidenceOnly=1 typed=36"
    sig, roster = native_roster()
    base = int(start.timestamp())
    def fmt(sec):
        return clock(sec-base) if sec else None
    def value(k,v):
        if k in ("BIDS","ASKS"):
            return dict(type="side",levels=[dict(quantity=q,price=p,orderCount=n) for q,p,n in v])
        if k=="DAY_CLOSE" and v==0:
            return dict(type="missing",presence="UNKNOWN")
        return dict(type="number",number=v)
    ledger = []
    next_typed = iter(typed)
    packets = list(native_words())
    assert len(packets)==36
    for i, spec in enumerate(packets):
        security,segment,code,kind,body,words,data,quality = spec
        kite = i < 27
        provider = "KITE" if kite else "DHAN"
        canonical,venue,segment_name = roster[provider,security,segment]
        generation, frame, ordinal = (uid(40,72),i+1,0) if kite else (uid(40,73),1,i-27)
        key = f"v1:{provider}:{generation}:{frame}:{ordinal}:0"
        reception = fixture(i)[2]["systemIngressTimestamp"] if i<26 else clock(6) if kite else clock(0,250000000)
        t = datetime.fromisoformat(reception)
        ns = int((reception.partition(".")[2][:-1]+"000000000")[:9])
        connection = b"local" if kite else b"other-synthetic"
        capture = dict(provider=provider,generation=generation,frame=frame,session="2026-12-15",
                       connection=hashlib.sha256(connection).hexdigest(),monotonic=i if kite else 800,
                       schema=3,topic="field-shadow",master=uid(11,12),mapping=1,authority=sig,
                       receipt_seconds=int(t.timestamp()),receipt_nanos=ns)
        offset, row = raws[i]
        assert offset==i
        want = dict(schema=3,capture=capture,delivery=key,packet=ordinal,security=security,canonical=canonical,
                    segment=segment,kind=kind,code=code,quality=quality,raw=base64.b64encode(body).decode(),
                    length=len(body),fields=words)
        verify(want,row,"native.raw."+key)
        assert set(words)==set(row["fields"])
        for pos in ([i] if kite else [i,i+9]):
            actual, typ, stamp, kafka_key, delivery = transport[pos]
            assert (int(actual),kafka_key,delivery)==(pos,canonical,key)
            # Keep the transport gate separate. NO_TIMESTAMP must stay explicitly unknown.
            assert typ=="CreateTime" and int(stamp)==-1
        parts = [(kind,data)] if quality=="OBSERVED" else []
        if kind=="REFERENCE":
            parts = [("PREVIOUS_CLOSE",{"PRIOR_CLOSE":data["PRIOR_CLOSE"]}),("PREVIOUS_OI",{"PRIOR_OI":data["PRIOR_OI"]})]
        for component,(tag,columns) in enumerate(parts):
            want = dict(scope=dict(provider=provider,generation=generation,venue=venue,segment=segment_name,
                                   securityId=security,canonical=canonical,master=uid(11,12),session="2026-12-15",role="SHADOW"),
                        delivery=dict(provider=provider,generation=generation,frame=frame,packet=ordinal,component=component),
                        kind=tag,shape=f"{provider}/{len(body)}",revises=None,
                        clocks=dict(receipt=reception,knownAt=clock(250),exchange=fmt(words.get("exchange")),
                                    lastTrade=fmt(words.get("last_trade")),providerUpdate=None),
                        fields={k:value(k,v) for k,v in columns.items()})
            result = next(next_typed)
            verify(want,result,"native.typed."+key)
            assert set(result["fields"])==set(columns)
        ledger.append([key,canonical,kind,len(body),quality,1 if kite else 2,1,len(parts),"MATCH"])
    assert next(next_typed,None) is None
    return ledger


def run(write=False):
    prices_seen = [(int(v.split()[0]), D(v.split()[1])) for k,v in lines() if k=="PRICE"]
    assert prices_seen == [(i, D(i)/100) for i in [0,100,10000,10005,2500015]]
    unsigned = [0,1,100,2147483647,2147483648,4294967295]
    assert [list(map(int,v.split())) for k,v in lines() if k=="NUM"] == [[i]*3 for i in unsigned]
    assert [v for k,v in lines() if k=="SOURCE"] == ["LAST_TRADED_FALLBACK EXCHANGE_WIRE"]
    counts = tick_check()
    archive_check()
    controls = list(negatives())
    assert len(controls)==28
    for name, columns, rows in [
        ("reconciliation.csv","frame canonical token width ltp oi volume indexRaw exchange lastTrade receipt frames kafka sql redis gzip replay pinned verdict",counts),
        ("native.csv","delivery canonical kind bytes quality physical raw typed result",native_check()),
        ("mutations.csv","path fixture status",controls)]:
        path = here/name
        expected = [columns.split()] + [[str(x) if x is not None else "" for x in row] for row in rows]
        if write:
            with path.open("w",encoding="utf8",newline="") as f:
                csv.writer(f,lineterminator="\n").writerows(expected)
        else:
            with path.open(encoding="utf8",newline="") as f:
                assert list(csv.reader(f)) == expected, name
    print("Shadow. 28 frames, 45 records, 36 evidence rows, 1 width rejection, 36 typed effects")
    print("26 frames, 29 accepted transport records, 26 SQL/Redis/GZIP/replay observations, 1 blocked retry, 3 intents, 4 Iceberg rows, 1 selected correction, 28 mutations")


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["transport"]:
        require_native_timestamps()
    elif len(sys.argv)==1:
        run()
    else:
        raise SystemExit("Use oracle.py [transport]")
