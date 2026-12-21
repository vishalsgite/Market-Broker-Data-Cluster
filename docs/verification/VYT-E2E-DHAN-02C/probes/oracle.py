"""Independent checks on synthetic frames. Never accepts external hosts."""
import base64, csv, hashlib, json, os, pathlib, socket, struct, subprocess, sys, tempfile, time
from decimal import Decimal
from contextlib import contextmanager
P = pathlib.Path
here = P(__file__).resolve().parent
@contextmanager
def connect(exe, broker=None, version=3):
    env = {k:v for k,v in os.environ.items() if not k.startswith('MBDC_SHADOW_')}
    if broker:
        assert broker.split(':')[0] in ('localhost','127.0.0.1')
        env.update(MBDC_SHADOW_BROKERS=broker,MBDC_SHADOW_TOPIC='evidence-test',MBDC_SHADOW_ACK_MS='3000')
    with tempfile.TemporaryDirectory() as d:
        with socket.socket() as probe:
            probe.bind(('127.0.0.1',0))
            port = probe.getsockname()[1]
        proc = subprocess.Popen([str(P(exe).resolve()),'127.0.0.1:'+str(port)],cwd=d,env=env)
        try:
            for _ in range(100):
                try:
                    s = socket.create_connection(('127.0.0.1',port),timeout=15)
                    break
                except OSError:
                    time.sleep(.04)
            with s, s.makefile('rb') as stream:
                def request(op, **kw):
                    s.sendall(json.dumps(dict(type=op,**kw)).encode()+b'\n')
                    while True:
                        data=json.loads(stream.readline())
                        if data['type']!='Heartbeat':
                            return data
                result=request('Handshake',protocol_version=version,client='offline')
                if version!=3:
                    assert result['type']=='HandshakeRejected'
                    yield None
                    return
                assert result['protocol_version']==3
                mappings=[dict(provider=provider,provider_instrument_token=token,
                       canonical_instrument_id='00000000-0000-0000-0000-000000000002')
                       for provider,token in [('dhan',2*2**32+1),('kite',257),('kite',256)]]
                assert request('MappingSnapshot',request_id='m',snapshot_version=1,entries=mappings)['accepted_entries']==3
                def send(raw,provider='DHAN',frame=1,**change):
                    origin=dict(schema=3,provider=provider,frame=frame,connection='a'*64,session='2025-06-15',
                       generation='00000000-0000-0000-0000-000000000001',master='00000000-0000-0000-0000-000000000003',
                       mapping=1,receipt_seconds=1750000000,receipt_nanos=123456789,monotonic=-2,topic='evidence-test')
                    origin.update(change)
                    return request('Observe',request_id=str(frame),capture=origin,payload=base64.b64encode(raw).decode())
                yield send
        finally:
            proc.kill()
            proc.wait()

def pack(code,body=b''):
    return struct.pack('<BHBI',code,8+len(body),2,1)+body

def kite(j):
    w=j['wireObservation']['fields']
    scale=10**w['divisorPowerOfTen']
    def px(v):
        assert int(v*scale)==v*scale
        return int(v*scale)
    out={'PRICE':px(j['lastPrice'])}
    for a,b in zip(('LAST_QUANTITY','VOLUME','OI','OI_HIGH','OI_LOW','BUY_TOTAL','SELL_TOTAL'),
                    ('lastTradedQuantity','totalVolume','openInterest','oiDayHigh','oiDayLow','totalBuyQuantity','totalSellQuantity')):
        if j[b] is not None: out[a]=j[b]
    if j['averagePrice'] is not None: out['AVERAGE']=px(j['averagePrice'])
    for a,b in zip(('OPEN','HIGH','LOW','PRIOR_CLOSE'),('dayOpen','dayHigh','dayLow','close')):
        if w[b] is not None: out[a]=px(w[b])
    for a,b in zip(('exchange','last_trade','extension','INDEX_CHANGE'),
                   ('exchangeSeconds','lastTradeSeconds','extensionRaw','indexChangeRaw')):
        if w[b] is not None: out[a]=w[b]
    if j['marketDepth']:
        for side in ('bids','asks'):
            out[side.upper()]=[[e['quantity'],px(e['price']),e['orderCount']] for e in j['marketDepth'][side]]
    return out

def verify(send):
    with (here/'corpus.csv').open() as f:
        rows=list(csv.DictReader(f))
    refs=here.parents[1]/'VYT-E2E-DHAN-02AB-R2'/'golden-digests.csv'
    with refs.open(encoding='utf-8-sig') as f:
        previous=list(csv.DictReader(f))
    assert len(rows)==len(previous)==127
    for n,(r,h) in enumerate(zip(rows,previous),1):
        j=json.loads(r['expected'],parse_float=Decimal)
        raw=bytes.fromhex(r['frame'])
        assert hashlib.sha256(raw).hexdigest()==h['Frame SHA256']
        assert hashlib.sha256(r['expected'].encode()).hexdigest()==h['JSON SHA256 sorted compact without delivery']
        reply=send(raw,'KITE',n)
        item,=reply['results']
        p=item['evidence']
        assert p['kind']=={8:'LAST_PRICE',28:'INDEX',32:'INDEX',44:'QUOTE',184:'FULL',188:'FULL'}[int(h['Shape'])]
        assert p['security']==j['instrumentToken'] and p['quality']=='OBSERVED'
        assert p['delivery']==f"v1:KITE:{p['capture']['generation']}:{n}:0:0"
        assert p['capture']['receipt_nanos']==123456789 and base64.b64decode(p['raw'])==raw[4:]
        assert p['fields']==kite(j),(n,p['fields'],kite(j))
        print('GOLD',n,h['Shape'],h['Offset'],len(p['fields']),hashlib.sha256(raw).hexdigest())
    def sample(n):
        return bytes.fromhex(next(r['frame'] for r,h in zip(rows,previous) if int(h['Shape'])==n))[2:]
    wire=b'\0\3'+sample(8)*2+sample(184)
    assert len(wire)==208
    for i in range(1,208):
        result=send(wire[:i],'KITE')
        assert result['type']==('Observed' if i==1 else 'Error')
    assert len(send(wire,'KITE')['results'])==3
    assert [r['evidence']['kind'] for r in send(b'\0\3'+sample(8)+b'\0\11'+bytes(9)+sample(8),'KITE')['results']]==['LAST_PRICE','UNSUPPORTED','LAST_PRICE']
    word=lambda x:struct.unpack('<I',struct.pack('<f',x))[0]
    head=struct.pack('<fHIfIII',125.25,65535,1,120,4294967295,222,333)
    ohlc=struct.pack('<ffff',123,0,130,115)
    depth=b''.join(struct.pack('<IIHHff',10+i,20+i,30+i,40+i,120-i,130+i) for i in range(5))
    full=pack(8,head+struct.pack('<III',7,8,6)+ohlc+depth)
    quote=pack(4,head+ohlc)
    ticker=pack(2,struct.pack('<fI',126,1))
    oi=pack(5,struct.pack('<I',0))
    ref=pack(6,struct.pack('<fI',111,4294967295))
    raw=full+quote+ticker+oi+ref+pack(7)+pack(50,struct.pack('<H',805))
    replies=send(raw)
    out=[p['evidence'] for p in replies['results']]
    assert [p['kind'] for p in out]==['FULL','QUOTE','LAST_PRICE','OI_ONLY','REFERENCE','STATUS','DISCONNECT']
    assert [p['packet'] for p in out]==list(range(7))
    expected=dict(PRICE=word(125.25),AVERAGE=word(120),LAST_QUANTITY=65535,last_trade=1,
         VOLUME=4294967295,SELL_TOTAL=222,BUY_TOTAL=333,DAY_CLOSE=0,OPEN=word(123),HIGH=word(130),LOW=word(115))
    assert out[0]['fields']==dict(expected,OI=7,OI_HIGH=8,OI_LOW=6,
        BIDS=[[10+i,word(120-i),30+i] for i in range(5)],ASKS=[[20+i,word(130+i),40+i] for i in range(5)])
    assert out[1]['fields']==expected and out[2]['fields']==dict(PRICE=word(126),last_trade=1)
    assert out[3]['fields']=={'OI':0} and out[4]['fields']==dict(PRIOR_CLOSE=word(111),PRIOR_OI=4294967295)
    assert out[5]['fields']=={} and out[6]['fields']==dict(reason=805)
    assert replies['results']==send(raw)['results']
    assert send(oi,frame=2)['results'][0]['evidence']['delivery']!=send(oi)['results'][0]['evidence']['delivery']
    for k in range(8,162):
        change=bytearray(full)
        change[k]^=1
        item=send(bytes(change))['results'][0]['evidence']
        assert item['fields']!=out[0]['fields'] and base64.b64decode(item['raw'])==change
    for x in [float('nan'),float('inf'),-1]:
        assert send(pack(2,struct.pack('<fI',x,0)))['results'][0]['evidence']['quality']=='INVALID_NUMBER'
    for count in [0,1,5,6,20,21,199,200,201]:
        # Deliberately invalid ordinary packet lengths, never a model of a specialist protocol.
        probe=send(pack(8,full[8:62]+bytes(20*count)))['results'][0]['evidence']
        assert probe['quality']==('OBSERVED' if count==5 else 'INVALID_LENGTH')
    for invalid in [dict(mapping=2),dict(provider='UNKNOWN'),dict(receipt_nanos=10**9),dict(generation='')]:
        assert send(raw,**invalid)['type']=='Error'
    assert send(oi+oi[:-1])['type']=='Error'
    assert send(bytes(1048577))['type']=='Error'
    print('RESULT kite=127 mutations=121 prefixes=207 dhan=7 byte_mutations=154 depth_shapes=9')

def rates(send,broker):
    raw=pack(5,struct.pack('<I',1001))
    frame=0
    for rate in [0,100,250,500,1000,1030,1200,2000]:
        start=time.perf_counter_ns()
        calls=[]
        latency=[]
        late=0
        size=0
        for i in range(rate or 50):
            frame+=1
            due=start+i*10**9//(rate or 50) if rate!=2000 else start
            if due>time.perf_counter_ns():
                time.sleep(max(0,due-time.perf_counter_ns())/1e9)
            before=time.perf_counter_ns()
            result=send(raw,frame=frame)
            done=time.perf_counter_ns()
            assert result['results'][0]['status']==('ACKNOWLEDGED' if broker else 'DECODED')
            if done>start+10**9: late+=1
            latency.append((done-due)//1000)
            calls.append((done-before)//1000)
            size+=len(json.dumps(result['results'][0]['evidence'],separators=(',',':')))
        def pct(a,n):return sorted(a)[(len(a)*n-1)//100]
        if rate:
            print('PERF','ack' if broker else 'decode',rate,rate-late,late,(done-start)//1000000,
                  *[pct(latency,n) for n in (50,95,99,100)],pct(calls,99),size)
if __name__=='__main__':
    if len(sys.argv)==2:
        with connect(sys.argv[1],version=2): pass
        with connect(sys.argv[1]) as send:
            verify(send)
            rates(send,None)
    else:
        with connect(*sys.argv[1:]) as send:
            rates(send,True)
