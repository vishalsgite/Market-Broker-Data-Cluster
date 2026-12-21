"""Original v2 command exercised against a disposable broker and compiled binary."""
import base64, json, socket, struct, subprocess, sys, tempfile, time, pathlib
def run(binary, broker, protocol=2):
    assert broker.split(':')[0] in ['localhost','127.0.0.1']
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0))
        port=sock.getsockname()[1]
    with tempfile.TemporaryDirectory() as temp:
        proc=subprocess.Popen([str(pathlib.Path(binary).resolve()),'127.0.0.1:'+str(port)],cwd=temp)
        try:
            for i in range(100):
                try:
                    s=socket.create_connection(('127.0.0.1',port),timeout=20)
                    break
                except OSError:
                    time.sleep(.03)
            stream=s.makefile('rb')
            def cmd(kind,**data):
                s.sendall(json.dumps(dict(type=kind,**data)).encode()+b'\n')
                while True:
                    x=json.loads(stream.readline())
                    if x['type']!='Heartbeat':
                        return x
            assert cmd('Handshake',protocol_version=protocol,client='probe')['type']=='HandshakeAck'
            entry=dict(provider='dhan',provider_instrument_token=2*2**32+1,canonical_instrument_id='00000000-0000-0000-0000-000000000002')
            cmd('MappingSnapshot',request_id='s',snapshot_version=1,entries=[entry])
            def send(label,frames):
                reply=cmd('ProcessRawFrames',request_id=label,provider='dhan',
                        frames_base64=[base64.b64encode(b).decode() for b in frames],
                        kafka_brokers=broker,topic='evidence-test')
                print('BASE',label,*[str(reply.get(k)) for k in ['requested','published','duplicates','rejected','publish_errors']],bool(reply.get('kafka_connect_error')))
            oi=struct.pack('<BHBII',5,12,2,1,1001)
            tick=struct.pack('<BHBIfI',2,16,2,1,120,0)
            send('OI',[oi])
            send('mixed',[oi,tick,tick])
            send('repeated',[tick])
            start=time.perf_counter()
            for i in range(100):
                cmd('ProcessRawFrames',request_id='p',provider='dhan',frames_base64=[base64.b64encode(oi).decode()],kafka_brokers=broker,topic='evidence-test')
            print('BASE 100 IPC OI elapsed_ms',round(1000*(time.perf_counter()-start),2))
        finally:
            proc.kill()
            proc.wait()
if __name__=='__main__':
    run(*sys.argv[1:])
