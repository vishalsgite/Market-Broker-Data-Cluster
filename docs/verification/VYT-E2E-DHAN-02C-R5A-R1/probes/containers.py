"""Use only a new isolated Docker network. No host port, reusable volume or external connection."""
from pathlib import Path
import tempfile,subprocess,sys,time,uuid,shutil
root=Path.cwd()
probes=Path(__file__).resolve().parents[1].with_name('VYT-E2E-DHAN-02C-R5A')/'probes'
name='mbdc-'+uuid.uuid4().hex[:12]
db=name+'-pg'
def call(*args,data=None):
    return subprocess.run(['docker',*args],input=data,text=True,check=True,capture_output=True,timeout=60).stdout.strip()
def sql(text):
    return call('exec','-i',db,'psql','-XAt','-v','ON_ERROR_STOP=1','-U','postgres',data=text)
def wait(predicate):
    stop=time.monotonic()+110
    while not predicate():
        if time.monotonic()>stop:raise RuntimeError('barrier expired')
        time.sleep(.15)
owned=[]
with tempfile.TemporaryDirectory() as tmp:
    base=Path(tmp).resolve()
    jars=base/'lib'
    classes=base/'classes'
    stages=base/'signals'
    jars.mkdir()
    stages.mkdir()
    cp=Path(sys.argv[1]).read_text().split('"')[1]
    for f in cp.split(';'):
        file=Path(f)
        if file.name.startswith(('spring-','jakarta.','postgresql-','slf4j-api','micrometer-')) and file.is_file():
            shutil.copyfile(file,jars/file.name)
    subprocess.run(['javac','-proc:none','-cp',cp,'-d',str(classes),str(probes/'ContainerContender.java')],check=True)
    for part in ['connectivity/ownership','config/application','subscription/selection','observability/metrics']:
        package='com/marketdata/'+part
        for original in (root/'target/classes'/package).glob('*.class'):
            if part=='observability/metrics' and not original.name.startswith('PathTiming'):
                continue
            target=classes/package/original.name
            target.parent.mkdir(parents=True,exist_ok=True)
            shutil.copyfile(original,target)
    def launch(tag):
        cname=name+'-'+tag
        call('run','--pull=never','-d','--name',cname,'--network',name,
             '-v',str(base)+':/fixture:ro','-v',str(stages)+':/signals',
             'eclipse-temurin:21-jre','java','-cp','/fixture/classes:/fixture/lib/*',
             'com.marketdata.connectivity.ownership.ContainerContender',tag)
        owned.append(cname)
    def signal(value):
        (stages/value).touch()
    def seen(value):
        return (stages/value).exists()
    call('network','create','--internal',name)
    try:
        call('run','--pull=never','-d','--name',db,'--network',name,'--network-alias','coordinator',
             '-e','POSTGRES_HOST_AUTH_METHOD=trust','postgres:16-alpine')
        owned.append(db)
        wait(lambda: subprocess.run(['docker','exec',db,'pg_isready','-h','127.0.0.1','-U','postgres'],capture_output=True).returncode==0)
        for file in ['V45__live_gateway_ownership.sql','V54__gateway_generation.sql']:
            sql((root/'src/main/resources/db/migration'/file).read_text())
        sql('create table effects(generation bigint primary key);')
        for tag in ('a','b'):launch(tag)
        wait(lambda: seen('a.ready') and seen('b.ready'))
        signal('start')
        wait(lambda:len(list(stages.glob('*.active')))==1 and len(list(stages.glob('*.blocked')))==1)
        winner=name+'-'+next(stages.glob('*.active')).stem
        print('RACE applicants=2 active=1 rejected=1',flush=True)
        call('network','disconnect',name,winner)
        signal('offline')
        wait(lambda:seen('uncertain'))
        assert sql('select generation from live_gateway_ownership')=='1'
        call('network','connect',name,winner)
        signal('restored')
        wait(lambda:seen('same-claim'))
        print('PARTITION suspended=1 resumedSame=1',flush=True)
        owner=uuid.UUID(sql('select owner_id from live_gateway_ownership'))
        statement=(root/'src/main/resources/db/operator/fence-gateway.sql').read_text()
        # Deliberately leave a paused contender alive in an otherwise empty fixture.
        assert sql(statement.replace(':owner',"'%s'"%owner).replace(':generation','1').replace(':receipt',"'%s'"%uuid.uuid4()))=='DELETE 1'
        launch('c')
        wait(lambda:seen('done'))
        assert sql('select generation from effects')=='2'
        for child in owned[1:]:
            assert call('wait',child)=='0'
        print('SUCCESSOR generation=2 staleWrites=0 currentWrites=1')
    except Exception:
        for child in owned[1:]:
            print(child[-1],call('logs',child)[-300:])
            errors=subprocess.run(['docker','logs',child],text=True,capture_output=True).stderr
            print(errors[-420:])
        raise
    finally:
        for child in reversed(owned):call('rm','-f','-v',child)
        call('network','rm',name)
