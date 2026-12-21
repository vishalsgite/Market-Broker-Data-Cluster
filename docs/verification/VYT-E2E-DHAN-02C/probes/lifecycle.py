"""Run the three annotated IT bodies on disposable ports. No owner listener or external broker."""
from pathlib import Path
import sys, subprocess, tempfile
src=next(Path('src/test').rglob('RustSidecarLifecycleManagerIT.java')).read_text(encoding='utf8')
src=src.replace('rust/target/release/','rust/target/debug/')
src=src.replace('private static final int TEST_PORT = 7879;', 'private static int TEST_PORT, brokerPort;')
src=src.replace('"localhost", 9092','"127.0.0.1", brokerPort').replace('"localhost:9092", TEST_TOPIC','"127.0.0.1:"+brokerPort, TEST_TOPIC')
assert '9092, TEST_TOPIC' not in src and '", 9092' not in src
src=src[:src.rindex('}')]+"""
    public static void main(String[] args)throws Exception {
        var broker=new org.springframework.kafka.test.EmbeddedKafkaKraftBroker(1,1,TEST_TOPIC);
        broker.afterPropertiesSet();
        try {
            brokerPort=Integer.parseInt(broker.getBrokersAsString().split(":")[1]);
            for(var test:RustSidecarLifecycleManagerIT.class.getDeclaredMethods()){
                if(!test.isAnnotationPresent(org.junit.jupiter.api.Test.class))continue;
                try(var port=new java.net.ServerSocket(0)){TEST_PORT=port.getLocalPort();}
                var instance=new RustSidecarLifecycleManagerIT();
                try{test.invoke(instance); System.out.println("LIFECYCLE "+test.getName()+" PASS");}
                finally{instance.tearDown();}
            }
        } finally {broker.destroy();}
    }
}
"""
cp=Path(sys.argv[1]).read_text().split('"')[1]
with tempfile.TemporaryDirectory() as d:
    temp=Path(d)/'RustSidecarLifecycleManagerIT.java'
    temp.write_text(src,encoding='utf8')
    subprocess.run(['javac','-proc:none','-encoding','UTF-8','@'+sys.argv[1],'-d',d,str(temp)],check=True)
    import os
    args=Path(d)/'it.args'
    args.write_text('-classpath "'+(d+os.pathsep+cp).replace('\\','/')+'"')
    subprocess.run(['java','-Djava.net.preferIPv4Stack=true','@'+str(args),
                    'com.marketdata.rustsidecar.RustSidecarLifecycleManagerIT'],check=True,timeout=105)
