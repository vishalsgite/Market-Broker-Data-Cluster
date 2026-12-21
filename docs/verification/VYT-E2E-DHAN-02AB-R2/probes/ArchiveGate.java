import java.util.Map;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
public class ArchiveGate {
 public static void main(String[] args)throws Exception {
    var broker = new EmbeddedKafkaKraftBroker(1,1,"bootstrap-test");
    broker.brokerProperties(Map.of("transaction.state.log.min.isr","1","transaction.state.log.replication.factor","1","offsets.topic.replication.factor","1"));
    broker.afterPropertiesSet();
    try {
        String host=broker.getBrokersAsString().replace("localhost","127.0.0.1");
        if(!host.matches("127[.]0[.]0[.]1:[0-9]+"))throw new AssertionError();
        int code=new ProcessBuilder("cmd.exe","/c","mvn.cmd","-o","-f","flink-datalake/pom.xml","-Dmbdc.archive.kafka-test=true","-Dmbdc.archive.test-bootstrap="+host,"test").inheritIO().start().waitFor();
        if(code!=0)throw new AssertionError(code);
    }finally{broker.destroy();}
 }
}
