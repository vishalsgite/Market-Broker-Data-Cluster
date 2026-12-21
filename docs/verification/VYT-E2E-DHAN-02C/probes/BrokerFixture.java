import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import java.util.Map;

public class BrokerFixture {
    public static void main(String[] args) throws Exception {
        var kafka = new EmbeddedKafkaKraftBroker(1, 1, "evidence-test");
        kafka.brokerProperties(Map.of("offsets.topic.replication.factor","1"));
        kafka.afterPropertiesSet();
        try {
            int status = new ProcessBuilder("python",args[0],args[1],kafka.getBrokersAsString())
                    .inheritIO().start().waitFor();
            if (status != 0) throw new AssertionError(status);
        } finally { kafka.destroy(); }
    }
}
