import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.publishing.model.*;
import com.marketdata.publishing.serializer.NormalizedTickSerializer;
import com.qfae.ingestion.deserializer.NormalizedTickDeserializer;

public class ConsumerCheck {
    public static void main(String[] args) throws Exception {
        var json = new JacksonConfig().objectMapper();
        var wire = new NormalizedTickSerializer(json);
        var consumer = new NormalizedTickDeserializer();
        for (int size : new int[]{8,28,32,44,184,188}) {
            var tick = KiteObservationTest.tick(KiteObservationTest.frame(size));
            var meta = EventMetadata.create(EventType.TICK_NORMALIZED,257L,"1234567890","synthetic");
            var message = wire.serialize("fixture",new MarketEventEnvelope<>(meta,tick));
            var node = json.readTree(message).get("payload");
            var outcome = consumer.deserialize(node,257L);
            if (!outcome.valid()) throw new AssertionError(outcome.errorMessage());
            if (!tick.systemIngressTimestamp().equals(outcome.payload().systemIngressTimestamp())
                || tick.lastPrice().compareTo(outcome.payload().lastPrice())!=0
                || (size>=184)!=(outcome.payload().marketDepth()!=null)
                || node.at("/wireObservation/fields/packetLength").asInt()!=size) throw new AssertionError();
            System.out.println("PROBE QFAE accepts "+size+" receipt price depth-presence OK");
        }
        var original=KiteObservationTest.RECEIPT;
        var tree=new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
        var rounded=tree.treeToValue(tree.readTree(tree.writeValueAsBytes(original)),java.time.Instant.class);
        System.out.println("PROBE numeric raw "+original+" after tree "+rounded);
    }
}
