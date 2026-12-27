package com.marketdata.historical.archive;
import com.marketdata.historical.rollingoption.RollingOptionArchiveEvent;
import java.nio.file.*;
import java.util.*;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.core.KafkaTemplate;
import static org.junit.jupiter.api.Assertions.*;
import static com.marketdata.historical.archive.ArchiveGate.*;
public class LedgerBridge {
    public static KafkaTemplate<String,Object> kafka;
    public static void main(String[] args) throws Exception{
        String rolling=CONFIG.rollingOptionArchive();
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC,rolling);
        broker.brokerProperties(Map.of("transaction.state.log.min.isr","1","transaction.state.log.replication.factor","1","offsets.topic.replication.factor","1"));
        broker.afterPropertiesSet();
        try{
            String host=broker.getBrokersAsString().replace("localhost","127.0.0.1");
            var factory=producer(host);
            try{
                kafka=new KafkaTemplate<>(factory);
                new HistoricalChecks().chartApprovalRequiresBothArchivedMastersAndExplicitEvidence();
                com.marketdata.historical.rollingoption.RelativeChecks.check();
                for(var topic:List.of(TOPIC,rolling)){
                    try(var client=new org.apache.kafka.clients.consumer.KafkaConsumer<String,byte[]>(
                        Map.of("bootstrap.servers",host,"enable.auto.commit",false,"isolation.level","read_committed"),
                        new org.apache.kafka.common.serialization.StringDeserializer(),
                        new org.apache.kafka.common.serialization.ByteArrayDeserializer())){
                        var part=new org.apache.kafka.common.TopicPartition(topic,0);
                        client.assign(List.of(part));
                        for(int i=0;i<2;i++) {
                            client.seek(part,0);
                            assertEquals(1L,client.endOffsets(List.of(part)).get(part));
                            var records=client.poll(java.time.Duration.ofSeconds(12));
                            assertEquals(1,records.count());
                            var payload=records.iterator().next().value();
                            if(topic.equals(rolling)){
                                var event=JSON.readValue(payload,RollingOptionArchiveEvent.class);
                                assertEquals(1,event.observations().size());
                                var o=event.observations().getFirst();
                                assertEquals("DHAN",o.sourceProvider());
                                assertEquals("13",o.underlyingSecurityId());
                                assertEquals("ATM",o.strike());
                                assertEquals("CE",o.optionType().name());
                                assertNull(o.actualStrike());
                                assertEquals("126.25",o.close().stripTrailingZeros().toPlainString());
                                assertEquals("18.1234",o.impliedVolatility().stripTrailingZeros().toPlainString());
                                assertEquals(1704081600,o.observationTime().getEpochSecond());
                                Files.write(Path.of("../rolling-record.json"),payload);
                            }else{
                                var chart=JSON.readValue(payload,HistoricalArchiveRecord.class);
                                assertEquals("DHAN",chart.provider());
                                assertEquals(50002,chart.providerInstrumentToken());
                                assertEquals("102.25",chart.close().stripTrailingZeros().toPlainString());
                                assertNull(chart.openInterest());
                                assertEquals(0,chart.volume());
                                assertEquals(HistoricalChecks.START,chart.bucketStartTime());
                                assertEquals(HistoricalChecks.JOB,chart.sourceJobId());
                                Files.write(Path.of("../fixed-record.json"),payload);
                            }
                            System.out.println("PASS read_committed "+topic+" pass="+i+" ends=1 offset=0");
                        }
                    }
                }
            }finally{factory.destroy();}
        }finally{broker.destroy();}
    }
}