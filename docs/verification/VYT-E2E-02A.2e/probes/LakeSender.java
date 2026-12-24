package com.marketdata.historical.archive;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/** Re-open the outbox export in a new process and route it through an isolated broker. */
public class LakeSender {
    public static void main(String[] args) throws Exception {
        var broker = new EmbeddedKafkaKraftBroker(1,1,ArchiveGate.TOPIC);
        broker.afterPropertiesSet();
        try {
            var host = broker.getBrokersAsString().replace("localhost","127.0.0.1");
            var factory = ArchiveGate.producer(host);
            try {
                var sender = new KafkaTemplate<>(factory);
                var records = Files.readAllLines(Path.of(args[0],"candles.jsonl"));
                if (records.size()!=3) throw new AssertionError();
                for (int i: List.of(0,2,1,2)) {
                    var r = ArchiveGate.JSON.readValue(records.get(i), HistoricalArchiveRecord.class);
                    var ack = sender.send(ArchiveGate.TOPIC,r.canonicalInstrumentId(),r).get(10,TimeUnit.SECONDS);
                    System.out.printf("E SEND %d %d %s%n",ack.getRecordMetadata().offset(),i,r.recordId());
                }
                var child = new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                        "@"+args[1], "com.marketdata.datalake.job.FieldLake",host,ArchiveGate.TOPIC,args[2]);
                if (child.inheritIO().start().waitFor()!=0) throw new AssertionError("Flink field route");
            } finally {factory.destroy();}
        } finally {broker.destroy();}
    }
}
