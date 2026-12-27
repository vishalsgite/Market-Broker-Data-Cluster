package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.historical.client.HistoricalClientException;
import com.marketdata.historical.dhan.HistoryMonitor;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.io.*;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static java.nio.charset.StandardCharsets.UTF_8;

/** Company entries are opaque synthetic product payloads. No broker shape or units are inferred. */
public final class SupplementProbe {
    private static void require(boolean ok,String stage) {
        if (!ok) throw new AssertionError(stage);
    }
    private static void safe(String text, String marker) {
        require(!text.contains(marker),"redaction");
    }
    private static String throwable(Throwable failure) {
        var text=new StringWriter();
        failure.printStackTrace(new PrintWriter(text));
        return text.toString();
    }
    private static String run(ByteArrayOutputStream captured) throws Exception {
        var bodies=List.of(
                """
                {"data":{"CO":{"period":"2025-12-31","sales":752.125},"RATIOS":{"period":"2025-12-31","eps":10.15},"SHP":{"period":"2025-12-31","holders":41,"portion":0.8125}}}
                """,
                """
                {"data":{"CO":{"period":"2025-12-31","sales":754.250},"RATIOS":{"period":"2025-12-31","eps":10.35},"SHP":{"period":"2025-12-31","holders":42,"portion":0.825}}}
                """);
        var expectedRequest=JSON.readTree("""
                {"securityId":"11","exchangeSegment":"NSE_EQ","instrument":"EQUITY","metrics":["CO","RATIOS","SHP"]}
                """);
        var tokenRef=new AtomicReference<String>();
        var requests=new AtomicInteger();
        var bad=new AtomicInteger();
        var broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
        broker.afterPropertiesSet();
        var server=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/",exchange -> {
            try (exchange) {
                int offset=requests.getAndIncrement();
                var uri=exchange.getRequestURI();
                var input=JSON.readTree(exchange.getRequestBody());
                boolean company=offset<3;
                if (!"POST".equals(exchange.getRequestMethod()) || uri.getRawQuery()!=null
                        || !uri.getPath().equals(company?"/data/companyinfo":"/v2/charts/intraday")
                        || !tokenRef.get().equals(exchange.getRequestHeaders().getFirst("access-token"))
                        || company && !expectedRequest.equals(input)) bad.incrementAndGet();
                // Intentional synthetic provider echo only inside this loopback rejection.
                var bytes=(offset<2 ? bodies.get(offset) :
                        JSON.createObjectNode().put("errorCode","DH-901").put("errorMessage",tokenRef.get()).toString())
                        .getBytes(UTF_8);
                exchange.getResponseHeaders().set("Content-Type","application/json");
                exchange.sendResponseHeaders(offset<2?200:401,bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        int meterCount;
        var meters=new SimpleMeterRegistry();
        String marker;
        try (var pg=EmbeddedPostgres.builder().start();
             var rig=new DhanRig(pg,Files.createTempDirectory("wire-e10-"),broker);
             var consumer=new KafkaConsumer<String,String>(Map.of(
                     "bootstrap.servers",broker.getBrokersAsString(),"isolation.level","read_committed",
                     "enable.auto.commit",false),new StringDeserializer(),new StringDeserializer())) {
            int port=server.getAddress().getPort();
            var credential=rig.auth.current().orElseThrow();
            marker=credential.token(); // DhanRig uses only a synthetic fixture token
            tokenRef.set(marker);
            require(!marker.isBlank(),"empty synthetic marker");
            try {
                safe("https://example.invalid/?value="+marker,marker);
                throw new AssertionError("missing redaction control");
            } catch (AssertionError expected) { require("redaction".equals(expected.getMessage()),"redaction control"); }
            safe(credential.toString()+JSON.writeValueAsString(credential),marker);
            var stock=rig.roster.symbols.get("STOCK");
            var canonical=stock.canonical();
            var api=new DhanRest(rig.client,rig.auth,rig.store,"http://127.0.0.1:"+port);
            api.plan(rig.roster,Set.of(rig.roster.spot().key(),stock.key()));
            var company=api.requests(rig.roster,Instant.now()).stream()
                    .filter(j->j.product()==DhanSettings.Product.COMPANY).findFirst().orElseThrow();
            var byKey=new HashMap<String,Integer>();
            var receipts=new ArrayList<Instant>();
            long cursor=0;
            require(rig.store.history(canonical,"COMPANY",0,2).isEmpty(),"unavailable before request");
            for(int i=0;i<2;i++) {
                var before=Instant.now();
                api.execute(rig.roster,company);
                var after=Instant.now();
                var result=rig.store.history(canonical,"COMPANY",cursor,2);
                require(result.size()==1,"one newly admitted company row");
                var doc=result.getFirst();
                require(doc.at("/binding/key/securityId").asInt()==11 && "DHAN".equals(doc.path("provider").asText())
                        && doc.path("master").asText().equals(rig.roster.master.toString()),"identity");
                require(JSON.readTree(bodies.get(i)).path("data").equals(doc.at("/data/result"))
                        && expectedRequest.equals(doc.at("/data/request")),"company content");
                require(doc.path("observations").isEmpty() && !doc.path("analyticsEligible").asBoolean(true),"no promotion");
                cursor=doc.path("admission").longValue();
                require(byKey.put(doc.path("delivery").asText(),i)==null,"duplicate");
                var receipt=Instant.parse(doc.path("receipt").asText());
                require(!receipt.isBefore(before) && !receipt.isAfter(after)
                        && receipt.isAfter(Instant.parse("2025-12-31T23:59:59Z")),"availability");
                receipts.add(receipt);
                var raw=rig.db.queryForObject("""
                        select original from dhan_acquisition where product='RESPONSE' and source_id=cast(? as uuid)
                        """,byte[].class,doc.path("sourceId").asText());
                require(Arrays.equals(raw,bodies.get(i).getBytes(UTF_8)),"original response");
            }
            var history=rig.store.history(canonical,"COMPANY",0,3);
            require(history.size()==2 && receipts.get(1).isAfter(receipts.get(0)),"revision chronology");
            require(history.stream().filter(d->!Instant.parse(d.path("receipt").asText()).isAfter(receipts.getFirst()))
                    .map(d->d.at("/data/result/SHP/holders").asInt()).toList().equals(List.of(41)),"first vintage");
            try {
                api.execute(rig.roster,company);
                throw new AssertionError("accepted rejected request");
            } catch (IllegalStateException failure) { safe(throwable(failure),marker); }
            require(!rig.auth.hasUsableCredentials() && rig.auth.rejectionReasonCode()==901,"rejection");
            safe(JSON.writeValueAsString(rig.gateway.health())+rig.auth.state(),marker);
            require(!rig.gateway.canConnect(),"live after rejection");
            try {
                HistoryMonitor.fetch(port,marker,meters);
                throw new AssertionError("accepted rejected history request");
            } catch (HistoricalClientException failure) { safe(throwable(failure),marker); }
            require(requests.get()==4 && bad.get()==0,"unexpected requests");
            require(meters.get("historical.provider.requests").tag("outcome","failure").counter().count()==1,"failure metric");
            meterCount=meters.getMeters().size();
            for(var meter:meters.getMeters()) {
                var id=meter.getId();
                safe(id.toString()+id.getTags()+id.getDescription()+id.getBaseUnit()+meter.measure(),marker);
            }
            require(rig.db.queryForObject("select count(*) from dhan_acquisition where topic is not null",
                    Integer.class)==2,"denial outbox extra");
            for (String value:rig.db.queryForList("select evidence::text from dhan_acquisition",String.class)) safe(value,marker);
            for(byte[] raw:rig.db.queryForList("select original from dhan_acquisition where original is not null",byte[].class))
                safe(new String(raw,UTF_8),marker);
            rig.store.publish();
            var part=new TopicPartition(TOPIC,0);
            consumer.assign(List.of(part));
            consumer.seek(part,0);
            var end=consumer.endOffsets(List.of(part)).get(part);
            long deadline=System.nanoTime()+Duration.ofSeconds(20).toNanos();
            int read=0;
            while (consumer.position(part)<end && System.nanoTime()<deadline) {
                for(var event:consumer.poll(Duration.ofMillis(300))) {
                    safe(event.key()+event.value(),marker);
                    for(var header:event.headers()) {
                        safe(header.key(),marker);
                        if(header.value()!=null) safe(new String(header.value(),UTF_8),marker);
                    }
                    require(event.key().equals(canonical.toString()),"consumer identity");
                    var doc=JSON.readTree(event.value());
                    Integer i=byKey.remove(doc.path("delivery").asText());
                    require(i!=null && JSON.readTree(bodies.get(i)).path("data").equals(doc.at("/data/result"))
                            && Instant.parse(doc.path("receipt").asText()).equals(receipts.get(i)),"consumer value");
                    read++;
                }
            }
            require(read==2 && byKey.isEmpty() && consumer.position(part)==end,"commit reconciliation");
            require(rig.db.queryForObject("select count(*) from dhan_acquisition where acknowledged_at is not null",
                    Integer.class)==2,"confirmed acknowledgements");
        } finally {
            meters.close();
            server.stop(0);
            broker.destroy();
        }
        var logs=captured.toString(UTF_8);
        safe(logs,marker);
        long requestLines=logs.lines().filter(l->l.contains("REQUEST:") && l.contains("/data/companyinfo")).count();
        require(requestLines==3,"JDK request logging");
        return "REST-24 company=2 retained=2 SHP=41,42 firstVintage=41 consumer=2 duplicate=0 rawSqlChecked=true "
                +"AUTH-15 rejection=2 requestLogs="+requestLines+" meters="+meterCount+" canaryControl=true rawHeadersChecked=true leaks=0";
    }

    public static void main(String[] args) throws Exception {
        var out=System.out;
        var err=System.err;
        var captured=new ByteArrayOutputStream();
        var sink=new PrintStream(captured,true,UTF_8);
        String status;
        System.setOut(sink);
        System.setErr(sink);
        try { status=run(captured); }
        catch (Throwable problem) {
            out.println("FAILED "+problem.getClass().getSimpleName());
            for(var frame:problem.getStackTrace()) if (frame.getClassName().contains("SupplementProbe"))
                out.println("stage line "+frame.getLineNumber());
            System.exit(1);
            return;
        } finally {System.setOut(out);System.setErr(err);}
        out.println(status);
    }
}
