package com.qfae.ingestion.shadow;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import static com.qfae.ingestion.shadow.CanonicalObservation.*;
import static java.nio.charset.StandardCharsets.UTF_8;

/** QFAE shadow decoder boundary only. All reference evidence below is invented for this fixture. */
public final class ShadowProbe {
    public static void check(ObjectMapper json,ConsumerRecord<String,String> r,int i,UUID canonical,Instant base) {
        UUID index=UUID.nameUUIDFromBytes("synthetic-underlying".getBytes(UTF_8));
        var spot=new Binding(index,index,"kite",777,"NSE","INDICES","NIFTY 50",
                Product.SPOT,null,null,null,null,null,"mock1");
        var future=new Binding(canonical,index,"kite",258,"NFO","NFO-FUT","NIFTY26JANFUT",Product.FUTURE,
                LocalDate.of(2026,1,27),null,null,new BigDecimal("0.05"),65,"mock1");
        var asOf=base.minusSeconds(86400);
        var references=new ReferenceSnapshot(new ReferenceSnapshot.Manifest("offline",List.of(
                new ReferenceSnapshot.Entry(spot,asOf,null,asOf,null),
                new ReferenceSnapshot.Entry(future,asOf,null,asOf,Instant.parse("2026-01-27T10:00:00Z"))),
                List.of(new ReferenceSnapshot.Session("NFO","NFO-FUT",base.minusSeconds(900),base.plusSeconds(21600),asOf))));
        var result=new MbdcObservationDecoder(json,references).decode(
                new MbdcObservationDecoder.Input(r.topic(),r.partition(),r.offset(),r.key(),r.timestamp()),
                r.value().getBytes(UTF_8),Instant.now());
        var o=result.observation();
        if(o==null) throw new AssertionError(result.disposition().reason());
        var reason=i==1?Reason.CLOCK_UNVERIFIED:i==3?Reason.BAR_NOT_ELIGIBLE:Reason.ACCEPTED;
        if(o.quality().reason()!=reason || o.quality().eligible()!=(reason==Reason.ACCEPTED)
                || !o.instrument().equals(future) || !o.source().instanceId().equals("fixture/kite/accepted-live-v1")
                || !Instant.ofEpochMilli(r.timestamp()).equals(o.clocks().kafkaAt()))
            throw new AssertionError("shadow identity or policy "+o.quality().reason());
        if(i<2) {
            var tick=(Quote)o.body();
            var time=o.clocks();
            if(tick.lastPrice().compareTo(new BigDecimal("100.25"))!=0 || tick.totalVolume()!=1000000
                    || tick.openInterest()!=0 || !time.lastTradeAt().equals(base.plusSeconds(19))
                    || !time.marketAt().equals(base.plusSeconds(i==0?20:19))
                    || time.source()!=(i==0?TimestampSource.EXCHANGE_WIRE:TimestampSource.LAST_TRADED_FALLBACK)
                    || !time.upstreamReceivedAt().equals(base.plusMillis(20200))) throw new AssertionError("shadow tick");
        }
        if(i==4) {
            var change=(Correction)o.body();
            if(change.correctionSequence()!=1 || change.originalCandle().volume()!=45
                    || change.correctedCandle().volume()!=49 || !change.appliedAt().equals(base.plusSeconds(75)))
                throw new AssertionError("shadow correction");
        }
        System.out.println("PROBE shadow "+i+" "+reason+" "+o.clocks().source());
    }
}
