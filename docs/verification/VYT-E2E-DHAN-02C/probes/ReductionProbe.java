package com.marketdata.rustsidecar.nativefeed;


import java.nio.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.math.BigDecimal;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.*;
import com.marketdata.observation.MarketObservation.*;
import com.marketdata.config.application.JacksonConfig;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import static com.marketdata.observation.MarketObservation.Field.*;
import static com.marketdata.rustsidecar.nativefeed.NativeWire.*;

/** Projection and failure probe. Uses IPC results as SQL inputs. See NativeContractTest for real offsets. */
public class ReductionProbe {
    static void require(boolean value) { if(!value)throw new AssertionError(); }
    static byte[] shape(int code,int length,int price,int volume,int oi){
        var b=ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
        b.put((byte)code).putShort((short)length).put((byte)2).putInt(1);
        if(code==5)return b.putInt(oi).array();
        b.putFloat(price);
        if(code==2)return b.putInt(1).array();
        b.putShort((short)7).putInt(1).putFloat(123).putInt(volume).putInt(203).putInt(202);
        if(code==8)b.putInt(oi).putInt(80000).putInt(0);
        b.putFloat(120).putFloat(0).putFloat(135).putFloat(115);
        if(code==8)for(int i=0;i<5;i++)b.putInt(30+i).putInt(51+i).putShort((short)2).putShort((short)4)
                .putFloat(118-i).putFloat(132+i);
        return b.array();
    }
    static int amount(Map<Field, TemporalMarketState.Cell> cells,Field f){
        return ((Scalar)cells.get(f).value()).number().intValueExact();
    }
    public static void main(String[] args)throws Exception{
        var cfg=new NativeSettings(Files.createTempDirectory("reduction-"),"native-test","isolated",new UUID(2,3),1,
                List.of(new NativeSettings.Binding("DHAN",1,2,new UUID(1,2),"X","S",0)),
                1024,4096,100,409600,0,1,2000,10,100,500,2000);
        var broker=new EmbeddedKafkaKraftBroker(1,1,cfg.topic());
        broker.afterPropertiesSet();
        try(var pg=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            sql.execute(Files.readString(Path.of("src/main/resources/db/migration/V53__native_market_evidence.sql")));
            ObjectMapper mapper=new JacksonConfig().objectMapper();
            var journal=new ObservationJournal(sql,mapper);
            var manager=CustodyRate.start(cfg,broker.getBrokersAsString());
            var state=new TemporalMarketState(1);
            var data=new byte[][]{shape(8,162,125,10000,50000),shape(5,12,0,0,50300),shape(2,16,126,0,0),
                    shape(4,50,126,10500,0),shape(5,12,0,0,0),shape(8,162,127,11000,700),shape(5,12,0,0,117)};
            int[][] oracle={{125,10000,50000},{125,10000,50300},{126,10000,50300},{126,10500,50300},
                    {126,10500,0},{127,11000,700},{127,11000,700}};
            try{
                for(int i=0;i<data.length;i++){
                    Instant origin=Instant.ofEpochSecond(1750000000,123456789);
                    Instant now=origin.plusNanos(10+i);
                    var input=Frame.of(cfg,"dhan","fixture",data[i],new Delivery.Capture(new UUID(4,5),
                            i==6?11:(i+1)*2),origin.plusNanos(i==6?4:i),i);
                    var response=manager.observe(input);
                    NativeSpool.check(input,response);
                    var p=response.results().getFirst().evidence();
                    var m=p.project(cfg,now).getFirst();
                    require(m.clocks().exchange()==null);
                    if(i==0)state.assign(m.scope());
                    var u=state.apply(m);
                    require(!u.contributesPrice(now,Duration.ofSeconds(2)));
                    var inbox=new NativeInbox(sql,journal,cfg,Clock.fixed(now,ZoneOffset.UTC));
                    var record=new ConsumerRecord<>(cfg.topic(),0,i,p.key(),new ObjectMapper().writeValueAsString(p));
                    if(i==0){
                        try{inbox.accept(record);throw new AssertionError();}
                        catch(org.springframework.dao.DataAccessException expected){
                            require(sql.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class)==0);
                        }
                        sql.execute(Files.readString(Path.of("src/main/resources/db/migration/V51__typed_market_observations.sql")));
                        require(m.fields().get(DAY_CLOSE).presence()==Presence.UNKNOWN);
                    }
                    require(inbox.accept(record)==NativeInbox.Result.JOURNALED);
                    require(inbox.accept(record)==NativeInbox.Result.DUPLICATE);
                    var prior=journal.asOf(m.scope(),now.minusNanos(1));
                    var after=journal.asOf(m.scope(),now);
                    if(i==0)require(prior.isEmpty());
                    else require(amount(prior,OI)==oracle[i-1][2]);
                    var restored=new TemporalMarketState(1);
                    restored.restore(journal,m.scope(),now);
                    require(after.equals(restored.latest(m.scope())));
                    for(var cells:List.of(after,u.state()))
                        require(Arrays.equals(oracle[i],new int[]{amount(cells,PRICE),amount(cells,VOLUME),amount(cells,OI)}));
                    System.out.printf("STEP %d %d %d %d %s %s %s%n",i+1,amount(after,PRICE),amount(after,VOLUME),
                            amount(after,OI),u.result(),after.get(OI).origin().delivery().frame(),u.contributesPrice());
                }
            }finally{manager.stop();}
        }finally{broker.destroy();}
    }
}
