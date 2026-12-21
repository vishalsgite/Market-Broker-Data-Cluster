package com.marketdata.observation;

import com.marketdata.observation.MarketObservation.*;
import com.marketdata.observation.TemporalMarketState.*;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.parser.KiteObservationTest;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import java.nio.file.*;
import java.time.*;
import java.util.*;

import static com.marketdata.observation.MarketObservation.Field.*;
import static com.marketdata.observation.MarketObservation.Kind.*;
import static com.marketdata.observation.ObservationStateTest.*;
import static org.junit.jupiter.api.Assertions.*;

class ReviewStateTest {
    @Test
    void reliableWatermark() {
        int regressions=0;
        for (int j=0;j<100;j++) {
            var s=assigned();
            s.apply(msg(10,LAST_PRICE,Map.of(PRICE,v(125+j))));
            s.apply(msg(S,11,-1,LAST_PRICE,Map.of(PRICE,v(126+j)),null));
            var result=s.apply(msg(S,12,5,LAST_PRICE,Map.of(PRICE,v(99+j)),null));
            if (result.result()!=Result.LATE || !s.latest(S).get(PRICE).value().equals(v(126+j))) regressions++;
            if(j==0) System.out.println("PROBE R1-01 "+result.result()+" price="+result.state().get(PRICE).value()
                    +" eligibility="+result.state().get(PRICE).eligibility(START.plusSeconds(13),Duration.ofSeconds(10)));
        }
        System.out.println("PROBE R1-01 regressions="+regressions);
        assertEquals(0,regressions);
    }

    @Test
    void candleRequiresPolicy() {
        var s=assigned();
        var no=s.apply(msg(S,10,-1,LAST_PRICE,Map.of(PRICE,v(125)),null));
        var old=s.apply(msg(S,50,1,LAST_PRICE,Map.of(PRICE,v(126)),null));
        for(var result:List.of(no,old)){
            var cell=result.state().get(PRICE);
            System.out.println("PROBE R1-02 "+cell.eligibility(result.message().clocks().knownAt(),
                    Duration.ofSeconds(1))+" contributes="+result.contributesPrice());
        }
        assertAll(()->assertFalse(no.contributesPrice()),()->assertFalse(old.contributesPrice()));
    }

    @Test
    void mixedAuthority() {
        var s=assigned();
        s.apply(msg(1,FULL,Map.of(PRICE,v(100),VOLUME,v(100),OI,v(5))));
        s.apply(msg(5,OI_ONLY,Map.of(OI,v(9))));
        var update=s.apply(msg(S,6,4,FULL,Map.of(PRICE,v(110),VOLUME,v(120),OI,v(7)),null));
        var fields=update.state();
        System.out.println("PROBE R1-06 "+update.result()+" "+List.of(fields.get(PRICE).value(),
                fields.get(VOLUME).value(),fields.get(OI).value()));
        assertEquals(v(110),fields.get(PRICE).value());
        assertEquals(v(120),fields.get(VOLUME).value());
        assertEquals(v(9),fields.get(OI).value());
    }

    @Configuration(proxyBeanMethods=false)
    @EnableTransactionManagement
    static class Transactions {}

    static AnnotationConfigApplicationContext context(JdbcTemplate jdbc){
        var ctx=new AnnotationConfigApplicationContext();
        ctx.register(Transactions.class, ObservationJournal.class);
        ctx.registerBean(JdbcTemplate.class,()->jdbc);
        ctx.registerBean(com.fasterxml.jackson.databind.ObjectMapper.class,()->new JacksonConfig().objectMapper());
        ctx.registerBean(DataSourceTransactionManager.class,()->new DataSourceTransactionManager(jdbc.getDataSource()));
        ctx.refresh();
        assertTrue(org.springframework.aop.support.AopUtils.isAopProxy(ctx.getBean(ObservationJournal.class)));
        return ctx;
    }

    static MarketObservation timed(int frame,int known,int nanos,int oi) {
        var src=msg(frame,OI_ONLY,Map.of(OI,v(oi)));
        var moment=START.plusSeconds(frame);
        return new MarketObservation(S,src.delivery(),OI_ONLY,src.shape(),
                new Clocks(moment,START.plusSeconds(known).plusNanos(nanos),moment,null,null),src.fields(),null);
    }

    static void migrate(JdbcTemplate sql,int version) throws Exception {
        try(var paths=Files.list(Path.of("src/main/resources/db/migration"))){
            sql.execute(Files.readString(paths.filter(p->p.getFileName().toString().startsWith("V"+version+"__")).findFirst().orElseThrow()));
        }
    }

    @Test
    void reversalAndRestart() throws Exception {
        try(var db=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(db.getPostgresDatabase());
            migrate(sql,51);
            var live=assigned();
            boolean rejected=false;
            try(var ctx=context(sql)){
                var journal=ctx.getBean(ObservationJournal.class);
                live.accept(journal,timed(1,10,0,500));
                try{live.accept(journal,timed(2,9,0,700));}catch(IllegalStateException expected){rejected=true;}
            }
            try(var ctx=context(sql)){
                var journal=ctx.getBean(ObservationJournal.class);
                var restart=new TemporalMarketState(1);
                restart.restore(journal,S,START.plusSeconds(11));
                System.out.println("PROBE R1-04 live="+live.latest(S).get(OI).value()+" restart="+restart.latest(S).get(OI).value()
                        +" earlierCut="+journal.asOf(S,START.plusSeconds(9)).size()+" rejected="+rejected);
                assertEquals(live.latest(S),restart.latest(S));
                assertTrue(rejected);
                assertTrue(journal.asOf(S,START.plusSeconds(9)).isEmpty());
            }
        }
    }

    static void legacy(JdbcTemplate sql) {
        sql.execute("""
            CREATE TABLE market_ticks (
                tick_id uuid, time timestamptz, system_ingress_time timestamptz, instrument_token bigint,
                last_price numeric, last_traded_quantity int, volume_traded bigint, average_traded_price numeric,
                open_interest bigint, open_interest_day_high bigint, open_interest_day_low bigint,
                total_buy_quantity int, total_sell_quantity int, exchange_timestamp timestamptz, market_depth jsonb,
                canonical_instrument_id uuid, last_traded_timestamp timestamptz, observation_provenance jsonb,
                PRIMARY KEY(time,instrument_token,tick_id))
            """);
    }

    static JdbcTimescaleTickRepository repository(JdbcTemplate sql) {
        return new JdbcTimescaleTickRepository(sql,new NamedParameterJdbcTemplate(sql),new JacksonConfig().objectMapper());
    }

    @Test
    void missingRegistryFailsClosed() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()){
            var sql=new JdbcTemplate(pg.getPostgresDatabase());
            legacy(sql);
            var repo=repository(sql);
            var row=new DefaultPersistenceEntityMapper().toTickEntity(KiteObservationTest.tick(KiteObservationTest.frame(32)));
            boolean blocked=false;
            try {repo.batchInsertTicks(List.of(row));} catch(IllegalStateException expected){blocked=true;}
            var physical=sql.queryForObject("SELECT count(*) FROM market_ticks",Integer.class);
            migrate(sql,50);
            var visible=sql.queryForObject("SELECT count(*) FROM market_tick_observations",Integer.class);
            var end=Instant.ofEpochSecond(1800000000);
            int hot=repo.replay(257,Instant.EPOCH,end,x->{});
            int cold=repository(sql).replay(257,Instant.EPOCH,end,x->{});
            System.out.println("PROBE R1-07 blocked="+blocked+" physical="+physical+" visible="+visible+" hot="+hot+" restart="+cold);
            assertTrue(blocked);
            assertEquals(0,physical);
            assertEquals(1,repo.batchInsertTicks(List.of(row)));
            assertEquals(1,repository(sql).replay(257,Instant.EPOCH,end,x->assertEquals(row.provenance(),x.provenance())));
        }
    }
}
