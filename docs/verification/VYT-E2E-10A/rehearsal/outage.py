"""Same predeclared 780 inputs, with real SQL contention and Kafka restart."""
from pathlib import Path
import socket
import subprocess, sys
out = Path(sys.argv[1]).resolve()
subprocess.run([sys.executable, Path(__file__).with_name("slots.py"), out], check=True)
file = out / "MarketDayIT.java"
day = file.read_text("utf-8")

def change(before, after):
    global day
    if day.count(before) != 1:
        raise ValueError(before)
    day = day.replace(before, after)

# Port zero on a broker restart selects a different endpoint and strands the clients.
# Select once for this process. The embedded broker binds the same loopback port twice.
with socket.socket() as scope:
    scope.bind(("127.0.0.1", 0))
    port = scope.getsockname()[1]
change("@EmbeddedKafka(partitions=1,", f"@EmbeddedKafka(ports={port}, partitions=1,")

change("import com.marketdata.dhan.DhanStore;", """import com.marketdata.dhan.DhanStore;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;""")

change("""            dhanPeer.binary(second.array());
            i++;""","""            if (i==149) {
                try (var hold=db.getDataSource().getConnection()) {
                    hold.setAutoCommit(false);
                    try (var stmt=hold.createStatement()) {
                        stmt.execute("LOCK TABLE dhan_acquisition IN SHARE MODE");
                        dhanPeer.binary(second.array());
                        await().atMost(TIMEOUT).until(()->db.queryForObject(
                                "select exists(select from pg_locks where relation='dhan_acquisition'::regclass and not granted)",
                                Boolean.class));
                        System.out.println("DAY10 slot 150 waiting SQL writer confirmed");
                    } finally { hold.rollback(); }
                }
            } else {
                dhanPeer.binary(second.array());
            }
            i++;""")
change("""                await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==sent);
                counts(db,18+sent,12);""","""                int previous=sent>225 ? 225 : 0;
                await().atMost(TIMEOUT).until(()->db.queryForObject(pending,Integer.class)==sent-previous);
                counts(db,18+sent,12+previous);
                if (sent==225) {
                    var redis=app.getBean(LettuceConnectionFactory.class);
                    var isolated=(org.springframework.kafka.test.EmbeddedKafkaZKBroker)broker;
                    assertEquals(1,isolated.getKafkaServers().size());
                    var leader=isolated.getKafkaServers().getFirst();
                    assertEquals(225,db.queryForObject(
                            "SELECT count(*) FROM dhan_acquisition WHERE topic='fixture.wide' AND acknowledged_at IS NULL",
                            Integer.class));
                    leader.shutdown();
                    leader.awaitShutdown();
                    var writer=new java.util.concurrent.atomic.AtomicReference<Thread>();
                    var dispatch=CompletableFuture.runAsync(()->{
                        writer.set(Thread.currentThread());
                        store.publish();
                    });
                    try {
                        await().atMost(Duration.ofSeconds(15)).until(()->{
                            if (dispatch.isDone()) {
                                dispatch.join();
                                fail("Outbox dispatch ended while the broker was stopped");
                            }
                            var active=writer.get();
                            return active!=null && java.util.Arrays.stream(active.getStackTrace())
                                    .anyMatch(e->e.getClassName().equals(DhanStore.class.getName())
                                            && e.getMethodName().equals("publish"));
                        });
                        redis.stop();
                        assertFalse(redis.isRunning());
                        assertTrue(cache.getLatestQuote(1026).isEmpty());
                        assertFalse(dispatch.isDone());
                        assertEquals(225,db.queryForObject(pending,Integer.class));
                        System.out.println("DAY10 broker stopped during dispatch and Redis client offline. Pending=225");
                    } finally {
                        redis.start();
                        isolated.restart(0);
                    }
                    dispatch.get(60,TimeUnit.SECONDS);
                    counts(db,243,237);
                    assertEquals(0,db.queryForObject(pending,Integer.class));
                    assertTrue(redis.isRunning());
                }""")
change('    static class Fixture {', """    static class Fixture {
        @Bean Object scheduledDiagnostics() {
            var logger=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(
                    "org.springframework.scheduling.support.TaskUtils$LoggingErrorHandler");
            var listener=new ch.qos.logback.core.AppenderBase<ch.qos.logback.classic.spi.ILoggingEvent>() {
                @Override protected void append(ch.qos.logback.classic.spi.ILoggingEvent event) {
                    var cause=event.getThrowableProxy();
                    for (int i=0;cause!=null && i<5;i++,cause=cause.getCause()) {
                        System.out.println("DAY10 task exception type="+cause.getClassName());
                        java.util.Arrays.stream(cause.getStackTraceElementProxyArray())
                                .map(p->p.getStackTraceElement())
                                .filter(e->e.getClassName().startsWith("com.marketdata.")).limit(4)
                                .forEach(e->System.out.println("DAY10 task location "+e));
                    }
                }
            };
            listener.start();
            logger.addAppender(listener);
            return listener;
        }""")
# Wait for a fully covered minute after the first master install. The separate
# partialMasterMinute test deliberately exercises the ineligible opening minute.
change("        kiteSessions.kiteLogin();", """        int firstEligible = now()/60*60+60;
        await().atMost(Duration.ofSeconds(70)).until(()->now()>=firstEligible);
        kiteSessions.kiteLogin();""")
change("        int s=now();", """        var expectedMinutes=new TreeMap<String,Integer>();
        java.util.function.IntFunction<byte[]> basket = seconds -> {
            for(int token:TOKENS) expectedMinutes.merge(token+"/"+seconds/60,1,Integer::sum);
            return kite(seconds);
        };
        int s=now();""")
change("        peers.kite.getFirst().binary(kite(s));","        peers.kite.getFirst().binary(basket.apply(s));")
if day.count("peers.kite.getLast().binary(kite(now()));") != 2:
    raise ValueError("expected two return baskets")
day = day.replace("peers.kite.getLast().binary(kite(now()));", "peers.kite.getLast().binary(basket.apply(now()));")
change("            kitePeer.binary(packet.array());", """            expectedMinutes.merge("1026/"+tickTime/60,1,Integer::sum);
            kitePeer.binary(packet.array());""")
change('        System.out.println("DAY10 PASS unique=780 pending=0 restarts=2 rotations=2");',"""        assertEquals(393,expectedMinutes.values().stream().mapToInt(Integer::intValue).sum());
        await().atMost(Duration.ofSeconds(100)).pollInterval(Duration.ofSeconds(1)).untilAsserted(()->{
            var outstanding=db.queryForList("select instrument_token,bucket,last_error from live_candle_rebuild");
            assertTrue(outstanding.isEmpty(),outstanding::toString);
        });
        var committedMinutes=new TreeMap<String,Integer>();
        var volumeSum=new java.util.concurrent.atomic.AtomicLong();
        db.query("SELECT * FROM market_candles_1m WHERE timeframe='1m'",(org.springframework.jdbc.core.RowCallbackHandler)row->{
            int token=row.getInt("instrument_token");
            long minute=row.getTimestamp("bucket").toInstant().getEpochSecond()/60;
            assertNull(committedMinutes.put(token+"/"+minute,row.getInt("tick_count")));
            assertFalse(row.getBoolean("is_synthetic"));
            assertEquals("LIVE",row.getString("data_source"));
            double px=token==257 ? 25000 : token==513 ? 15 : 100.25;
            for(String col:List.of("open_price","high_price","low_price","close_price"))
                assertEquals(px,row.getDouble(col));
            if(token==1026) {
                assertEquals(5000000L,row.getLong("open_interest"));
                volumeSum.addAndGet(row.getLong("volume"));
            }
        });
        assertEquals(expectedMinutes,committedMinutes);
        assertEquals(16875L,volumeSum.get());
        assertEquals(expectedMinutes.size(),db.queryForObject(
                "SELECT count(*) FROM historical_archive_outbox WHERE provider='KITE' AND revision=0",Integer.class));
        assertEquals(0,db.queryForObject(
                "SELECT count(*) FROM historical_archive_outbox WHERE provider='DHAN'",Integer.class));
        System.out.println("DAY10 committed minutes "+committedMinutes+" future increment "+volumeSum);
        System.out.println("DAY10 PASS unique=780 pending=0 restarts=2 rotations=2");""")
file.write_text(day, encoding="utf-8")
