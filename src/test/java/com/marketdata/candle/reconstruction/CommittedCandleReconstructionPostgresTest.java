package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository;
import com.marketdata.candle.correction.outbox.JdbcCandleCorrectionOutboxRepository;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.JdbcCandleRepository;
import com.marketdata.candle.validator.DefaultCandleIntegrityValidator;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

class CommittedCandleReconstructionPostgresTest {
    private static final Instant START = Instant.parse("2026-12-15T04:30:00Z");
    private static final Instant KNOWN_AT = START.plusSeconds(960);
    private static final UUID CANONICAL = UUID.randomUUID();
    private static EmbeddedPostgres postgres;
    private JdbcTemplate jdbc;
    private NamedParameterJdbcTemplate named;
    private DataSourceTransactionManager manager;
    private JdbcTimescaleTickRepository ticks;
    private JdbcCandleCorrectionOutboxRepository outbox;
    private CommittedCandleStore store;

    @BeforeAll
    static void startPostgres() throws Exception {
        postgres = EmbeddedPostgres.builder().start();
        var jdbc = new JdbcTemplate(postgres.getPostgresDatabase());
        jdbc.execute("""
                CREATE TABLE market_ticks (
                    tick_id UUID NOT NULL, time TIMESTAMPTZ NOT NULL, system_ingress_time TIMESTAMPTZ NOT NULL,
                    instrument_token BIGINT NOT NULL, last_price NUMERIC NOT NULL, last_traded_quantity INTEGER,
                    volume_traded BIGINT, average_traded_price NUMERIC, open_interest BIGINT, open_interest_day_high BIGINT,
                    open_interest_day_low BIGINT, total_buy_quantity INTEGER, total_sell_quantity INTEGER,
                    exchange_timestamp TIMESTAMPTZ, market_depth JSONB, canonical_instrument_id UUID,
                    last_traded_timestamp TIMESTAMPTZ, PRIMARY KEY (time, instrument_token, tick_id)
                );
                CREATE TABLE market_candles_1m (
                    bucket TIMESTAMPTZ NOT NULL, instrument_token BIGINT NOT NULL, timeframe TEXT NOT NULL,
                    open_price NUMERIC NOT NULL, high_price NUMERIC NOT NULL, low_price NUMERIC NOT NULL,
                    close_price NUMERIC NOT NULL, volume BIGINT NOT NULL, open_interest BIGINT, tick_count INTEGER NOT NULL,
                    is_closed BOOLEAN NOT NULL, is_synthetic BOOLEAN NOT NULL, data_source TEXT, source_provider TEXT,
                    source_updated_at TIMESTAMPTZ, canonical_instrument_id UUID, correction_sequence INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (bucket, instrument_token, timeframe)
                );
                CREATE TABLE candle_corrections (
                    id UUID PRIMARY KEY, instrument_token BIGINT NOT NULL, bucket_start TIMESTAMPTZ NOT NULL,
                    timeframe TEXT NOT NULL, old_close NUMERIC NOT NULL, new_close NUMERIC NOT NULL,
                    reason TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL
                );
                """);
        for (String migration : List.of("V25__candle_correction_outbox.sql", "V48__committed_candle_reconstruction.sql",
                "V49__tick_observation_provenance.sql")) {
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration", migration)));
        }
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        if (postgres != null) postgres.close();
    }

    @BeforeEach
    void resetDisposableFixture() {
        var source = postgres.getPostgresDatabase();
        jdbc = new JdbcTemplate(source);
        jdbc.execute("TRUNCATE market_ticks, market_candles_1m, candle_corrections, candle_correction_outbox, live_candle_rebuild");
        named = new NamedParameterJdbcTemplate(source);
        manager = new DataSourceTransactionManager(source);
        store = new CommittedCandleStore(named);
        var beans = new StaticListableBeanFactory();
        beans.addBean("committedCandleStore", store);
        var json = new ObjectMapper().findAndRegisterModules()
                .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        ticks = new JdbcTimescaleTickRepository(jdbc, named, json, beans.getBeanProvider(CommittedCandleStore.class));
        outbox = new JdbcCandleCorrectionOutboxRepository(named, json);
    }

    @Test
    void repairsLateCloseAndSuccessorVolumeAndPublishesAllDependentRevisionsOnce() {
        var worker = worker(outbox);
        seed(worker);

        TickEntity late = tick(1, 58, KNOWN_AT.minusSeconds(1), 150, 115, 75);
        persist(List.of(late));
        assertThat(volume("04:31", "1m")).isEqualTo(10);
        assertThat(worker.rebuildNext()).isTrue();
        assertThat(volume("04:31", "1m")).isEqualTo(15);
        assertThat(volume("04:32", "1m")).isEqualTo(5);
        assertThat(jdbc.queryForObject("""
                SELECT close_price FROM market_candles_1m
                WHERE bucket = '2026-12-15 04:31Z' AND timeframe = '1m'
                """, BigDecimal.class)).isEqualByComparingTo("150");
        assertThat(jdbc.queryForObject("""
                SELECT open_interest FROM market_candles_1m
                WHERE bucket = '2026-12-15 04:31Z' AND timeframe = '1m'
                """, Long.class)).isEqualTo(75L);
        for (String frame : List.of("5m", "15m")) {
            assertThat(jdbc.queryForObject("""
                    SELECT tick_count FROM market_candles_1m
                    WHERE bucket = '2026-12-15 04:30Z' AND timeframe = ?
                    """, Integer.class, frame)).isEqualTo(frame.equals("5m") ? 6 : 16);
        }
        assertThat(count("candle_corrections")).isEqualTo(4);
        assertThat(count("candle_correction_outbox")).isEqualTo(23);

        persist(List.of(late));
        assertThat(worker.rebuildNext()).isFalse();
        assertThat(count("candle_corrections")).isEqualTo(4);
        var id = jdbc.queryForObject("SELECT id FROM candle_corrections WHERE timeframe = '15m'", UUID.class);
        var first = outbox.claimById(id).orElseThrow();
        outbox.markFailed(id, "simulated Kafka failure", 10);
        var retry = outbox.claimById(id).orElseThrow();
        assertThat(retry.payload()).isEqualTo(first.payload());
        assertThat(retry.canonicalId()).isEqualTo(CANONICAL);
    }

    @Test
    void tickRollbackLeavesNoWorkAndCorrectionOutboxFailureRollsBackEveryAffectedFrame() {
        var transaction = new TransactionTemplate(manager);
        var late = tick(1, 58, KNOWN_AT.minusSeconds(1), 150, 115, 75);
        transaction.executeWithoutResult(status -> {
            ticks.batchInsertTicks(List.of(late));
            status.setRollbackOnly();
        });
        assertThat(count("market_ticks")).isZero();
        assertThat(count("live_candle_rebuild")).isZero();
        seed(worker(outbox));
        persist(List.of(late));

        var failingOutbox = mock(CandleCorrectionOutboxRepository.class);
        doAnswer(call -> {
            CandleCorrectionRecord revision = call.getArgument(0);
            if (revision.timeFrame() == TimeFrame.FIVE_MINUTE) throw new IllegalStateException("simulated durable intent failure");
            outbox.insertPending(revision, call.getArgument(1), call.getArgument(2));
            return null;
        }).when(failingOutbox).insertPending(any(), any(), anyString());
        assertThatThrownBy(() -> worker(failingOutbox).rebuildNext()).hasMessage("simulated durable intent failure");
        assertThat(count("candle_corrections")).isZero();
        assertThat(count("candle_correction_outbox")).isEqualTo(19);
        assertThat(volume("04:31", "1m")).isEqualTo(10);
        assertThat(volume("04:32", "1m")).isEqualTo(10);
        assertThat(count("live_candle_rebuild")).isOne();
        assertThat(worker(outbox).rebuildNext()).isTrue();
        assertThat(count("candle_corrections")).isEqualTo(4);
    }

    @Test
    void selectsTiedExchangeTimesByIngressAndConcurrentWorkersCommitOneRevisionSet() throws Exception {
        seed(worker(outbox));
        var earlier = tick(1, 58, KNOWN_AT.minusSeconds(2), 155, 113, 70);
        var later = tick(1, 58, KNOWN_AT.minusSeconds(1), 150, 115, 75);
        persist(List.of(later, earlier));
        try (var workers = Executors.newFixedThreadPool(2)) {
            var a = workers.submit(() -> worker(outbox).rebuildNext());
            var b = workers.submit(() -> worker(outbox).rebuildNext());
            assertThat(List.of(a.get(), b.get())).containsExactlyInAnyOrder(true, false);
        }
        assertThat(jdbc.queryForObject("""
                SELECT close_price FROM market_candles_1m
                WHERE bucket = '2026-12-15 04:31Z' AND timeframe = '1m'
                """, BigDecimal.class)).isEqualByComparingTo("150");
        assertThat(count("candle_corrections")).isEqualTo(4);
    }

    @Test
    void committedVolumeUsesDeliveryOrderAndFencedPreviousClose() throws Exception {
        var migration = Files.readString(Path.of("src/main/resources/db/migration/V50__market_tick_deliveries.sql"));
        new TransactionTemplate(manager).executeWithoutResult(status -> {
            jdbc.execute(migration);
            checkCommittedVolumes();
            status.setRollbackOnly(); // Leave the V49 fixture intact for the original regression cases.
        });
    }

    private void checkCommittedVolumes() {
        var first = com.marketdata.observation.R2ReviewTest.frameAt(59,100,120,140);
        var next = com.marketdata.observation.R2ReviewTest.frameAt(61,150).getFirst();
        var mapper = new com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper();
        var t = first.getFirst().exchangeTimestamp().minusSeconds(59);
        var key = new CommittedCandleStore.Key("KITE", CANONICAL, 257, t);
        persist(List.of(first.get(2),next,first.get(1),first.get(0)).stream()
                .map(tick -> mapper.toTickEntity(tick).withCanonicalInstrumentId(CANONICAL.toString())
                        .withCandleProvider("KITE")).toList());
        var a = store.observations(key,t,t.plusSeconds(60));
        var b = store.observations(key,t.plusSeconds(60),t.plusSeconds(120));
        assertThat(a).extracting(CommittedCandleStore.Observation::volume).containsExactly(100L,120L,140L);
        assertThat(CommittedCandleReconstruction.computeMinute(257,t,a,null,KNOWN_AT).volume()).isEqualTo(40);
        var baseline = store.priorVolume(key,t,t.plusSeconds(60),b.getFirst().authority());
        assertThat(baseline).isEqualTo(140L);
        assertThat(store.priorVolume(key,t,t.plusSeconds(60),"unrelated")).isNull();
        assertThat(CommittedCandleReconstruction.computeMinute(257,t.plusSeconds(60),b,baseline,KNOWN_AT)
                .volume()).isEqualTo(10);
        System.out.println("PROBE committed first=40 close=140 second=10 otherOwnerSeed=absent");
    }

    private void seed(CommittedCandleReconstruction worker) {
        var initial = IntStream.range(0, 15).mapToObj(m ->
                tick(m, 5, START.plusSeconds(m * 60L + 6), 100 + m, 100 + m * 10L, m)).toList();
        persist(initial);
        for (int i = 0; i < 15; i++) assertThat(worker.rebuildNext()).isTrue();
        assertThat(count("market_candles_1m")).isEqualTo(19);
        assertThat(count("live_candle_rebuild")).isZero();
    }

    private void persist(List<TickEntity> rows) {
        new TransactionTemplate(manager).executeWithoutResult(status -> ticks.batchInsertTicks(rows));
    }

    private CommittedCandleReconstruction worker(CandleCorrectionOutboxRepository publisher) {
        return new CommittedCandleReconstruction(store, new JdbcCandleRepository(named, null, null, null),
                publisher, mock(HistoricalArchiveEventPublisher.class), new DefaultCandleIntegrityValidator(),
                new TimeFrameBucketResolver(), mock(LiveGatewayOwnership.class), Clock.fixed(KNOWN_AT, ZoneOffset.UTC),
                manager, "5m,15m", 64);
    }

    private static TickEntity tick(int minute, int second, Instant ingress, int price, long cumulative, long oi) {
        Instant exchange = START.plusSeconds(minute * 60L + second);
        return new TickEntity(null, exchange, ingress, 501L, BigDecimal.valueOf(price), 1, cumulative,
                null, oi, null, null, null, null, exchange, exchange, null, CANONICAL.toString(), "KITE");
    }

    private long volume(String minute, String frame) {
        return jdbc.queryForObject("SELECT volume FROM market_candles_1m WHERE bucket = ?::timestamptz AND timeframe = ?",
                Long.class, "2026-12-15 " + minute + "Z", frame);
    }

    private long count(String relation) {
        return jdbc.queryForObject("SELECT count(*) FROM " + relation, Long.class);
    }

    @Test
    void highSurvivesDuplicateDelayedDeliveryAndReconstructionRestart() {
        for (boolean delayed:List.of(false,true)) {
            resetDisposableFixture();
            var rebuild=worker(outbox);
            var prices=List.of(100,102,105,103,104);
            var inputs=IntStream.range(0,5).mapToObj(i->tick(1,10+i,START.plusSeconds(71+i),
                    prices.get(i),102+i*2L,500+i)).toList();
            persist(List.of(tick(0,59,START.plusSeconds(60),99,100,499)));
            assertThat(rebuild.rebuildNext()).isTrue();
            var high=inputs.get(2);
            persist(delayed?List.of(inputs.get(0),inputs.get(1),inputs.get(3),inputs.get(4)):inputs);
            assertThat(rebuild.rebuildNext()).isTrue();
            String query="SELECT * FROM market_candles_1m WHERE timeframe='1m' AND bucket='2026-12-15 04:31Z'";
            if (delayed) {
                assertThat((BigDecimal)jdbc.queryForMap(query).get("high_price")).isEqualByComparingTo("104");
                persist(List.of(high));
                assertThat(worker(outbox).rebuildNext()).isTrue();
            }
            persist(List.of(high));
            assertThat(worker(outbox).rebuildNext()).isFalse();
            var row=jdbc.queryForMap(query);
            assertThat((BigDecimal)row.get("open_price")).isEqualByComparingTo("100");
            assertThat((BigDecimal)row.get("high_price")).isEqualByComparingTo("105");
            assertThat((BigDecimal)row.get("low_price")).isEqualByComparingTo("100");
            assertThat((BigDecimal)row.get("close_price")).isEqualByComparingTo("104");
            assertThat(row.get("tick_count")).isEqualTo(5);
            assertThat(row.get("volume")).isEqualTo(10L);
            assertThat(row.get("open_interest")).isEqualTo(504L);
            assertThat(row.get("canonical_instrument_id")).isEqualTo(CANONICAL);
            assertThat(count("market_ticks")).isEqualTo(6);
            assertThat(count("candle_corrections")).isEqualTo(delayed?1:0);
            assertThat(row.get("correction_sequence")).isEqualTo(delayed?1:0);
            assertThat(((java.sql.Timestamp)row.get("source_updated_at")).toInstant()).isEqualTo(KNOWN_AT);
            System.out.printf("D2 BAR delayed=%s duplicate=1 count=5 ohlc=100/105/100/104 vol=10 oi=504 revision=%s known=%s%n",
                    delayed,row.get("correction_sequence"),KNOWN_AT);
        }
    }

    @Test
    void cumulativeVolumeCannotSilentlyRebaseWithinOneAuthority() {
        var start = Instant.parse("2026-12-15T04:30:00Z");
        var points = new java.util.ArrayList<CommittedCandleStore.Observation>();
        long[] counter = {10000, 10100, 10100, 10350, 10500};
        Long[] oi = {1000L, 1200L, 0L, null, 1500L};
        long[] cumulative = {0, 100, 100, 350, 500};
        long[] latest = {1000, 1200, 0, 0, 1500};
        for (int i = 0; i < counter.length; i++) {
            points.add(new CommittedCandleStore.Observation(java.math.BigDecimal.TEN, counter[i], oi[i]));
            var bar = CommittedCandleReconstruction.computeMinute(257, start, points, null, start.plusSeconds(61));
            assertThat(bar.volume()).isEqualTo(cumulative[i]);
            assertThat(bar.openInterest()).isEqualTo(latest[i]);
        }
        points.add(new CommittedCandleStore.Observation(java.math.BigDecimal.TEN, 1L, 10L));
        points.add(new CommittedCandleStore.Observation(java.math.BigDecimal.TEN, 51L, 0L));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                CommittedCandleReconstruction.computeMinute(257, start, points, null, start.plusSeconds(61)));
    }
}
