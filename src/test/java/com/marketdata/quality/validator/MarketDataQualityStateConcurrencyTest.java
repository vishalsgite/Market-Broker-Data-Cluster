package com.marketdata.quality.validator;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.quality.anomaly.AnomalyDetector;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.quality.metrics.QualityMetricsRecorder;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.quality.model.QualityViolationRecord;
import com.marketdata.quality.model.QualityViolationType;
import com.marketdata.quality.model.TickSanityState;
import com.marketdata.quality.quarantine.QuarantineHandler;
import com.marketdata.quality.rule.MonotonicVolumeRule;
import com.marketdata.quality.rule.QualityRule;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.ArrayList;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class MarketDataQualityStateConcurrencyTest {
    private static final Instant BASE = Instant.parse("2026-11-12T04:00:00Z");

    @Test
    void serializesSameTokenStateEvaluationAcrossWorkers() throws Exception {
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondEntered = new CountDownLatch(1);
        QualityRule blockingRule = new QualityRule() {
            public String getName() { return "TEST_BLOCK"; }
            public int getOrder() { return 0; }
            public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previous) {
                if (tick.totalVolume() == 100L) {
                    firstEntered.countDown();
                    try {
                        if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting to release first tick");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                } else {
                    secondEntered.countDown();
                }
                return Optional.empty();
            }
        };
        MarketDataQualityValidatorImpl validator = validator(List.of(blockingRule, new MonotonicVolumeRule()));
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<QualityCheckResult> first = workers.submit(() -> validate(validator, tick(100, 0), "test"));
            assertTrue(firstEntered.await(5, TimeUnit.SECONDS));
            CountDownLatch secondStarted = new CountDownLatch(1);
            Future<QualityCheckResult> second = workers.submit(() -> {
                secondStarted.countDown();
                return validate(validator, tick(200, 1), "test");
            });
            assertTrue(secondStarted.await(5, TimeUnit.SECONDS));
            boolean secondEnteredBeforeRelease = secondEntered.await(500, TimeUnit.MILLISECONDS);
            releaseFirst.countDown();
            assertTrue(first.get(5, TimeUnit.SECONDS).isValid());
            assertTrue(second.get(5, TimeUnit.SECONDS).isValid());
            assertFalse(secondEnteredBeforeRelease, "same-token rules ran concurrently");
            assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                    validate(validator, tick(150, 2), "test").violations().get(0).violationType());
        } finally {
            releaseFirst.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void duplicateTickIsPublishedToQuarantineDlq() {
        AnomalyDetector anomaly = mock(AnomalyDetector.class);
        when(anomaly.detectSpike(any(), any())).thenReturn(Optional.empty());
        QuarantineHandler quarantineHandler = mock(QuarantineHandler.class);
        MarketDataQualityValidatorImpl validator = new MarketDataQualityValidatorImpl(
                List.of(new MonotonicVolumeRule()), anomaly, new MemoryBoundedTickDeduplicator(),
                quarantineHandler, mock(QualityMetricsRecorder.class));

        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        verifyNoInteractions(quarantineHandler);

        QualityCheckResult duplicateResult = validate(validator, tick(100, 0), "test");
        assertFalse(duplicateResult.isValid());
        assertEquals(QualityViolationType.DUPLICATE_TICK_PAYLOAD,
                duplicateResult.violations().get(0).violationType());
        verify(quarantineHandler).handleQuarantine(any(), eq(duplicateResult.violations()), eq("test"));
    }

    @Test
    void rejectedTickDoesNotBecomeAnAcceptedDuplicate() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validate(validator, tick(90, 1), "test").violations().get(0).violationType());
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validate(validator, tick(90, 1), "test").violations().get(0).violationType());
        assertTrue(validate(validator, tick(101, 2), "test").isValid());
    }

    @Test
    void olderConcurrentTickCannotOverwriteNewerAcceptedState() throws Exception {
        CountDownLatch newerEntered = new CountDownLatch(1);
        CountDownLatch releaseNewer = new CountDownLatch(1);
        QualityRule blockingRule = new QualityRule() {
            public String getName() { return "TEST_BLOCK_NEWER"; }
            public int getOrder() { return 0; }
            public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previous) {
                if (tick.totalVolume() == 200L) {
                    newerEntered.countDown();
                    try {
                        if (!releaseNewer.await(5, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("Timed out waiting to release newer tick");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }
                return Optional.empty();
            }
        };
        MarketDataQualityValidatorImpl validator = validator(List.of(blockingRule, new MonotonicVolumeRule()));
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            Future<QualityCheckResult> newer = workers.submit(() -> validate(validator, tick(200, 2), "test"));
            assertTrue(newerEntered.await(5, TimeUnit.SECONDS));
            CountDownLatch olderStarted = new CountDownLatch(1);
            Future<QualityCheckResult> older = workers.submit(() -> {
                olderStarted.countDown();
                return validate(validator, tick(100, 1), "test");
            });
            assertTrue(olderStarted.await(5, TimeUnit.SECONDS));
            releaseNewer.countDown();
            assertTrue(newer.get(5, TimeUnit.SECONDS).isValid());
            assertEquals(QualityViolationType.OUT_OF_ORDER_TICK,
                    older.get(5, TimeUnit.SECONDS).violations().get(0).violationType());
            assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                    validate(validator, tick(150, 3), "test").violations().get(0).violationType());
        } finally {
            releaseNewer.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void concurrentIdenticalTicksHaveOneAcceptedAndOneDuplicate() throws Exception {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        ExecutorService workers = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            Future<QualityCheckResult> first = workers.submit(() -> {
                start.await();
                return validate(validator, tick(100, 0), "test");
            });
            Future<QualityCheckResult> second = workers.submit(() -> {
                start.await();
                return validate(validator, tick(100, 0), "test");
            });
            start.countDown();
            List<QualityCheckResult> results = List.of(first.get(5, TimeUnit.SECONDS),
                    second.get(5, TimeUnit.SECONDS));
            assertEquals(1, results.stream().filter(QualityCheckResult::isValid).count());
            assertEquals(1, results.stream().filter(r -> !r.isValid()
                    && r.violations().get(0).violationType() == QualityViolationType.DUPLICATE_TICK_PAYLOAD).count());
        } finally {
            start.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void acceptsIncreasingAndEqualVolumesButDropsAnExactAcceptedDuplicate() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        assertEquals(QualityViolationType.DUPLICATE_TICK_PAYLOAD,
                validate(validator, tick(100, 0), "test").violations().get(0).violationType());
        assertTrue(validate(validator, tick(100, 1), "test").isValid());
        assertTrue(validate(validator, tick(101, 2), "test").isValid());
    }

    @Test
    void quarantinesOlderExchangeObservationAndRetainsAcceptedState() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 2), "test").isValid());
        NormalizedTick olderExchange = observation(501, 200, BASE.plusSeconds(3), BASE.plusSeconds(1),
                TimestampSource.EXCHANGE_WIRE);
        assertEquals(QualityViolationType.OUT_OF_ORDER_TICK,
                validate(validator, olderExchange, "test").violations().get(0).violationType());
        assertTrue(validate(validator, tick(101, 4), "test").isValid());
    }

    @Test
    void quarantinesOlderIngressObservationEvenWhenExchangeTimesMatch() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, observation(501, 100, BASE.plusSeconds(2), BASE,
                TimestampSource.EXCHANGE_WIRE), "test").isValid());
        assertEquals(QualityViolationType.OUT_OF_ORDER_TICK,
                validate(validator, observation(501, 200, BASE.plusSeconds(1), BASE,
                        TimestampSource.EXCHANGE_WIRE), "test").violations().get(0).violationType());
        assertTrue(validate(validator, observation(501, 101, BASE.plusSeconds(3), BASE,
                TimestampSource.EXCHANGE_WIRE), "test").isValid());
    }

    @Test
    void retainsReliableExchangeWatermarkAcrossMissingTimestamp() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 2), "test").isValid());
        assertTrue(validate(validator, observation(501, 101, BASE.plusSeconds(3), null,
                TimestampSource.MISSING), "test").isValid());
        assertEquals(QualityViolationType.OUT_OF_ORDER_TICK,
                validate(validator, observation(501, 102, BASE.plusSeconds(4), BASE.plusSeconds(1),
                        TimestampSource.EXCHANGE_WIRE), "test").violations().get(0).violationType());
    }

    @Test
    void continuesToQuarantineLowerVolumeAcrossDateBoundary() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        Instant nextDay = BASE.plusSeconds(86_400);
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validate(validator, observation(501, 1, nextDay, nextDay,
                        TimestampSource.EXCHANGE_WIRE), "test").violations().get(0).violationType());
    }

    @Test
    void lowerVolumeWithMissingExchangeTimeRemainsQuarantinedNextDay() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        Instant nextDay = BASE.plusSeconds(86_400);
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validate(validator, observation(501, 1, nextDay, null,
                        TimestampSource.MISSING), "test").violations().get(0).violationType());
    }

    @Test
    void clampedTimestampDoesNotReplaceReliableExchangeWatermark() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 2), "test").isValid());
        assertTrue(validate(validator, observation(501, 101, BASE.plusSeconds(3), BASE.plusSeconds(3),
                TimestampSource.CLAMPED_SKEW), "test").isValid());
        assertEquals(QualityViolationType.OUT_OF_ORDER_TICK,
                validate(validator, observation(501, 102, BASE.plusSeconds(4), BASE.plusSeconds(1),
                        TimestampSource.EXCHANGE_WIRE), "test").violations().get(0).violationType());
    }

    @Test
    void qualityStateCarriesVolumeAcrossSameInstrumentMasterRefresh() {
        InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        resolver.reloadCache(List.of(instrument("FIRST", UUID.randomUUID())), List.of());
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validator.validate(tick(100, 0), "test", resolver.resolveByToken(501).orElseThrow()).isValid());
        resolver.reloadCache(List.of(instrument("FIRST", UUID.randomUUID())), List.of());
        assertEquals("FIRST", resolver.resolveByToken(501).orElseThrow().tradingSymbol());
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validator.validate(tick(99, 1), "test", resolver.resolveByToken(501).orElseThrow())
                        .violations().get(0).violationType());
        assertTrue(validator.validate(tick(101, 2), "test",
                resolver.resolveByToken(501).orElseThrow()).isValid());
    }

    @Test
    void tokenReuseAndStaleInflightIdentityAreQuarantinedBeforeDeduplication() {
        InMemoryInstrumentResolver resolver = new InMemoryInstrumentResolver();
        Instrument first = instrument("FIRST", UUID.randomUUID());
        resolver.reloadCache(List.of(first), List.of());
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validator.validate(tick(100, 0), "test", first).isValid());
        resolver.reloadCache(List.of(instrument("REUSED", UUID.randomUUID())), List.of());
        Instrument reused = resolver.resolveByToken(501).orElseThrow();
        assertEquals(QualityViolationType.INSTRUMENT_IDENTITY_CHANGED,
                validator.validate(tick(100, 0), "test", reused).violations().get(0).violationType());
        assertEquals(QualityViolationType.INSTRUMENT_IDENTITY_CHANGED,
                validator.validate(tick(101, 1), "test", reused).violations().get(0).violationType());
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validator.validate(tick(99, 1), "test", first).violations().get(0).violationType());
    }

    @Test
    void missingAndMismatchedIdentityFailClosed() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertEquals(QualityViolationType.INSTRUMENT_IDENTITY_UNAVAILABLE,
                validator.validate(tick(100, 0), "test").violations().get(0).violationType());
        assertThrows(NullPointerException.class, () -> instrument("FIRST", null));
        // Simulate a malformed external identity even though the constructor now prevents it.
        Instrument absentVersion = spy(instrument("FIRST", UUID.randomUUID()));
        doReturn(null).when(absentVersion).versionId();
        assertEquals(QualityViolationType.INSTRUMENT_IDENTITY_UNAVAILABLE,
                validator.validate(tick(100, 0), "test", absentVersion).violations().get(0).violationType());
        assertEquals(QualityViolationType.INSTRUMENT_IDENTITY_UNAVAILABLE,
                validator.validate(observation(502, 100, BASE, BASE, TimestampSource.EXCHANGE_WIRE),
                        "test", instrument("FIRST", UUID.randomUUID())).violations().get(0).violationType());
    }

    @Test
    void manyMasterRefreshesDoNotResetVolumeOrConsumeNewAdmission() {
        AnomalyDetector anomaly = mock(AnomalyDetector.class);
        when(anomaly.detectSpike(any(), any())).thenReturn(Optional.empty());
        MarketDataQualityValidatorImpl validator = new MarketDataQualityValidatorImpl(
                List.of(new MonotonicVolumeRule()), anomaly, new MemoryBoundedTickDeduplicator(1),
                mock(QuarantineHandler.class), mock(QualityMetricsRecorder.class), 1);
        for (int i = 0; i < 250; i++) {
            assertTrue(validator.validate(tick(100 + i, i), "test",
                    instrument("FIRST", UUID.randomUUID())).isValid());
        }
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validator.validate(tick(100, 251), "test",
                        instrument("FIRST", UUID.randomUUID())).violations().get(0).violationType());
        assertEquals(QualityViolationType.QUALITY_STATE_CAPACITY_EXCEEDED,
                validate(validator, observation(502, 1, BASE, BASE, TimestampSource.EXCHANGE_WIRE),
                        "test").violations().get(0).violationType());
    }

    @Test
    void deduplicationCacheRejectsNewTokensAtItsOwnBound() {
        MemoryBoundedTickDeduplicator deduplicator = new MemoryBoundedTickDeduplicator(1);
        deduplicator.recordAccepted(tick(100, 0));
        NormalizedTick other = observation(502, 1, BASE, BASE, TimestampSource.EXCHANGE_WIRE);
        assertThrows(IllegalStateException.class, () -> deduplicator.recordAccepted(other));
        assertTrue(deduplicator.isDuplicate(tick(100, 0)));
        assertFalse(deduplicator.isDuplicate(other));
    }

    @Test
    void simultaneousNewTokensCannotExceedCapacity() throws Exception {
        AnomalyDetector anomaly = mock(AnomalyDetector.class);
        when(anomaly.detectSpike(any(), any())).thenReturn(Optional.empty());
        MarketDataQualityValidatorImpl validator = new MarketDataQualityValidatorImpl(
                List.of(new MonotonicVolumeRule()), anomaly, new MemoryBoundedTickDeduplicator(2),
                mock(QuarantineHandler.class), mock(QualityMetricsRecorder.class), 2);
        ExecutorService workers = Executors.newFixedThreadPool(10);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<QualityCheckResult>> results = new ArrayList<>();
        try {
            for (int i = 0; i < 10; i++) {
                long token = 2000 + i;
                results.add(workers.submit(() -> {
                    start.await();
                    return validate(validator, observation(token, 100, BASE, BASE,
                            TimestampSource.EXCHANGE_WIRE), "test");
                }));
            }
            start.countDown();
            int accepted = 0;
            int rejected = 0;
            for (Future<QualityCheckResult> future : results) {
                QualityCheckResult result = future.get(5, TimeUnit.SECONDS);
                if (result.isValid()) {
                    accepted++;
                } else {
                    assertEquals(QualityViolationType.QUALITY_STATE_CAPACITY_EXCEEDED,
                            result.violations().get(0).violationType());
                    rejected++;
                }
            }
            assertEquals(2, accepted);
            assertEquals(8, rejected);
        } finally {
            start.countDown();
            workers.shutdownNow();
        }
    }

    @Test
    void capacityRejectsChurnWithoutEvictingAcceptedBaselineAndRejectedEventsReleaseReservations() {
        AnomalyDetector anomaly = mock(AnomalyDetector.class);
        when(anomaly.detectSpike(any(), any())).thenReturn(Optional.empty());
        QualityRule rejectNegative = new QualityRule() {
            public String getName() { return "TEST_REJECT_NEGATIVE"; }
            public int getOrder() { return 0; }
            public Optional<QualityViolationRecord> evaluate(NormalizedTick tick, TickSanityState previous) {
                return tick.totalVolume() < 0
                        ? Optional.of(new QualityViolationRecord(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                        com.marketdata.quality.model.ValidationSeverity.CRITICAL, getName(),
                        "negative", "negative", "nonnegative")) : Optional.empty();
            }
        };
        MarketDataQualityValidatorImpl validator = new MarketDataQualityValidatorImpl(
                List.of(rejectNegative, new MonotonicVolumeRule()), anomaly, new MemoryBoundedTickDeduplicator(),
                mock(QuarantineHandler.class), mock(QualityMetricsRecorder.class), 2);
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        for (int i = 0; i < 100; i++) {
            long token = 1000 + i;
            NormalizedTick negative = observation(token, -1, BASE, BASE, TimestampSource.EXCHANGE_WIRE);
            assertFalse(validate(validator, negative, "test").isValid());
        }
        assertTrue(validate(validator, observation(502, 1, BASE, BASE, TimestampSource.EXCHANGE_WIRE),
                "test").isValid());
        for (int i = 0; i < 1000; i++) {
            long token = 2000 + i;
            assertEquals(QualityViolationType.QUALITY_STATE_CAPACITY_EXCEEDED,
                    validate(validator, observation(token, 1, BASE, BASE, TimestampSource.EXCHANGE_WIRE),
                            "test").violations().get(0).violationType());
        }
        assertEquals(QualityViolationType.NEGATIVE_VOLUME_DELTA,
                validate(validator, tick(99, 1), "test").violations().get(0).violationType());
    }

    @Test
    void keepsStateSeparateForDifferentTokens() {
        MarketDataQualityValidatorImpl validator = validator(List.of(new MonotonicVolumeRule()));
        assertTrue(validate(validator, tick(100, 0), "test").isValid());
        assertTrue(validate(validator, observation(502, 1, BASE.plusSeconds(1), BASE.plusSeconds(1),
                TimestampSource.EXCHANGE_WIRE), "test").isValid());
    }

    private static MarketDataQualityValidatorImpl validator(List<QualityRule> rules) {
        AnomalyDetector anomaly = mock(AnomalyDetector.class);
        when(anomaly.detectSpike(any(), any())).thenReturn(Optional.empty());
        return new MarketDataQualityValidatorImpl(rules, anomaly, new MemoryBoundedTickDeduplicator(),
                mock(QuarantineHandler.class), mock(QualityMetricsRecorder.class));
    }

    private static QualityCheckResult validate(MarketDataQualityValidatorImpl validator,
                                               NormalizedTick tick, String source) {
        Instrument instrument = new Instrument(tick.instrumentToken(), UUID.fromString(
                "00000000-0000-0000-0000-000000000001"), 55, "SYMBOL" + tick.instrumentToken(),
                "NIFTY", BigDecimal.ZERO, new BigDecimal("0.05"), 25,
                InstrumentType.CE, "NFO-OPT", "NFO", true);
        return validator.validate(tick, source, instrument);
    }

    private static NormalizedTick tick(long volume, int second) {
        Instant time = BASE.plusSeconds(second);
        return observation(501, volume, time, time, TimestampSource.EXCHANGE_WIRE);
    }

    private static Instrument instrument(String symbol, UUID version) {
        return new Instrument(501, version, 55, symbol, "NIFTY", BigDecimal.ZERO,
                new BigDecimal("0.05"), 25, InstrumentType.CE, "NFO-OPT", "NFO", true);
    }

    private static NormalizedTick observation(long token, long volume, Instant ingress, Instant exchange,
                                              TimestampSource source) {
        return NormalizedTick.withoutDepth(token, ingress, BigDecimal.TEN, null, volume, null,
                null, null, null, exchange, source);
    }
}
