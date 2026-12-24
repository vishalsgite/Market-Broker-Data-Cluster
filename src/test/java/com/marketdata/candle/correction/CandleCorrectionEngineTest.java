package com.marketdata.candle.correction;

import com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleKey;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.normalization.model.TimestampSource;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.SimpleTransactionStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CandleCorrectionEngineTest {

    @Test
    void partialTickWithoutOpenInterestPreservesPersistedCandleOpenInterest() {
        CandleRepository repository = mock(CandleRepository.class);
        CandleIntegrityValidator validator = mock(CandleIntegrityValidator.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE);
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("22000.00"), new BigDecimal("22001.00"), new BigDecimal("21999.00"),
                new BigDecimal("22000.50"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        when(repository.findForCorrection(501, bucketStart, TimeFrame.ONE_MINUTE))
                .thenReturn(Optional.of(old));
        when(repository.applyCorrection(any())).thenReturn(1);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501,
                bucketStart.plusSeconds(30),
                new BigDecimal("22000.75"),
                null,
                null,
                null,
                null,
                null,
                null,
                bucketStart.plusSeconds(30),
                TimestampSource.EXCHANGE_WIRE
        );

        Optional<CandleBar> corrected = engine.handleLateArrivingTick(tick, key);

        assertTrue(corrected.isPresent());
        assertEquals(15L, corrected.orElseThrow().openInterest());
        verify(repository).applyCorrection(corrected.orElseThrow());
        verify(outboxRepository).insertPending(any(com.marketdata.candle.model.CandleCorrectionRecord.class));
        verify(eventPublisher).publishEvent(any(com.marketdata.candle.model.CandleCorrectionRecord.class));
    }

    @Test
    void propagatesAppliedCorrectionSequenceFromRepositoryIntoPublishedRecord() {
        CandleRepository repository = mock(CandleRepository.class);
        CandleIntegrityValidator validator = mock(CandleIntegrityValidator.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE);
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("22000.00"), new BigDecimal("22001.00"), new BigDecimal("21999.00"),
                new BigDecimal("22000.50"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        when(repository.findForCorrection(501, bucketStart, TimeFrame.ONE_MINUTE))
                .thenReturn(Optional.of(old));
        // Simulates a candle that has already been corrected twice before: the repository's
        // atomic UPDATE ... RETURNING correction_sequence reports the real new ordinal, which
        // must flow unmodified into the audited/published CandleCorrectionRecord -- this is the
        // Phase 5.2 tie-break key the archive layer later relies on, never a value invented in
        // this engine.
        when(repository.applyCorrection(any())).thenReturn(3);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501, bucketStart.plusSeconds(30), new BigDecimal("22000.75"),
                null, null, null, null, null, null,
                bucketStart.plusSeconds(30), TimestampSource.EXCHANGE_WIRE
        );

        engine.handleLateArrivingTick(tick, key);

        org.mockito.ArgumentCaptor<com.marketdata.candle.model.CandleCorrectionRecord> captor =
                org.mockito.ArgumentCaptor.forClass(com.marketdata.candle.model.CandleCorrectionRecord.class);
        verify(repository).saveCorrection(captor.capture());
        assertEquals(3, captor.getValue().correctionSequence());
    }

    @Test
    void correctionAuditRollsBackWhenCandleUpsertFails() {
        CandleRepository repository = mock(CandleRepository.class);
        CandleIntegrityValidator validator = mock(CandleIntegrityValidator.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE);
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN, BigDecimal.TEN,
                100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        when(repository.findForCorrection(501, bucketStart, TimeFrame.ONE_MINUTE))
                .thenReturn(Optional.of(old));
        doThrow(new IllegalStateException("injected candle write failure")).when(repository).applyCorrection(any());
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any(TransactionDefinition.class)))
                .thenReturn(new SimpleTransactionStatus());
        ProxyFactory proxyFactory = new ProxyFactory(engine);
        proxyFactory.setProxyTargetClass(true);
        proxyFactory.addAdvice(new TransactionInterceptor(
                transactionManager, new AnnotationTransactionAttributeSource()
        ));
        CandleCorrectionEngine transactionalEngine = (CandleCorrectionEngine) proxyFactory.getProxy();
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501, bucketStart.plusSeconds(30), new BigDecimal("10.50"),
                null, null, null, null, null, null,
                bucketStart.plusSeconds(30), TimestampSource.EXCHANGE_WIRE
        );

        assertThrows(IllegalStateException.class, () -> transactionalEngine.handleLateArrivingTick(tick, key));

        // applyCorrection fails before the audit row is ever written, so saveCorrection must
        // never be observed -- unlike the old upsert-after-audit ordering, the correction
        // sequence is now updated atomically as part of applying the correction itself
        // (Phase 5.2), strictly before the audit/publish steps.
        verify(repository, never()).saveCorrection(any());
        verify(outboxRepository, never()).insertPending(any());
        verify(transactionManager).rollback(any(TransactionStatus.class));
        verify(transactionManager, never()).commit(any(TransactionStatus.class));
        verify(eventPublisher, never()).publishEvent(any());
    }

    @Test
    void explicitZeroOpenInterestReplacesPersistedValue() {
        CandleRepository repository = mock(CandleRepository.class);
        CandleIntegrityValidator validator = mock(CandleIntegrityValidator.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        CandleCorrectionOutboxRepository outboxRepository = mock(CandleCorrectionOutboxRepository.class);
        CandleCorrectionEngine engine = new CandleCorrectionEngine(repository, validator, eventPublisher, outboxRepository);
        Instant bucketStart = Instant.parse("2026-11-11T06:59:00Z");
        CandleKey key = new CandleKey(501, bucketStart, TimeFrame.ONE_MINUTE);
        CandleBar old = new CandleBar(
                501, bucketStart, bucketStart.plusSeconds(60), TimeFrame.ONE_MINUTE,
                new BigDecimal("22000.00"), new BigDecimal("22001.00"), new BigDecimal("21999.00"),
                new BigDecimal("22000.50"), 100L, 15L, 10, true, false, bucketStart.plusSeconds(60)
        );
        when(repository.findForCorrection(501, bucketStart, TimeFrame.ONE_MINUTE))
                .thenReturn(Optional.of(old));
        when(repository.applyCorrection(any())).thenReturn(1);
        NormalizedTick tick = NormalizedTick.withoutDepth(
                501,
                bucketStart.plusSeconds(30),
                new BigDecimal("22000.75"),
                null,
                null,
                null,
                0L,
                null,
                null,
                bucketStart.plusSeconds(30),
                TimestampSource.EXCHANGE_WIRE
        );

        Optional<CandleBar> corrected = engine.handleLateArrivingTick(tick, key);

        assertTrue(corrected.isPresent());
        assertEquals(0L, corrected.orElseThrow().openInterest());
        verify(repository).applyCorrection(corrected.orElseThrow());
        verify(outboxRepository).insertPending(any(com.marketdata.candle.model.CandleCorrectionRecord.class));
        verify(eventPublisher).publishEvent(any(com.marketdata.candle.model.CandleCorrectionRecord.class));
    }
}
