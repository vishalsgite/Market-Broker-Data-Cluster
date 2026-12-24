package com.marketdata.instrument.dhan;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.snapshot.InstrumentMasterSnapshotRecorder;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Phase 4 Batch 4.1: verifies {@link DhanInstrumentMappingSyncService} drives provider
 * instrument-master snapshot recording alongside (and independent of) canonical-mapping
 * registration, via the new 4-arg constructor overload.
 */
class DhanInstrumentMappingSyncServiceSnapshotTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentProvider instrumentProvider = mock(InstrumentProvider.class);
    private final InstrumentMasterSnapshotRecorder snapshotRecorder = mock(InstrumentMasterSnapshotRecorder.class);
    private final InstrumentMasterSnapshotRecorder.SnapshotRecordingSession session =
            mock(InstrumentMasterSnapshotRecorder.SnapshotRecordingSession.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    @Test
    void recordsEveryParsedRowAndCompletesSessionWithTotalParsedCount() {
        when(snapshotRecorder.beginSnapshot(ProviderName.DHAN)).thenReturn(session);
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);

        service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION)
                        .getBytes(StandardCharsets.UTF_8)));

        verify(snapshotRecorder).beginSnapshot(ProviderName.DHAN);
        ArgumentCaptor<String> idCaptor = ArgumentCaptor.forClass(String.class);
        verify(session, times(2)).record(idCaptor.capture(), any());
        assertEquals(String.valueOf((1L << 32) | 100L), idCaptor.getAllValues().get(0));
        assertEquals(String.valueOf((2L << 32) | 35000L), idCaptor.getAllValues().get(1));
        verify(session).complete(2);
    }

    @Test
    void snapshotStillCompletesEvenWhenEveryCanonicalRegistrationFails() {
        when(snapshotRecorder.beginSnapshot(ProviderName.DHAN)).thenReturn(session);
        when(mappingService.registerMapping(any())).thenThrow(new IllegalStateException("db down"));
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION)
                        .getBytes(StandardCharsets.UTF_8)));

        assertEquals(2, summary.failed());
        verify(session, times(2)).record(any(), any());
        verify(session).complete(2);
    }

    @Test
    void registrationProceedsUnaffectedWhenSnapshotSessionRecordThrows() {
        when(snapshotRecorder.beginSnapshot(ProviderName.DHAN)).thenReturn(session);
        org.mockito.Mockito.doThrow(new RuntimeException("snapshot db down")).when(session).record(any(), any());
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION)
                        .getBytes(StandardCharsets.UTF_8)));

        // Canonical registration must be entirely unaffected by a misbehaving snapshot recorder.
        assertEquals(2, summary.registered());
        assertEquals(0, summary.failed());
        verify(mappingService, times(2)).registerMapping(any());
    }

    @Test
    void backwardCompatibleThreeArgConstructorStillDefaultsToNoOpRecording() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        // Package-private 3-arg constructor (pre-Phase-4): must still compile and work exactly
        // as before, with snapshot archival silently disabled.
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY).getBytes(StandardCharsets.UTF_8)));

        assertEquals(1, summary.registered());
    }

    @Test
    void malformedRosterCannotQualifyALaterHistoricalRequest() {
        when(snapshotRecorder.beginSnapshot(ProviderName.DHAN)).thenReturn(session);
        String csv = DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY,
                DhanScripMasterParserTest.OPTION.replace("35000","invalid"));
        when(instrumentProvider.downloadInstrumentsStream()).thenReturn(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)));
        var service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider, snapshotRecorder);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,service::downloadRoster);
        verify(session).fail("Dhan acquisition incomplete");
        org.mockito.Mockito.verifyNoInteractions(mappingService);
    }

    @Test
    void chartRoleCapturesWithoutActivatingLiveMappings() {
        var config = mock(com.marketdata.config.application.ApplicationProperties.class,org.mockito.Mockito.RETURNS_DEEP_STUBS);
        when(config.historical().enabled()).thenReturn(true);
        when(config.provider().dhan().enabled()).thenReturn(true);
        when(snapshotRecorder.beginSnapshot(ProviderName.DHAN)).thenReturn(session);
        when(instrumentProvider.downloadInstrumentsStream()).thenReturn(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY).getBytes(StandardCharsets.UTF_8)));
        var service = new DhanInstrumentMappingSyncService(mappingService,config,instrumentProvider,snapshotRecorder);
        service.archiveForCharts();
        org.mockito.Mockito.verifyNoInteractions(instrumentProvider);
        org.springframework.test.util.ReflectionTestUtils.setField(service,"historical","dhan");
        service.archiveForCharts();
        verify(session).complete(1);
        org.springframework.test.util.ReflectionTestUtils.setField(service,"live","DHAN");
        service.archiveForCharts();
        verify(instrumentProvider,times(1)).downloadInstrumentsStream();
        org.mockito.Mockito.verifyNoInteractions(mappingService);
    }
}
