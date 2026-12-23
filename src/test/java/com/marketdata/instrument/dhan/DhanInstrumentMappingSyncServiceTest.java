package com.marketdata.instrument.dhan;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.MappingSource;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ProviderName;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.provider.InstrumentProvider;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DhanInstrumentMappingSyncServiceTest {

    private final CanonicalInstrumentMappingService mappingService = mock(CanonicalInstrumentMappingService.class);
    private final InstrumentProvider instrumentProvider = mock(InstrumentProvider.class);

    private static MappingRegistrationResult result(ValidationStatus status) {
        ProviderInstrumentMapping mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(status);
        return new MappingRegistrationResult(mapping, null, true, true, 1L);
    }

    @Test
    void registersEachParsedRowWithCompositeDhanTokenThroughCanonicalService() {
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        MappingRegistrationResult invalid = result(ValidationStatus.INVALID);
        when(mappingService.registerMapping(any())).thenReturn(valid, invalid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION,
                        DhanScripMasterParserTest.UNSUPPORTED_SEGMENT).getBytes(StandardCharsets.UTF_8)));

        assertEquals(new DhanInstrumentMappingSyncService.SyncSummary(3, 1, 1, 0, 1, 0), summary);
        ArgumentCaptor<MappingRegistrationRequest> captor = ArgumentCaptor.forClass(MappingRegistrationRequest.class);
        verify(mappingService, times(2)).registerMapping(captor.capture());
        List<MappingRegistrationRequest> requests = captor.getAllValues();
        assertEquals(ProviderName.DHAN, requests.getFirst().provider());
        assertEquals(MappingSource.INSTRUMENT_MASTER_SYNC, requests.getFirst().mappingSource());
        assertEquals(String.valueOf((1L << 32) | 100L), requests.get(0).providerInstrumentId());
        assertEquals(String.valueOf((2L << 32) | 35000L), requests.get(1).providerInstrumentId());
    }

    @Test
    void registrationFailuresAreCountedAndDoNotAbortSync() {
        when(mappingService.registerMapping(any())).thenThrow(new IllegalStateException("db down"));
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        DhanInstrumentMappingSyncService.SyncSummary summary = service.syncFrom(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.EQUITY, DhanScripMasterParserTest.OPTION)
                        .getBytes(StandardCharsets.UTF_8)));

        assertEquals(2, summary.failed());
        assertEquals(0, summary.registered());
    }

    @Test
    void syncDownloadsFromInstrumentProvider() {
        when(instrumentProvider.downloadInstrumentsStream()).thenReturn(new ByteArrayInputStream(
                DhanScripMasterParserTest.csv(DhanScripMasterParserTest.INDEX).getBytes(StandardCharsets.UTF_8)));
        MappingRegistrationResult valid = result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, DhanTestProperties.liveEnabled(), instrumentProvider);

        assertEquals(1, service.sync().registered());
    }

    @Test
    void startupSyncIsSkippedWhenLiveFeedDisabled() {
        DhanInstrumentMappingSyncService service = new DhanInstrumentMappingSyncService(
                mappingService, com.marketdata.historical.HistoricalTestProperties.create(), instrumentProvider);

        service.onApplicationReady();

        verifyNoInteractions(instrumentProvider, mappingService);
    }
    @Test void refreshDuringDownloadIsNotForgotten() throws Exception {
        var first=new java.util.concurrent.CountDownLatch(1);
        var resume=new java.util.concurrent.CountDownLatch(1);
        var started=new java.util.concurrent.CountDownLatch(1);
        var count=new java.util.concurrent.atomic.AtomicInteger();
        when(instrumentProvider.downloadInstrumentsStream()).thenAnswer(i->{
            int id=count.incrementAndGet();
            if(id==1) {
                first.countDown();
                assertTrue(resume.await(8,java.util.concurrent.TimeUnit.SECONDS));
            }
            return new ByteArrayInputStream(DhanScripMasterParserTest.csv("NSE,E,"+id+",EQUITY,0,SYN,1.0,SYN,,,,5.0000,NA,ES,EQ,SYN")
                    .getBytes(StandardCharsets.UTF_8));
        });
        var valid=result(ValidationStatus.VALID);
        when(mappingService.registerMapping(any())).thenReturn(valid);
        var service=new DhanInstrumentMappingSyncService(mappingService,DhanTestProperties.liveEnabled(),instrumentProvider);
        try(var pool=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var a=pool.submit(service::sync);
            assertTrue(first.await(5,java.util.concurrent.TimeUnit.SECONDS));
            var b=pool.submit(()->{started.countDown();return service.sync();});
            assertTrue(started.await(5,java.util.concurrent.TimeUnit.SECONDS));
            resume.countDown();
            assertEquals(1,a.get().registered());
            assertEquals(1,b.get().registered());
            assertEquals(2,count.get());
        }
    }

    @Test void syntheticSegmentsAndMatchingDoNotUseSymbolSimilarity() {
        String derivative="NSE,D,50001,OPTIDX,0,NIFTY-SYN-25000-CE,70.0,SYN,2027-01-05 14:30:00,25000.00000,CE,5.0000,W,OP,,";
        var text=DhanScripMasterParserTest.csv(derivative,"NSE,E,50001,EQUITY,0,SYN,1.0,SYN,,,,5.0000,NA,ES,EQ,SYN");
        var rows=new java.util.ArrayList<DhanScripMasterParser.Entry>();
        DhanScripMasterParser.parse(new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8)),rows::add);
        assertEquals(2,rows.size());
        assertEquals((2L<<32)|50001,rows.getFirst().key().compositeToken());
        assertEquals((1L<<32)|50001,rows.getLast().key().compositeToken());
        var d=rows.getFirst().attributes();
        assertEquals("NSE_FNO",d.segment());
        assertEquals("NIFTY",d.underlying());
        assertEquals(70,d.lotSize());
        assertEquals(0,d.tickSize().compareTo(new java.math.BigDecimal("0.05")));
        String key="NSE|NSE_FNO|OPTION|NIFTY|2027-01-05|25000|CE|NIFTY-SYN-25000-CE";
        var actual=com.marketdata.instrument.canonical.CanonicalInstrumentIdGenerator.generate(d);
        assertEquals(java.util.UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8)),actual);
        assertNotEquals(com.marketdata.instrument.service.MasterOverlapTest.expected(1),actual);
        System.out.println("R22 DHAN 50001,"+actual);
    }
}
