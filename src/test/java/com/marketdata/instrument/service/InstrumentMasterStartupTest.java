package com.marketdata.instrument.service;

import com.marketdata.instrument.canonical.CanonicalInstrumentMappingService;
import com.marketdata.instrument.canonical.MappingRegistrationRequest;
import com.marketdata.instrument.canonical.MappingRegistrationResult;
import com.marketdata.instrument.canonical.ProviderInstrumentMapping;
import com.marketdata.instrument.canonical.ValidationStatus;
import com.marketdata.instrument.kite.KiteInstrumentMappingSyncService;
import com.marketdata.instrument.model.MasterVersionRecord;
import com.marketdata.instrument.parser.StreamingCsvInstrumentParser;
import com.marketdata.instrument.parser.InstrumentParser;
import com.marketdata.instrument.provider.InstrumentProvider;
import com.marketdata.instrument.repository.InstrumentRepository;
import com.marketdata.instrument.resolver.InstrumentResolver;
import com.marketdata.instrument.validator.InstrumentValidator;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.event.EventListener;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InstrumentMasterStartupTest {
    @Test
    void activeMasterNotificationReachesAnnotationListenerAfterStartup() {
        var versionId = UUID.randomUUID();
        var repo = mock(InstrumentRepository.class);
        var resolver = mock(InstrumentResolver.class);
        when(repo.getActiveMasterVersion()).thenReturn(Optional.of(
                MasterVersionRecord.createInitial(versionId, "fixture://warm-master")));
        when(repo.loadInstrumentsByVersion(versionId)).thenReturn(List.of());
        when(repo.loadDerivativesByVersion(versionId)).thenReturn(List.of());
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(RecordingListener.class);
            context.registerBean(InstrumentMasterServiceImpl.class, () -> new InstrumentMasterServiceImpl(
                    mock(InstrumentProvider.class), mock(InstrumentParser.class), mock(InstrumentValidator.class),
                    repo, resolver, context));
            context.refresh();
            verify(resolver).reloadCache(List.of(), List.of());
            assertThat(context.getBean(RecordingListener.class).events)
                    .containsExactly(new InstrumentMasterSyncedEvent(versionId, List.of(), List.of()));
        }
    }

    @Test
    void coldMasterNotifiesRealKiteMappingListenerAfterActivation() throws Exception {
        var repository = mock(InstrumentRepository.class);
        var provider = mock(InstrumentProvider.class);
        var resolver = mock(InstrumentResolver.class);
        when(resolver.prepareReload(any(), any())).thenReturn(() -> {});
        var activated = new AtomicReference<MasterVersionRecord>();
        when(repository.getActiveMasterVersion()).thenAnswer(ignored -> Optional.ofNullable(activated.get()));
        when(provider.getSourceUrl()).thenReturn("fixture://cold-master");
        when(provider.downloadInstrumentsStream()).thenReturn(new ByteArrayInputStream("""
                instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
                101,101,NIFTY 50,NIFTY 50,25000,,0,0.05,1,EQ,INDICES,NSE
                201,201,SYNTHETIC-CE,NIFTY,100,2026-12-29,25000,0.05,50,CE,NFO-OPT,NFO
                """.getBytes(StandardCharsets.UTF_8)));
        doAnswer(invocation -> {
            activated.set(MasterVersionRecord.createInitial(invocation.getArgument(0), "fixture://cold-master"));
            return activated.get();
        }).when(repository).persistAndActivate(any(), any(), any());
        var registrar = mock(CanonicalInstrumentMappingService.class);
        var mapping = mock(ProviderInstrumentMapping.class);
        when(mapping.validationStatus()).thenReturn(ValidationStatus.VALID);
        when(registrar.registerMapping(any())).thenReturn(new MappingRegistrationResult(mapping, null, true, true, 1L));
        try (var context = new AnnotationConfigApplicationContext()) {
            context.registerBean(KiteInstrumentMappingSyncService.class, () -> new KiteInstrumentMappingSyncService(registrar));
            context.registerBean(InstrumentMasterServiceImpl.class, () -> new InstrumentMasterServiceImpl(provider,
                    new StreamingCsvInstrumentParser(), mock(InstrumentValidator.class), repository, resolver, context));
            context.refresh();
            var captured = org.mockito.ArgumentCaptor.forClass(MappingRegistrationRequest.class);
            verify(registrar, timeout(2500).times(2)).registerMapping(captured.capture());
            assertThat(captured.getAllValues()).extracting(request -> request.attributes().segment())
                    .containsExactlyInAnyOrder("INDICES", "NFO-OPT");
            assertThat(activated.get()).isNotNull();
        }
    }

    @Test
    void malformedColdStartCannotInstallOrNotify() {
        var repository = mock(InstrumentRepository.class);
        var provider = mock(InstrumentProvider.class);
        var resolver = mock(InstrumentResolver.class);
        var events = mock(org.springframework.context.ApplicationEventPublisher.class);
        when(provider.getSourceUrl()).thenReturn("fixture://invalid");
        when(provider.downloadInstrumentsStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
        var service = new InstrumentMasterServiceImpl(provider, new StreamingCsvInstrumentParser(),
                new com.marketdata.instrument.validator.DefaultInstrumentValidator(), repository, resolver, events);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class, service::initializeCacheOnStartup);
        service.publishStartupMaster();
        org.mockito.Mockito.verifyNoInteractions(events, resolver);
        verify(repository, org.mockito.Mockito.never()).persistAndActivate(any(), any(), any());
    }

    static class RecordingListener {
        final List<InstrumentMasterSyncedEvent> events = new ArrayList<>();

        @EventListener
        void onMaster(InstrumentMasterSyncedEvent event) {
            events.add(event);
        }
    }
}
