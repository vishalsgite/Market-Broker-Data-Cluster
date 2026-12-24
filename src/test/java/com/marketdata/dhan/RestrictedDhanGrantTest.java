package com.marketdata.dhan;

import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.DhanScripMasterParser;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;

import static com.marketdata.dhan.DhanAcquisitionTest.*;
import static com.marketdata.dhan.RestrictedDhanGrant.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class RestrictedDhanGrantTest {
    @Test void companionAuthorizesOnlyTheApprovedAccountSessionPolicyAndBindings(@TempDir Path folder) throws Exception {
        var kite=mock(RestrictedLiveUniverse.class);
        when(kite.enabled()).thenReturn(true);
        when(kite.singleUnderlying()).thenReturn(true);
        when(kite.manifestSha256()).thenReturn(hash("approved Kite fixture"));
        var session=mock(BrokerSessionProperties.class);
        when(session.baseUrl()).thenReturn(URI.create("https://bss.invalid"));
        when(session.account()).thenReturn("first");
        when(session.owner()).thenReturn("owner");
        when(session.application()).thenReturn("app");
        when(session.consumer()).thenReturn("consumer");
        var app=mock(ApplicationProperties.class,RETURNS_DEEP_STUBS);
        when(app.provider().dhan()).thenReturn(DhanTestProperties.liveDhan("fixture","123",1,12,"FULL"));
        when(app.provider().angelOne()).thenReturn(null);
        when(app.isDhanLiveFeedConfigurationValid()).thenReturn(true);
        when(app.provider().liveSelection()).thenReturn("KITE");
        when(app.provider().isKiteIdentityConfigured()).thenReturn(true);
        var rows=new ArrayList<DhanScripMasterParser.Entry>();
        DhanScripMasterParser.parse(new ByteArrayInputStream(CSV.getBytes(StandardCharsets.UTF_8)),rows::add);
        var roster=new DhanRoster(settings(),TODAY,rows,r -> {
            var m=mock(ProviderInstrumentMapping.class);
            when(m.mappingStatus()).thenReturn(MappingStatus.ACTIVE);
            when(m.validationStatus()).thenReturn(ValidationStatus.VALID);
            when(m.mappingVersion()).thenReturn(3L);
            when(m.canonicalInstrumentId()).thenReturn(UUID.randomUUID());
            return new MappingRegistrationResult(m,null,false,false,0);
        });
        var contracts=roster.all.values().stream().map(b -> {
            var a=b.instrument();
            return new Contract(b.key().segment().name(),b.key().securityId(),b.canonical(),3,a.tradingSymbol(),
                    a.instrumentClass().name(),a.underlying(),a.expiryDate(),a.strikePrice(),
                    a.optionType()==null ? null : a.optionType().name(),a.lotSize(),a.tickSize());
        }).toList();
        var start=TODAY.atStartOfDay(ZoneId.of("Asia/Kolkata")).toInstant();
        var end=start.plus(Duration.ofDays(1));
        var policy=HybridSelectionTest.POLICY;
        var permit=new Approval(1,"DHAN",kite.manifestSha256(),account(session),hash("123"),start,end,policy,
                settings(),"FULL",1,12,"mbdc.dhan.observations.v2",contracts);
        var text=JSON.writeValueAsString(permit);
        var file=Files.writeString(folder.resolve("companion.json"),text);
        var env=new MockEnvironment().withProperty("marketdata.hybrid-authorization.file",file.toString())
                .withProperty("marketdata.hybrid-authorization.sha256",hash(text));
        java.util.concurrent.Callable<RestrictedDhanGrant> read=() ->
                new RestrictedDhanGrant(kite,app,settings(),policy,session,env,JSON);
        var grant=read.call();
        roster.qualify(grant);
        roster.requireAuthorized(roster.plan(java.math.BigDecimal.valueOf(25000)));
        assertTrue(grant.valid(start));
        assertFalse(grant.valid(end));
        assertFalse(grant.valid(start.minusNanos(1)));
        var spot=roster.spot();
        var forbidden=new DhanInstrumentKey(spot.key().segment(),999);
        assertThrows(IllegalArgumentException.class,()->roster.requireAuthorized(List.of(forbidden)));
        roster.all.put(spot.key(),new DhanRoster.Binding(spot.key(),spot.canonical(),4,spot.instrument()));
        assertThrows(IllegalArgumentException.class,()->roster.qualify(grant));
        assertThrows(IllegalArgumentException.class,()->new RestrictedDhanGrant(kite,app,settings(),
                HybridSelectionTest.policy("changed",HybridSelectionTest.FUT),session,env,JSON));
        when(session.account()).thenReturn("another");
        assertThrows(IllegalArgumentException.class,read::call);
        when(session.account()).thenReturn("first");
        Files.writeString(file," ",StandardOpenOption.APPEND);
        assertThrows(IllegalArgumentException.class,read::call);

        try (var pg=EmbeddedPostgres.builder().start()) {
            var db=new JdbcTemplate(pg.getPostgresDatabase());
            for (var migration:List.of("45__live_gateway_ownership","54__gateway_generation"))
                new ResourceDatabasePopulator(new ClassPathResource("db/migration/V"+migration+".sql")).execute(db.getDataSource());
            var role=LiveGatewayOwnership.Role.GATEWAY;
            var owner=new LiveGatewayOwnership(db,role,app,false,kite);
            assertThrows(IllegalStateException.class,owner::initialize);
            var nativeFeed=new LiveGatewayOwnership(db,role,app,true,kite);
            ReflectionTestUtils.setField(nativeFeed,"companion",grant);
            assertThrows(IllegalStateException.class,nativeFeed::initialize);
            ReflectionTestUtils.setField(owner,"companion",grant);
            owner.initialize();
            assertTrue(owner.acceptsLiveWork());
        }
    }
}
