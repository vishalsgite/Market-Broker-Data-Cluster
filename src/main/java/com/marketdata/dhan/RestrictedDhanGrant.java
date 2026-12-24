package com.marketdata.dhan;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.marketdata.rustsidecar.nativefeed.NativeWire;
import com.marketdata.subscription.selection.RestrictedLiveUniverse;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;

/** Additional, separately pinned MBDC authority. Never modifies the QFAE Kite manifest. */
@Component
@ConditionalOnProperty(name="marketdata.hybrid.enabled",havingValue="true")
public final class RestrictedDhanGrant {
    private static final int LIMIT=8*1024*1024;
    record Contract(String segment,long securityId,UUID canonical,long version,String symbol,
                    String instrumentClass,String underlying,LocalDate expiry,BigDecimal strike,
                    String optionType,int lotSize,BigDecimal tickSize) {
        boolean matches(DhanRoster.Binding b) {
            var a=b.instrument();
            return b.key().segment().name().equals(segment) && securityId==b.key().securityId()
                    && b.canonical().equals(canonical) && b.version()==version
                    && "NSE".equals(a.exchange()) && a.segment().equals(segment)
                    && a.tradingSymbol().equals(symbol) && a.instrumentClass().name().equals(instrumentClass)
                    && Objects.equals(a.underlying(),underlying) && Objects.equals(a.expiryDate(),expiry)
                    && (strike==null ? a.strikePrice()==null : a.strikePrice()!=null && strike.compareTo(a.strikePrice())==0)
                    && Objects.equals(a.optionType()==null ? null : a.optionType().name(),optionType)
                    && lotSize==a.lotSize() && tickSize!=null && tickSize.compareTo(a.tickSize())==0;
        }
    }
    record Approval(int schema,String provider,String kiteManifest,String kiteScopeSha256,
                    String clientSha256,Instant validFrom,Instant validUntil,
                    HybridPolicy policy,DhanSettings products,String mode,int ordinarySockets,
                    int perSocket,String wideTopic,List<Contract> instruments) {}

    private final Approval approval;
    private final String digest;
    private final Map<String,Contract> entries=new HashMap<>();

    public RestrictedDhanGrant(RestrictedLiveUniverse kite, ApplicationProperties app, DhanSettings products,
                               HybridPolicy policy, BrokerSessionProperties session, Environment env,
                               ObjectMapper mapper) throws IOException {
        if (!kite.enabled()) {
            if (!env.getProperty("marketdata.hybrid-authorization.file","").isBlank()
                    || !env.getProperty("marketdata.hybrid-authorization.sha256","").isBlank())
                throw new IllegalArgumentException("Dhan companion requires a restricted deployment");
            approval=null;
            digest=null;
            return;
        }
        var path=env.getRequiredProperty("marketdata.hybrid-authorization.file");
        var pin=env.getRequiredProperty("marketdata.hybrid-authorization.sha256");
        if (!kite.singleUnderlying() || path.isBlank() || !pin.matches("[0-9a-f]{64}"))
            throw new IllegalArgumentException("Missing restricted Dhan authorization");
        byte[] bytes;
        try (var in=Files.newInputStream(Path.of(path))) { bytes=in.readNBytes(LIMIT+1); }
        digest=NativeWire.digest(bytes);
        if (bytes.length>LIMIT || !pin.equals(digest)) throw new IllegalArgumentException("Dhan approval pin mismatch");
        try {
            approval=mapper.copy().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readValue(bytes,Approval.class);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Unreadable restricted Dhan approval");
        }
        var a=approval;
        var d=app.provider().dhan();
        String wide=env.getProperty("marketdata.provider.dhan.pro.wide-depth-topic","mbdc.dhan.observations.v2");
        if (a==null || a.schema()!=1 || !"DHAN".equals(a.provider()) || !kite.manifestSha256().equals(a.kiteManifest())
                || !policy.enabled() || !policy.equals(a.policy()) || !products.equals(a.products())
                || !"KITE".equalsIgnoreCase(app.provider().liveSelection()) || !app.provider().isKiteIdentityConfigured()
                || !app.isDhanLiveFeedConfigurationValid() || !d.liveFeedEnabled() || session.baseUrl()==null
                || !account(session).equals(a.kiteScopeSha256()) || !hash(d.clientId()).equals(a.clientSha256())
                || !d.subscriptionMode().equals(a.mode()) || a.ordinarySockets()!=d.maxWebsocketConnections()
                || a.perSocket()!=d.maxTokensPerConnection() || !wide.equals(a.wideTopic())
                || a.validFrom()==null || a.validUntil()==null || !a.validUntil().isAfter(a.validFrom())
                || a.validUntil().isAfter(a.validFrom().atZone(IST_ZONE_ID).toLocalDate()
                    .plusDays(1).atStartOfDay(IST_ZONE_ID).toInstant())
                || !valid(Instant.now()) || a.instruments()==null || a.instruments().isEmpty())
            throw new IllegalArgumentException("Restricted Dhan authorization differs from deployment");
        products.validate(d.maxWebsocketConnections());
        policy.validate(products,ApplicationProperties.DhanSubscriptionMode.parse(d.subscriptionMode()));
        var canonical=new HashSet<UUID>();
        for (var row:a.instruments()) {
            if (row.canonical()==null || !canonical.add(row.canonical()) || row.securityId()<=0
                    || row.version()<=0 || entries.putIfAbsent(row.segment()+"/"+row.securityId(),row)!=null)
                throw new IllegalArgumentException("Ambiguous Dhan authorization");
        }
    }
    static String hash(String text) { return NativeWire.digest(text.getBytes(StandardCharsets.UTF_8)); }
    static String account(BrokerSessionProperties session) {
        return hash(String.join("/",session.owner(),session.account(),session.application(),session.consumer()));
    }
    public boolean approved() { return approval!=null && valid(Instant.now()); }
    public String digest() { return digest; }
    boolean valid(Instant time) {
        return approval==null || !time.isBefore(approval.validFrom()) && time.isBefore(approval.validUntil());
    }
    void check(DhanRoster roster,Collection<DhanInstrumentKey> plan) {
        if (approval==null) return;
        if (!approved() || !roster.day.equals(approval.validFrom().atZone(IST_ZONE_ID).toLocalDate())
                || roster.all.size()!=entries.size() || !roster.config.equals(approval.products()))
            throw new IllegalStateException("Dhan authorization outside approved session");
        for (var key:plan) {
            var permit=entries.get(key.segment().name()+"/"+key.securityId());
            var binding=roster.all.get(key);
            if (permit==null || binding==null || !permit.matches(binding))
                throw new IllegalArgumentException("Unapproved Dhan binding or changed terms");
        }
    }
}
