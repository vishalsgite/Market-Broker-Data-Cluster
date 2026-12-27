package com.marketdata.dhan;

import com.marketdata.common.models.*;
import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.instrument.canonical.*;
import com.marketdata.observation.*;
import com.marketdata.persistence.repository.JdbcTimescaleTickRepository;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.subscription.model.SubscriptionStatus;
import com.marketdata.subscription.repository.SubscriptionRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.*;
import java.time.*;
import java.util.*;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
import static com.marketdata.dhan.HybridSelection.Inputs;

/** Both legs require committed source data. No secondary writes into the Kite projection. */
@Component
@ConditionalOnProperty(name="marketdata.hybrid.enabled",havingValue="true")
record HybridSources(DhanGateway gateway, DhanStore store, WebSocketConnectionManagerImpl sockets,
                     SubscriptionRepository subscriptions, RedisQuoteCacheWriter quotes,
                     JdbcTimescaleTickRepository ticks) {
    record Link(DhanRoster roster, DhanRoster.Binding binding, DhanGateway.Subscription socket) {}
    record KiteLink(WebSocketConnectionManagerImpl.LiveSocket socket, Instant since) {}

    KiteLink kiteLink(long token, UUID version) {
        var row = subscriptions.findByToken(token).orElse(null);
        // SubscriptionServiceImpl records DISPATCHED after sending. Only pinned, independently
        // observed quote and SQL evidence after both socket and subscription can qualify in add().
        if (row==null || row.subscribedAt()==null
                || (row.status()!=SubscriptionStatus.ACTIVE && (row.status()!=SubscriptionStatus.DISPATCHED
                    || row.currentMode()==null || row.instrumentMasterVersion()==null))
                || row.instrumentMasterVersion()!=null && !row.instrumentMasterVersion().equals(version)) return null;
        var socket = sockets.subscriptionSocket(row.allocatedConnectionId());
        if (socket==null) return null;
        return new KiteLink(socket, socket.connected().isAfter(row.subscribedAt()) ? socket.connected() : row.subscribedAt());
    }

    Inputs kite(JdbcTemplate db,long token, HistoricalContracts.Selection proof, KiteLink link) {
        if (link==null) return Inputs.EMPTY;
        var head = quotes.getPinnedQuote(db,token).orElse(null);
        var k = proof.instrument();
        var b = proof.bindings().getFirst();
        if (head==null || !head.available() || head.instrumentToken()!=token
                || !k.canonicalInstrumentId().toString().equals(head.canonicalInstrumentId())) return Inputs.EMPTY;
        var values = new LinkedHashMap<Delivery,MarketObservation>();
        add(values,k,b,link,token,head.evidence(),head.lastUpdated());
        if (values.isEmpty()) return Inputs.EMPTY;
        var current = values.values().iterator().next();
        if (!(current.fields().get(MarketObservation.Field.PRICE) instanceof MarketObservation.Scalar s)
                || s.number().compareTo(head.lastPrice())!=0) return Inputs.EMPTY;
        if (head.prior()!=null) {
            add(values,k,b,link,token,head.prior().evidence(),head.prior().receipt());
            add(values,k,b,link,token,head.prior().oiEvidence(),head.prior().oiReceipt());
        }
        return new Inputs("KITE/"+b.activation()+"/"+link,List.copyOf(values.values()));
    }

    private void add(Map<Delivery,MarketObservation> values, CanonicalInstrument k, HistoricalContracts.Binding b,
                     KiteLink link, long token, QuoteSnapshot.Evidence evidence, Instant receipt) {
        if (receipt==null || receipt.isBefore(link.since) || receipt.isBefore(b.start()) || evidence==null
                || !b.version().equals(evidence.masterVersion()) || evidence.delivery()==null
                || !"KITE".equals(evidence.delivery().provider()) || values.containsKey(evidence.delivery())) return;
        var t = ticks.byDelivery(evidence.delivery()).orElse(null);
        if (t==null || t.provenance()==null || t.instrumentToken()!=token || !t.systemIngressTimestamp().equals(receipt)
                || !k.canonicalInstrumentId().toString().equals(t.canonicalInstrumentId())) return;
        var wire = t.provenance().wire();
        if (wire==null || !b.version().equals(wire.masterVersion()) || !evidence.delivery().equals(wire.delivery())
                || wire.fields()==null || !Objects.equals(evidence.venue(),k.exchange())
                || !Objects.equals(evidence.segment(),k.segment())) return;
        var input = new NormalizedTick(token,receipt,t.lastPrice(),t.lastTradedQuantity(),t.volumeTraded(),
                t.averageTradedPrice(),t.openInterest(),t.openInterestDayHigh(),t.openInterestDayLow(),
                t.exchangeTimestamp(),t.provenance().source(),t.marketDepth(),t.totalBuyQuantity(),
                t.totalSellQuantity(),t.lastTradedTimestamp(),wire);
        var scope = new MarketObservation.Scope("KITE",wire.delivery().generation(),k.exchange(),k.segment(),
                token,k.canonicalInstrumentId(),b.version(),receipt.atZone(IST_ZONE_ID).toLocalDate(),MarketObservation.Role.LIVE);
        values.put(wire.delivery(),TickObservationAdapter.project(input,scope,receipt));
    }

    static boolean matches(CanonicalInstrument kite, HybridPolicy.Group group, DhanRoster.Binding binding,
                           DhanSettings scope) {
        var d = binding.instrument();
        if (d.instrumentClass()!=kite.instrumentClass() || !"NSE".equals(d.exchange())
                || !binding.key().segment().name().equals(d.segment())
                || d.lotSize()!=kite.lotSize() || d.tickSize()==null || d.tickSize().compareTo(kite.tickSize())!=0
                || !Objects.equals(d.expiryDate(),kite.expiryDate()) || d.optionType()!=kite.optionType()
                || (d.strikePrice()==null ? kite.strikePrice()!=null
                    : kite.strikePrice()==null || d.strikePrice().compareTo(kite.strikePrice())!=0)) return false;
        return switch (group) {
            case SPOT -> "IDX_I".equals(d.segment()) && d.tradingSymbol().equals(scope.spot());
            case CONTEXT -> "IDX_I".equals(d.segment()) && d.tradingSymbol().equals(scope.context());
            case EQUITY -> "NSE_EQ".equals(d.segment()) && d.tradingSymbol().equals(kite.tradingSymbol());
            case FUTURE,CALL,PUT -> "NSE_FNO".equals(d.segment()) && d.underlying().equals(kite.underlying());
        };
    }

    Link link(CanonicalInstrument kite, HybridPolicy.Group group) {
        var r = gateway.installed();
        if (r==null) return null;
        var pairs = r.all.values().stream().filter(b -> matches(kite,group,b,r.config)).limit(2).toList();
        if (pairs.size()!=1) return null;
        var b = pairs.getFirst();
        var socket = gateway.subscription(r,b.key());
        return socket==null ? null : new Link(r,b,socket);
    }

    Inputs dhan(JdbcTemplate db, long owner, Link link, Instant from) {
        if (link==null) return Inputs.EMPTY;
        var b = link.binding;
        var a = b.instrument();
        var origin = link.socket;
        var key = Long.toString(b.key().compositeToken());
        // Revalidate the exact installed native mapping and the actual sealed Dhan file.
        var starts = db.query("""
                SELECT greatest(m.effective_from,r.completed_at) FROM provider_instrument_mappings m
                JOIN provider_instrument_master_snapshots d ON d.provider=m.provider
                  AND d.provider_instrument_id=m.provider_instrument_id
                JOIN instrument_master_snapshot_runs r ON d.run_id=r.run_id AND r.provider='DHAN'
                  AND r.run_status='COMPLETED' AND r.snapshot_date=? AND r.snapshot_date=d.snapshot_date
                WHERE m.provider='DHAN' AND m.provider_instrument_id=? AND m.mapping_version=?
                  AND m.canonical_instrument_id=? AND m.mapping_status='ACTIVE' AND m.validation_status='VALID'
                  AND m.effective_to IS NULL AND d.run_id=? AND d.exchange=? AND d.segment=?
                  AND d.instrument_class=? AND d.trading_symbol=? AND d.lot_size=? AND d.tick_size=?
                  AND d.expiry_date IS NOT DISTINCT FROM ?::date AND d.strike_price IS NOT DISTINCT FROM ?::numeric
                  AND d.option_type IS NOT DISTINCT FROM ?::text AND d.underlying IS NOT DISTINCT FROM ?::text
                FOR SHARE OF m
                """,(r,i)->r.getTimestamp(1).toInstant(),link.roster.day,key,b.version(),b.canonical(),origin.run(),
                a.exchange(),a.segment(),a.instrumentClass().name(),a.tradingSymbol(),a.lotSize(),a.tickSize(),
                a.expiryDate(),a.strikePrice(),a.optionType()==null?null:a.optionType().name(),a.underlying());
        if (starts.size()!=1) return Inputs.EMPTY;
        var since = Collections.max(List.of(from,origin.since(),starts.getFirst()));
        var values = new ArrayList<MarketObservation>();
        // Keep both the last receipt per shape and the strongest price witness. Arrival order is meaningful only
        // within this single installed connection. Reference and REST responses never compete.
        var docs = db.queryForList("""
                WITH packets AS (
                  SELECT admission,evidence,
                    row_number() OVER (PARTITION BY product ORDER BY admission DESC) AS receipt_rank,
                    -- Dhan LTT is whole seconds. received_at can round a nanosecond receipt
                    -- up to the next second. Use the immutable capture before ranking price.
                    row_number() OVER (ORDER BY CASE
                      WHEN extract(epoch FROM last_trade) <= (evidence #>> '{data,capture,receipt_seconds}')::bigint
                      THEN last_trade END DESC NULLS LAST,admission DESC) AS price_rank
                  FROM dhan_acquisition d
                  WHERE gateway=? AND master=? AND canonical=? AND source_id=? AND received_at>=?
                    AND product IN ('FULL','QUOTE','LAST_PRICE','OI_ONLY','DEPTH')
                    AND evidence #>> '{data,capture,connection}'=?
                    AND admission > coalesce((SELECT max(admission) FROM dhan_acquisition
                        WHERE source_id=? AND product='QUARANTINE'),0)
                )
                SELECT evidence::text FROM packets WHERE receipt_rank=1 OR price_rank=1 ORDER BY admission DESC
                """,String.class,owner,origin.roster(),b.canonical(),origin.source(),Timestamp.from(since),
                origin.connection(),origin.source());
        for (String text : docs) {
            try {
                var doc = store.mapper().readTree(text);
                if (doc.at("/binding/version").asLong()!=b.version()) return Inputs.EMPTY;
                for (var v : doc.path("observations")) {
                    var o = store.mapper().treeToValue(v,MarketObservation.class);
                    if (!o.scope().canonical().equals(b.canonical()) || !o.scope().generation().equals(origin.source())
                            || !o.scope().master().equals(origin.roster()) || o.scope().securityId()!=b.key().securityId()
                            || !o.scope().segment().equals(a.segment()) || !o.scope().session().equals(link.roster.day)
                            || !o.scope().provider().equals("DHAN") || o.scope().role()!=MarketObservation.Role.LIVE)
                        throw new IllegalStateException("Inconsistent Dhan acquisition scope");
                    if (!o.clocks().receipt().isBefore(since)) values.add(o);
                }
            } catch (java.io.IOException invalid) {
                throw new IllegalStateException("Invalid retained Dhan evidence",invalid);
            }
        }
        return new Inputs("DHAN/"+origin,List.copyOf(values));
    }
}
