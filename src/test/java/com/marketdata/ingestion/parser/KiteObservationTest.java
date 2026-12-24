package com.marketdata.ingestion.parser;

import com.marketdata.common.models.*;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.model.*;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.subscription.selection.InMemoryMarketObservationProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;

import com.marketdata.ingestion.service.MarketDataIngestionServiceImpl;
import com.marketdata.ingestion.buffer.IngestionRingBuffer;
import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.normalization.service.MarketDataNormalizationServiceImpl;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.instrument.model.InstrumentType;
import com.marketdata.quality.validator.MarketDataQualityValidator;
import com.marketdata.quality.model.QualityCheckResult;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import com.marketdata.candle.aggregator.CandleAggregator;
import org.springframework.context.ApplicationEventPublisher;
import org.mockito.ArgumentCaptor;

import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

public class KiteObservationTest {
    public static final Instant RECEIPT = Instant.ofEpochSecond(1750000000, 123456789);
    static final SegmentPriceUnitConverter PRICE = new SegmentPriceUnitConverter();
    static final DefaultTickNormalizationMapper MAPPER = new DefaultTickNormalizationMapper(PRICE,
            new VolumeAndOiNormalizer(), new ExchangeTimestampNormalizer(), new DepthNormalizationMapper(PRICE));
    static final KiteBinaryPacketDecoder DECODER = new KiteBinaryPacketDecoder();

    // Explicit v3 offsets, independent of the production decoder.
    public static byte[] frame(int n) {
        var b = ByteBuffer.allocate(n + 4).putShort((short) 1).putShort((short) n);
        b.putInt(257).putInt(12001);
        if (n == 28 || n == 32) {
            b.putInt(13000).putInt(9000).putInt(11000).putInt(10000).putInt(-77);
            if (n == 32) b.putInt(1749999999);
        } else if (n >= 44) {
            b.putInt(33).putInt(11451).putInt(4500).putInt(300).putInt(301)
                    .putInt(11000).putInt(13000).putInt(9000).putInt(10000);
            if (n >= 184) {
                b.putInt(1749999988).putInt(1500).putInt(1800).putInt(1400).putInt(1749999999);
                for (int i = 0; i < 10; i++) {
                    b.putInt(20 + i).putInt(i < 5 ? 12000 - i : 12000 + i)
                            .putShort((short) (2 + i)).putShort((short) 0);
                }
                if (n == 188) b.putInt(-17);
            }
        }
        assertEquals(n + 4, b.position());
        return b.array();
    }

    public static byte[] word(int n, int offset, int value) {
        return ByteBuffer.wrap(frame(n)).putInt(4 + offset, value).array();
    }

    static RawQuotePacket raw(byte[] bytes, Instant receipt) {
        return DECODER.decode(new RawPacketEnvelope(bytes, 0, bytes.length, 99L, receipt, "fixture")).getFirst();
    }

    public static EnrichedNormalizedEvent event(byte[] bytes, Instant receipt) {
        return MAPPER.mapToNormalizedEvent(raw(bytes, receipt), null, receipt.plusSeconds(10));
    }

    public static NormalizedTick tick(byte[] bytes) {
        return event(bytes, RECEIPT).tick();
    }

    @ParameterizedTest
    @ValueSource(ints = {28, 32})
    void signedChangeIsIndependentOfComputedReturn(int n) {
        var cache = new DefaultPersistenceEntityMapper();
        for (int value : new int[]{11, 12, 2, -77, 0, 77, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
            var event = event(word(n, 24, value), RECEIPT);
            assertEquals(value, event.tick().wireObservation().fields().indexChangeRaw());
            assertEquals(new BigDecimal("20.01"), cache.toQuoteSnapshot(event).changePercent());
        }
        var missing = event(word(n, 20, 0), RECEIPT);
        assertEquals(-77, missing.tick().wireObservation().fields().indexChangeRaw());
        assertNull(cache.toQuoteSnapshot(missing).changePercent());
        assertNull(cache.toQuoteSnapshot(event(frame(8), RECEIPT)).changePercent());
    }

    @Test
    void ordinaryIngressOwnsSliceAndServicePublishesCapturedTime() {
        var owner = mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var queue = mock(IngestionRingBuffer.class);
        when(queue.offer(any())).thenReturn(true);
        var ingress = new MarketDataIngestionServiceImpl(queue, mock(IngestionMetricsRecorder.class), owner);
        var buffer = ByteBuffer.allocate(40).position(2).put(frame(32)).array();
        ingress.handleIncomingBinarySlice(buffer, 2, 36, "fixture");
        java.util.Arrays.fill(buffer, (byte) 0);
        var captured = ArgumentCaptor.forClass(RawPacketEnvelope.class);
        verify(queue).offer(captured.capture());
        var envelope = captured.getValue();
        var packet = DECODER.decode(envelope).getFirst();
        var resolver = new InMemoryInstrumentResolver();
        var instrument = new Instrument(257, java.util.UUID.randomUUID(), 1, "SYN", "SYN",
                BigDecimal.ZERO, BigDecimal.ZERO, 0, InstrumentType.INDEX, "INDICES", "NSE", true);
        resolver.reloadCache(List.of(instrument), List.of());
        var validator = mock(MarketDataQualityValidator.class);
        when(validator.validate(any(), anyString(), eq(instrument))).thenReturn(QualityCheckResult.valid());
        var publisher = mock(MarketDataPublishingService.class);
        when(publisher.publishNormalizedTick(any(), anyString()))
                .thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        var clock = mock(HighResolutionNanoClock.class);
        when(clock.instant()).thenReturn(envelope.ingressTimestamp().plusSeconds(10));
        var ids = mock(NumericTraceIdAllocator.class);
        when(ids.nextId()).thenReturn("1234567890");
        var events = mock(ApplicationEventPublisher.class);
        var service = new MarketDataNormalizationServiceImpl(resolver, MAPPER, validator,
                mock(CandleAggregator.class), publisher, mock(MarketDataMetricsFacade.class), clock, events,
                mock(DynamicAtmOptionStrategy.class), ids);
        var result = service.normalizeAndRoute(packet);
        assertTrue(result.isSuccess());
        var tick = result.event().tick();
        assertEquals(envelope.ingressTimestamp(), tick.systemIngressTimestamp());
        assertEquals(instrument.versionId(), tick.wireObservation().masterVersion());
        assertEquals(-77, tick.wireObservation().fields().indexChangeRaw());
        verify(publisher).publishNormalizedTick(tick, "1234567890");
        verify(events).publishEvent(result.event());
    }

    @Test
    void receiptPrecedesQueueAndSkewUsesIt() {
        var first = raw(frame(8), RECEIPT);
        var later = raw(frame(8), RECEIPT.plusSeconds(10));
        assertNotEquals(first, later);
        assertEquals(first.ingressNanos(), later.ingressNanos());
        var e = event(word(184, 60, 1750000002), RECEIPT);
        assertEquals(RECEIPT, e.context().systemIngressTimestamp());
        assertEquals(RECEIPT, e.tick().systemIngressTimestamp());
        assertEquals(RECEIPT, e.tick().exchangeTimestamp());
        assertEquals(1750000002L, e.tick().wireObservation().fields().exchangeSeconds());
        assertEquals(TimestampSource.CLAMPED_SKEW, e.tick().timestampSource());
        assertEquals(TimestampSource.EXCHANGE_WIRE, tick(word(184, 60, 1750000001)).timestampSource());
        var fallback = tick(word(184, 60, 0));
        assertEquals(TimestampSource.LAST_TRADED_FALLBACK, fallback.timestampSource());
        assertEquals(fallback.lastTradedTimestamp(), fallback.exchangeTimestamp());
        assertEquals(0L, fallback.wireObservation().fields().exchangeSeconds());
        assertEquals(TimestampSource.MISSING, tick(ByteBuffer.wrap(word(184, 60, 0)).putInt(48, 0).array()).timestampSource());
        assertNull(tick(frame(28)).wireObservation().fields().exchangeSeconds());
        assertEquals(0L, tick(word(32, 28, 0)).wireObservation().fields().exchangeSeconds());
    }

    @Test
    void modesPresenceAndRestoration() {
        for (int n : new int[]{184, 44, 8, 184, 32, 28, 8, 188}) {
            var t = tick(frame(n));
            var w = t.wireObservation().fields();
            assertEquals(n, w.packetLength());
            assertEquals(n >= 184, t.marketDepth() != null);
            assertEquals(n >= 184, t.openInterest() != null);
            assertEquals(n >= 44, t.totalVolume() != null);
            assertEquals(n >= 44, t.averagePrice() != null);
            assertEquals(n != 8, w.dayOpen() != null);
            assertEquals(n == 28 || n == 32, w.indexChangeRaw() != null);
            assertEquals(n == 188 ? Integer.valueOf(-17) : null, w.extensionRaw());
        }
        assertEquals(0, tick(word(184, 48, 0)).openInterest());
        assertEquals(0, tick(word(44, 16, 0)).totalVolume());
        assertEquals(0, tick(word(44, 8, 0)).lastTradedQuantity());
    }

    @Test
    void unsupportedDoesNotRenumberSurvivors() {
        var b = ByteBuffer.allocate(2 + 6 + 8 + 12 + 32).putShort((short) 3);
        b.put(frame(8), 2, 10).putShort((short) 12).put(new byte[12]).put(frame(32), 2, 34);
        var packets = DECODER.decode(RawPacketEnvelope.wrap(b.array(), "fixture"));
        assertEquals(List.of(0, 2), packets.stream().map(q -> q.origin().packetIndex()).toList());
        assertEquals("fixture", packets.getLast().origin().connectionId());
    }

    @Test
    void ownershipAndSparseRanks() {
        var before = raw(frame(184), RECEIPT).depth();
        var a = before.buyLevels();
        var b = before.sellLevels();
        var copy = new RawMarketDepth(a, b);
        a[0] = b[0] = copy.buyLevels()[1] = copy.sellLevels()[1] = null;
        assertArrayEquals(before.buyLevels(), copy.buyLevels());
        assertArrayEquals(before.sellLevels(), copy.sellLevels());
        var normalized = tick(frame(184)).marketDepth();
        var bids = normalized.bids();
        var asks = normalized.asks();
        var other = new OrderBookDepth(bids, asks);
        bids[0] = asks[0] = other.bids()[1] = other.asks()[1] = null;
        assertTrue(normalized.sameLevels(other));
        var sparse = tick(ByteBuffer.wrap(frame(184)).putLong(80, 0).putInt(88, 0).array());
        assertEquals(DepthEntry.EMPTY, sparse.marketDepth().bids()[1]);
        assertEquals(22, sparse.marketDepth().bids()[2].quantity());
        assertEquals(0, tick(word(184, 64, 0)).marketDepth().bids()[0].quantity());
        assertEquals(2, tick(word(184, 64, 0)).marketDepth().bids()[0].orderCount());
    }

    @Test
    void exactUnitsAndDomains() {
        var t = tick(frame(184));
        assertEquals(257, t.instrumentToken());
        assertEquals(new BigDecimal("120.01"), t.lastPrice());
        assertEquals(new BigDecimal("114.51"), t.averagePrice());
        assertEquals(33, t.lastTradedQuantity());
        assertEquals(4500, t.totalVolume());
        assertEquals(300, t.totalBuyQuantity());
        assertEquals(301, t.totalSellQuantity());
        assertEquals(1500, t.openInterest());
        assertEquals(1800, t.oiDayHigh());
        assertEquals(1400, t.oiDayLow());
        assertEquals(1749999999, t.exchangeTimestamp().getEpochSecond());
        assertEquals(1749999988, t.lastTradedTimestamp().getEpochSecond());
        var w = t.wireObservation().fields();
        assertEquals(List.of("110.00","130.00","90.00","100.00"),
                List.of(w.dayOpen(), w.dayHigh(), w.dayLow(), w.close()).stream().map(BigDecimal::toPlainString).toList());
        for (int i = 0; i < 10; i++) {
            var level = (i < 5 ? t.marketDepth().bids() : t.marketDepth().asks())[i % 5];
            assertEquals(20 + i, level.quantity());
            assertEquals(i + 2, level.orderCount());
            assertEquals(BigDecimal.valueOf(i < 5 ? 12000 - i : 12000 + i, 2), level.price());
        }
        assertEquals(4294967295L, tick(word(184, 16, -1)).totalVolume());
        assertEquals(4294967295L, tick(word(184, 48, -1)).openInterest());
        assertEquals(65535, tick(ByteBuffer.wrap(frame(184)).putShort(76, (short) -1).array()).marketDepth().bids()[0].orderCount());
        for (int at : new int[]{8, 20, 24, 64}) {
            assertThrows(IllegalArgumentException.class, () -> tick(word(184, at, -1)));
        }
        assertThrows(IllegalArgumentException.class, () -> PRICE.toNormalizedPrice(-1, PriceScaleSpec.STANDARD_PAISE));
        assertThrows(ArithmeticException.class, () -> PRICE.toNormalizedPrice(1, PriceScaleSpec.CURRENCY_DERIVATIVES));
        assertEquals(new BigDecimal("1.0025"), PRICE.toNormalizedPrice(10025000, PriceScaleSpec.CURRENCY_DERIVATIVES));
    }

    @Test
    void versionAndSegmentScaleAreIndependentOfLot() {
        var version = java.util.UUID.fromString("11111111-1111-1111-1111-111111111111");
        for (String segment : List.of("NFO-FUT", "CDS-FUT", "BCD-FUT", "NCO-FUT")) {
            var instrument = new com.marketdata.instrument.model.Instrument(257, version, 1, "SYN", "SYN",
                    BigDecimal.ZERO, new BigDecimal("0.05"), 65, com.marketdata.instrument.model.InstrumentType.FUT,
                    segment, "TEST", true);
            var e = MAPPER.mapToNormalizedEvent(raw(word(8, 4, 10025000), RECEIPT), instrument, RECEIPT);
            assertEquals(version, e.tick().wireObservation().masterVersion());
            assertEquals(switch (segment) {
                case "NFO-FUT" -> "100250.00";
                case "CDS-FUT" -> "1.0025";
                default -> "1002.5000";
            }, e.tick().lastPrice().toPlainString());
        }
    }

    @Test
    void partialOrLatePacketCannotRefreshBook() {
        var provider = new InMemoryMarketObservationProvider();
        provider.onAccepted(event(frame(184), RECEIPT));
        var first = provider.latest(257).orElseThrow();
        assertEquals(1749999999L, first.observedAt().getEpochSecond());
        provider.onAccepted(event(frame(44), RECEIPT.plusSeconds(1)));
        provider.onAccepted(event(frame(8), RECEIPT.plusSeconds(2)));
        provider.onAccepted(event(word(184, 60, 1749999000), RECEIPT.plusSeconds(3)));
        assertSame(first, provider.latest(257).orElseThrow());
        provider.onAccepted(event(word(184, 60, 1750000004), RECEIPT.plusSeconds(4)));
        assertEquals(1750000004, provider.latest(257).orElseThrow().observedAt().getEpochSecond());
    }

    @ParameterizedTest
    @ValueSource(ints = {8, 28, 32, 44, 184, 188})
    void everyMarketWordChangesNormalizedJsonAndDedup(int n) throws Exception {
        var json = new JacksonConfig().objectMapper();
        var base = tick(frame(n));
        var dedup = new MemoryBoundedTickDeduplicator();
        dedup.recordAccepted(base);
        assertTrue(dedup.isDuplicate(event(frame(n), RECEIPT.plusSeconds(1)).tick()));
        for (int i = 0; i < n; i += 4) {
            byte[] bytes = frame(n);
            int last = i >= 64 && i < 184 && (i - 64) % 12 == 8 ? 1 : 3;
            bytes[4 + i + last] ^= 1;
            var changed = tick(bytes);
            assertFalse(dedup.isDuplicate(changed), "offset " + i);
            var serialized = json.writeValueAsBytes(changed);
            assertNotEquals(json.valueToTree(base), json.readTree(serialized), "offset " + i);
            var restored = json.readValue(serialized, NormalizedTick.class);
            assertEquals(json.valueToTree(changed), json.valueToTree(restored));
        }
    }

    @org.junit.jupiter.api.Test
    void mixedPacketLedgerWithUnsupportedNeighbourAndReplay() throws Exception {
        var master=new java.util.UUID(12,34);
        var generation=new java.util.UUID(56,78);
        int[] widths={32,28,44,184,184,184,188,8};
        int[] tokens={265,521,257,258,514,770,1026,514};
        var types=List.of(InstrumentType.INDEX,InstrumentType.INDEX,InstrumentType.EQ,InstrumentType.FUT,
                InstrumentType.CE,InstrumentType.PE,InstrumentType.CE,InstrumentType.CE);
        var lines=new java.util.ArrayList<String>();
        lines.add("provider,generation,frame,packet,component,master,token,width,scale,price,ltq,avg,volume,buy,sell,oi,oiHigh,oiLow,open,high,low,close,change,extension,exchange,lastTrade,receiptNs,clock,depth");
        var json=new JacksonConfig().objectMapper();
        var random=new java.util.Random(20261224);
        for (int i=1;i<=1250;i++) {
            var b=ByteBuffer.allocate(1600).putShort((short)9);
            for (int j=0;j<8;j++) {
                if (j==4) b.putShort((short)12).put(new byte[12]);
                int length=widths[j];
                var bytes=ByteBuffer.wrap(frame(length));
                bytes.putInt(4,tokens[j]).putInt(8,12000+random.nextInt(12));
                if (length>=44) bytes.putInt(20,i%11==0?0:i+100);
                if (length>=184) bytes.putInt(52,i%7==0?0:1400+j);
                b.put(bytes.array(),2,length+2);
            }
            var in=new RawPacketEnvelope(b.array(),0,b.position(),i,RECEIPT.plusNanos(i),"offline",
                    new com.marketdata.observation.Delivery.Capture(generation,i));
            var quotes=DECODER.decode(in);
            assertEquals(8,quotes.size());
            assertTrue(DECODER.decode(new RawPacketEnvelope(b.array(),0,b.position()-1,i,RECEIPT,"offline")).isEmpty());
            var again=DECODER.decode(in);
            for (int j=0;j<8;j++) {
                var instrument=new Instrument(tokens[j],master,1,"SYN"+tokens[j],"SYN",BigDecimal.ZERO,
                        new BigDecimal("0.05"),1,types.get(j),j<2?"INDICES":j==2?"NSE":j==3?"NFO-FUT":"NFO-OPT",
                        j<3?"NSE":"NFO",true);
                var t=MAPPER.mapToNormalizedEvent(quotes.get(j),instrument,in.ingressTimestamp()).tick();
                // Depth levels are arrays. Record.equals compares their object identities.
                var replayed=MAPPER.mapToNormalizedEvent(again.get(j),instrument,in.ingressTimestamp()).tick();
                assertArrayEquals(json.writeValueAsBytes(t),json.writeValueAsBytes(replayed));
                var evidence=t.wireObservation();
                var d=evidence.delivery();
                assertEquals(i,d.frame());
                assertEquals(j<4?j:j+1,d.packet());
                assertEquals(tokens[j],t.instrumentToken());
                assertEquals(master,evidence.masterVersion());
                assertEquals(in.ingressTimestamp(),t.systemIngressTimestamp());
                var w=evidence.fields();
                var depth=new java.util.StringJoiner("/");
                if (t.marketDepth()!=null) for(var side:List.of(t.marketDepth().bids(),t.marketDepth().asks()))
                    for(var level:side)depth.add(level.quantity()+":"+level.price()+":"+level.orderCount());
                Object[] row={d.provider(),d.generation(),d.frame(),d.packet(),d.component(),evidence.masterVersion(),
                        t.instrumentToken(),w.packetLength(),w.divisorPowerOfTen(),t.lastPrice(),t.lastTradedQuantity(),
                        t.averagePrice(),t.totalVolume(),t.totalBuyQuantity(),t.totalSellQuantity(),t.openInterest(),
                        t.oiDayHigh(),t.oiDayLow(),w.dayOpen(),w.dayHigh(),w.dayLow(),w.close(),w.indexChangeRaw(),
                        w.extensionRaw(),w.exchangeSeconds(),w.lastTradeSeconds(),t.systemIngressTimestamp().getNano(),
                        t.timestampSource(),depth};
                lines.add(java.util.Arrays.stream(row).map(String::valueOf).collect(java.util.stream.Collectors.joining(",")));
            }
        }
        assertEquals(10001,lines.size());
        java.nio.file.Files.write(java.nio.file.Path.of("target","custody-packets.csv"),lines);
        System.out.println("D2 KITE frames=1250 packets=11250 unsupported=1250 valid=10000 replay=10000 truncated=1250");
    }
}
