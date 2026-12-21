package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.metrics.MicrometerIngestionMetrics;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KiteBinaryPacketDecoderTest {

    private final KiteBinaryPacketDecoder decoder = new KiteBinaryPacketDecoder();

    @Test
    void decodesLtpPacket() {
        RawQuotePacket packet = decode(singlePacket(ltpPacket(12345, 98765))).getFirst();

        assertEquals(98765L, packet.instrumentToken());
        assertEquals(RawTickType.LTP, packet.tickType());
        assertEquals(12345L, packet.lastPricePaise());
        assertNull(packet.exchangeTimestamp());
    }

    @Test
    void decodesQuotePacket() {
        ByteBuffer packet = ByteBuffer.allocate(44).order(ByteOrder.BIG_ENDIAN);
        packet.putInt(123).putInt(45678).putInt(10).putInt(45000).putInt(800)
                .putInt(300).putInt(250).putInt(40000).putInt(50000)
                .putInt(39000).putInt(41000);

        RawQuotePacket decoded = decode(singlePacket(packet.array())).getFirst();

        assertEquals(RawTickType.QUOTE, decoded.tickType());
        assertEquals(45678L, decoded.lastPricePaise());
        assertEquals(10, decoded.lastTradedQuantity());
        assertEquals(800L, decoded.volumeTraded());
        assertEquals(50000L, decoded.highPricePaise());
    }

    @Test
    void decodesFullPacketAndDepth() {
        long exchangeSeconds = 1_767_000_000L;
        RawQuotePacket decoded = decode(singlePacket(fullPacket(exchangeSeconds))).getFirst();

        assertEquals(RawTickType.FULL_OI, decoded.tickType());
        assertEquals(12345L, decoded.lastPricePaise());
        assertEquals(750L, decoded.volumeTraded());
        assertEquals(900L, decoded.openInterest());
        assertEquals(Instant.ofEpochSecond(exchangeSeconds), decoded.exchangeTimestamp());
        // Task 2.17: the wire's distinct last-traded timestamp (embedded as 1_766_999_900 in
        // fullPacket(), earlier than exchangeSeconds) must be preserved separately, not discarded
        // in favour of the exchange timestamp when both are present on the wire.
        assertEquals(Instant.ofEpochSecond(1_766_999_900L), decoded.lastTradedTimestamp());
        assertEquals(5, decoded.depth().buyLevels().length);
        assertEquals(12, decoded.depth().buyLevels()[0].quantity());
        assertEquals(12300L, decoded.depth().buyLevels()[0].priceInPaise());
        assertEquals(2, decoded.depth().buyLevels()[0].orders());
    }

    @Test
    void exchangeTimestampIsNullAtDecoderLevelWhenAbsentOnWireWhileLastTradedTimestampIsPreserved() {
        // Part 5 (Prompt 5 of 5) / E1, closes KI-62: the decoder must no longer substitute the
        // last-traded timestamp for an absent exchange timestamp itself -- doing so made the
        // substitution indistinguishable from a genuine wire-sourced exchange timestamp by the
        // time ExchangeTimestampNormalizer labeled its source. The decoder now faithfully
        // reports exchangeSeconds=0 (absent on the wire) as a null exchangeTimestamp; the
        // fallback-to-last-traded-timestamp substitution (with its correct
        // TimestampSource.LAST_TRADED_FALLBACK label) now happens downstream in
        // ExchangeTimestampNormalizer, see ExchangeTimestampNormalizerTest.
        RawQuotePacket decoded = decode(singlePacket(fullPacket(0L))).getFirst();

        assertNull(decoded.exchangeTimestamp());
        assertEquals(Instant.ofEpochSecond(1_766_999_900L), decoded.lastTradedTimestamp());
    }

    @Test
    void decodesIndexQuoteWithExchangeTimestamp() {
        long exchangeSeconds = 1_767_000_100L;
        ByteBuffer packet = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        packet.putInt(456).putInt(10000).putInt(11000).putInt(9000)
                .putInt(9500).putInt(9700).putInt(200).putInt((int) exchangeSeconds);

        RawQuotePacket decoded = decode(singlePacket(packet.array())).getFirst();

        assertEquals(RawTickType.INDEX_QUOTE, decoded.tickType());
        assertEquals(11000L, decoded.highPricePaise());
        assertEquals(Instant.ofEpochSecond(exchangeSeconds), decoded.exchangeTimestamp());
    }

    @Test
    void fullTradablesAndIndexFramesPreserveOnlyFieldsPresentOnTheWire() {
        long seconds = 1_767_000_100L;
        var normalizer = new com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer();
        var prices = new com.marketdata.normalization.unit.SegmentPriceUnitConverter();
        var mapper = new com.marketdata.normalization.mapper.DefaultTickNormalizationMapper(prices,
                new com.marketdata.normalization.unit.VolumeAndOiNormalizer(), normalizer,
                new com.marketdata.normalization.mapper.DepthNormalizationMapper(prices));
        var ingress = Instant.ofEpochSecond(seconds + 1);
        var spot = indexFrame(21, 2_500_000, seconds);
        var vix = indexFrame(22, 1_500, seconds);
        byte[] option = fullPacket(seconds);
        byte[] future = fullPacket(seconds).clone();
        ByteBuffer.wrap(future).putInt(23);
        var packets = decode(frame(spot, vix, option, future));
        assertEquals(4, packets.size());
        for (var raw : packets) {
            var tick = mapper.mapToNormalizedEvent(raw, null, ingress).tick();
            assertEquals(Instant.ofEpochSecond(seconds), tick.exchangeTimestamp());
            assertEquals(com.marketdata.normalization.model.TimestampSource.EXCHANGE_WIRE, tick.timestampSource());
            if (raw.tickType() == RawTickType.INDEX_QUOTE) {
                assertNull(tick.totalVolume());
                assertNull(tick.openInterest());
                assertNull(tick.marketDepth());
            } else {
                assertEquals(750L, tick.totalVolume());
                assertEquals(900L, tick.openInterest());
                assertEquals("123.00", tick.marketDepth().bids()[0].price().toPlainString());
                org.junit.jupiter.api.Assertions.assertTrue(tick.marketDepth().asks()[0].price().signum() > 0);
            }
        }
        for (var raw : decode(frame(java.util.Arrays.copyOf(spot, 28), java.util.Arrays.copyOf(option, 44)))) {
            var tick = mapper.mapToNormalizedEvent(raw, null, ingress).tick();
            assertEquals(com.marketdata.normalization.model.TimestampSource.MISSING, tick.timestampSource());
            assertNull(tick.exchangeTimestamp());
            assertNull(tick.openInterest());
            assertNull(tick.marketDepth());
        }
    }

    private static byte[] indexFrame(int token, int lastPrice, long exchangeSeconds) {
        return ByteBuffer.allocate(32).putInt(token).putInt(lastPrice).putInt(lastPrice)
                .putInt(lastPrice).putInt(lastPrice).putInt(lastPrice).putInt(0).putInt((int) exchangeSeconds).array();
    }

    @Test
    void decodesMultiplePacketsFromOneFrame() {
        List<RawQuotePacket> decoded = decode(frame(ltpPacket(100, 1), ltpPacket(200, 2)));

        assertEquals(2, decoded.size());
        assertEquals(1L, decoded.get(0).instrumentToken());
        assertEquals(2L, decoded.get(1).instrumentToken());
    }

    @Test
    void ignoresOneByteHeartbeatPayload() {
        assertEquals(List.of(), decode(new byte[]{0}));
    }

    @Test
    void ignoresMalformedTruncatedPacket() {
        byte[] truncated = new byte[]{0, 1, 0, 8, 0, 0};

        assertEquals(List.of(), decode(truncated));
    }

    @Test
    void unrecognizedPacketLengthInMiddleOfFrameDoesNotCorruptAdjacentValidPackets() {
        // A 12-byte sub-packet (token + 2 unexpected ints) does not match any known
        // Kite packet length (8/28/32/44/184/188), so it must be skipped without
        // throwing and without discarding the valid LTP packets before/after it.
        byte[] unknownLengthPacket = ByteBuffer.allocate(12).order(ByteOrder.BIG_ENDIAN)
                .putInt(999).putInt(1).putInt(2).array();

        List<RawQuotePacket> decoded = decode(frame(ltpPacket(100, 1), unknownLengthPacket, ltpPacket(200, 2)));

        assertEquals(2, decoded.size());
        assertEquals(1L, decoded.get(0).instrumentToken());
        assertEquals(100L, decoded.get(0).lastPricePaise());
        assertEquals(2L, decoded.get(1).instrumentToken());
        assertEquals(200L, decoded.get(1).lastPricePaise());
    }

    @Test
    void rejectsDeclaredPairWithOnlyOnePacket() {
        var hex = java.util.HexFormat.of();
        assertEquals(1, decode(hex.parseHex("000100080000000100000064")).size());
        assertEquals(0, decode(hex.parseHex("000200080000000100000064")).size());
    }

    @Test
    void structuralFailuresAreCountedOncePerFrameAndNeverAsUnsupported() {
        var registry = new SimpleMeterRegistry();
        var measured = new KiteBinaryPacketDecoder(new MicrometerIngestionMetrics(registry));
        var hex = java.util.HexFormat.of();
        for (String invalid : List.of("0000", "ffff", "00010000", "0001000701020304050607",
                "00020008000000010000006400", "000200080000000100000064000800",
                "00010008000000010000006400", "00010008000000010000006400080000000100000064")) {
            assertEquals(List.of(), measured.decode(RawPacketEnvelope.wrap(hex.parseHex(invalid), "test")));
        }
        assertEquals(8, registry.get("marketdata.ingestion.packets.corrupt").counter().count());
        assertEquals(1, registry.get("marketdata.ingestion.packets.corrupt.reasons")
                .tag("reason", "TRUNCATED_PACKET").counter().count());
        assertEquals(List.of(), measured.decode(RawPacketEnvelope.wrap(new byte[]{0}, "test")));
        var mixed = frame(ltpPacket(100, 1), new byte[12], ltpPacket(200, 2));
        assertEquals(List.of(1L, 2L), measured.decode(RawPacketEnvelope.wrap(mixed, "test"))
                .stream().map(RawQuotePacket::instrumentToken).toList());
        assertEquals(1, registry.get("marketdata.ingestion.packets.unsupported").counter().count());
        assertEquals(8, registry.get("marketdata.ingestion.packets.corrupt").counter().count());
    }

    @Test
    void everyTruncatedPrefixOfMixedFrameIsEmptyAndNextFrameIsIntact() {
        byte[] valid = frame(ltpPacket(7, 4), fullPacket(1234), ltpPacket(9, 4));
        for (int length = 1; length < valid.length; length++) {
            // Deliberately leave the remaining bytes accessible outside the envelope slice.
            assertEquals(List.of(), decoder.decode(new RawPacketEnvelope(valid, 0, length, 17, Instant.EPOCH, "test")));
        }
        assertEquals(List.of(7L, 12345L, 9L), decode(valid).stream().map(RawQuotePacket::lastPricePaise).toList());
    }

    @Test
    void verifiesSliceBoundsAndKeepsIngressAndCompatibilityFields() {
        byte[] full = fullPacket(1_767_000_000);
        byte[] valid = frame(Arrays.copyOf(indexFrame(91, 1000, 123), 28), Arrays.copyOf(full, 188), full);
        byte[] data = ByteBuffer.allocate(valid.length + 9).position(5).put(valid).array();
        for (int[] bad : new int[][]{{-1, 1}, {0, 0}, {0, -1}, {5, data.length}, {Integer.MAX_VALUE, 3},
                {4, Integer.MAX_VALUE}}) {
            assertThrows(IllegalArgumentException.class, () -> new RawPacketEnvelope(
                    data, bad[0], bad[1], 17, Instant.EPOCH, "test"));
            assertEquals(KiteFrameParser.Fault.INVALID_SLICE, KiteFrameParser.validate(data, bad[0], bad[1]));
        }
        var envelope = new RawPacketEnvelope(data, 5, valid.length, 17, Instant.EPOCH, "test");
        assertEquals(3, new KiteFrameParser().extractHeader(data, 5, valid.length).packetCount());
        var packets = decoder.decode(envelope);
        assertEquals(3, packets.size());
        assertEquals(RawTickType.INDEX_QUOTE, packets.getFirst().tickType());
        assertNull(packets.getFirst().exchangeTimestamp());
        for (var packet : packets.subList(1, 3)) {
            assertEquals(17, packet.ingressNanos());
            assertEquals(12345, packet.lastPricePaise());
            assertEquals(900, packet.openInterest());
            assertEquals(1000, packet.openInterestDayHigh());
            assertEquals(800, packet.openInterestDayLow());
            assertEquals(Instant.ofEpochSecond(1_766_999_900), packet.lastTradedTimestamp());
            assertEquals(Instant.ofEpochSecond(1_767_000_000), packet.exchangeTimestamp());
            assertEquals(11, packet.depth().sellLevels()[4].orders());
        }
    }

    private List<RawQuotePacket> decode(byte[] payload) {
        return decoder.decode(RawPacketEnvelope.wrap(payload, "test-connection"));
    }

    private static byte[] ltpPacket(int pricePaise, int token) {
        return ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN)
                .putInt(token).putInt(pricePaise).array();
    }

    private static byte[] fullPacket(long exchangeSeconds) {
        ByteBuffer packet = ByteBuffer.allocate(184).order(ByteOrder.BIG_ENDIAN);
        packet.putInt(789);
        packet.putInt(12345).putInt(12).putInt(12000).putInt(750)
                .putInt(400).putInt(350).putInt(11000).putInt(13000)
                .putInt(10000).putInt(10500);
        packet.putInt(1_766_999_900).putInt(900).putInt(1000).putInt(800)
                .putInt((int) exchangeSeconds);
        for (int i = 0; i < 10; i++) {
            packet.putInt(i < 5 ? 12 + i : 20 + i);
            packet.putInt(12300 + i);
            packet.putShort((short) (2 + i));
            packet.putShort((short) 0);
        }
        return packet.array();
    }

    private static byte[] singlePacket(byte[] packet) {
        return frame(packet);
    }

    private static byte[] frame(byte[]... packets) {
        int frameLength = 2;
        for (byte[] packet : packets) {
            frameLength += 2 + packet.length;
        }
        ByteBuffer frame = ByteBuffer.allocate(frameLength).order(ByteOrder.BIG_ENDIAN);
        frame.putShort((short) packets.length);
        for (byte[] packet : packets) {
            frame.putShort((short) packet.length).put(packet);
        }
        return frame.array();
    }
}
