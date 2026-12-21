package com.marketdata.ingestion.parser;

import com.marketdata.ingestion.metrics.IngestionMetricsRecorder;
import com.marketdata.ingestion.model.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Component
public class KiteBinaryPacketDecoder implements PacketDecoder {

    private static final Logger log = LoggerFactory.getLogger(KiteBinaryPacketDecoder.class);

    private static final int INDEX_FULL_BYTES = 32;
    private static final int FULL_184_BYTES = 184;
    private static final int FULL_188_BYTES = 188;

    private final IngestionMetricsRecorder metrics;

    public KiteBinaryPacketDecoder() {
        this(null);
    }

    @Autowired
    public KiteBinaryPacketDecoder(IngestionMetricsRecorder metrics) {
        this.metrics = metrics;
    }

    @Override
    public List<RawQuotePacket> decode(RawPacketEnvelope envelope) {
        var fault = envelope == null ? KiteFrameParser.Fault.INVALID_SLICE
                : KiteFrameParser.validate(envelope.payload(), envelope.offset(), envelope.length());
        if (fault != null) {
            if (metrics != null) metrics.recordPacketCorrupt(fault.name());
            log.warn("Rejected malformed Kite frame: {}", fault);
            return Collections.emptyList();
        }
        if (envelope.length() == 1) return Collections.emptyList();

        ByteBuffer buffer = ByteBuffer.wrap(envelope.payload(), envelope.offset(), envelope.length())
                .order(ByteOrder.BIG_ENDIAN);
        int count = Short.toUnsignedInt(buffer.getShort());
        List<RawQuotePacket> packets = new ArrayList<>(count);
        int end = buffer.limit();
        for (int i = 0; i < count; i++) {
            int length = Short.toUnsignedInt(buffer.getShort());
            int next = buffer.position() + length;
            buffer.limit(next);
            RawQuotePacket packet = parseSinglePacket(buffer, length, envelope, i);
            if (packet != null) packets.add(packet);
            buffer.limit(end).position(next);
        }
        return packets;
    }

    private RawQuotePacket parseSinglePacket(ByteBuffer buf, int packetLength, RawPacketEnvelope frame, int index) {
        int start = buf.position();
        long instrumentToken = buf.getInt() & 0xFFFFFFFFL;
        RawTickType tickType = RawTickType.fromLength(packetLength);

        // Absolute reads within the already validated packet. Preserve signed bits, never infer a percentage.
        KitePacketOrigin origin = new KitePacketOrigin(frame.ingressTimestamp(), frame.connectionId(), index,
                packetLength, tickType == RawTickType.INDEX_QUOTE ? buf.getInt(start + 24) : null,
                packetLength == FULL_188_BYTES ? buf.getInt(start + FULL_184_BYTES) : null,
                frame.capture().packet("KITE", index));
        return switch (tickType) {
            case LTP -> parseLtpPacket(buf, instrumentToken, frame.ingressNanos(), origin);
            case INDEX_QUOTE -> parseIndexQuotePacket(buf, instrumentToken, packetLength, frame.ingressNanos(), origin);
            case QUOTE -> parseQuotePacket(buf, instrumentToken, frame.ingressNanos(), origin);
            case FULL_68 -> parseFullPacket(buf, instrumentToken, packetLength, RawTickType.FULL_68, frame.ingressNanos(), origin);
            case FULL_OI -> parseFullPacket(buf, instrumentToken, packetLength, RawTickType.FULL_OI, frame.ingressNanos(), origin);
            case UNKNOWN -> {
                if (metrics != null) metrics.recordUnsupportedPacket();
                log.warn("Skipped unsupported Kite packet length {}", packetLength);
                yield null;
            }
        };
    }

    private RawQuotePacket parseLtpPacket(ByteBuffer buf, long token, long ingressNanos, KitePacketOrigin origin) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        return new RawQuotePacket(
                token, RawTickType.LTP, ltpPaise, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, null, null, null, ingressNanos, origin
        );
    }

    private RawQuotePacket parseIndexQuotePacket(ByteBuffer buf, long token, int length, long ingressNanos, KitePacketOrigin origin) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;
        buf.position(buf.position() + Integer.BYTES); // change already retained in origin
        Instant exchangeTime = null;
        if (length >= INDEX_FULL_BYTES && buf.remaining() >= 4) {
            long exchangeSecs = buf.getInt() & 0xFFFFFFFFL;
            if (exchangeSecs > 0) {
                exchangeTime = Instant.ofEpochSecond(exchangeSecs);
            }
        }

        return new RawQuotePacket(
                token, RawTickType.INDEX_QUOTE, ltpPaise, 0, 0, 0, 0, 0,
                openPaise, highPaise, lowPaise, closePaise, 0, 0, 0, exchangeTime, null, null, ingressNanos, origin
        );
    }

    private RawQuotePacket parseQuotePacket(ByteBuffer buf, long token, long ingressNanos, KitePacketOrigin origin) {
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        int lastQty = buf.getInt();
        long avgPricePaise = buf.getInt() & 0xFFFFFFFFL;
        long volume = buf.getInt() & 0xFFFFFFFFL;
        int totalBuyQty = buf.getInt();
        int totalSellQty = buf.getInt();
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;

        return new RawQuotePacket(
                token, RawTickType.QUOTE, ltpPaise, lastQty, avgPricePaise, volume,
                totalBuyQty, totalSellQty, openPaise, highPaise, lowPaise, closePaise,
                0, 0, 0, null, null, null, ingressNanos, origin
        );
    }

    /**
     * Authoritative Kite Connect v3 Binary Wire Layout for Tradable FULL Packet (184 / 188 bytes):
     * Bytes 0..3    : instrumentToken (already read)
     * Bytes 4..7    : lastPrice (paise)
     * Bytes 8..11   : lastTradedQuantity
     * Bytes 12..15  : averageTradedPrice (paise)
     * Bytes 16..19  : volumeTraded
     * Bytes 20..23  : totalBuyQuantity
     * Bytes 24..27  : totalSellQuantity
     * Bytes 28..31  : openPrice (paise)
     * Bytes 32..35  : highPrice (paise)
     * Bytes 36..39  : lowPrice (paise)
     * Bytes 40..43  : closePrice (paise)
     * Bytes 44..47  : lastTradedTimestamp (epoch seconds)
     * Bytes 48..51  : openInterest
     * Bytes 52..55  : openInterestDayHigh
     * Bytes 56..59  : openInterestDayLow
     * Bytes 60..63  : exchangeTimestamp (epoch seconds)
     * Bytes 64..183 : 10 Market Depth entries (5 Bids, 5 Asks) * 12 bytes each = 120 bytes
     * (Optional Bytes 184..187: 4 trailing extension bytes if 188-byte frame)
     */
    private RawQuotePacket parseFullPacket(
            ByteBuffer buf,
            long token,
            int packetLength,
            RawTickType resolvedTickType,
            long ingressNanos, KitePacketOrigin origin
    ) {
        // 1. Read 40 bytes of Quote fields (Bytes 4..43)
        long ltpPaise = buf.getInt() & 0xFFFFFFFFL;
        int lastQty = buf.getInt();
        long avgPricePaise = buf.getInt() & 0xFFFFFFFFL;
        long volume = buf.getInt() & 0xFFFFFFFFL;
        int totalBuyQty = buf.getInt();
        int totalSellQty = buf.getInt();
        long openPaise = buf.getInt() & 0xFFFFFFFFL;
        long highPaise = buf.getInt() & 0xFFFFFFFFL;
        long lowPaise = buf.getInt() & 0xFFFFFFFFL;
        long closePaise = buf.getInt() & 0xFFFFFFFFL;

        // 2. Read lastTradedTimestamp (Bytes 44..47)
        long lastTradedSecs = buf.getInt() & 0xFFFFFFFFL;

        // 3. Read Open Interest fields BEFORE Market Depth as per Kite wire spec (Bytes 48..59)
        long oi = buf.getInt() & 0xFFFFFFFFL;
        long oiHigh = buf.getInt() & 0xFFFFFFFFL;
        long oiLow = buf.getInt() & 0xFFFFFFFFL;

        // 4. Read exchangeTimestamp (Bytes 60..63)
        long exchangeSecs = buf.getInt() & 0xFFFFFFFFL;
        // Task 2.17 fix: previously the last-traded timestamp was discarded whenever a genuine
        // exchange timestamp was also present (effectiveSecs = exchangeSecs > 0 ? exchangeSecs :
        // lastTradedSecs), silently losing a distinct, independently useful observation. Both wire
        // fields are now preserved as separate values and never again dropped once present.
        //
        // Part 5 (Prompt 5 of 5) / E1, closes KI-62: this decoder no longer bakes the
        // last-traded-timestamp fallback into exchangeTime itself -- doing so made a purely
        // substituted value indistinguishable from a genuine wire-sourced exchange timestamp by
        // the time ExchangeTimestampNormalizer saw it, causing it to always (and incorrectly)
        // label the substitution TimestampSource.EXCHANGE_WIRE. exchangeTime now faithfully
        // reflects only what the wire actually carried (null when exchangeSecs is absent); the
        // fallback-to-last-traded-timestamp substitution, and its correct
        // TimestampSource.LAST_TRADED_FALLBACK label, is now performed downstream by
        // ExchangeTimestampNormalizer, which has visibility into both raw values. The resulting
        // effective exchangeTimestamp value reaching NormalizedTick is unchanged for existing
        // consumers -- only its provenance label changes.
        Instant exchangeTime = exchangeSecs > 0 ? Instant.ofEpochSecond(exchangeSecs) : null;
        Instant lastTradedTime = lastTradedSecs > 0 ? Instant.ofEpochSecond(lastTradedSecs) : null;

        // 5. Read 120 bytes of Market Depth (Bytes 64..183)
        RawMarketDepth depth = parseMarketDepth(buf);

        // 6. Skip any trailing extension bytes if 188-byte packet (Bytes 184..187)
        if (packetLength > FULL_184_BYTES && buf.remaining() > 0) {
            buf.position(buf.position() + buf.remaining());
        }

        // Note: We emit RawTickType.FULL_OI whenever OI is present so downstream VolumeAndOiNormalizer preserves OI
        RawTickType effectiveType = (packetLength == FULL_184_BYTES || packetLength == FULL_188_BYTES)
                ? RawTickType.FULL_OI
                : resolvedTickType;

        return new RawQuotePacket(
                token, effectiveType,
                ltpPaise, lastQty, avgPricePaise, volume, totalBuyQty, totalSellQty,
                openPaise, highPaise, lowPaise, closePaise, oi, oiHigh, oiLow,
                exchangeTime, lastTradedTime, depth, ingressNanos, origin
        );
    }

    private RawMarketDepth parseMarketDepth(ByteBuffer buf) {
        RawDepthLevel[] bids = new RawDepthLevel[5];
        for (int i = 0; i < 5; i++) {
            int qty = buf.getInt();
            long pricePaise = buf.getInt() & 0xFFFFFFFFL;
            int orders = buf.getShort() & 0xFFFF;
            buf.getShort(); // Consume 2-byte alignment padding explicitly (12 bytes total per depth entry)
            bids[i] = new RawDepthLevel(qty, pricePaise, orders);
        }

        RawDepthLevel[] asks = new RawDepthLevel[5];
        for (int i = 0; i < 5; i++) {
            int qty = buf.getInt();
            long pricePaise = buf.getInt() & 0xFFFFFFFFL;
            int orders = buf.getShort() & 0xFFFF;
            buf.getShort(); // Consume 2-byte alignment padding explicitly (12 bytes total per depth entry)
            asks[i] = new RawDepthLevel(qty, pricePaise, orders);
        }

        return new RawMarketDepth(bids, asks);
    }
}