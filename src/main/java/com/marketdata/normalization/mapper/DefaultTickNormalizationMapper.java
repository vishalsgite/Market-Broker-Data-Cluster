package com.marketdata.normalization.mapper;

import com.marketdata.common.models.NormalizedTick;
import com.marketdata.common.models.OrderBookDepth;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.model.RawTickType;
import com.marketdata.instrument.model.Instrument;
import com.marketdata.normalization.model.EnrichedNormalizedEvent;
import com.marketdata.normalization.model.NormalizationContext;
import com.marketdata.normalization.model.PriceScaleSpec;
import com.marketdata.normalization.timestamp.TimestampNormalizer;
import com.marketdata.normalization.timestamp.TimestampNormalizer.ResolvedTimestamp;
import com.marketdata.normalization.unit.PriceUnitConverter;
import com.marketdata.normalization.unit.VolumeAndOiNormalizer;
import org.springframework.stereotype.Component;

import com.marketdata.common.models.WireObservation;
import java.math.BigDecimal;
import java.time.Instant;

@Component
public class DefaultTickNormalizationMapper implements TickNormalizationMapper {

    private final PriceUnitConverter priceConverter;
    private final VolumeAndOiNormalizer volumeNormalizer;
    private final TimestampNormalizer timestampNormalizer;
    private final DepthNormalizationMapper depthMapper;

    public DefaultTickNormalizationMapper(
            PriceUnitConverter priceConverter,
            VolumeAndOiNormalizer volumeNormalizer,
            TimestampNormalizer timestampNormalizer,
            DepthNormalizationMapper depthMapper
    ) {
        this.priceConverter = priceConverter;
        this.volumeNormalizer = volumeNormalizer;
        this.timestampNormalizer = timestampNormalizer;
        this.depthMapper = depthMapper;
    }

    @Override
    public EnrichedNormalizedEvent mapToNormalizedEvent(
            RawQuotePacket rawPacket,
            Instrument resolvedInstrument,
            Instant systemIngressTime
    ) {
        RawTickType tickType = rawPacket.tickType();
        var origin = rawPacket.origin();
        if (origin != null) {
            systemIngressTime = java.util.Objects.requireNonNull(origin.receivedAt(), "Missing Kite receipt time");
        }
        PriceScaleSpec scaleSpec = priceConverter.resolveScaleSpec(resolvedInstrument);

        ResolvedTimestamp resolvedTs = timestampNormalizer.normalizeTimestamp(
                rawPacket.exchangeTimestamp(),
                rawPacket.lastTradedTimestamp(),
                systemIngressTime,
                tickType
        );

        NormalizationContext context = new NormalizationContext(
                rawPacket.instrumentToken(),
                resolvedInstrument,
                scaleSpec,
                resolvedTs.systemIngressTimestamp(),
                resolvedTs.exchangeTimestamp(),
                resolvedTs.source(),
                rawPacket.ingressNanos()
        );

        BigDecimal lastPrice = priceConverter.toNormalizedPrice(rawPacket.lastPricePaise(), scaleSpec);

        // R-final (data quality audit): averageTradedPrice and the daily OHLC fields are not
        // present on the wire for every Kite tick mode -- LTP packets (8 bytes) carry only
        // lastPrice, and INDEX_QUOTE packets do not carry averageTradedPrice. The decoder fills
        // the absent fields with a raw 0 placeholder (not a genuine exchange-reported price of
        // zero). Previously that 0 was unconditionally run through toNormalizedPrice(), which
        // resolves <= 0 raw values to BigDecimal.ZERO rather than null, fabricating e.g.
        // "previousClose: 0.00" for LTP ticks. Because the Redis quote cache fully replaces the
        // previous snapshot on any newer-timestamped update (see RedisQuoteCacheWriter), a later
        // LTP tick could silently overwrite correct previously-cached OHLC values with these
        // fabricated zeros. This mirrors the "explicitly missing, not zero" discipline
        // VolumeAndOiNormalizer already applies to volume/OI/quantity fields for the same tick
        // types (see KiteBinaryPacketDecoder's parseLtpPacket/parseIndexQuotePacket/parseQuotePacket).
        boolean hasAveragePrice = tickType == RawTickType.QUOTE || tickType == RawTickType.FULL_68
                || tickType == RawTickType.FULL_OI;
        boolean hasDailyOhlc = tickType != RawTickType.LTP;

        BigDecimal averagePrice = hasAveragePrice
                ? priceConverter.toNormalizedPrice(rawPacket.averageTradedPricePaise(), scaleSpec)
                : null;
        BigDecimal openPrice = hasDailyOhlc
                ? priceConverter.toNormalizedPrice(rawPacket.openPricePaise(), scaleSpec)
                : null;
        BigDecimal highPrice = hasDailyOhlc
                ? priceConverter.toNormalizedPrice(rawPacket.highPricePaise(), scaleSpec)
                : null;
        BigDecimal lowPrice = hasDailyOhlc
                ? priceConverter.toNormalizedPrice(rawPacket.lowPricePaise(), scaleSpec)
                : null;
        BigDecimal closePrice = hasDailyOhlc
                ? priceConverter.toNormalizedPrice(rawPacket.closePricePaise(), scaleSpec)
                : null;

        Integer lastTradedQty = volumeNormalizer.normalizeLastTradedQuantity(rawPacket.lastTradedQuantity(), tickType);
        Long cumulativeVolume = volumeNormalizer.normalizeCumulativeVolume(rawPacket.volumeTraded(), tickType);
        Long openInterest = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterest(), tickType);
        Long oiHigh = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterestDayHigh(), tickType);
        Long oiLow = volumeNormalizer.normalizeOpenInterest(rawPacket.openInterestDayLow(), tickType);
        Integer totalBuyQty = volumeNormalizer.normalizeOrderBookTotalQuantity(rawPacket.totalBuyQuantity(), tickType);
        Integer totalSellQty = volumeNormalizer.normalizeOrderBookTotalQuantity(rawPacket.totalSellQuantity(), tickType);

        OrderBookDepth orderBookDepth = depthMapper.mapDepth(rawPacket.depth(), scaleSpec);

        WireObservation wire = null;
        if (origin != null) {
            int size = origin.packetLength();
            boolean full = size == 184 || size == 188;
            wire = new WireObservation("KITE_V3", resolvedInstrument == null ? null : resolvedInstrument.versionId(),
                    origin.packetIndex(), new WireObservation.Fields(size, scaleSpec.divisorPowerOfTen(),
                    openPrice, highPrice, lowPrice, closePrice, origin.indexChangeRaw(),
                    full || size == 32 ? secondsOrZero(rawPacket.exchangeTimestamp()) : null,
                    full ? secondsOrZero(rawPacket.lastTradedTimestamp()) : null, origin.extensionRaw()), origin.delivery());
        }

        NormalizedTick normalizedTick = new NormalizedTick(
                rawPacket.instrumentToken(),
                resolvedTs.systemIngressTimestamp(),
                lastPrice,
                lastTradedQty,
                cumulativeVolume,
                averagePrice,
                openInterest,
                oiHigh,
                oiLow,
                resolvedTs.exchangeTimestamp(),
                resolvedTs.source(),
                orderBookDepth,
                totalBuyQty,
                totalSellQty,
                rawPacket.lastTradedTimestamp(), wire
        );

        return new EnrichedNormalizedEvent(
                normalizedTick,
                tickType,
                openPrice,
                highPrice,
                lowPrice,
                closePrice,
                totalBuyQty,
                totalSellQty,
                orderBookDepth,
                context
        );
    }

    private static long secondsOrZero(Instant value) {
        return value == null ? 0L : value.getEpochSecond();
    }
}