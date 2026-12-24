package com.marketdata.instrument.dhan;

import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.connectivity.dhan.DhanInstrumentKey;
import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.model.OptionType;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Parses Dhan's scrip master CSV ({@code https://images.dhan.co/api-data/api-scrip-master.csv})
 * into {@code (DhanInstrumentKey, CanonicalInstrumentAttributes)} pairs.
 *
 * <p>Columns are located by header name. Verified against a live download of the file
 * (16 columns): SEM_EXM_EXCH_ID, SEM_SEGMENT, SEM_SMST_SECURITY_ID, SEM_INSTRUMENT_NAME,
 * SEM_EXPIRY_CODE, SEM_TRADING_SYMBOL, SEM_LOT_UNITS, SEM_CUSTOM_SYMBOL, SEM_EXPIRY_DATE,
 * SEM_STRIKE_PRICE, SEM_OPTION_TYPE, SEM_TICK_SIZE, SEM_EXPIRY_FLAG,
 * SEM_EXCH_INSTRUMENT_TYPE, SEM_SERIES, SM_SYMBOL_NAME.</p>
 *
 * <p>Observed conventions handled here:</p>
 * <ul>
 *   <li>{@code SEM_SEGMENT}: E equity, D derivatives, C currency, M commodity, I index
 *       (G = NSE electronic gold receipts and NSE+M have no documented live-feed segment and
 *       are skipped).</li>
 *   <li>{@code SEM_TICK_SIZE} is in paise (NSE equity rows carry {@code 5.0000} for the
 *       exchange's Rs 0.05 tick), so it is divided by 100. Index rows carry values whose
 *       unit is not documented; they are converted identically.</li>
 *   <li>Futures carry a strike of {@code 0} or the sentinel {@code -0.01} and an option type
 *       of {@code XX} or blank - both mean "not an option".</li>
 *   <li>Index rows carry the placeholder expiry {@code 0001-01-01}; equities a blank expiry.</li>
 * </ul>
 */
public final class DhanScripMasterParser {

    public record Entry(DhanInstrumentKey key, CanonicalInstrumentAttributes attributes, String expiryFlag) {
        public Entry(DhanInstrumentKey key, CanonicalInstrumentAttributes attributes) {
            this(key, attributes, "");
        }
    }

    public record Stats(int rows, int parsed, int skippedUnsupported, int skippedMalformed) {
    }

    static final String COL_EXCHANGE = "SEM_EXM_EXCH_ID";
    static final String COL_SEGMENT = "SEM_SEGMENT";
    static final String COL_SECURITY_ID = "SEM_SMST_SECURITY_ID";
    static final String COL_INSTRUMENT_NAME = "SEM_INSTRUMENT_NAME";
    static final String COL_TRADING_SYMBOL = "SEM_TRADING_SYMBOL";
    static final String COL_LOT_UNITS = "SEM_LOT_UNITS";
    static final String COL_EXPIRY_DATE = "SEM_EXPIRY_DATE";
    static final String COL_STRIKE_PRICE = "SEM_STRIKE_PRICE";
    static final String COL_OPTION_TYPE = "SEM_OPTION_TYPE";
    static final String COL_TICK_SIZE = "SEM_TICK_SIZE";

    private static final List<String> REQUIRED_COLUMNS = List.of(
            COL_EXCHANGE, COL_SEGMENT, COL_SECURITY_ID, COL_INSTRUMENT_NAME, COL_TRADING_SYMBOL,
            COL_LOT_UNITS, COL_EXPIRY_DATE, COL_STRIKE_PRICE, COL_OPTION_TYPE, COL_TICK_SIZE);

    private DhanScripMasterParser() {
    }

    public static Stats parse(InputStream input, Consumer<Entry> sink) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
            String headerLine = reader.readLine();
            if (headerLine == null) {
                throw new IllegalArgumentException("Dhan scrip master is empty");
            }
            Map<String, Integer> index = headerIndex(splitCsvLine(stripBom(headerLine)));
            int rows = 0, parsed = 0, unsupported = 0, malformed = 0;
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.isBlank()) {
                    continue;
                }
                rows++;
                RowOutcome outcome = parseRow(splitCsvLine(line), index);
                switch (outcome.kind) {
                    case PARSED -> {
                        parsed++;
                        sink.accept(outcome.entry);
                    }
                    case UNSUPPORTED -> unsupported++;
                    case MALFORMED -> malformed++;
                }
            }
            return new Stats(rows, parsed, unsupported, malformed);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed reading Dhan scrip master", e);
        }
    }

    private enum Kind { PARSED, UNSUPPORTED, MALFORMED }

    private record RowOutcome(Kind kind, Entry entry) {
        static final RowOutcome UNSUPPORTED_ROW = new RowOutcome(Kind.UNSUPPORTED, null);
        static final RowOutcome MALFORMED_ROW = new RowOutcome(Kind.MALFORMED, null);
    }

    private static RowOutcome parseRow(List<String> fields, Map<String, Integer> index) {
        try {
            String exchange = field(fields, index, COL_EXCHANGE).toUpperCase(Locale.ROOT);
            String segmentCode = field(fields, index, COL_SEGMENT).toUpperCase(Locale.ROOT);
            Optional<DhanExchangeSegment> segment = liveSegment(exchange, segmentCode);
            Optional<InstrumentClass> instrumentClass = instrumentClass(field(fields, index, COL_INSTRUMENT_NAME));
            if (segment.isEmpty() || instrumentClass.isEmpty()) {
                return RowOutcome.UNSUPPORTED_ROW;
            }
            long securityId = Long.parseLong(field(fields, index, COL_SECURITY_ID));
            String tradingSymbol = field(fields, index, COL_TRADING_SYMBOL);
            if (tradingSymbol.isEmpty()) {
                return RowOutcome.MALFORMED_ROW;
            }
            InstrumentClass cls = instrumentClass.get();
            boolean derivative = cls == InstrumentClass.FUTURE || cls == InstrumentClass.OPTION;
            LocalDate expiry = derivative ? parseExpiry(field(fields, index, COL_EXPIRY_DATE)) : null;
            BigDecimal strike = cls == InstrumentClass.OPTION ? parseDecimal(field(fields, index, COL_STRIKE_PRICE)) : null;
            OptionType optionType = cls == InstrumentClass.OPTION ? OptionType.fromString(field(fields, index, COL_OPTION_TYPE)) : null;
            String underlying = derivative && tradingSymbol.indexOf('-') > 0
                    ? tradingSymbol.substring(0, tradingSymbol.indexOf('-'))
                    : tradingSymbol;
            BigDecimal tickPaise = parseDecimal(field(fields, index, COL_TICK_SIZE));
            BigDecimal tickSize = tickPaise == null ? null : tickPaise.divide(BigDecimal.valueOf(100), 6, RoundingMode.UNNECESSARY)
                    .stripTrailingZeros();

            CanonicalInstrumentAttributes attributes = new CanonicalInstrumentAttributes(
                    cls,
                    underlying,
                    expiry,
                    strike,
                    optionType,
                    exchange,
                    segment.get().wireName(),
                    parseLotSize(field(fields, index, COL_LOT_UNITS)),
                    tickSize,
                    tradingSymbol,
                    null,
                    expiry
            );
            return new RowOutcome(Kind.PARSED, new Entry(new DhanInstrumentKey(segment.get(), securityId), attributes,
                    index.containsKey("SEM_EXPIRY_FLAG") ? field(fields, index, "SEM_EXPIRY_FLAG") : ""));
        } catch (RuntimeException malformedRow) {
            return RowOutcome.MALFORMED_ROW;
        }
    }

    /** Maps (SEM_EXM_EXCH_ID, SEM_SEGMENT) to the live-feed ExchangeSegment; empty if none is documented. */
    static Optional<DhanExchangeSegment> liveSegment(String exchange, String segmentCode) {
        DhanExchangeSegment segment = switch (exchange + "|" + segmentCode) {
            case "NSE|E" -> DhanExchangeSegment.NSE_EQ;
            case "NSE|D" -> DhanExchangeSegment.NSE_FNO;
            case "NSE|C" -> DhanExchangeSegment.NSE_CURRENCY;
            case "BSE|E" -> DhanExchangeSegment.BSE_EQ;
            case "BSE|D" -> DhanExchangeSegment.BSE_FNO;
            case "BSE|C" -> DhanExchangeSegment.BSE_CURRENCY;
            case "MCX|M" -> DhanExchangeSegment.MCX_COMM;
            case "NSE|I", "BSE|I" -> DhanExchangeSegment.IDX_I;
            default -> null;
        };
        return Optional.ofNullable(segment);
    }

    static Optional<InstrumentClass> instrumentClass(String instrumentName) {
        String name = instrumentName.toUpperCase(Locale.ROOT);
        if (name.equals("INDEX")) return Optional.of(InstrumentClass.INDEX);
        if (name.equals("EQUITY")) return Optional.of(InstrumentClass.EQUITY);
        if (name.startsWith("FUT")) return Optional.of(InstrumentClass.FUTURE);
        if (name.startsWith("OPT")) return Optional.of(InstrumentClass.OPTION);
        return Optional.empty();
    }

    private static LocalDate parseExpiry(String raw) {
        if (raw.isEmpty() || raw.startsWith("0001-01-01")) {
            return null;
        }
        return LocalDate.parse(raw.length() >= 10 ? raw.substring(0, 10) : raw);
    }

    private static BigDecimal parseDecimal(String raw) {
        if (raw.isEmpty()) {
            return null;
        }
        BigDecimal value = new BigDecimal(raw);
        return value.signum() <= 0 ? null : value.stripTrailingZeros();
    }

    private static int parseLotSize(String raw) {
        if (raw.isEmpty()) {
            return 0;
        }
        return new BigDecimal(raw).intValueExact();
    }

    private static String field(List<String> fields, Map<String, Integer> index, String column) {
        int i = index.get(column);
        return i < fields.size() ? fields.get(i).trim() : "";
    }

    private static Map<String, Integer> headerIndex(List<String> header) {
        Map<String, Integer> index = new HashMap<>();
        for (int i = 0; i < header.size(); i++) {
            index.put(header.get(i).trim().toUpperCase(Locale.ROOT), i);
        }
        for (String required : REQUIRED_COLUMNS) {
            if (!index.containsKey(required)) {
                throw new IllegalArgumentException("Dhan scrip master is missing required column " + required);
            }
        }
        return index;
    }

    private static String stripBom(String line) {
        return !line.isEmpty() && line.charAt(0) == '\uFEFF' ? line.substring(1) : line;
    }

    /** Minimal RFC 4180 splitter (the live file has no quoted fields, but tolerate them). */
    static List<String> splitCsvLine(String line) {
        List<String> fields = new ArrayList<>(16);
        StringBuilder current = new StringBuilder();
        boolean quoted = false;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if (quoted) {
                if (c == '"') {
                    if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                        current.append('"');
                        i++;
                    } else {
                        quoted = false;
                    }
                } else {
                    current.append(c);
                }
            } else if (c == '"') {
                quoted = true;
            } else if (c == ',') {
                fields.add(current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        fields.add(current.toString());
        return fields;
    }
}
