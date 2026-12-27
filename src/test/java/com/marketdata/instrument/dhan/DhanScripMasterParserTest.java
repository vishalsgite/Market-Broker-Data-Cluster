package com.marketdata.instrument.dhan;

import com.marketdata.connectivity.dhan.DhanExchangeSegment;
import com.marketdata.instrument.canonical.CanonicalInstrumentAttributes;
import com.marketdata.instrument.canonical.InstrumentClass;
import com.marketdata.instrument.model.OptionType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DhanScripMasterParserTest {

    static final String HEADER = "SEM_EXM_EXCH_ID,SEM_SEGMENT,SEM_SMST_SECURITY_ID,SEM_INSTRUMENT_NAME,SEM_EXPIRY_CODE,"
            + "SEM_TRADING_SYMBOL,SEM_LOT_UNITS,SEM_CUSTOM_SYMBOL,SEM_EXPIRY_DATE,SEM_STRIKE_PRICE,SEM_OPTION_TYPE,"
            + "SEM_TICK_SIZE,SEM_EXPIRY_FLAG,SEM_EXCH_INSTRUMENT_TYPE,SEM_SERIES,SM_SYMBOL_NAME";

    // Rows copied verbatim from a live download of https://images.dhan.co/api-data/api-scrip-master.csv
    static final String EQUITY = "NSE,E,100,EQUITY,0,ARE&M,1.0,Amara Raja Energy & Mobility,,,,5.0000,NA,ES,EQ,AMARA RAJA ENERGY MOB LTD";
    static final String OPTION = "NSE,D,35000,OPTIDX,0,BANKNIFTY-Dec2026-69400-CE,30.0,BANKNIFTY 29 DEC 69400 CALL,2026-12-29 14:30:00,69400.00000,CE,5.0000,M,OP,,";
    static final String NSE_FUTURE = "NSE,D,54746,FUTIDX,0,BANKNIFTY-Jan2027-FUT,30.0,BANKNIFTY JAN FUT,2027-01-25 14:30:00,-0.01000,XX,20.0000,M,FUT,,";
    static final String BSE_FUTURE = "BSE,D,1100929,FUTIDX,0,SENSEX-Nov2026-FUT,20.0,SENSEX NOV  FUT,2026-11-26 15:30:00,0.00000,,5.0000,M,FUTIDX,,BSXFUT";
    static final String INDEX = "NSE,I,1,INDEX,0,NIFTY MIDCAP 150,1.0,NIFTY Midcap 150,0001-01-01,,XX,0.0500,,INDEX,X,NIFTY MIDCAP 150";
    static final String MCX_OPTION = "MCX,M,513496,OPTFUT,0,GOLD-27Nov2026-166000-CE,1.0,GOLD 27 NOV 166000 CALL,2026-11-27 23:30:00,166000.00000,CE,50.0000,M,OPTFUT,2,GOLD";
    static final String CURRENCY_FUTURE = "NSE,C,1005,FUTCUR,0,EURINR-Oct2025-FUT,1.0,EURINR OCT FUT,2025-10-29 14:30:00,-0.01000,XX,0.2500,M,FUT,,";
    static final String UNSUPPORTED_SEGMENT = "NSE,G,35003,EQUITY,0,GOLD999,1.0,GOLD 999,,,,1.0000,NA,EGR,GR,GOLD";

    static String csv(String... rows) {
        return HEADER + "\n" + String.join("\n", rows) + "\n";
    }

    private static List<DhanScripMasterParser.Entry> parse(String content, DhanScripMasterParser.Stats[] stats) {
        List<DhanScripMasterParser.Entry> entries = new ArrayList<>();
        stats[0] = DhanScripMasterParser.parse(new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)), entries::add);
        return entries;
    }

    @Test
    void parsesEquityRowWithPaiseTickSize() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        DhanScripMasterParser.Entry entry = parse(csv(EQUITY), stats).getFirst();

        assertEquals(DhanExchangeSegment.NSE_EQ, entry.key().segment());
        assertEquals(100L, entry.key().securityId());
        CanonicalInstrumentAttributes a = entry.attributes();
        assertEquals(InstrumentClass.EQUITY, a.instrumentClass());
        assertEquals("ARE&M", a.tradingSymbol());
        assertEquals("ARE&M", a.underlying());
        assertEquals("NSE", a.exchange());
        assertEquals("NSE_EQ", a.segment());
        assertEquals(1, a.lotSize());
        assertEquals(0, new BigDecimal("0.05").compareTo(a.tickSize()));
        assertNull(a.expiryDate());
        assertNull(a.strikePrice());
        assertNull(a.optionType());
    }

    @Test
    void parsesIndexOptionWithExpiryStrikeAndType() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        CanonicalInstrumentAttributes a = parse(csv(OPTION), stats).getFirst().attributes();

        assertEquals(InstrumentClass.OPTION, a.instrumentClass());
        assertEquals("BANKNIFTY", a.underlying());
        assertEquals(LocalDate.of(2026, 12, 29), a.expiryDate());
        assertEquals(0, new BigDecimal("69400").compareTo(a.strikePrice()));
        assertEquals(OptionType.CE, a.optionType());
        assertEquals(30, a.lotSize());
        assertEquals("NSE_FNO", a.segment());
        assertEquals(a.expiryDate(), a.contractValidTo());
    }

    @Test
    void futuresDropSentinelStrikeAndXxOptionType() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        List<DhanScripMasterParser.Entry> entries = parse(csv(NSE_FUTURE, BSE_FUTURE, CURRENCY_FUTURE), stats);

        assertEquals(3, entries.size());
        for (DhanScripMasterParser.Entry entry : entries) {
            assertEquals(InstrumentClass.FUTURE, entry.attributes().instrumentClass());
            assertNull(entry.attributes().strikePrice());
            assertNull(entry.attributes().optionType());
            assertNotNull(entry.attributes().expiryDate());
        }
        assertEquals(DhanExchangeSegment.BSE_FNO, entries.get(1).key().segment());
        assertEquals("SENSEX", entries.get(1).attributes().underlying());
        assertEquals(DhanExchangeSegment.NSE_CURRENCY, entries.get(2).key().segment());
        assertEquals(0, new BigDecimal("0.0025").compareTo(entries.get(2).attributes().tickSize()));
    }

    @Test
    void indexRowMapsToIdxSegmentWithoutPlaceholderExpiry() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        DhanScripMasterParser.Entry entry = parse(csv(INDEX), stats).getFirst();

        assertEquals(DhanExchangeSegment.IDX_I, entry.key().segment());
        assertEquals(InstrumentClass.INDEX, entry.attributes().instrumentClass());
        assertNull(entry.attributes().expiryDate());
        assertEquals("IDX_I", entry.attributes().segment());
    }

    @Test
    void mcxOptionOnFutureMapsToCommoditySegment() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        DhanScripMasterParser.Entry entry = parse(csv(MCX_OPTION), stats).getFirst();

        assertEquals(DhanExchangeSegment.MCX_COMM, entry.key().segment());
        assertEquals(InstrumentClass.OPTION, entry.attributes().instrumentClass());
        assertEquals("GOLD", entry.attributes().underlying());
        assertEquals(0, new BigDecimal("0.5").compareTo(entry.attributes().tickSize()));
    }

    @Test
    void countsUnsupportedAndMalformedRowsWithoutFailing() {
        DhanScripMasterParser.Stats[] stats = new DhanScripMasterParser.Stats[1];
        List<DhanScripMasterParser.Entry> entries = parse(csv(EQUITY, UNSUPPORTED_SEGMENT,
                "NSE,E,notanumber,EQUITY,0,BAD,1.0,,,,,5.0,NA,ES,EQ,BAD", "NSE,E,7,EQUITY", "", OPTION), stats);

        assertEquals(2, entries.size());
        assertEquals(new DhanScripMasterParser.Stats(5, 2, 1, 2), stats[0]);
    }

    @Test
    void rejectsFileWithoutRequiredColumns() {
        assertThrows(IllegalArgumentException.class, () -> DhanScripMasterParser.parse(
                new ByteArrayInputStream("A,B\n1,2\n".getBytes(StandardCharsets.UTF_8)), e -> {}));
    }

    @Test
    void csvSplitterHandlesQuotedCommas() {
        assertEquals(List.of("a", "b,c", "d\"e", ""), DhanScripMasterParser.splitCsvLine("a,\"b,c\",\"d\"\"e\","));
    }

    @Test
    void bomAndReorderedColumnsKeepNativeSegmentAndQuotedValues() {
        String csv = "\uFEFF" + HEADER.replace("SEM_CUSTOM_SYMBOL,SEM_EXPIRY_DATE", "SEM_EXPIRY_DATE,SEM_CUSTOM_SYMBOL")
                + "\n" + "NSE,E,100,EQUITY,0,SYNTH,1.0,,\"Synthetic, India\",,,5.0000,NA,ES,EQ,SYNTH\n"
                + "NSE,D,100,OPTIDX,0,NIFTY-Dec2026-25000-CE,65.0,2026-12-29 14:30:00,"
                + "NIFTY 29 DEC 25000 CALL,25000.00000,CE,5.0000,M,OP,,\n";
        var entries = parse(csv, new DhanScripMasterParser.Stats[1]);
        assertEquals(2, entries.size());
        var equity = entries.getFirst();
        var call = entries.getLast();
        assertEquals(100L, equity.key().securityId());
        assertEquals(100L, call.key().securityId());
        assertEquals(DhanExchangeSegment.NSE_EQ, equity.key().segment());
        assertEquals(DhanExchangeSegment.NSE_FNO, call.key().segment());
        assertEquals("SYNTH", equity.attributes().tradingSymbol());
        assertEquals(0, new BigDecimal("0.05").compareTo(equity.attributes().tickSize()));
        assertEquals(OptionType.CE, call.attributes().optionType());
        assertEquals("NIFTY", call.attributes().underlying());
        assertEquals(LocalDate.of(2026, 12, 29), call.attributes().expiryDate());
        assertEquals(0, new BigDecimal("25000").compareTo(call.attributes().strikePrice()));
    }

}
