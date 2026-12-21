package com.marketdata.instrument.parser;

import com.marketdata.instrument.controller.exception.MasterDownloadFailedException;
import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.DerivativeContract;
import com.marketdata.instrument.model.OptionType;
import com.marketdata.instrument.validator.DefaultInstrumentValidator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MasterIntegrityTest {
    static final String HEADER = "instrument_token,exchange_token,tradingsymbol,name,last_price,expiry,strike,tick_size,lot_size,instrument_type,segment,exchange\n";
    static final String OPTION = "30001,30001,SYNCE,SYN,0,2026-12-29,125.123456,0.05,1,CE,NFO-OPT,NFO";
    static final String BASE = base();
    private final DefaultInstrumentValidator validator = new DefaultInstrumentValidator();

    private static String base() {
        StringBuilder b = new StringBuilder(HEADER)
                .append("1,1,NIFTY 50,NIFTY 50,0,,0,0,0,EQ,INDICES,NSE\n")
                .append("2,2,NIFTY BANK,NIFTY BANK,0,,0,0,0,EQ,INDICES,NSE\n");
        for (int i = 3; i <= 30000; i++) {
            b.append(i).append(',').append(i).append(",EQ").append(i).append(",SYN,0,,0,0.05,1,EQ,NSE,NSE\n");
        }
        return b.toString();
    }

    static InstrumentParser.ParsedMasterResult parse(String csv) {
        return new StreamingCsvInstrumentParser().parse(
                new ByteArrayInputStream(csv.getBytes(StandardCharsets.UTF_8)), UUID.randomUUID());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({"M01,7,''", "M02,7,bad", "M03,8,''", "M04,8,bad", "M05,8,65.5", "M06,8,2147483648",
            "M07,8,0", "M08,5,''", "M09,5,bad", "M10,5,2026-02-30", "M11,6,''", "M12,6,bad",
            "M13,9,NEW", "M14,0,3"})
    void rejectsInvalidCandidate(String id, int column, String value) {
        String[] fields = OPTION.split(",");
        fields[column] = value;
        String csv = BASE + String.join(",", fields);
        Class<? extends RuntimeException> expected = id.equals("M14")
                ? MasterValidationException.class : MasterDownloadFailedException.class;
        assertThrows(expected, () -> validator.validateMasterOrThrow(parse(csv)));
    }

    @ParameterizedTest
    @CsvSource({"0,0","0,-1","1,0","1,bad","2,''","3,''","4,1.00001","6,0","6,-1","6,0.0000001",
            "6,1000000000000","7,0","7,-1","7,0.00001","7,10000","8,-1","9,FUT","10,NSE","11,''","11,BFO"})
    void invalidIdentityAndUnrepresentableValuesFailBeforePersistence(int column, String value) {
        String[] cells = OPTION.split(",");
        cells[column] = value;
        var error = assertThrows(MasterDownloadFailedException.class,
                () -> parse(HEADER + String.join(",", cells)));
        assertTrue(error.getMessage().startsWith("Invalid Kite master row 2:"));
        assertFalse(error.getMessage().contains("SYNCE"));
    }

    @Test
    void rejectsPartialAndAmbiguousRows() {
        assertEquals("SYN, A", parse(HEADER + OPTION.replace(",SYN,", ",\"SYN, A\","))
                .derivatives().getFirst().underlying());
        assertThrows(MasterDownloadFailedException.class,
                () -> parse(HEADER + OPTION.replace("SYNCE", "SY\"N\"CE")));
        assertThrows(MasterDownloadFailedException.class, () -> parse(HEADER + OPTION + "\n1,2,3"));
        assertThrows(MasterDownloadFailedException.class, () -> parse(HEADER + OPTION + ",unexpected"));
        assertThrows(MasterDownloadFailedException.class, () -> parse(HEADER + OPTION.replace("SYNCE", "\"SYNCE")));
        assertThrows(MasterDownloadFailedException.class,
                () -> parse(HEADER + OPTION.replace("CE,NFO-OPT", "FUT,NFO-FUT")));
        assertThrows(MasterDownloadFailedException.class, () -> parse(HEADER.replace("lot_size", "missing") + OPTION));
        var pe = parse(HEADER + OPTION.replace("CE,NFO", "PE,NFO").replace("0.05", "0.050000"));
        assertEquals(OptionType.PE, pe.derivatives().getFirst().optionType());
    }

    @Test
    void rejectsInvalidRelationshipsEvenWithAnAlternateParser() {
        var valid = parse(BASE + OPTION);
        var c = valid.derivatives().getFirst();
        var mismatch = new DerivativeContract(c.instrumentToken(), c.versionId(), c.underlying(), c.expiryDate(),
                c.strikePrice(), OptionType.PE, c.lotSize(), c.tickSize(), "OPTIONS", c.tradingSymbol(), c.exchange());
        for (var contracts : List.of(List.<DerivativeContract>of(), List.of(c, c), List.of(mismatch),
                parse(HEADER + OPTION).derivatives())) {
            assertThrows(MasterValidationException.class, () -> validator.validateMasterOrThrow(
                    new InstrumentParser.ParsedMasterResult(valid.instruments(), contracts, valid.totalProcessedCount())));
        }
        assertThrows(MasterValidationException.class, () -> validator.validateMasterOrThrow(
                new InstrumentParser.ParsedMasterResult(valid.instruments().subList(0, 30000), List.of(c), 30000)));
    }

    @Test
    void derivativeIdentityIsUniquePerVenueAndUnqualifiedLookupsCannotPickAWinner() {
        String other = OPTION.replace("30001", "30002");
        var sameVenue = parse(BASE + OPTION + "\n" + other.replace("SYNCE", "OTHERCE"));
        assertThrows(MasterValidationException.class, () -> validator.validateMasterOrThrow(sameVenue));
        String future = "30003,30003,SYNFUT,SYN,0,2026-12-29,0,0.05,1,FUT,NFO-FUT,NFO";
        var differentVenues = parse(BASE + OPTION + "\n" + other.replace("NFO", "BFO")
                + "\n" + future + "\n" + future.replace("30003", "30004").replace("NFO", "BFO"));
        validator.validateMasterOrThrow(differentVenues);
        var resolver = new com.marketdata.instrument.resolver.InMemoryInstrumentResolver();
        resolver.reloadCache(differentVenues.instruments(), differentVenues.derivatives());
        var option = differentVenues.derivatives().getFirst();
        assertTrue(resolver.resolveBySymbol("SYNCE").isEmpty());
        assertTrue(resolver.resolveOptionContract("SYN", option.expiryDate(), option.strikePrice(), OptionType.CE).isEmpty());
        assertTrue(resolver.resolveNearestFuture("SYN", option.expiryDate()).isEmpty());
        assertEquals("NFO", resolver.resolveByToken(30001).orElseThrow().exchange());
        assertEquals("BFO", resolver.resolveByToken(30002).orElseThrow().exchange());
    }

    @Test
    void genuineMinimumValuesAndZeroIndexAreAccepted() {
        var result = parse(BASE + OPTION);
        validator.validateMasterOrThrow(result);
        assertEquals(30001, result.totalProcessedCount());
        assertEquals(1, result.derivatives().getFirst().lotSize());
        assertEquals("0.05", result.derivatives().getFirst().tickSize().toPlainString());
    }
}
