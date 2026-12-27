package com.marketdata.instrument.parser;
import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import java.util.stream.*;
import static org.junit.jupiter.api.Assertions.*;
import static com.marketdata.instrument.parser.MasterIntegrityTest.*;
import com.marketdata.instrument.controller.exception.MasterValidationException;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.instrument.validator.DefaultInstrumentValidator;

public class RosterChecks {
    static List<Long> keys(List<DerivativeContract> rows) {
        return rows.stream().map(DerivativeContract::instrumentToken).sorted().toList();
    }
    public static void main(String[] args) {
        // Dated synthetic permissions, completely independent of response order.
        var asOf=LocalDate.of(2026,12,15);
        var expiryA=LocalDate.of(2026,12,22);
        var expiryB=LocalDate.of(2026,12,29);
        var memberships=new TreeMap<Long,String>();
        for(long id=3;id<=52;id++)memberships.put(id,"EQ"+id);
        var allowedA=List.of(30101L,30102L,30103L,30104L);
        var allowedB=List.of(30105L,30106L,30107L,30108L);
        var feed="""
            30001,30001,INDIA VIX,INDIA VIX,0,,0,0,0,EQ,INDICES,NSE
            30002,30002,FUT1,NIFTY,0,2026-12-29,0,0.05,65,FUT,NFO-FUT,NFO
            30003,30003,FUT2,NIFTY,0,2027-01-26,0,0.05,65,FUT,NFO-FUT,NFO
            30105,30105,LCA,NIFTY,0,2026-12-29,25000,0.05,65,CE,NFO-OPT,NFO
            30106,30106,LPA,NIFTY,0,2026-12-29,25000,0.05,65,PE,NFO-OPT,NFO
            30107,30107,LCB,NIFTY,0,2026-12-29,25050,0.05,65,CE,NFO-OPT,NFO
            30108,30108,LPB,NIFTY,0,2026-12-29,25050,0.05,65,PE,NFO-OPT,NFO
            30101,30101,SCA,NIFTY,0,2026-12-22,25000.00,0.05,65,CE,NFO-OPT,NFO
            30102,30102,SPA,NIFTY,0,2026-12-22,25000,0.05,65,PE,NFO-OPT,NFO
            30103,30103,SCB,NIFTY,0,2026-12-22,25050,0.05,65,CE,NFO-OPT,NFO
            30104,30104,SPB,NIFTY,0,2026-12-22,25050,0.05,65,PE,NFO-OPT,NFO
            """;
        var parsed=parse(BASE+feed);
        var validator=new DefaultInstrumentValidator();
        validator.validateMasterOrThrow(parsed);
        var lookup=new InMemoryInstrumentResolver();
        lookup.reloadCache(parsed.instruments(),parsed.derivatives());
        assertEquals(30011,lookup.totalLoadedInstruments());
        var version=lookup.getActiveMasterVersion();
        var matched=new TreeMap<Long,String>();
        for(var entry:memberships.entrySet()){
            var item=lookup.resolveBySymbol(entry.getValue()).orElseThrow();
            matched.put(item.instrumentToken(),item.tradingSymbol());
            assertEquals(version,item.versionId());
        }
        assertEquals(memberships,matched);
        assertEquals(1,lookup.resolveBySymbol("NIFTY 50").orElseThrow().instrumentToken());
        assertEquals(30001,lookup.resolveBySymbol("INDIA VIX").orElseThrow().instrumentToken());
        assertEquals(allowedA,keys(lookup.getActiveOptionChain("NIFTY",expiryA)));
        assertEquals(allowedB,keys(lookup.getActiveOptionChain("NIFTY",expiryB)));
        assertEquals(List.of(30002L,30003L),keys(lookup.getActiveFutures("NIFTY")));
        assertEquals(30002,lookup.resolveNearestFuture("NIFTY",asOf).orElseThrow().instrumentToken());
        assertEquals(30003,lookup.resolveNearestFuture("NIFTY",expiryB.plusDays(1)).orElseThrow().instrumentToken());
        assertEquals(30101,lookup.resolveOptionContract("nifty",expiryA,new BigDecimal("25000"),OptionType.CE).orElseThrow().instrumentToken());
        assertEquals(30102,lookup.resolveOptionContract("NIFTY",expiryA,new BigDecimal("25000"),OptionType.PE).orElseThrow().instrumentToken());
        assertEquals(30103,lookup.resolveOptionContract("NIFTY",expiryA,new BigDecimal("25050"),OptionType.CE).orElseThrow().instrumentToken());
        assertEquals(30105,lookup.resolveOptionContract("NIFTY",expiryB,new BigDecimal("25000.00"),OptionType.CE).orElseThrow().instrumentToken());
        assertEquals("25000.00",lookup.resolveOptionContract("NIFTY",expiryA,new BigDecimal("25000"),OptionType.CE).orElseThrow().strikePrice().toPlainString());
        for(var alias:Arrays.asList(null,"NIFTY-50","undetermined"))
            assertTrue(lookup.resolveOptionContract(alias,expiryA,new BigDecimal("25000"),OptionType.CE).isEmpty());
        assertThrows(MasterValidationException.class,()->validator.validateMasterOrThrow(parse(BASE+feed+
            "30105,30105,CONFLICT,NIFTY,0,2026-12-29,25100,0.05,65,CE,NFO-OPT,NFO")));
        assertEquals(version,lookup.getActiveMasterVersion());
        System.out.println("PASS ID-01 ID-05 ID-07 ID-11 ID-12 ID-13 ID-14 ID-15 ID-16 30011 master, 50 allowed EQ, 2 indices, 2 futures, 8 options");
    }
}
