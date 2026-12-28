package com.marketdata.historical.coverage;
import com.marketdata.calendar.model.*;
import com.marketdata.calendar.resolver.*;
import com.marketdata.calendar.service.*;
import com.marketdata.calendar.repository.*;
import com.marketdata.candle.model.*;
import java.time.*;
import java.util.stream.*;
import static org.mockito.Mockito.*;
public class Baseline {
 public static void main(String[] args) {
 var d=LocalDate.parse("2026-12-08");
 var repo=mock(TradingCalendarRepository.class);
 var days=new TradingDayCalculator(repo);
 var resolver=new MarketSessionResolver(days,repo);
 var calendar=new TradingCalendarServiceImpl(repo,null,days,null,resolver,null,Clock.systemUTC());
 var ledger=mock(CoverageLedgerRepository.class);
 var service=new HistoricalCoverageGapDetectionService(days,calendar,ledger,.9);
 var start=d.atTime(9,15).atZone(MarketSessionResolver.IST_ZONE).toInstant();
 for(int length: new int[]{375,390}){
 var count=CandleDayCount.observed(IntStream.range(0,length).mapToObj(i->start.plusSeconds(i*60L)).toList());
 when(ledger.countCandlesForDay(1,TimeFrame.ONE_MINUTE,d)).thenReturn(count);
 System.out.println(service.reconcileDay(1,"LATER",true,TimeFrame.ONE_MINUTE,d));
 for(var t:new String[]{"15:30","15:45"}){
 var w=new TradingSessionWindow(d,MarketSegment.NSE_FNO,null,null,null,LocalTime.of(9,15),LocalTime.parse(t),null,true);
 var g=HistoricalCoverageGapDetectionService.compare(w,TimeFrame.ONE_MINUTE,count);
 System.out.printf("%s %d complete=%b missing=%d unexpected=%d%n",t,length,g.complete(),g.missing().size(),g.unexpected().size());
 }}
 for(int k:new int[]{375,380,390})System.out.println("FO +"+k+" "+resolver.resolveCurrentState(start.plusSeconds(k*60).atZone(MarketSessionResolver.IST_ZONE),MarketSegment.NSE_FNO));
 }
}