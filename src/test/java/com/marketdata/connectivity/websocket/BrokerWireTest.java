package com.marketdata.connectivity.websocket;

import com.marketdata.connectivity.connection.WebSocketConnection;
import com.marketdata.connectivity.heartbeat.HeartbeatMonitor;
import com.marketdata.connectivity.model.ConnectionIdentifier;
import com.marketdata.fixture.LoopbackWs;
import com.marketdata.ingestion.model.RawPacketEnvelope;
import com.marketdata.ingestion.model.RawQuotePacket;
import com.marketdata.ingestion.parser.KiteBinaryPacketDecoder;
import com.marketdata.ingestion.parser.KiteFrameParser;
import com.marketdata.ingestion.service.MarketDataIngestionService;
import com.marketdata.observability.health.WebSocketLivenessHealthIndicator;
import org.junit.jupiter.api.Test;

import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class BrokerWireTest {
    private static final int TOKEN=1026;

    private static byte[] frame() {
        var bytes=ByteBuffer.allocate(208).putShort((short)3);
        for (int price:List.of(10005,10005))
            bytes.putShort((short)8).putInt(TOKEN).putInt(price);
        bytes.putShort((short)184).putInt(TOKEN).putInt(10015)
                .putInt(3).putInt(10010).putInt(1200).putInt(550).putInt(665)
                .putInt(9900).putInt(10400).putInt(9850).putInt(9810)
                .putInt(1750000010).putInt(0).putInt(51).putInt(0).putInt(1750000012);
        for (int i=0;i<10;i++)
            bytes.putInt(i+30).putInt(i<5?10010-i:10020+i)
                    .putShort((short)(i+7)).putShort((short)0);
        return bytes.array();
    }

    @Test void allNonemptyPrefixesResynchronizeOnRealKiteMessages() throws Exception {
        try (var peer=new LoopbackWs();
             var http=HttpClient.newBuilder().proxy(HttpClient.Builder.NO_PROXY).build()) {
            var connection=new WebSocketConnection(ConnectionIdentifier.primary());
            var ingestion=mock(MarketDataIngestionService.class);
            var monitor=mock(HeartbeatMonitor.class);
            var decoder=new KiteBinaryPacketDecoder();
            var received=new LinkedBlockingQueue<List<RawQuotePacket>>();
            doAnswer(call -> {
                received.add(decoder.decode(RawPacketEnvelope.wrap(call.getArgument(0),call.getArgument(1))));
                return null;
            }).when(ingestion).handleIncomingBinaryFrame(any(),anyString());
            var listener=new WebSocketFrameListener(connection,ingestion,monitor,
                    mock(WebSocketLivenessHealthIndicator.class),()->{},null);
            var socket=http.newWebSocketBuilder().buildAsync(peer.uri(),listener).get(10,TimeUnit.SECONDS);
            var frame=frame();
            peer.binary(new byte[]{0});
            peer.send(0x89,new byte[]{1});
            peer.send(0x8a,new byte[]{2});
            peer.send(0x02,Arrays.copyOfRange(frame,0,103));
            peer.send(0x80,Arrays.copyOfRange(frame,103,208));
            peer.send(0x81,"{}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
            peer.binary(frame);
            for (int i=1;i<208;i++) {
                var prefix=Arrays.copyOf(frame,i);
                if (i>1) assertNotNull(KiteFrameParser.validate(prefix,0,i));
                peer.binary(prefix);
                peer.binary(frame);
            }
            assertEquals(List.of(),received.poll(10,TimeUnit.SECONDS)); // heartbeat
            var ids=new HashSet<String>();
            for (int i=0;i<209;i++) {
                if (i>1) assertEquals(List.of(),received.poll(10,TimeUnit.SECONDS));
                var packets=received.poll(10,TimeUnit.SECONDS);
                assertNotNull(packets);
                assertEquals(3,packets.size());
                for (int k=0;k<3;k++) {
                    var p=packets.get(k);
                    assertEquals(TOKEN,p.instrumentToken());
                    assertEquals(k,p.origin().packetIndex());
                    assertTrue(ids.add(p.origin().delivery().key()));
                    assertEquals(k==2?10015:10005,p.lastPricePaise());
                }
                var full=packets.get(2);
                assertEquals(550,full.totalBuyQuantity());
                assertEquals(665,full.totalSellQuantity());
                assertEquals(0,full.openInterest());
                assertEquals(1750000010,full.lastTradedTimestamp().getEpochSecond());
                assertEquals(1750000012,full.exchangeTimestamp().getEpochSecond());
                for (int k=0;k<10;k++) {
                    var level=k<5?full.depth().buyLevels()[k]:full.depth().sellLevels()[k-5];
                    assertEquals(k+30,level.quantity());
                    assertEquals(k<5?10010-k:10020+k,level.priceInPaise());
                    assertEquals(k+7,level.orders());
                }
            }
            socket.sendClose(1000,"done").join();
            peer.awaitClosed();
            assertEquals(417,connection.getTotalFramesReceived());
            assertTrue(received.isEmpty());
            verify(monitor,atLeast(420)).recordActivity(connection.getConnectionId());
        }
    }

    @Test void framingFailureVersusUnsupportedBoundedPacket() {
        var data=frame();
        var badCount=ByteBuffer.wrap(data.clone()).putShort(0,(short)4).array();
        var badLength=ByteBuffer.wrap(data.clone()).putShort(12,(short)1).array();
        var decoder=new KiteBinaryPacketDecoder();
        for(var bad:List.of(badCount,badLength,Arrays.copyOf(data,209))) {
            assertNotNull(KiteFrameParser.validate(bad,0,bad.length));
            assertTrue(decoder.decode(RawPacketEnvelope.wrap(bad,"socket")).isEmpty());
            assertEquals(3,decoder.decode(RawPacketEnvelope.wrap(data,"socket")).size());
        }
        byte[] framed=ByteBuffer.allocate(209).put(data,0,12).putShort((short)9)
                .put(new byte[9]).put(data,22,186).array();
        var good=decoder.decode(RawPacketEnvelope.wrap(framed,"socket"));
        assertEquals(List.of(0,2),good.stream().map(p->p.origin().packetIndex()).toList());
        assertEquals(10015,good.getLast().lastPricePaise());
    }
}
