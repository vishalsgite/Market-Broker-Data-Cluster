package com.marketdata.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static com.marketdata.common.constants.MarketTimeConstants.IST_ZONE_ID;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class DhanSpecialistRecoveryTest {
    @ParameterizedTest
    @ValueSource(ints={0,800,806})
    void failedWriteStillReceivesThePeerClose(int code) {
        var owner=mock(LiveGatewayOwnership.class);
        when(owner.acceptsLiveWork()).thenReturn(true);
        var auth=mock(DhanAuthService.class);
        var session=new DhanAuthService.Session("fixture","manual",UUID.randomUUID(),1,"synthetic");
        var permit=mock(DhanAuthService.Permit.class);
        when(auth.current()).thenReturn(Optional.of(session));
        when(auth.permitsData(session)).thenReturn(true);
        when(auth.reserve(session)).thenReturn(permit);
        var roster=mock(DhanRoster.class);
        ReflectionTestUtils.setField(roster,"day",LocalDate.now(IST_ZONE_ID));
        when(roster.permitted()).thenReturn(true);
        when(roster.accepts(session)).thenReturn(true);
        var db=mock(DhanStore.class);
        when(db.mapper()).thenReturn(new ObjectMapper());
        when(db.save(eq(roster),anyList())).thenThrow(new IllegalStateException());
        var http=mock(HttpClient.class);
        var builder=mock(WebSocket.Builder.class,RETURNS_SELF);
        when(http.newWebSocketBuilder()).thenReturn(builder);
        var ws=mock(WebSocket.class);
        when(ws.sendText(anyString(),eq(true))).thenReturn(CompletableFuture.completedFuture(ws));
        when(ws.sendClose(anyInt(),anyString())).thenReturn(CompletableFuture.completedFuture(ws));
        when(builder.buildAsync(any(),any())).thenAnswer(call -> {
            call.<WebSocket.Listener>getArgument(1).onOpen(ws);
            return CompletableFuture.completedFuture(ws);
        });
        var specialists=new DhanSpecialists(http,auth,db,owner);
        var channel=new DhanSpecialists.Channel(20,List.of());
        var attempt=specialists.new Listener(channel,roster);
        channel.attempt=attempt;
        @SuppressWarnings("unchecked")
        var channels=(List<DhanSpecialists.Channel>) ReflectionTestUtils.getField(specialists,"channels");
        channels.add(channel);
        attempt.open();
        var input=code==0 ? ByteBuffer.allocate(1) : ByteBuffer.allocate(10).order(ByteOrder.LITTLE_ENDIAN)
                .putShort((short)10).put((byte)50).put((byte)0).putInt(0).putShort((short)code).flip();
        assertNull(attempt.onBinary(ws,input,true));
        verify(db).save(eq(roster),anyList());
        verify(auth,times(code==806 ? 1 : 0)).denyData(session);
        assertEquals(code==806,channel.suspended);
        verify(ws).sendClose(eq(1000),anyString());
        verify(ws,times(2)).request(1);
        verify(ws,never()).abort();
        verify(permit,never()).closed();
        assertEquals(1,specialists.recoveryWaits().size());
        channel.retry=Instant.MIN;
        specialists.reconnect();
        assertSame(attempt,channel.attempt);
        attempt.onClose(ws,1000,"");
        verify(permit).closed();
        assertTrue(specialists.recoveryWaits().isEmpty());
    }
}
