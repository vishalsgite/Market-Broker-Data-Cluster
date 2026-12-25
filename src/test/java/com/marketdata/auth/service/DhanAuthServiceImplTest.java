package com.marketdata.auth.service;

import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import java.net.URI;
import java.time.Duration;
import com.marketdata.historical.HistoricalTestProperties;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class DhanAuthServiceImplTest {

    @Test
    void exposesConfiguredStaticCredentials() {
        DhanAuthServiceImpl service = new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());

        assertEquals("token-abc", service.getAccessToken().orElseThrow());
        assertEquals("1000000001", service.getClientId().orElseThrow());
        assertTrue(service.hasUsableCredentials());
        assertEquals(0, service.rejectionReasonCode());
    }

    @Test
    void blankOrWhitespaceCredentialsAreUnusable() {
        assertFalse(new DhanAuthServiceImpl(HistoricalTestProperties.create()).hasUsableCredentials());
        DhanAuthServiceImpl whitespace = new DhanAuthServiceImpl(DhanTestProperties.with(
                DhanTestProperties.liveDhan("tok en", "1000000001", 5, 5000, "QUOTE")));
        assertTrue(whitespace.getAccessToken().isEmpty());
        assertFalse(whitespace.hasUsableCredentials());
    }

    @Test
    void rejectedTokenIsWithheldUntilRestart() {
        DhanAuthServiceImpl service = new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());

        service.markCredentialsRejected(807);

        assertTrue(service.getAccessToken().isEmpty());
        assertFalse(service.hasUsableCredentials());
        assertEquals(807, service.rejectionReasonCode());
    }

    @Test void managedBindingsRejectStaticFallbackAndUnapprovedTransports() {
        var t=Duration.ofSeconds(1);
        var binding=new BrokerSessionProperties(URI.create("https://sessions.invalid"),"mbdc",
                "X".repeat(36),"fixture","123","market",false,t,t,t,t,t,t);
        assertThrows(IllegalArgumentException.class,() -> managed("ambiguous","123","wss://api-feed.dhan.co",binding));
        assertThrows(IllegalArgumentException.class,() -> managed(null,"234","wss://api-feed.dhan.co",binding));
        assertThrows(IllegalArgumentException.class,() -> managed(null,"123","wss://wrong.invalid",binding));
        assertThrows(IllegalArgumentException.class,() -> managed(null,"123","wss://api-feed.dhan.co",null));
        assertEquals(901,DhanAuthService.rejection(400,"{\"errorCode\":\"DH-901\"}".getBytes()));
        assertEquals(0,DhanAuthService.rejection(403,"{\"errorCode\":\"DH-902\"}".getBytes()));
        assertEquals(401,DhanAuthService.rejection(401,null));
    }

    private ApplicationProperties.Dhan managed(String token,String client,String url,BrokerSessionProperties binding) {
        return new ApplicationProperties.Dhan(false,token,"","","","",0,true,client,url,1,100,"FULL","",
                false,ApplicationProperties.DhanSessionMode.BSS,"MANUAL",binding);
    }
}
