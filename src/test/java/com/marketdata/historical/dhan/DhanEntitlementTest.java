package com.marketdata.historical.dhan;

import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

class DhanEntitlementTest {
    @ParameterizedTest @ValueSource(ints={200,401,403})
    void loginIsIndependentFromHistoricalPermission(int status) throws Exception {
        var auth=new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());
        var current=DhanHistoricalSession.begin(auth);
        var denied=new ObjectMapper().createObjectNode().put("errorCode","DH-902").put("status","failure");
        var body=new ObjectMapper().writeValueAsBytes(denied);
        var calls=new java.util.concurrent.atomic.AtomicInteger();
        DhanHistoricalHttpTransport transport=(path,token,request)->{
            calls.incrementAndGet();
            if (status==200) return denied;
            throw new DhanHttpException(status,false,body);
        };
        var error=assertThrows(HistoricalClientException.class,()->current.post(transport,"/charts/intraday",null));
        assertFalse(error.retryable());
        assertEquals(0,auth.rejectionReasonCode());
        assertTrue(auth.hasUsableCredentials());
        assertTrue(auth.dataDenied());
        assertThrows(HistoricalClientException.class,()->current.post(transport,"/charts/rollingoption",null));
        assertEquals(1,calls.get());
    }
}
