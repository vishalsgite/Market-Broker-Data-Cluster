package com.marketdata.rustsidecar.nativefeed;

import com.marketdata.connectivity.manager.DhanWebSocketConnectionManager;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.historical.HistoricalTestProperties;
import com.marketdata.connectivity.dhan.DhanConnectionStateManager;
import com.marketdata.auth.service.DhanAuthService;

import com.marketdata.connectivity.websocket.DhanWebSocketClient;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.config.kafka.KafkaTopicProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.beans.factory.BeanCreationException;
import java.util.*;
import static org.mockito.Mockito.*;

public class RoutePolicy {
    public static void main(String[] args) throws Exception {
        for (int flags=0; flags<8; flags++) {
            boolean live=(flags&4)!=0, rust=(flags&2)!=0, shadow=(flags&1)!=0;
            var client=mock(DhanWebSocketClient.class);
            var auth=mock(DhanAuthService.class);
            String id=new UUID(1,2).toString();
            var props=new HashMap<String,Object>();
            props.put("marketdata.rust-sidecar.enabled",String.valueOf(rust));
            props.put("marketdata.native-shadow.directory","unused");
            props.put("marketdata.native-shadow.master",new UUID(2,3).toString());
            props.put("marketdata.native-shadow.bindings[0].canonical",id);
            for(String part:("enabled=true topic=shadow-spring group=isolated mapping=1 max-frame-bytes=1024 "+
                  "max-file-bytes=4096 max-pending=10 max-bytes=40960 reserve-bytes=0 batch=1 replay-per-second=100 "+
                  "retry-millis=25 max-retry-millis=300 drain-millis=1000 ack-millis=3000 "+
                  "bindings[0].provider=DHAN bindings[0].security=1 bindings[0].segment-code=2 "+
                  "bindings[0].venue=X bindings[0].segment=S bindings[0].price-scale=0").split(" ")){
                var pair=part.split("=");
                props.put("marketdata.native-shadow."+pair[0],pair[1]);
            }

            props.put("marketdata.native-shadow.enabled",String.valueOf(shadow));
            var cfg=live?DhanTestProperties.with(DhanTestProperties.liveDhan("example","1000000001",1,1,"FULL"))
                    :HistoricalTestProperties.create();
            var settings=mock(RustSidecarProperties.class);
            when(settings.enabled()).thenReturn(rust);
            String result="allowed";
            try(var ctx=new AnnotationConfigApplicationContext()) {
                ctx.getEnvironment().getPropertySources().addFirst(new MapPropertySource("fixture",props));
                ctx.registerBean(DhanWebSocketConnectionManager.class,()->new DhanWebSocketConnectionManager(
                        client, mock(DhanConnectionStateManager.class), auth,cfg));
                ctx.refresh();
                if(shadow) new NativeConfiguration().nativeSettings(ctx.getEnvironment(),
                        mock(KafkaTopicProperties.class),settings);
            } catch(BeanCreationException e) {
                if(!e.getMostSpecificCause().getMessage().contains("qualified authoritative")) throw e;
                result="live-refused";
            } catch(IllegalStateException e) {
                if(!e.getMessage().contains("isolated native shadow")) throw e;
                result="shadow-refused";
            }
            verifyNoInteractions(auth,client);
            if(!result.equals(live?"live-refused":shadow&&!rust?"shadow-refused":"allowed"))
                throw new AssertionError();
            System.out.println("ROUTE "+live+" "+rust+" "+shadow+" "+result);
        }
    }
}
