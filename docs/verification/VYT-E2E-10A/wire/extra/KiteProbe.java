package com.marketdata.dhan;
import com.marketdata.connectivity.manager.WebSocketConnectionManagerImpl;
import com.marketdata.subscription.model.*;
import com.marketdata.subscription.repository.SubscriptionRepository;
import java.util.*;
import java.time.*;
import static org.mockito.Mockito.*;
public class KiteProbe {
 public static void main(String[] args){
 var repo=mock(SubscriptionRepository.class);
 var sockets=mock(WebSocketConnectionManagerImpl.class);
 var source=new HybridSources(null,null,sockets,repo,null,null);
 var master=UUID.randomUUID();
 var target = new SubscriptionTarget(101L,"NIFTY 50","NSE",SubscriptionMode.FULL,
    SubscriptionPriority.CRITICAL_SPOT,"fixture",null,master,null,null,null,"INDEX","INDICES",0,null,null);
 var sys=Instant.now();
 when(sockets.subscriptionSocket("C")).thenReturn(new WebSocketConnectionManagerImpl.LiveSocket("C",4,sys));
 for(var status:List.of(SubscriptionStatus.ACTIVE, SubscriptionStatus.DISPATCHED, SubscriptionStatus.PENDING_ADD)){
 var row=SubscriptionRecord.createInitial(target,"C").withMode(SubscriptionMode.FULL).withStatus(status,null).withObservation(sys.plusSeconds(1),sys);
 when(repo.findByToken(101L)).thenReturn(Optional.of(row));
 System.out.println("status="+status+" validLink="+(source.kiteLink(101L,master)!=null));
 }
 }
}