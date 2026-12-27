package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.auth.service.DhanAuthServiceImpl;
import com.marketdata.connectivity.dhan.DhanFeedDisconnect;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.historical.client.HistoricalClientException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Two isolated STATIC sessions in separate JVMs. No HTTP client, BSS or transport is opened. */
public final class DenialProbe {
    static void check(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected entitlement state");
    }

    public static void main(String[] args) throws Exception {
        var auth = new DhanAuthServiceImpl(DhanTestProperties.liveEnabled());
        if (args.length == 0) {
            var history = DhanHistoricalSession.begin(auth);
            System.out.println("WORKER_READY");
            check(System.in.read() == 1);
            history.requireCurrent();
            check(!auth.dataDenied() && auth.hasUsableCredentials());
            var calls = new AtomicInteger();
            DhanHistoricalHttpTransport transport = (path,token,request) -> {
                calls.incrementAndGet();
                return new ObjectMapper().createObjectNode().put("errorCode","DH-902").put("status","failure");
            };
            for (var path : new String[]{"/charts/intraday","/charts/rollingoption"}) {
                try {
                    history.post(transport,path,null);
                    throw new AssertionError("Denied request accepted");
                } catch (HistoricalClientException expected) {
                    check(!expected.retryable());
                }
            }
            check(calls.get()==1 && auth.dataDenialReason()==902 && auth.rejectionReasonCode()==0
                    && auth.hasUsableCredentials());
            System.out.println("WORKER_ALLOWED_UNTIL_OWN_DENIAL reason=902 calls=1 loginRetained=true");
            return;
        }
        String java = Path.of(System.getProperty("java.home"),"bin","java").toString();
        Process worker = new ProcessBuilder(java,args[0],DenialProbe.class.getName())
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            var output = worker.inputReader();
            check("WORKER_READY".equals(output.readLine()));
            var code = DhanFeedDisconnect.parseReasonCode(
                    new byte[]{50,10,0,0,0,0,0,0,38,3}).orElseThrow();
            check(DhanFeedDisconnect.isEntitlementDenial(code));
            auth.denyData(auth.current().orElseThrow(),code);
            check(auth.dataDenied() && auth.dataDenialReason()==806 && auth.rejectionReasonCode()==0
                    && auth.hasUsableCredentials());
            worker.getOutputStream().write(1);
            worker.getOutputStream().close();
            check(worker.waitFor(20,TimeUnit.SECONDS) && worker.exitValue()==0);
            System.out.println("RECEIVER_DENIED reason=806 loginRetained=true");
            System.out.println(output.readLine());
        } finally {
            if (worker.isAlive()) worker.destroyForcibly();
        }
    }
}
