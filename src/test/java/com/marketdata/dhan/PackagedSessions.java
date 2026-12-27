package com.marketdata.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.dhan.DhanTestProperties;
import com.marketdata.connectivity.session.BrokerSessionProperties;
import com.sun.net.httpserver.HttpServer;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

/** The release jar runs on loopback with a private schema and a synthetic broker. */
public final class PackagedSessions implements AutoCloseable {
    public static final String OWNER="owner_"+"a".repeat(36), LIVE="live_"+"b".repeat(36), HISTORY="history_"+"c".repeat(36);
    static final String PREFIX="synthetic_market_";
    private final HttpClient http=HttpClient.newHttpClient();
    private final ObjectMapper json=new ObjectMapper();
    private final HttpServer broker;
    private final Path log;
    private final ProcessBuilder command;
    public final URI base;
    private Process process;
    volatile boolean reject;
    volatile boolean unknown;
    private final boolean consent;
    public static final String KITE_LIVE="kite_"+"k".repeat(36);
    private static final String KITE_OWNER="operator_"+"o".repeat(36);

    public PackagedSessions(EmbeddedPostgres pg, Path dir, boolean consent) throws Exception {
        this(pg,dir,consent,false);
    }

    public static PackagedSessions kite(EmbeddedPostgres pg,Path dir) throws Exception {
        return new PackagedSessions(pg,dir,false,true);
    }

    private PackagedSessions(EmbeddedPostgres pg,Path dir,boolean consent,boolean kite) throws Exception {
        this.consent=consent;
        String schema=kite ? "kite_scope" : consent ? "consent_scope" : "manual_scope";
        new JdbcTemplate(pg.getPostgresDatabase()).execute("create schema "+schema);
        broker=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        broker.createContext("/",ex -> {
            String token=ex.getRequestHeaders().getFirst("access-token");
            int status=200;
            String response=switch (ex.getRequestURI().getPath()) {
                case "/session/token", "/user/profile" -> {
                    if (!kite) status=404;
                    yield """
                            {"status":"success","data":{"user_id":"FIX123","api_key":"OFFLINE_TEST_ONLY",
                            "broker":"ZERODHA","access_token":"synthetic_market_kite"}}
                            """;
                }
                case "/v2/profile" -> {
                    if (reject || token==null || !token.startsWith(PREFIX)) status=401;
                    if (unknown) status=503;
                    yield "{\"dhanClientId\":\""+(token!=null && token.endsWith("wrong")?"456":"123")+"\"}";
                }
                case "/app/generate-consent" -> "{\"status\":\"success\",\"consentAppId\":\"synthetic_id\"}";
                case "/app/consumeApp-consent" -> "{\"dhanClientId\":\"123\",\"appId\":\"testapp\",\"accessToken\":\""
                        +PREFIX+"consent\",\"expiryTime\":\""+Instant.now().plusSeconds(600)+"\"}";
                default -> { status=404; yield "{}"; }
            };
            var bytes=response.getBytes(UTF_8);
            ex.sendResponseHeaders(status,bytes.length);
            try (ex) { ex.getResponseBody().write(bytes); }
        });
        String mock="http://127.0.0.1:"+broker.getAddress().getPort();
        try (var socket=new java.net.ServerSocket(0,1,InetAddress.getByName("127.0.0.1"))) {
            base=URI.create("http://127.0.0.1:"+socket.getLocalPort());
        }
        log=dir.resolve(schema+".log");
        var jar=Path.of(System.getProperty("phase9.bss")).toRealPath();
        command=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
                "-XX:ActiveProcessorCount=2","-Xmx240m","-jar",jar.toString(),"--server.address=127.0.0.1",
                "--bss.api-base="+mock,"--bss.broker-login="+mock+"/connect/login","--bss.public-base="+base)
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log.toFile()));
        var env=command.environment();
        env.keySet().removeIf(k -> !Set.of("SYSTEMROOT","WINDIR","TEMP","TMP","PATH","HOME","USERPROFILE")
                .contains(k.toUpperCase(Locale.ROOT)));
        env.put("SPRING_PROFILES_ACTIVE","dhan,fixture");
        env.put("BSS_PORT",Integer.toString(base.getPort()));
        env.put("BSS_JDBC_URL",pg.getJdbcUrl("postgres","postgres"));
        env.put("BSS_DB_USER","postgres");
        env.put("BSS_DB_PASSWORD","fixture");
        env.put("BSS_DB_SCHEMA",schema);
        env.put("BSS_PLATFORM_OWNER","fixture");
        env.put("BSS_DHAN_CLIENT_ID","123");
        env.put("BSS_APPLICATION","market");
        env.put("BSS_ISSUER_ENABLED","true");
        env.put("BSS_OWNER_TOKEN",OWNER);
        env.put("BSS_MBDC_TOKEN",LIVE);
        env.put("BSS_MBDC_HISTORY_TOKEN",HISTORY);
        env.put("BSS_CONNECTION_CEILING","4");
        env.put("BSS_MBDC_SLOTS","4");
        env.put("BSS_ENCRYPTION_KEY",Base64.getEncoder().encodeToString(new byte[32]));
        if (consent) {
            env.put("BSS_DHAN_APP_ID","testapp");
            env.put("BSS_DHAN_APP_SECRET","fixture-only-secret");
        }
        if (kite) {
            env.put("SPRING_PROFILES_ACTIVE","fixture");
            env.remove("BSS_DHAN_CLIENT_ID");
            env.put("BSS_OWNER_TOKEN",KITE_OWNER);
            env.put("BSS_MBDC_TOKEN",KITE_LIVE);
            env.put("BSS_MBDC_HISTORY_TOKEN","h".repeat(36));
            env.put("BSS_SENTINEL_TOKEN","s".repeat(36));
            env.put("BSS_KITE_ACCOUNT","FIX123");
            env.put("BSS_KITE_API_KEY","OFFLINE_TEST_ONLY");
            env.put("BSS_KITE_API_SECRET","fixture-only-secret");
            env.put("BSS_CONNECTION_CEILING","3");
            env.put("BSS_MBDC_SLOTS","2");
            var key=new byte[32];
            Arrays.fill(key,(byte)1);
            env.put("BSS_ENCRYPTION_KEY",Base64.getEncoder().encodeToString(key));
        }
        broker.start();
        try { start(); } catch (Throwable failure) { close(); throw failure; }
    }

    void start() throws Exception {
        process=command.start();
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> {
            if (!process.isAlive()) {
                String cause=Files.readAllLines(log).stream().filter(l -> l.startsWith("Caused by: "))
                        .reduce((a,b)->b).orElse("no cause");
                fail("BSS launch failed "+cause.split(": ",3)[1]);
            }
            try { return request("/actuator/health/readiness",null,null).statusCode()==200; }
            catch (IOException starting) { return false; }
        });
    }

    void stop() throws Exception {
        process.destroy();
        if (!process.waitFor(15,TimeUnit.SECONDS)) process.destroyForcibly().waitFor();
    }

    @Override public void close() throws Exception {
        try { if (process!=null && process.isAlive()) stop(); } finally { broker.stop(0); }
        var lines=Files.readString(log);
        for (String secret : List.of(PREFIX,OWNER,LIVE,HISTORY,KITE_LIVE,KITE_OWNER,"fixture-only-secret","fixture_handoff_"))
            assertFalse(lines.contains(secret),"sensitive BSS diagnostic");
    }

    HttpResponse<String> request(String path,String bearer,Object body) throws Exception {
        var req=HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(8));
        if (bearer!=null) req.header("Authorization","Bearer "+bearer);
        if (body!=null) req.header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)));
        return http.send(req.build(),HttpResponse.BodyHandlers.ofString());
    }

    public void restart() throws Exception {
        stop();
        start();
    }

    public void kiteLogin() throws Exception { kiteLogin(1); }

    public void kiteLogin(int generation) throws Exception {
        var attempt=request("/owner/v1/kite/login",KITE_OWNER,Map.of());
        assertEquals(200,attempt.statusCode());
        var target=URI.create(json.readTree(attempt.body()).path("loginUrl").asText());
        String params=Arrays.stream(target.getQuery().split("&"))
                .filter(e -> e.startsWith("redirect_params=")).findFirst().orElseThrow().substring(16);
        var callback=request("/callback/v1/kite?"+params+"&request_token=fixture_handoff_kite"+generation+"&status=success",null,null);
        assertEquals(200,callback.statusCode());
        assertEquals(generation,json.readTree(callback.body()).path("generation").longValue());
    }

    public JsonNode owner(String action,Object body) throws Exception {
        var response=request("/owner/v1/dhan/"+action,OWNER,body);
        assertEquals(200,response.statusCode(),action);
        return json.readTree(response.body());
    }

    JsonNode issue(String id, Instant deadline, String expected) throws Exception {
        var login=owner("login",Map.of());
        String attempt=login.path("attemptId").asText();
        assertFalse(attempt.isBlank());
        if (consent) assertTrue(login.path("loginUrl").asText().contains("consentAppId=synthetic_id"));
        var input=consent ? Map.of("attemptId",attempt,"tokenId","fixture_handoff_"+id)
                : Map.of("attemptId",attempt,"accessToken",PREFIX+id,"expiresAt",deadline.toString());
        var result=owner("exchange",input);
        assertEquals(expected,result.path("outcome").asText());
        assertEquals(result,owner("exchange",input));
        return result;
    }

    public void issue(int generation) throws Exception { issue(generation,600); }

    public void issue(int generation, int validitySeconds) throws Exception {
        assertEquals(generation,issue(Integer.toString(generation),Instant.now().plusSeconds(validitySeconds),"COMMITTED")
                .path("generation").asInt());
    }

    public ApplicationProperties.Dhan configuration(boolean history) {
        var bss=new BrokerSessionProperties(base,history?"mbdc-history":"mbdc",history?HISTORY:LIVE,
                "fixture","123","market",true,Duration.ofSeconds(3),Duration.ofMillis(100),
                Duration.ofSeconds(30),Duration.ofSeconds(history ? 3 : 30),Duration.ofSeconds(1),Duration.ofSeconds(2));
        var ws=DhanTestProperties.liveDhan(null,"123",1,12,"FULL");
        return new ApplicationProperties.Dhan(true,null,"SECOND","UNIX_1970","EXCLUSIVE","Asia/Kolkata",5,
                !history,"123",ws.websocketUrl(),1,12,"FULL",ws.instrumentsUrl(),true,
                ApplicationProperties.DhanSessionMode.BSS,consent?"testapp":"MANUAL",bss);
    }
}
