package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.ApplicationProperties;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.nio.file.*;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.mockito.Mockito.*;

/** Compile against R4.2 only, using an isolated database. */
public class PreviousOwner {
    public static void main(String[] args) throws Exception {
        try (var server=EmbeddedPostgres.builder().start()) {
            var jdbc=new JdbcTemplate(server.getPostgresDatabase());
            jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/V45__live_gateway_ownership.sql")));
            var p=mock(ApplicationProperties.class);
            when(p.provider()).thenReturn(mock(ApplicationProperties.Provider.class));
            var a=new LiveGatewayOwnership(jdbc,LiveGatewayOwnership.Role.GATEWAY,p,false);
            var b=new LiveGatewayOwnership(jdbc,LiveGatewayOwnership.Role.GATEWAY,p,false);
            a.initialize();
            a.requireLiveWork();
            // Deliberately violate the old operator prerequisite in this counterexample.
            jdbc.update("delete from live_gateway_ownership");
            b.initialize();
            boolean rejected=false;
            try { a.lockCurrentOwner(); } catch(IllegalStateException fenced) { rejected=true; }
            System.out.printf("BASE cachedA=%s activeB=%s sqlRejected=%s%n",
                a.acceptsLiveWork(),b.acceptsLiveWork(),rejected);
        }
    }
}