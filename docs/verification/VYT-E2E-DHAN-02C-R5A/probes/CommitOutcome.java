package com.marketdata.connectivity.ownership;

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import java.lang.reflect.*;
import java.sql.*;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.core.io.ClassPathResource;
import static java.nio.charset.StandardCharsets.UTF_8;

/** PostgreSQL actually commits before the client is told that its response was lost. */
public final class CommitOutcome {
    private static void require(boolean condition) {
        if(!condition)throw new AssertionError();
    }

    public static void main(String[] args) throws Exception {
        try(var pg=EmbeddedPostgres.builder().setServerConfig("fsync","on")
                .setServerConfig("full_page_writes","on").setServerConfig("synchronous_commit","on").start()){
            var db=pg.getPostgresDatabase();
            var sql=new JdbcTemplate(db);
            var lose=new AtomicBoolean();
            var down=new AtomicBoolean();
            var wrapper=new DelegatingDataSource(db){
                @Override public Connection getConnection() throws SQLException {
                    if(down.get())throw new SQLException("fixture offline","08006");
                    var actual=super.getConnection();
                    return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class[]{Connection.class},(proxy,method,params)->{
                            Object result;
                            try {result=method.invoke(actual,params);}
                            catch(InvocationTargetException error){throw error.getCause();}
                            if(method.getName().equals("commit") && lose.getAndSet(false))
                                throw new SQLException("fixture response unavailable","08006");
                            return result;
                        });
                }
            };
            var client=new JdbcTemplate(wrapper);
            for(String migration:new String[]{"V45__live_gateway_ownership","V54__gateway_generation"})
                sql.execute(new ClassPathResource("db/migration/"+migration+".sql").getContentAsString(UTF_8));
            lose.set(true);
            var unknown=GatewayGenerationTest.gateway(client);
            try {unknown.initialize();throw new AssertionError();}
            catch(org.springframework.transaction.TransactionException expected){require(!unknown.acceptsLiveWork());}
            var owner=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            try {GatewayGenerationTest.gateway(sql).initialize();throw new AssertionError();}
            catch(IllegalStateException blocked){require(blocked.getMessage().contains("already exists"));}
            System.out.println("AMBIGUOUS claimCommitted=1 activeClient=0 secondBlocked=1");
            require(GatewayGenerationTest.fence(sql,owner,1)==1);
            var current=GatewayGenerationTest.gateway(client);
            current.initialize();
            lose.set(true);
            current.checkRegistration();
            require(!current.acceptsLiveWork());
            require(sql.queryForObject("select last_observed_at is not null from gateway_execution where generation=2",Boolean.class));
            var next=sql.queryForObject("select owner_id from live_gateway_ownership",UUID.class);
            down.set(true);
            for(int i=0;i<3;i++)current.checkRegistration();
            try { GatewayGenerationTest.fence(client,next,2); throw new AssertionError(); }
            catch(org.springframework.dao.DataAccessException expected){require(!current.acceptsLiveWork());}
            require(sql.queryForObject("select generation from live_gateway_ownership",Long.class)==2);
            down.set(false);
            current.checkRegistration();
            require(current.acceptsLiveWork() && current.generation()==2);
            System.out.println("AMBIGUOUS snapshotCommitted=1 suspended=1 failedChecks=3 releaseDenied=1 recoveredGeneration=2");
        }
    }
}
