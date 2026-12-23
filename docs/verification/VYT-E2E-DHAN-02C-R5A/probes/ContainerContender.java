package com.marketdata.connectivity.ownership;

import com.marketdata.config.application.ApplicationProperties;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

public final class ContainerContender {
    static void await(String signal) throws Exception {
        long stop=System.nanoTime()+TimeUnit.SECONDS.toNanos(180);
        while(!Files.exists(Path.of("/signals",signal))) {
            if(System.nanoTime()>stop) throw new AssertionError(signal);
            Thread.sleep(50);
        }
    }
    static void signal(String s) throws Exception {
        Files.createFile(Path.of("/signals",s));
    }
    static void require(boolean value) {
        if(!value) throw new AssertionError();
    }

    public static void main(String[] args) throws Exception {
        var sql=new JdbcTemplate(new DriverManagerDataSource(
                "jdbc:postgresql://coordinator:5432/postgres?connectTimeout=2&socketTimeout=4","postgres",""));
        var properties=new ApplicationProperties(new ApplicationProperties.Provider(null,null,null),null,null,null,null);
        var a=new LiveGatewayOwnership(sql, LiveGatewayOwnership.Role.GATEWAY,properties,false);
        sql.execute("select 1");
        signal(args[0]+".ready");
        await("start");
        try {
            a.initialize();
        } catch(IllegalStateException blocked) {
            require(blocked.getMessage().contains("already exists"));
            signal(args[0]+".blocked");
            return;
        }
        signal(args[0]+".active");
        if(a.generation()==1) {
            await("offline");
            a.checkRegistration();
            require(!a.acceptsLiveWork());
            signal("uncertain");
            await("restored");
            a.checkRegistration();
            require(a.acceptsLiveWork());
            signal("same-claim");
            await("successor");
            // Deliberately paused after local admission. Only the SQL boundary can decide.
            try {
                a.persist(()->sql.update("insert into effects values (1)"));
                throw new AssertionError("stale write");
            } catch(IllegalStateException fenced) {
                require(!a.acceptsLiveWork());
                signal("stale-blocked");
            }
        } else {
            require(a.generation()==2);
            require(a.persist(()->sql.update("insert into effects values (2)"))==1);
            signal("successor");
            await("stale-blocked");
            require(sql.queryForObject("select count(*) from effects",Integer.class)==1);
            signal("done");
        }
    }
}
