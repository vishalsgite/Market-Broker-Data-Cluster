package com.marketdata.historical.qualified;

import java.nio.file.*;
import org.springframework.boot.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Opt-in operator batch only. No HTTP upload or direct publisher of permissions. */
@Component
@ConditionalOnProperty(name="marketdata.qualified-export.enabled",havingValue="true")
final class ExportRunner implements ApplicationRunner {
    private final QualifiedExport publisher;
    private final Path directory;
    private final Path request;
    private final int bytes;
    ExportRunner(QualifiedExport publisher,@Value("${marketdata.qualified-export.directory}") Path directory,
                 @Value("${marketdata.qualified-export.request}") Path request,
                 @Value("${marketdata.qualified-export.request-bytes}") int bytes) {
        this.publisher=publisher;
        this.directory=directory;
        this.request=request;
        this.bytes=bytes;
    }
    @Override public void run(ApplicationArguments args) throws Exception {
        if(bytes<1 || bytes==Integer.MAX_VALUE) throw new IllegalArgumentException("REQUEST_BYTES");
        var plan=AnalyticalJournal.JSON.readValue(AnalyticalJournal.load(request,bytes),QualifiedExport.Request.class);
        String digest=publisher.publish(plan,directory);
        org.slf4j.LoggerFactory.getLogger(ExportRunner.class).info("Published private export digest={}",digest);
    }
}
