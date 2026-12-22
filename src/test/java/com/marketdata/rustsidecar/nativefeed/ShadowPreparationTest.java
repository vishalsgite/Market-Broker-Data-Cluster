package com.marketdata.rustsidecar.nativefeed;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.observation.ObservationJournal;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ShadowPreparationTest {
    @TempDir Path dir;

    @Test @SuppressWarnings("unchecked")
    void assignmentAndOldCommitDoNotHideUnavailableSchema() throws Exception {
        try(var pg=EmbeddedPostgres.builder().start()){
            var jdbc=new JdbcTemplate(pg.getPostgresDatabase());
            var inbox=new NativeInbox(jdbc,new ObservationJournal(jdbc,new ObjectMapper().findAndRegisterModules()),
                    OwnershipReviewTest.cfg(dir),Clock.systemUTC());
            var listener=(KafkaMessageListenerContainer<String,String>)mock(KafkaMessageListenerContainer.class);
            when(listener.isRunning()).thenReturn(true);
            when(listener.getAssignedPartitions()).thenReturn(List.of(new TopicPartition("isolated",0)));
            var health=new NativeConfiguration().nativeConsumerHealth(listener,inbox);
            assertFalse(inbox.prepare());
            assertEquals("DOWN",health.health().getStatus().getCode());
            for(var script:List.of("V51__typed_market_observations","V53__native_market_evidence"))
                jdbc.execute(Files.readString(Path.of("src/main/resources/db/migration/"+script+".sql")));
            assertTrue(inbox.prepare());
            assertTrue(inbox.prepare());
            assertEquals(0,inbox.lastCommitMillis());
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM native_market_evidence",Integer.class));
            assertEquals(0,jdbc.queryForObject("SELECT count(*) FROM typed_market_observations",Integer.class));
            assertEquals("READ_OK",health.health().getDetails().get("databaseProbe"));
            assertEquals("UNKNOWN",health.health().getDetails().get("marketFreshness"));
            inbox.committed();
            jdbc.execute("ALTER TABLE typed_market_observations RENAME TO temporarily_unavailable");
            assertEquals("DOWN",health.health().getStatus().getCode());
            jdbc.execute("ALTER TABLE temporarily_unavailable RENAME TO typed_market_observations");
            assertEquals("UP",health.health().getStatus().getCode());
            inbox.failed();
            assertEquals("DOWN",health.health().getStatus().getCode());
            assertEquals("SHADOW_ONLY",health.health().getDetails().get("economicEligibility"));
        }
    }
}
