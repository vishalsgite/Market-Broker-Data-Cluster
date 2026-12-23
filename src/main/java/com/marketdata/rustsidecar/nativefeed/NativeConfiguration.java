package com.marketdata.rustsidecar.nativefeed;


import com.marketdata.observability.metrics.PathTiming;
import static com.marketdata.observability.metrics.PathTiming.Step.*;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.observation.ObservationJournal;
import com.marketdata.rustsidecar.config.RustSidecarProperties;
import com.marketdata.rustsidecar.lifecycle.RustSidecarLifecycleManager;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;

import java.io.IOException;
import java.time.Clock;
import java.util.Map;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name="marketdata.native-shadow.enabled", havingValue="true")
public class NativeConfiguration {
    @Bean NativeSettings nativeSettings(Environment environment, KafkaTopicProperties topics,
                                        RustSidecarProperties rust) throws ReflectiveOperationException {
        var settings = Binder.get(environment).bind("marketdata.native-shadow", NativeSettings.class).get();
        if (!rust.enabled() || settings.topic().equals(rust.defaultTopic()))
            throw new IllegalStateException("Requires an isolated native shadow topic");
        for (var part : KafkaTopicProperties.class.getRecordComponents())
            if (settings.topic().equals(part.getAccessor().invoke(topics)))
                throw new IllegalStateException("Native topic overlaps an existing contract");
        return settings;
    }

    @Bean NativeSpool nativeSpool(NativeSettings settings, LiveGatewayOwnership owner) throws IOException {
        owner.checkBatch();
        return new NativeSpool(settings, owner::checkBatch);
    }

    @Bean NativeRelay nativeRelay(NativeSettings settings, NativeSpool spool, RustSidecarLifecycleManager manager,
                                  LiveGatewayOwnership ownership, MeterRegistry metrics) {
        return new NativeRelay(settings, spool, manager, ownership, metrics);
    }

    @Bean NativeInbox nativeInbox(JdbcTemplate jdbc, ObservationJournal journal, NativeSettings settings,
                                   LiveGatewayOwnership owner) {
        return new NativeInbox(jdbc, journal, settings, Clock.systemUTC(), owner);
    }

    @Bean KafkaMessageListenerContainer<String,String> nativeListener(NativeSettings settings,
            RustSidecarProperties rust, NativeInbox inbox, MeterRegistry metrics) {
        // Prepare the production transaction and codecs before Kafka assignment.
        // An outage must leave existing broker evidence available for recovery.
        long preparing=System.nanoTime();
        boolean prepared=inbox.prepare();
        metrics.timer("native.shadow.preparation","result",prepared?"ready":"unavailable")
                .record(System.nanoTime()-preparing,java.util.concurrent.TimeUnit.NANOSECONDS);
        metrics.timer("native.shadow.sql.commit");
        for (var outcome:NativeInbox.Result.values())
            metrics.counter("native.shadow.sql","result",outcome.name());
        var consumer = new DefaultKafkaConsumerFactory<String,String>(Map.of(
                "bootstrap.servers", rust.kafkaBrokers(), "group.id", settings.group(),
                "auto.offset.reset", "earliest", "isolation.level", "read_committed",
                "max.poll.records",Math.min(256,settings.batch()), "enable.auto.commit", false, "allow.auto.create.topics", false),
                new StringDeserializer(), new StringDeserializer());
        var props = new ContainerProperties(settings.topic());
        props.setAckMode(ContainerProperties.AckMode.BATCH);
        props.setSyncCommits(true);
        metrics.gauge("native.shadow.sql.last.commit.ms",inbox,NativeInbox::lastCommitMillis);
        props.setMessageListener((BatchMessageListener<String,String>) records -> {
            if (records.isEmpty()) return;
            var record=records.getFirst();
            try (var interval = PathTiming.start(CONSUME, record.offset())) {
                long start=System.nanoTime();
                var results=inbox.acceptBatch(records);
                inbox.committed();
                metrics.timer("native.shadow.sql.commit").record(System.nanoTime()-start,
                        java.util.concurrent.TimeUnit.NANOSECONDS);
                for (var result:results)
                    metrics.counter("native.shadow.sql", "result", result.name()).increment();
            } catch (RuntimeException failure) {
                inbox.failed();
                metrics.counter("native.shadow.sql", "result", "failed").increment();
                throw new IllegalStateException("Native reconciliation failed at partition "
                        + record.partition() + " offset " + record.offset());
            }
        });
        var listener = new KafkaMessageListenerContainer<>(consumer, props);
        listener.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());
        metrics.gauge("native.shadow.consumer.lag.max",listener,NativeConfiguration::consumerLag);
        return listener;
    }

    // A fetch-position sample is separate from committed offsets and SQL visibility.
    static double consumerLag(KafkaMessageListenerContainer<String,String> listener) {
        if (!listener.isRunning()) return Double.NaN;
        try {
            return listener.metrics().values().stream().flatMap(metrics->metrics.values().stream())
                    .filter(m->"records-lag-max".equals(m.metricName().name()))
                    .map(org.apache.kafka.common.Metric::metricValue).filter(Number.class::isInstance)
                    .mapToDouble(v->((Number)v).doubleValue()).filter(v->Double.isFinite(v) && v>=0)
                    .max().orElse(Double.NaN);
        } catch(RuntimeException unavailable) { return Double.NaN; }
    }

    @Bean org.springframework.boot.actuate.health.HealthIndicator nativeConsumerHealth(
            @org.springframework.beans.factory.annotation.Qualifier("nativeListener")
            KafkaMessageListenerContainer<String,String> listener, NativeInbox inbox) {
        return () -> {
            var partitions=listener.getAssignedPartitions();
            boolean assigned=listener.isRunning() && partitions!=null && !partitions.isEmpty();
            double lag=assigned?consumerLag(listener):Double.NaN;
            long commit=inbox.lastCommitMillis();
            boolean failed=inbox.sqlFailure();
            boolean reachable=assigned && inbox.probeDatabase();
            var health=reachable && !failed ? org.springframework.boot.actuate.health.Health.up()
                    : org.springframework.boot.actuate.health.Health.down();
            return health.withDetail("assigned",assigned)
                    .withDetail("databaseProbe",!assigned?"UNKNOWN":reachable?"READ_OK":"UNAVAILABLE")
                    .withDetail("consumerPath",reachable && !failed?"AVAILABLE":"NOT_READY")
                    .withDetail("economicEligibility","SHADOW_ONLY")
                    .withDetail("fetchLagMax",Double.isFinite(lag)?lag:"UNKNOWN")
                    .withDetail("sql",failed?"FAILED":commit==0?"UNKNOWN":"LAST_COMMIT_OK")
                    .withDetail("lastSqlCommitEpochMillis",commit==0?"UNKNOWN":commit)
                    .withDetail("offsetReconciliation","UNKNOWN").withDetail("marketFreshness","UNKNOWN").build();
        };
    }
}
