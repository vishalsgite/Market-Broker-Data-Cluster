package com.marketdata.persistence.writer;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.marketdata.common.models.NormalizedTick;
import com.marketdata.config.kafka.KafkaTopicProperties;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.instrument.canonical.LiveMarketDataProvider;
import com.marketdata.normalization.model.TimestampSource;
import com.marketdata.persistence.entity.TickEntity;
import com.marketdata.persistence.mapper.PersistenceEntityMapper;
import com.marketdata.persistence.repository.TimescaleTickRepository;
import com.marketdata.publishing.model.EventMetadata;
import com.marketdata.publishing.model.EventType;
import com.marketdata.publishing.model.MarketEventEnvelope;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.BatchMessageListener;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.IOException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Reconciles accepted live ticks across a gateway stop before the asynchronous database flush. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "marketdata.persistence.committed-tick-recovery", name = "enabled", havingValue = "true")
class CommittedTickPersistence {
    private static final Duration BROKER_TIMEOUT = Duration.ofSeconds(5);
    private static final int MAX_ENVELOPE = 65_536;
    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(CommittedTickPersistence.class);

    @Bean(destroyMethod = "close")
    Admin committedTickRecoveryMetadata(KafkaProperties kafka) {
        return Admin.create(kafka.buildAdminProperties());
    }

    @Bean
    KafkaMessageListenerContainer<String, String> committedTickPersistenceListener(
            KafkaProperties kafka, KafkaTopicProperties topics, Admin committedTickRecoveryMetadata,
            LiveGatewayOwnership ownership, LiveMarketDataProvider liveProvider, ObjectMapper json,
            PersistenceEntityMapper mapper, TimescaleTickRepository repository, PlatformTransactionManager manager,
            @Value("${marketdata.persistence.committed-tick-recovery.topic-id}") String topicId) {
        var pinnedId = Uuid.fromString(topicId);
        String topic = topics.normalizedTicks();
        var consumer = new HashMap<>(kafka.buildConsumerProperties());
        consumer.put(ConsumerConfig.GROUP_ID_CONFIG, "mbdc-live-tick-persistence-v1-" + pinnedId);
        consumer.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumer.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        consumer.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        consumer.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumer.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 128);
        var factory = new DefaultKafkaConsumerFactory<>(consumer, new StringDeserializer(), new StringDeserializer());
        var transaction = new TransactionTemplate(manager);
        var provider = liveProvider.legacySource();
        var decoder = json.readerFor(json.getTypeFactory().constructParametricType(MarketEventEnvelope.class,
                NormalizedTick.class));
        var settings = new ContainerProperties(topic);
        settings.setAckMode(ContainerProperties.AckMode.BATCH);
        settings.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Consumer<?, ?> reader, Collection<TopicPartition> partitions) {
                requireTopic(committedTickRecoveryMetadata, topic, pinnedId);
                var committed = reader.committed(Set.copyOf(partitions), BROKER_TIMEOUT);
                var starts = reader.beginningOffsets(partitions, BROKER_TIMEOUT);
                var ends = reader.endOffsets(partitions, BROKER_TIMEOUT);
                for (var partition : partitions) {
                    var prior = committed.get(partition);
                    long next = prior == null ? 0 : prior.offset();
                    if (next < starts.get(partition) || next > ends.get(partition)) {
                        throw new IllegalStateException("Committed tick persistence source is outside retained offsets for " + partition);
                    }
                    reader.seek(partition, next);
                }
            }
        });
        settings.setMessageListener((BatchMessageListener<String, String>) batch -> {
            var ticks = new ArrayList<TickEntity>();
            for (var record : batch) {
                var tick = decode(record, decoder, json, mapper, provider);
                if (tick != null) ticks.add(tick);
            }
            if (!ticks.isEmpty()) {
                transaction.executeWithoutResult(status -> {
                    ownership.lockCurrentOwner();
                    repository.batchInsertTicks(ticks);
                });
            }
        });
        var listener = new KafkaMessageListenerContainer<>(factory, settings);
        listener.setAutoStartup(ownership.acceptsLiveWork());
        listener.setCommonErrorHandler(new DatabaseRetry());
        return listener;
    }

    static TickEntity decode(ConsumerRecord<String, String> record, ObjectReader decoder, ObjectMapper json,
                             PersistenceEntityMapper mapper, com.marketdata.instrument.canonical.ProviderName provider) {
        try {
            if (record.value() == null || record.value().length() > MAX_ENVELOPE) {
                throw new IllegalArgumentException("Invalid normalized tick size");
            }
            var raw = json.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(record.value());
            if (raw == null || !raw.path("metadata").isObject()) {
                throw new IllegalArgumentException("Missing normalized tick metadata");
            }
            if (!raw.path("metadata").path("sourceInstanceId").asText().endsWith(EventMetadata.livePersistenceSuffix(provider))) {
                return null;
            }
            // Binding via a generic JsonNode can round numeric epoch seconds through double.
            // Parse the original record so nanosecond identity survives old numeric and ISO timestamps.
            MarketEventEnvelope<NormalizedTick> envelope = decoder
                    .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT).readValue(record.value());
            var meta = envelope.metadata();
            var tick = envelope.payload();
            if (meta.eventId() == null || meta.eventType() != EventType.TICK_NORMALIZED
                    || meta.schemaVersion() != EventType.TICK_NORMALIZED.getCurrentSchemaVersion()
                    || meta.instrumentToken() <= 0 || tick == null || meta.instrumentToken() != tick.instrumentToken()) {
                throw new IllegalArgumentException("Invalid accepted live tick envelope");
            }
            if (tick.wireObservation() != null && tick.wireObservation().delivery() != null
                    && !provider.name().equals(tick.wireObservation().delivery().provider())) {
                throw new IllegalArgumentException("Delivery origin differs from accepted source");
            }
            checkWireClocks(tick);
            String canonical = meta.canonicalInstrumentId();
            if (canonical != null && !java.util.UUID.fromString(canonical).toString().equalsIgnoreCase(canonical))
                throw new IllegalArgumentException("Invalid canonical tick identity");
            String key = canonical == null ? provider.name().toLowerCase(Locale.ROOT) + ":" + tick.instrumentToken() : canonical;
            if (!key.equals(record.key()) && !(canonical == null && Long.toString(tick.instrumentToken()).equals(record.key()))) {
                throw new IllegalArgumentException("Accepted live tick does not match its partition key");
            }
            var entity = mapper.toTickEntity(tick).withCanonicalInstrumentId(canonical);
            return canonical != null && tick.timestampSource() == TimestampSource.EXCHANGE_WIRE
                    && tick.exchangeTimestamp() != null ? entity.withCandleProvider(provider.name()) : entity;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Unreadable accepted live tick", malformed);
        }
    }

    private static void checkWireClocks(NormalizedTick tick) {
        var wire = tick.wireObservation();
        if (wire == null || !"KITE_V3".equals(wire.protocol()) || wire.fields() == null) return;
        var fields = wire.fields();
        var exchange = wireInstant(fields.exchangeSeconds());
        var trade = wireInstant(fields.lastTradeSeconds());
        var effective = tick.exchangeTimestamp();
        boolean valid = switch (tick.timestampSource()) {
            case EXCHANGE_WIRE -> exchange != null && exchange.equals(effective);
            case LAST_TRADED_FALLBACK -> trade != null && trade.equals(effective);
            case CLAMPED_SKEW, INGRESS_FALLBACK -> tick.systemIngressTimestamp().equals(effective);
            case MISSING -> effective == null;
        };
        if (!valid || !java.util.Objects.equals(trade, tick.lastTradedTimestamp()))
            throw new IllegalArgumentException("Kite clock differs from retained evidence");
    }

    private static Instant wireInstant(Long seconds) {
        if (seconds == null || seconds == 0) return null;
        if (seconds < 0 || seconds > 0xffff_ffffL) throw new IllegalArgumentException("Invalid Kite wire epoch");
        return Instant.ofEpochSecond(seconds);
    }

    private static void requireTopic(Admin admin, String topic, Uuid expected) {
        try {
            var described = admin.describeTopics(Set.of(topic)).allTopicNames().get(BROKER_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (!expected.equals(described.get(topic).topicId())) {
                throw new IllegalStateException("Committed tick persistence topic identity changed");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while checking committed tick source", interrupted);
        } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException failure) {
            throw new IllegalStateException("Cannot verify committed tick persistence topic identity", failure);
        }
    }

    private static final class DatabaseRetry extends CommonContainerStoppingErrorHandler {
        @Override
        public boolean isAckAfterHandle() {
            return false;
        }

        @Override
        public void handleBatch(Exception failure, ConsumerRecords<?, ?> batch, Consumer<?, ?> consumer,
                                MessageListenerContainer container, Runnable invokeListener) {
            if (transientDatabaseFailure(failure)) {
                try {
                    Thread.sleep(Duration.ofSeconds(1));
                    LOG.warn("Committed tick persistence will retry the uncommitted batch after PostgreSQL failure");
                    batch.partitions().forEach(partition -> consumer.seek(partition, batch.records(partition).getFirst().offset()));
                    return;
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            super.handleBatch(failure, batch, consumer, container, invokeListener);
        }

        private static boolean transientDatabaseFailure(Throwable failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof TransactionSystemException transaction && transaction.getApplicationException() != null) {
                    return transientDatabaseFailure(transaction.getApplicationException());
                }
                if (cause instanceof SQLException sql) {
                    String state = sql.getSQLState();
                    if (state == null ? sql instanceof SQLTransientConnectionException : state.startsWith("08")
                            || Set.of("57P01", "57P02", "57P03", "40001", "40P01").contains(state)) return true;
                }
            }
            return false;
        }
    }
}
