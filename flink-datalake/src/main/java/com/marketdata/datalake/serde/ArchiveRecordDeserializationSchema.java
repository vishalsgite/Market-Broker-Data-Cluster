package com.marketdata.datalake.serde;

import com.marketdata.datalake.model.ArchiveCandleRecord;
import com.marketdata.datalake.model.ArchiveRecordValidator;
import com.marketdata.datalake.model.DlqEvent;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;

/**
 * Deserializes each raw Kafka record from the {@code marketdata.historical.archive}
 * topic into a {@link ParsedEnvelope}: either a validated {@link ArchiveCandleRecord}
 * ready for the Iceberg sink, or a {@link DlqEvent} describing why it was rejected.
 *
 * <p>Never throws: a malformed payload or validation failure becomes a DLQ envelope
 * rather than failing the Flink job, per the Phase 7 mandate's "dead-letter
 * handling" requirement and the platform-wide "no silent event loss" principle -
 * the raw bytes are preserved verbatim in the DLQ envelope.</p>
 */
public final class ArchiveRecordDeserializationSchema implements KafkaRecordDeserializationSchema<ParsedEnvelope> {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(ArchiveRecordDeserializationSchema.class);

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> consumerRecord, Collector<ParsedEnvelope> out) {
        byte[] valueBytes = consumerRecord.value();
        String raw = valueBytes == null ? "" : new String(valueBytes, StandardCharsets.UTF_8);
        try {
            var value = ArchiveJsonMapper.get().readTree(raw);
            if (value == null || !value.path("volume").isIntegralNumber()
                    || !value.path("volume").canConvertToLong()
                    || value.hasNonNull("openInterest") && (!value.path("openInterest").isIntegralNumber()
                    || !value.path("openInterest").canConvertToLong()))
                throw new IllegalArgumentException("Missing or invalid archive quantity");
            ArchiveCandleRecord parsed = ArchiveJsonMapper.get().readValue(raw, ArchiveCandleRecord.class);
            Optional<String> rejectionReason = ArchiveRecordValidator.validate(parsed);
            if (rejectionReason.isPresent()) {
                out.collect(ParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw, rejectionReason.get())));
                return;
            }
            out.collect(ParsedEnvelope.ofRecord(parsed));
        } catch (Exception e) {
            log.warn("Failed to parse archive record from topic={} partition={} offset={}: {}",
                    consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset(), e.toString());
            out.collect(ParsedEnvelope.ofDlq(toDlqEvent(consumerRecord, raw, "parse error: " + e)));
        }
    }

    private static DlqEvent toDlqEvent(ConsumerRecord<byte[], byte[]> consumerRecord, String raw, String reason) {
        return new DlqEvent(raw, reason, Instant.now(), consumerRecord.topic(),
                consumerRecord.partition(), consumerRecord.offset());
    }

    @Override
    public TypeInformation<ParsedEnvelope> getProducedType() {
        return TypeInformation.of(ParsedEnvelope.class);
    }
}
