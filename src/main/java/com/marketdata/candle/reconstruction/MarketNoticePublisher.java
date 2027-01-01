package com.marketdata.candle.reconstruction;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** At-least-once. Only the first unacknowledged notice of a stream may advance. */
@Component
@ConditionalOnProperty(name="marketdata.notice.enabled",havingValue="true")
public class MarketNoticePublisher {
    private final JdbcTemplate db;
    private final ObjectMapper mapper;
    private final KafkaTemplate<String,Object> kafka;
    private final String topic;
    private final long timeout;
    private final String publisher;

    public MarketNoticePublisher(JdbcTemplate db,ObjectMapper mapper,KafkaTemplate<String,Object> kafka,
            String topic,long timeout) {
        this(db,mapper,kafka,topic,timeout,"MBDC");
    }

    @org.springframework.beans.factory.annotation.Autowired
    public MarketNoticePublisher(JdbcTemplate db,ObjectMapper mapper,
            @Qualifier("durableKafkaTemplate") KafkaTemplate<String,Object> kafka,
            @Value("${marketdata.notice.topic:mbdc.market.notice.v1}") String topic,
            @Value("${marketdata.notice.timeout-ms:5000}") long timeout,
            @Value("${marketdata.notice.publisher:MBDC}") String publisher) {
        if (!publisher.matches("[A-Za-z0-9_.-]{1,96}")) throw new IllegalArgumentException("Invalid notice publisher");
        this.publisher=publisher;
        if (topic.isBlank() || timeout<1) throw new IllegalArgumentException("Invalid notice configuration");
        this.db=db;
        this.mapper=mapper;
        this.kafka=kafka;
        this.topic=topic;
        this.timeout=timeout;
    }

    private record Item(UUID id,String stream,String body) {}
    @Scheduled(fixedDelayString="${marketdata.notice.interval-ms:1000}")
    @Transactional(rollbackFor=Exception.class)
    public void dispatch() throws Exception {
        var head=db.query("""
                SELECT id,stream,payload::text FROM market_notice n WHERE sent_at IS NULL AND NOT EXISTS(
                   SELECT FROM market_notice p WHERE p.stream=n.stream AND p.sent_at IS NULL
                     AND (p.recorded_at,p.id)<(n.recorded_at,n.id))
                ORDER BY recorded_at,id LIMIT 1 FOR UPDATE SKIP LOCKED
                """,(rs,i)->new Item(rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3)));
        if (head.isEmpty()) return;
        var item=head.getFirst();
        // Identity is meaningful only on the dedicated publisher-ACL topic. Preserve the v1 body.
        var record=new org.apache.kafka.clients.producer.ProducerRecord<String,Object>(
                topic,item.stream,mapper.readTree(item.body));
        record.headers().add("mbdc.publisher.v1",publisher.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        var meta=kafka.send(record)
                .get(timeout,TimeUnit.MILLISECONDS).getRecordMetadata();
        if (!meta.hasOffset() || db.update("""
                UPDATE market_notice SET sent_at=clock_timestamp(),kafka_partition=?,kafka_offset=?
                WHERE id=? AND sent_at IS NULL
                """,meta.partition(),meta.offset(),item.id)!=1)
            throw new IllegalStateException("No confirmed delivery");
    }
}
