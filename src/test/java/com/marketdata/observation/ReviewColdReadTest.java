package com.marketdata.observation;

import com.marketdata.candle.aggregator.CandleAggregator;
import com.marketdata.candle.model.*;
import com.marketdata.common.models.*;
import com.marketdata.common.time.HighResolutionNanoClock;
import com.marketdata.config.application.JacksonConfig;
import com.marketdata.ingestion.model.*;
import com.marketdata.ingestion.parser.*;
import com.marketdata.instrument.model.*;
import com.marketdata.instrument.resolver.InMemoryInstrumentResolver;
import com.marketdata.normalization.mapper.*;
import com.marketdata.normalization.model.*;
import com.marketdata.normalization.service.MarketDataNormalizationServiceImpl;
import com.marketdata.normalization.timestamp.ExchangeTimestampNormalizer;
import com.marketdata.normalization.unit.*;
import com.marketdata.observability.metrics.MarketDataMetricsFacade;
import com.marketdata.observability.tracing.NumericTraceIdAllocator;
import com.marketdata.persistence.mapper.DefaultPersistenceEntityMapper;
import com.marketdata.persistence.writer.RedisQuoteCacheWriter;
import com.marketdata.publishing.service.MarketDataPublishingService;
import com.marketdata.quality.anomaly.AnomalyDetector;
import com.marketdata.quality.deduplication.MemoryBoundedTickDeduplicator;
import com.marketdata.quality.metrics.QualityMetricsRecorder;
import com.marketdata.quality.quarantine.QuarantineHandler;
import com.marketdata.quality.rule.*;
import com.marketdata.quality.validator.MarketDataQualityValidatorImpl;
import com.marketdata.subscription.selection.InMemoryMarketObservationProvider;
import com.marketdata.subscription.strategy.DynamicAtmOptionStrategy;
import org.junit.jupiter.api.Test;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.testcontainers.containers.GenericContainer;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import static com.marketdata.observation.ReviewDeliveryTest.*;

class ReviewColdReadTest {
    @Test
    @SuppressWarnings("unchecked")
    void unavailableRedisIsNotAnEmptyHistory(){
        RedisTemplate<String,Object> redis=mock(RedisTemplate.class);
        when(redis.opsForValue()).thenThrow(new org.springframework.data.redis.RedisConnectionFailureException("fixture"));
        var tasks=new ArrayList<Runnable>();
        var metrics=mock(MarketDataMetricsFacade.class);
        var cache=new RedisQuoteCacheWriter(redis,tasks::add,metrics);
        var delayed=STORE.toQuoteSnapshot(event(full(9700,9900,5),12)).withCanonicalInstrumentId(CANONICAL);
        cache.updateQuoteCache(delayed);
        System.out.println("PROBE coldFailure retained="+cache.getAllL1Quotes().size()+" queued="+tasks.size());
        assertTrue(cache.getAllL1Quotes().isEmpty());
        assertTrue(tasks.isEmpty());
        verify(metrics).incrementRedisQuoteWriteFailures();
    }
}
