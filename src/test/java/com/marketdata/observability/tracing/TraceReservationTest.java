package com.marketdata.observability.tracing;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class TraceReservationTest {
    @Test @SuppressWarnings("unchecked")
    void failedRefillCannotMintAnIdOrReuseAResetRange() throws Exception {
        var redis = mock(StringRedisTemplate.class);
        var op = (ValueOperations<String,String>)mock(ValueOperations.class);
        when(redis.opsForValue()).thenReturn(op);
        when(op.increment(NumericTraceIdAllocator.COUNTER_KEY,4L)).thenReturn(4L)
                .thenThrow(new IllegalStateException("client stopped")).thenReturn(4L,12L);
        var ids = new NumericTraceIdAllocator(redis,4,100,2000);
        for (int n=1;n<=4;n++) assertEquals(n,Long.parseLong(ids.nextId()));
        assertThrows(IllegalStateException.class,ids::nextId);
        Thread.sleep(150);
        assertThrows(IllegalStateException.class,ids::nextId);
        Thread.sleep(150);
        assertEquals(9,Long.parseLong(ids.nextId()));
    }

    @Test @SuppressWarnings("unchecked")
    void concurrentAllocatorsCanShareADisjointGlobalNamespace() throws Exception {
        var redis=mock(StringRedisTemplate.class);
        var op=(ValueOperations<String,String>)mock(ValueOperations.class);
        var counter=new AtomicLong();
        when(redis.opsForValue()).thenReturn(op);
        when(op.increment(eq(NumericTraceIdAllocator.COUNTER_KEY),anyLong()))
                .thenAnswer(call -> counter.addAndGet(call.getArgument(1)));
        var first=new NumericTraceIdAllocator(redis,64,100,2000);
        var second=new NumericTraceIdAllocator(redis,64,100,2000);
        var keys=java.util.concurrent.ConcurrentHashMap.<String>newKeySet();
        try (var jobs=java.util.concurrent.Executors.newFixedThreadPool(4)) {
            for (int n=0;n<4;n++) {
                var ids=n%2==0 ? first : second;
                jobs.submit(() -> {
                    for (int i=0;i<1000;i++) keys.add(ids.nextId());
                });
            }
        }
        assertEquals(4000,keys.size());
        assertTrue(keys.stream().allMatch(NumericTraceIdAllocator::isValid));
    }
}
