package com.marketdata.persistence.repository;

import com.marketdata.persistence.entity.TickEntity;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;

public interface TimescaleTickRepository {
    int batchInsertTicks(Collection<TickEntity> ticks);
    List<TickEntity> findTicksByTokenAndTimeRange(long instrumentToken, Instant from, Instant to, int limit);
    int replay(long token, Instant from, Instant to, Consumer<TickEntity> consumer);
    long streamTicksByTimeRange(Instant from, Instant to, Consumer<TickEntity> consumer);
}