package com.marketdata.candle.reconstruction;

import com.marketdata.candle.builder.TimeFrameBucketResolver;
import com.marketdata.candle.correction.outbox.CandleCorrectionOutboxRepository;
import com.marketdata.candle.model.CandleBar;
import com.marketdata.candle.model.CandleCorrectionRecord;
import com.marketdata.candle.model.TimeFrame;
import com.marketdata.candle.repository.CandleRepository;
import com.marketdata.candle.validator.CandleIntegrityValidator;
import com.marketdata.common.constants.MarketTimeConstants;
import com.marketdata.connectivity.ownership.LiveGatewayOwnership;
import com.marketdata.historical.archive.HistoricalArchiveEventPublisher;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
@ConditionalOnProperty(prefix = "marketdata.candle", name = "committed-reconstruction", havingValue = "true")
public class CommittedCandleReconstruction {
    @org.springframework.beans.factory.annotation.Autowired
    private com.marketdata.calendar.service.ContractSessions sessions;
    static final String REASON = "COMMITTED_TICK_RECONSTRUCTION";
    private static final Optional<String> INSUFFICIENT =
            Optional.of("Insufficient committed evidence or incompatible candle identity");
    private final CommittedCandleStore store;
    private final CandleRepository candles;
    private final CandleCorrectionOutboxRepository outbox;
    private final HistoricalArchiveEventPublisher archive;
    private final CandleIntegrityValidator validator;
    private final TimeFrameBucketResolver buckets;
    private final LiveGatewayOwnership ownership;
    private final Clock clock;
    private final TransactionTemplate transaction;
    private final List<TimeFrame> rollups;
    private final int batchSize;

    public CommittedCandleReconstruction(CommittedCandleStore store, CandleRepository candles,
            CandleCorrectionOutboxRepository outbox, HistoricalArchiveEventPublisher archive,
            CandleIntegrityValidator validator, TimeFrameBucketResolver buckets, LiveGatewayOwnership ownership,
            Clock clock, PlatformTransactionManager transactionManager,
            @Value("${marketdata.candle.live-rollup-timeframes:5m,15m}") String configuredFrames,
            @Value("${marketdata.candle.reconstruction-batch-size:64}") int batchSize) {
        this.store = store;
        this.candles = candles;
        this.outbox = outbox;
        this.archive = archive;
        this.validator = validator;
        this.buckets = buckets;
        this.ownership = ownership;
        this.clock = clock;
        this.transaction = new TransactionTemplate(transactionManager);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.rollups = Arrays.stream(configuredFrames.split(",")).map(String::trim).filter(s -> !s.isEmpty())
                .map(TimeFrame::fromCode).filter(f -> f != TimeFrame.ONE_MINUTE && f != TimeFrame.ONE_DAY)
                .distinct().sorted(Comparator.comparingInt(TimeFrame::getSeconds)).toList();
        if (batchSize < 1) throw new IllegalArgumentException("Candle rebuild batch size must be positive");
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${marketdata.candle.reconstruction-interval-ms:1000}")
    public void sweep() {
        if (!ownership.acceptsLiveWork()) return;
        for (int i = 0; i < batchSize && rebuildNext(); i++) {
            // Take a new transaction and committed snapshot for each bucket.
        }
    }

    boolean rebuildNext() {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            ownership.lockCurrentOwner();
            Instant now = clock.instant().truncatedTo(ChronoUnit.MICROS);
            var key = store.claim(now).orElse(null);
            if (key == null) return false;
            if (!store.lockInstrument(key)) return false;
            // The repeatable-read snapshot exists after the queue claim. Stamp new
            // revisions at the ensuing knowledge boundary, never at the original cut.
            Instant knownAt = clock.instant().truncatedTo(ChronoUnit.MICROS);
            var gap = rebuild(key, knownAt);
            if (gap.isPresent()) {
                store.defer(key, knownAt.plusSeconds(15), gap.get());
            } else {
                store.complete(key);
            }
            return true;
        }));
    }

    private Optional<String> rebuild(CommittedCandleStore.Key key, Instant now) {
        var date = key.bucket().atZone(MarketTimeConstants.IST_ZONE_ID).toLocalDate();
        Instant sessionStart = date.atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        Instant sessionEnd = date.plusDays(1).atStartOfDay(MarketTimeConstants.IST_ZONE_ID).toInstant();
        com.marketdata.calendar.service.ContractSessions.Schedule plan;
        try {
            plan = sessions == null ? null : sessions.at(date,key.token(),key.canonicalId(),now);
        } catch (com.marketdata.calendar.service.ContractSessions.MissingTerms missing) {
            return Optional.of("UNRESOLVED_SESSION");
        }
        if (plan != null) {
            if (!plan.permits(key.bucket(),key.bucket().plusSeconds(60))) return Optional.of("WITHHELD_SESSION");
            sessionStart = plan.open();
            sessionEnd = plan.close();
        }
        var starts = new ArrayList<Instant>();
        starts.add(key.bucket());
        store.followingVolume(key, key.bucket().plusSeconds(60), sessionEnd)
                .map(t -> buckets.resolveFloorBucket(t, TimeFrame.ONE_MINUTE))
                .filter(t -> !t.plusSeconds(60).isAfter(now) && (plan==null || plan.permits(t,t.plusSeconds(60)))).ifPresent(starts::add);
        var changes = new ArrayList<Change>();
        for (Instant start : starts) {
            // Each newly committed minute owns its own work item. Rebase an
            // existing successor atomically, but do not let an unmaterialized
            // successor with bad evidence poison an otherwise complete minute.
            if (plan!=null && !start.equals(key.bucket())
                    && candles.findForCorrection(key.token(),start,TimeFrame.ONE_MINUTE).isEmpty()) continue;
            var observations = store.observations(key, start, start.plusSeconds(60));
            if (observations.isEmpty()) return INSUFFICIENT;
            String authority = observations.getFirst().authority();
            if (observations.stream().anyMatch(row -> !java.util.Objects.equals(authority, row.authority()))) return INSUFFICIENT;
            var from = plan==null ? sessionStart : plan.continuousFrom(start);
            if (plan!=null && plan.tradeRequired() && from.isBefore(start.minusSeconds(60)))
                from=start.minusSeconds(60);
            var previous = store.priorVolume(key, from, start, authority,plan);
            if (plan!=null && start.equals(plan.open()) && plan.tradeRequired()) {
                var first=observations.getFirst();
                previous=sessions.openingCounter(plan,key.provider(),first.generation(),first.master(),now);
            }
            if (!validCounters(observations, previous)) return INSUFFICIENT;
            if (plan!=null) {
                var selected=TradeEvidence.select(plan,start,observations,previous);
                if (selected.unavailable()!=null) return Optional.of(selected.unavailable());
                observations=selected.trades();
                if (observations.isEmpty()) {
                    if (candles.findForCorrection(key.token(),start,TimeFrame.ONE_MINUTE).isPresent())
                        return Optional.of("UNRESOLVED_PRIOR_OBSERVATION_BAR");
                    continue;
                }
            }
            CandleBar candidate = computeMinute(key.token(), start, observations, previous, now);
            var change = prepare(key, candidate);
            if (change == null) return INSUFFICIENT;
            // A first tick can follow an intraminute master activation. The tick is
            // resolved, but the archive still requires the entire bucket. Defer this
            // key before writing so the next eligible claim can make progress.
            if (change.previous() == null || change.previous().isSynthetic()
                    || !sameValues(change.previous(), candidate)) {
                var gap = archive.liveIdentityGap(candidate, key.canonicalId(), key.provider());
                if (gap.isPresent()) return gap;
            }
            changes.add(change);
        }

        var minuteChanges = List.copyOf(changes);
        for (TimeFrame frame : rollups) {
            for (Instant start : starts.stream().flatMap(t -> (plan==null
                    ? buckets.rollupStart(t, frame) : com.marketdata.candle.builder.TimeFrameBucketResolver.rollupStart(
                    t,frame,new com.marketdata.historical.derivation.DerivationSessionBoundaryResolver.SessionBoundary(
                            plan.open(),plan.close()))).stream()).distinct().toList()) {
                Instant end = start.plus(frame.getDuration());
                if (end.isAfter(now) || plan!=null && !plan.permits(start,end)) continue;
                var constituents = new java.util.TreeMap<Instant, CandleBar>();
                for (CandleBar candle : store.constituents(key, start, end)) {
                    constituents.put(candle.bucketStartTime(), candle);
                }
                for (var change : minuteChanges) {
                    CandleBar candle = change.replacement();
                    if (!candle.bucketStartTime().isBefore(start) && candle.bucketStartTime().isBefore(end)) {
                        constituents.put(candle.bucketStartTime(), candle);
                    }
                }
                var previous = candles.findForCorrection(key.token(), start, frame).orElse(null);
                if (!completeWindow(constituents, start, frame)) {
                    if (previous != null && !previous.isSynthetic()) return INSUFFICIENT;
                    continue;
                }
                var rolledUp = rollUp(key.token(), frame, List.copyOf(constituents.values()), now);
                var change = prepare(key, rolledUp, previous);
                if (change == null) return INSUFFICIENT;
                changes.add(change);
            }
        }
        // Preflight every affected predecessor before writing anything. The changes
        // and their recoverable publication intents commit with the work acknowledgement.
        for (var change : changes) apply(key, change, now);
        return Optional.empty();
    }

    private record Change(CandleBar previous, CandleBar replacement) {}

    private static boolean completeWindow(java.util.NavigableMap<Instant, CandleBar> minutes, Instant start,
                                          TimeFrame frame) {
        long slots = frame.getDuration().toMinutes();
        if (minutes.size() != slots) return false;
        for (int i = 0; i < slots; i++) {
            if (!minutes.containsKey(start.plusSeconds(60L * i))) return false;
        }
        return true;
    }

    private Change prepare(CommittedCandleStore.Key key, CandleBar bar) {
        return prepare(key, bar, candles.findForCorrection(key.token(), bar.bucketStartTime(), bar.timeFrame()).orElse(null));
    }

    private Change prepare(CommittedCandleStore.Key key, CandleBar bar, CandleBar previous) {
        validator.validateOrThrow(bar);
        if (previous != null && (!store.ownsExisting(key, previous)
                || (!previous.isSynthetic() && previous.tickCount() > bar.tickCount()))) return null;
        return new Change(previous, bar);
    }

    private void apply(CommittedCandleStore.Key key, Change change, Instant now) {
        var bar = change.replacement();
        var previous = change.previous();
        if (previous == null || previous.isSynthetic()) {
            if (!store.insertBase(key, bar)) throw new IllegalStateException("Committed base candle ownership changed");
            UUID eventId = identity(key, bar, 0);
            if (bar.timeFrame() == TimeFrame.ONE_MINUTE) {
                archive.recordCommittedLiveCandleIntent(bar, key.canonicalId(), key.provider(), eventId, 0);
            }
            outbox.insertFinalized(eventId, bar, key.canonicalId(), key.provider());
        } else if (!sameValues(previous, bar)) {
            Instant predecessorRecordedAt = store.predecessorVersionTime(key, previous, now);
            // Legacy SQL rows may lack a usable version clock.
            // Use their current correction clock so a reconstructed image cannot appear earlier.
            var before = new CandleBar(previous.instrumentToken(), previous.bucketStartTime(), previous.bucketEndTime(),
                    previous.timeFrame(), previous.open(), previous.high(), previous.low(), previous.close(),
                    previous.volume(), previous.openInterest(), previous.tickCount(), previous.isClosed(),
                    previous.isSynthetic(), predecessorRecordedAt);
            int sequence = candles.applyCorrection(bar);
            var correction = new CandleCorrectionRecord(identity(key, bar, sequence), key.token(), bar.bucketStartTime(),
                    bar.timeFrame(), before, bar, REASON, now, sequence);
            candles.saveCorrection(correction);
            if (bar.timeFrame() == TimeFrame.ONE_MINUTE) {
                archive.recordCommittedLiveCandleIntent(bar, key.canonicalId(), key.provider(),
                        correction.correctionId(), sequence);
            }
            outbox.insertPending(correction, key.canonicalId(), key.provider());
        }
    }

    // The caller fences provider, binding, source and trading day before supplying a seed.
    // A decrease *inside* that scope requires reconciliation, never an implicit reset.
    static boolean validCounters(List<CommittedCandleStore.Observation> observations, Long previous) {
        if (previous != null && previous < 0) return false;
        for (var tick : observations) {
            if (tick.oi() != null && tick.oi() < 0) return false;
            if (tick.volume() == null) continue;
            if (tick.volume() < 0 || previous != null && tick.volume() < previous) return false;
            previous = tick.volume();
        }
        return true;
    }

    static CandleBar computeMinute(long token, Instant start, List<CommittedCandleStore.Observation> observations,
                                   Long previousVolume, Instant now) {
        if (!validCounters(observations, previousVolume))
            throw new IllegalArgumentException("Invalid quantity or unresolved cumulative volume regression");
        BigDecimal open = observations.getFirst().price();
        BigDecimal high = open;
        BigDecimal low = open;
        long volume = 0L;
        Long oi = null;
        for (var tick : observations) {
            high = high.max(tick.price());
            low = low.min(tick.price());
            if (tick.volume() != null) {
                if (previousVolume != null) {
                    volume = Math.addExact(volume, tick.volume() - previousVolume);
                }
                previousVolume = tick.volume();
            }
            if (tick.oi() != null) oi = tick.oi();
        }
        return new CandleBar(token, start, start.plusSeconds(60), TimeFrame.ONE_MINUTE,
                open, high, low, observations.getLast().price(), volume, oi, observations.size(), true, false, now);
    }

    static CandleBar rollUp(long token, TimeFrame frame, List<CandleBar> minutes, Instant now) {
        var first = minutes.getFirst();
        var last = minutes.getLast();
        var high = first.high();
        var low = first.low();
        long volume = 0;
        int ticks = 0;
        Long oi = null;
        for (var bar : minutes) {
            high = high.max(bar.high());
            low = low.min(bar.low());
            volume = Math.addExact(volume, bar.volume());
            ticks = Math.addExact(ticks, bar.tickCount());
            if (bar.openInterest() != null) oi = bar.openInterest();
        }
        return new CandleBar(token, first.bucketStartTime(), last.bucketEndTime(), frame,
                first.open(), high, low, last.close(), volume, oi, ticks, true, false, now);
    }

    private static boolean sameValues(CandleBar before, CandleBar after) {
        return before.open().compareTo(after.open()) == 0 && before.high().compareTo(after.high()) == 0
                && before.low().compareTo(after.low()) == 0 && before.close().compareTo(after.close()) == 0
                && before.volume() == after.volume() && Objects.equals(before.openInterest(), after.openInterest())
                && before.tickCount() == after.tickCount() && before.isClosed() == after.isClosed();
    }

    private static UUID identity(CommittedCandleStore.Key key, CandleBar bar, int sequence) {
        return identity(key, bar.bucketStartTime(), bar.timeFrame(), sequence);
    }

    static UUID identity(CommittedCandleStore.Key key, Instant start, TimeFrame frame, int sequence) {
        String coordinate = "mbdc-committed-candle-v1/" + key.provider() + "/" + key.canonicalId() + "/" + key.token()
                + "/" + start + "/" + frame.getCode() + "/" + sequence;
        return UUID.nameUUIDFromBytes(coordinate.getBytes(StandardCharsets.UTF_8));
    }
}
