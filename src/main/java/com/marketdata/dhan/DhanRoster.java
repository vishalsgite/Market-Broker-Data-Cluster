package com.marketdata.dhan;

import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.connectivity.dhan.*;
import com.marketdata.instrument.canonical.*;
import com.marketdata.instrument.dhan.DhanScripMasterParser.Entry;
import com.marketdata.instrument.model.OptionType;

import java.math.BigDecimal;
import java.time.*;
import java.util.*;
import static com.marketdata.instrument.canonical.InstrumentClass.*;

/** One trading date and one immutable authority per socket cohort. */
final class DhanRoster {
    record Binding(DhanInstrumentKey key, UUID canonical, long version, CanonicalInstrumentAttributes instrument) {}
    record Contract(LocalDate expiry, BigDecimal strike, OptionType side) {
        Contract { strike = strike.stripTrailingZeros(); }
    }

    final UUID master = UUID.randomUUID();
    private RestrictedDhanGrant grant;
    private DhanAuthService.Identity session;
    void bind(DhanAuthService.Session credential) {
        if (session != null) throw new IllegalStateException("Roster session already bound");
        session = credential.identity();
    }
    DhanAuthService.Identity session() { return session; }
    boolean accepts(DhanAuthService.Session credential) {
        return session == null ? !credential.managed() : session.equals(credential.identity());
    }
    void qualify(RestrictedDhanGrant authorization) {
        if (authorization==null || authorization.digest()==null) return;
        authorization.check(this,all.keySet());
        grant=authorization;
    }
    boolean permitted() { return grant==null || grant.approved(); }
    void requireAuthorized(Collection<DhanInstrumentKey> selection) {
        if (grant!=null) grant.check(this,selection);
    }
    final LocalDate day;
    final DhanSettings config;
    final Set<LocalDate> expiries = new TreeSet<>();
    final Map<DhanInstrumentKey,Binding> all = new LinkedHashMap<>();
    final Map<String,Binding> symbols = new LinkedHashMap<>();
    final Map<Contract,Binding> contracts = new HashMap<>();
    private final Set<DhanInstrumentKey> pinned = new LinkedHashSet<>();
    private final Map<LocalDate,SortedSet<BigDecimal>> strikes = new TreeMap<>();

    DhanRoster(DhanSettings config, LocalDate day, List<Entry> masterRows,
               java.util.function.Function<MappingRegistrationRequest,MappingRegistrationResult> register) {
        this.config = config;
        this.day = day;
        var futures = new TreeSet<LocalDate>();
        var options = new TreeSet<LocalDate>();
        var monthly = new TreeSet<LocalDate>();
        var selected = new LinkedHashMap<DhanInstrumentKey,Entry>();
        for (var e : masterRows) {
            var a = e.attributes();
            if (!"NSE".equals(a.exchange()) || e.key().securityId() == 0) continue;
            boolean include = switch (e.key().segment()) {
                case IDX_I -> a.instrumentClass() == INDEX && (a.tradingSymbol().equals(config.spot())
                        || a.tradingSymbol().equals(config.context()));
                case NSE_EQ -> a.instrumentClass() == EQUITY && config.constituents().contains(a.tradingSymbol());
                case NSE_FNO -> a.underlying().equals(config.underlying()) && a.expiryDate() != null
                        && !a.expiryDate().isBefore(day) && (a.instrumentClass() == FUTURE || a.instrumentClass() == OPTION);
                default -> false;
            };
            if (!include) continue;
            if (selected.putIfAbsent(e.key(),e) != null) throw new IllegalArgumentException("Ambiguous Dhan key");
            if (a.instrumentClass() == FUTURE) futures.add(a.expiryDate());
            if (a.instrumentClass() == OPTION) {
                options.add(a.expiryDate());
                if ("M".equals(e.expiryFlag())) monthly.add(a.expiryDate());
            }
        }
        if (options.size() < config.nearestExpiries() || monthly.size() < config.monthlyExpiries()
                || futures.size() < config.futures() || !options.containsAll(config.expiries()))
            throw new IllegalArgumentException("Missing configured Dhan expiry");
        expiries.addAll(config.expiries());
        options.stream().limit(config.nearestExpiries()).forEach(expiries::add);
        monthly.stream().limit(config.monthlyExpiries()).forEach(expiries::add);
        var futureDates = futures.stream().limit(config.futures()).toList();
        for (var row : selected.values()) {
            var a = row.attributes();
            if (a.instrumentClass() == FUTURE && !futureDates.contains(a.expiryDate())
                    || a.instrumentClass() == OPTION && !expiries.contains(a.expiryDate())) continue;
            var mapping = register.apply(new MappingRegistrationRequest(ProviderName.DHAN,
                    Long.toString(row.key().compositeToken()), a, MappingSource.INSTRUMENT_MASTER_SYNC)).mapping();
            if (mapping.validationStatus() != ValidationStatus.VALID || mapping.mappingStatus() != MappingStatus.ACTIVE
                    || mapping.canonicalInstrumentId() == null) throw new IllegalArgumentException("Unqualified Dhan mapping");
            var bound = new Binding(row.key(), mapping.canonicalInstrumentId(), mapping.mappingVersion(), a);
            all.put(row.key(),bound);
            if (symbols.put(a.tradingSymbol(),bound) != null) throw new IllegalArgumentException("Ambiguous Dhan symbol");
            if (a.instrumentClass() != OPTION) pinned.add(row.key());
            else {
                var id = new Contract(a.expiryDate(),a.strikePrice(),a.optionType());
                if (contracts.put(id,bound) != null) throw new IllegalArgumentException("Ambiguous Dhan contract");
                strikes.computeIfAbsent(a.expiryDate(),k -> new TreeSet<>()).add(id.strike());
            }
        }
        // Validate the selected grid before registration commits, including strikes
        // not yet subscribed. A later ATM move must not discover a missing side.
        for (var contract : contracts.keySet()) {
            for (var side : OptionType.values()) {
                if (!contracts.containsKey(new Contract(contract.expiry(),contract.strike(),side)))
                    throw new IllegalArgumentException("Dhan master has an incomplete option pair");
            }
        }
        require(config.spot(),INDEX);
        if (config.context() != null && !config.context().isBlank()) require(config.context(),INDEX);
        for (String name : config.constituents()) require(name,EQUITY);
        for (var group : List.of(config.depth20(), config.depth200(), config.auction())) {
            for (String name : group) {
                var b = symbols.get(name);
                if (b == null || (group == config.auction()
                        ? !Set.of(EQUITY,INDEX).contains(b.instrument().instrumentClass())
                        : b.instrument().instrumentClass() == INDEX))
                    throw new IllegalArgumentException("Ineligible Dhan specialist subscription");
                pinned.add(b.key());
            }
        }
    }

    private void require(String name, InstrumentClass type) {
        if (!symbols.containsKey(name) || symbols.get(name).instrument().instrumentClass() != type)
            throw new IllegalArgumentException("Required Dhan instrument absent");
    }

    Binding spot() { return symbols.get(config.spot()); }

    Set<DhanInstrumentKey> plan(BigDecimal price) {
        var result = new LinkedHashSet<>(pinned);
        if (price == null) return result;
        if (price.signum() <= 0) throw new IllegalArgumentException("Invalid spot reference");
        strikes.forEach((expiry, grid) -> {
            var sorted = List.copyOf(grid);
            var nearest = grid.stream().min(Comparator.comparing(s -> s.subtract(price).abs())).orElseThrow();
            int atm = sorted.indexOf(nearest);
            for (int i = Math.max(0,atm-config.strikesBelow()); i <= Math.min(sorted.size()-1,atm+config.strikesAbove()); i++) {
                for (var side : OptionType.values()) {
                    var b = contracts.get(new Contract(expiry,sorted.get(i),side));
                    if (b == null) throw new IllegalArgumentException("Option side missing from master");
                    result.add(b.key());
                }
            }
        });
        return result;
    }
}
