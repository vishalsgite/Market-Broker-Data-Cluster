package com.marketdata.referencedata.indexcatalog;

import com.marketdata.subscription.selection.SelectionProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.UUID;

/**
 * Reuses the already-configured benchmark universe ({@code SelectionProperties.Universe})
 * as the authoritative definition of which trading symbols are reference indices -- the
 * same list {@code BenchmarkIndexStrategy} already subscribes to live, so this seeder never
 * disagrees with what Service 1 actually ingests.
 */
@Component
public class ReferenceIndexCatalogSeederImpl implements ReferenceIndexCatalogSeeder {

    private static final Logger log = LoggerFactory.getLogger(ReferenceIndexCatalogSeederImpl.class);
    private static final String INDIA_VIX_SYMBOL = "INDIA VIX";

    private final ReferenceIndexCatalogRepository repository;
    private final SelectionProperties selectionProperties;

    public ReferenceIndexCatalogSeederImpl(ReferenceIndexCatalogRepository repository, SelectionProperties selectionProperties) {
        this.repository = repository;
        this.selectionProperties = selectionProperties;
    }

    @Override
    public void seedIfBenchmark(UUID canonicalInstrumentId, String tradingSymbol) {
        if (tradingSymbol == null) {
            return;
        }
        String normalizedSymbol = tradingSymbol.trim().toUpperCase(Locale.ROOT);
        boolean isBenchmark = selectionProperties.getUniverse().getBenchmarkSymbols().stream()
                .anyMatch(symbol -> symbol.trim().toUpperCase(Locale.ROOT).equals(normalizedSymbol));
        if (!isBenchmark) {
            return;
        }
        ReferenceIndexCategory category = INDIA_VIX_SYMBOL.equals(normalizedSymbol)
                ? ReferenceIndexCategory.VOLATILITY_INDEX
                : ReferenceIndexCategory.BENCHMARK_INDEX;
        String referenceCode = normalizedSymbol.replace(' ', '_');
        try {
            repository.registerIfAbsent(canonicalInstrumentId, referenceCode, category,
                    "Auto-registered from configured benchmark universe: " + tradingSymbol);
            if (com.marketdata.instrument.kite.KiteMappingAuthority.installing()
                    && repository.findByReferenceCode(referenceCode)
                            .filter(row->row.canonicalInstrumentId().equals(canonicalInstrumentId)
                                    && row.referenceCategory()==category).isEmpty())
                throw new IllegalStateException("Reference index assignment conflict");
        } catch (RuntimeException e) {
            if (com.marketdata.instrument.kite.KiteMappingAuthority.installing()) throw e;
            log.warn("Failed to seed reference index catalog entry for {} ({}): {}",
                    referenceCode, canonicalInstrumentId, e.getMessage(), e);
        }
    }
}
