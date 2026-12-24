package com.marketdata.instrument.canonical;

import org.springframework.beans.factory.annotation.*;
import org.springframework.stereotype.Component;

/** Explicit single feed selection. Historical jobs keep their own provider. */
@Component
public class LiveMarketDataProvider {
    private ProviderName provider = ProviderName.KITE;

    @Autowired
    void select(@Value("${marketdata.provider.live-selection:KITE}") ProviderName provider) {
        if (provider != ProviderName.DHAN && provider != ProviderName.KITE)
            throw new IllegalArgumentException("Unsupported live provider");
        this.provider = provider;
    }

    public ProviderName current() { return provider; }

    /** The pre-v1 NormalizedTick/CandleBar route carries only Kite data, including pending
     * work drained by a new process. Dhan uses the typed acquisition stream exclusively. */
    public ProviderName legacySource() { return ProviderName.KITE; }
}
