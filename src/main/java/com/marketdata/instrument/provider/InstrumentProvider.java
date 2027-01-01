package com.marketdata.instrument.provider;

import java.io.InputStream;

public interface InstrumentProvider {
    InputStream downloadInstrumentsStream();
    String getSourceUrl();

    /** Local master readers need no network grant. Remote providers must enforce their grant at send. */
    default boolean acquisitionBlocked() { return false; }
}