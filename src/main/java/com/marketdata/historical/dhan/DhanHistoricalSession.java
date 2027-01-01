package com.marketdata.historical.dhan;

import com.fasterxml.jackson.databind.JsonNode;
import com.marketdata.auth.service.DhanAuthService;
import com.marketdata.historical.client.HistoricalClientException;

/** One generation per logical fetch, including pages and rate-limited retries. */
record DhanHistoricalSession(DhanAuthService auth, DhanAuthService.Session session) {
    static DhanHistoricalSession begin(DhanAuthService auth) {
        requireEntitlement(auth);
        return new DhanHistoricalSession(auth, auth.current().orElseThrow(DhanHistoricalSession::unavailable));
    }

    private static HistoricalClientException unavailable() {
        return new HistoricalClientException("Dhan historical session unavailable or changed", null, true);
    }

    private static void requireEntitlement(DhanAuthService auth) {
        if (auth.dataDenied() || auth.checkDataDenied()) throw new HistoricalClientException("Dhan Data API entitlement denied");
    }

    void requireCurrent() {
        requireEntitlement(auth);
        if (!auth.active(session)) throw unavailable();
    }

    JsonNode post(DhanHistoricalHttpTransport transport, String path, Object request) {
        requireCurrent();
        try {
            var result = transport.post(path, session.token(), request);
            requireCurrent();
            if (result!=null && "DH-902".equals(result.path("errorCode").asText())) {
                auth.denyData(session,902);
                throw new HistoricalClientException("Dhan Data API entitlement denied");
            }
            if (result!=null && "DH-901".equals(result.path("errorCode").asText())) {
                auth.reject(session,901);
                throw new HistoricalClientException("Dhan rejected historical credentials");
            }
            return result;
        } catch (DhanHttpException failure) {
            requireCurrent();
            if (failure.dataDenied()) {
                auth.denyData(session,902);
                throw new HistoricalClientException("Dhan Data API entitlement denied");
            }
            if (failure.rejection()!=0) auth.reject(session,failure.rejection());
            throw failure;
        }
    }

    @Override public String toString() { return "DhanHistoricalSession[redacted]"; }
}
