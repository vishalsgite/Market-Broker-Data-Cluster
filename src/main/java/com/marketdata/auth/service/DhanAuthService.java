package com.marketdata.auth.service;

import java.util.Optional;
import java.util.UUID;

/** A credential and its validation authority travel together. Never serialize a Session. */
public interface DhanAuthService {
    record Identity(String application, UUID id, long generation) {}
    record Session(String clientId, String application, UUID id, long generation,
                   @com.fasterxml.jackson.annotation.JsonIgnore String token) {
        public Identity identity() { return new Identity(application,id,generation); }
        public boolean managed() { return id != null; }
        @Override public String toString() { return "DhanSession[generation=" + generation + "]"; }
    }

    Optional<Session> current();
    default boolean active(Session session) { return session != null && current().filter(session::equals).isPresent(); }
    default boolean hasUsableCredentials() { return current().filter(s -> !s.clientId().isBlank()).isPresent(); }
    // The Data API subscription belongs to the account, independently of login.
    default void denyData(Session session) { denyData(session,806); }
    void denyData(Session session, int reason);
    int dataDenialReason();
    boolean dataDenied();
    default boolean checkDataDenied() { return dataDenied(); }
    default boolean permitsData(Session session) { return !dataDenied() && active(session); }
    void reject(Session session, int reasonCode);
    int rejectionReasonCode();
    String state();
    boolean claim(int slots);
    boolean drained();
    Permit reserve(Session session);
    default void failedHandshake(Session session, Permit permit, Throwable failure) {
        if (failure instanceof java.util.concurrent.CompletionException) failure=failure.getCause();
        if (failure instanceof java.net.http.WebSocketHandshakeException handshake) {
            permit.closed();
            if (handshake.getResponse().statusCode()==401) reject(session,401);
        } else if (failure instanceof java.net.ConnectException || failure instanceof java.net.UnknownHostException) {
            permit.closed();
        }
        // A timeout after an upgrade request leaves the slot charged pending external fencing.
    }

    /** A denied data entitlement alone does not invalidate an authenticated account. */
    static int rejection(int status, byte[] body) {
        int reason=dataApiError(status,body);
        return reason==902 ? 0 : reason;
    }

    /** Only an explicit DH-902 on these data endpoints establishes denied access. */
    static int dataApiError(int status, byte[] body) {
        if (status>=400 && status<500 && body!=null && body.length<=65536) {
            try {
                var data = new com.fasterxml.jackson.databind.ObjectMapper().readTree(body);
                if (data!=null && "DH-902".equals(data.path("errorCode").asText())) return 902;
                if (data!=null && "DH-901".equals(data.path("errorCode").asText())) return 901;
            } catch (java.io.IOException ignored) {
                // Unclassified response. Never echo a broker error body.
            }
        }
        return status==401 ? 401 : 0;
    }

    interface Permit {
        /** Release only on a peer close or definitive handshake refusal. */
        void closed();
    }
}
