package com.marketdata.auth.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.marketdata.config.application.ApplicationProperties;
import com.marketdata.connectivity.session.HttpBrokerSessionClient;
import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class DhanAuthServiceImpl implements DhanAuthService {
    private final ApplicationProperties.Dhan config;
    private final HttpBrokerSessionClient client;
    private final AtomicBoolean polling = new AtomicBoolean();
    private final AtomicInteger rejected = new AtomicInteger();
    private volatile long rejectedGeneration;
    private volatile boolean stopped;
    private volatile boolean dataDenied;
    private int limit, charged;

    @Autowired
    public DhanAuthServiceImpl(ApplicationProperties app, ObjectProvider<ObjectMapper> mapper,
                               ObjectProvider<Clock> clock, @Value("${marketdata.live.role:GATEWAY}") String role) {
        this.config = app.provider().dhan();
        if (config.managed()) {
            boolean historical = "HISTORICAL".equalsIgnoreCase(role);
            if (historical != "mbdc-history".equals(config.brokerSession().consumer())
                    || historical && config.liveFeedEnabled())
                throw new IllegalArgumentException("Dhan consumer does not match process role");
            this.client = HttpBrokerSessionClient.dhan(config, mapper.getObject(), clock.getIfAvailable(Clock::systemUTC));
        } else this.client = null;
    }

    /** Compatibility constructor for explicitly static callers. */
    public DhanAuthServiceImpl(ApplicationProperties app) {
        config = app.provider().dhan();
        if (config.managed()) throw new IllegalArgumentException("Managed Dhan requires a BSS consumer");
        client = null;
    }

    @Scheduled(fixedDelayString="${marketdata.provider.dhan.broker-session.poll-interval:PT2S}")
    public void poll() {
        if (client == null || stopped || !config.enabled() && !config.liveFeedEnabled()
                || !polling.compareAndSet(false, true)) return;
        Thread.ofVirtual().name("dhan-session").start(() -> {
            try { client.poll(); }
            finally { polling.set(false); }
        });
    }

    @Override public Optional<Session> current() {
        if (stopped) return Optional.empty();
        if (client != null) return client.current().map(s ->
                new Session(config.clientId(), config.brokerSession().application(), s.sessionId(), s.generation(), s.accessToken()));
        if (rejected.get()!=0) return Optional.empty();
        return wellFormed(config.accessToken()).map(t ->
                new Session(wellFormed(config.clientId()).orElse(""), null, null, 0, t));
    }

    @Override public synchronized void denyData(Session session) {
        // 806 has no product-specific scope. A token refresh is not evidence of
        // entitlement. Hold this binding until an operator verifies and restarts it.
        if (active(session)) dataDenied = true;
    }

    @Override public boolean dataDenied() { return dataDenied; }

    @Override public synchronized void reject(Session session, int reason) {
        if (!active(session)) return;
        rejectedGeneration = session.generation();
        rejected.set(reason);
        if (client != null) client.reportTokenRejection(session.generation());
    }

    @Override public int rejectionReasonCode() {
        if (client != null && (client.status().generation()!=rejectedGeneration || client.current().isPresent())) return 0;
        return rejected.get();
    }

    @Override public String state() {
        if (client == null) return hasUsableCredentials() ? "CONFIGURED" : "MISSING_SESSION";
        return rejectionReasonCode()!=0 ? "REJECTED" : client.status().state();
    }

    @Override public synchronized boolean claim(int slots) {
        if (client == null) return true;
        if (stopped || slots < 1 || !config.liveFeedEnabled() || !client.claimSockets(slots)) return false;
        limit = slots;
        return true;
    }

    @Override public synchronized boolean drained() { return charged==0; }

    @Override public synchronized Permit reserve(Session session) {
        if (!permitsData(session)) throw new IllegalStateException("Dhan data access unavailable");
        if (client == null) return () -> {};
        if (charged >= limit) throw new IllegalStateException("Dhan transport budget held");
        charged++;
        var released = new AtomicBoolean();
        return () -> {
            if (released.compareAndSet(false,true)) releaseOne();
        };
    }

    private synchronized void releaseOne() {
        charged--;
        if (stopped && charged==0) client.releaseSockets();
    }

    @jakarta.annotation.PreDestroy
    public synchronized void stop() {
        stopped=true;
        if (client!=null && charged==0) client.releaseSockets();
    }

    // Retained for existing static callers. Managed rejection always requires a specific session.
    public Optional<String> getAccessToken() { return current().map(Session::token); }
    public Optional<String> getClientId() { return wellFormed(config.clientId()); }
    public void markCredentialsRejected(int code) {
        if (client == null) current().ifPresent(s -> reject(s,code));
    }

    private static Optional<String> wellFormed(String value) {
        return value == null || value.isBlank() || value.chars().anyMatch(Character::isWhitespace)
                ? Optional.empty() : Optional.of(value);
    }
}
