package com.marketdata.calendar.model;

public enum MarketSessionState {
    UNVERIFIED(false, false),
    CLOSED(false, false),
    PRE_OPEN(true, false),           // Order collection & price discovery (09:00 - 09:08)
    PRE_OPEN_BUFFER(true, false),    // Order matching & silent period (09:08 - 09:15)
    REGULAR_TRADING(true, true),     // Active trading window (09:15 - 15:30)
    POST_CLOSE(false, false),        // Closing price calculation & post-market orders (15:30 - 16:00)
    SPECIAL_SESSION(true, true);     // Muhurat trading or weekend DR live drills

    private final boolean liveFeedAllowed;
    private final boolean orderExecutionAllowed;

    MarketSessionState(boolean liveFeedAllowed, boolean orderExecutionAllowed) {
        this.liveFeedAllowed = liveFeedAllowed;
        this.orderExecutionAllowed = orderExecutionAllowed;
    }

    public boolean isLiveFeedAllowed() {
        return liveFeedAllowed;
    }

    public boolean isOrderExecutionAllowed() {
        return orderExecutionAllowed;
    }
}