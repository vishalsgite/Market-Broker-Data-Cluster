package com.marketdata.dhan;

import java.time.*;
import java.util.*;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/** All optional subscriptions are opt-in. Configuration contains no credentials. */
@ConfigurationProperties("marketdata.provider.dhan.pro")
public record DhanSettings(
        String spot, String context, String underlying, String constituentVersion,
        List<String> constituents, int futures, int nearestExpiries, int monthlyExpiries,
        List<LocalDate> expiries, int strikesBelow, int strikesAbove,
        List<String> depth20, List<String> depth200, List<String> auction,
        @DefaultValue("5") int socketBudget, @DefaultValue("PT5S") Duration sideValidity,
        boolean standaloneDepth, boolean selectedStrikesOnly, Set<Product> products, List<String> indicators, @DefaultValue("5") String timeframe,
        @DefaultValue("10") int limit, @DefaultValue("PT1M") Duration chainPeriod,
        @DefaultValue("PT15M") Duration referencePeriod,
        @DefaultValue("mbdc.dhan.observations.v1") String topic) {

    public enum Product {
        LTP("/marketfeed/ltp"), OHLC("/marketfeed/ohlc"), QUOTE("/marketfeed/quote"),
        EXPIRIES("/optionchain/expirylist"), CHAIN("/optionchain"),
        NEWS("/data/newsheadline"), COMPANY("/data/companyinfo"),
        TECHNICAL("/data/technical"), MOVERS("/data/marketmovers");
        final String path;
        Product(String path) { this.path = path; }
        boolean quote() { return this == LTP || this == OHLC || this == QUOTE; }
    }

    public DhanSettings {
        constituents = distinct(constituents);
        depth20 = distinct(depth20);
        depth200 = distinct(depth200);
        auction = distinct(auction);
        indicators = distinct(indicators);
        expiries = expiries == null ? List.of() : List.copyOf(expiries);
        products = products == null ? Set.of() : Set.copyOf(products);
    }

    private static List<String> distinct(List<String> values) {
        if (values == null) return List.of();
        if (new HashSet<>(values).size() != values.size() || values.stream().anyMatch(String::isBlank))
            throw new IllegalArgumentException("Duplicate or blank Dhan subscription");
        return List.copyOf(values);
    }

    int requiredSockets(int ordinary) {
        return ordinary + (depth20.size()+49)/50 + depth200.size() + (auction.isEmpty() ? 0 : 1);
    }
    void validate(int sockets) {
        if (sockets < 1 || socketBudget > 5 || depth20.size() > 50 || requiredSockets(sockets) > socketBudget || !Collections.disjoint(depth20,depth200)
                || auction.size() > 100 || sideValidity.isZero() || sideValidity.isNegative())
            throw new IllegalArgumentException("Check Dhan shared socket budget, auction or depth selection");
        if (spot == null || spot.isBlank() || underlying == null || underlying.isBlank()
                || spot.equals(context) || !constituents.isEmpty() && (constituentVersion == null || constituentVersion.isBlank())
                || futures < 0 || nearestExpiries < 0 || monthlyExpiries < 0 || strikesBelow < 0 || strikesAbove < 0
                || strikesBelow > 5000 || strikesAbove > 5000 || limit < 1 || limit > 50
                || topic.isBlank() || chainPeriod.compareTo(Duration.ofSeconds(3)) < 0
                || referencePeriod.compareTo(Duration.ofSeconds(1)) < 0
                || products.contains(Product.TECHNICAL) && (indicators.isEmpty() || !Set.of("1","5","15","D").contains(timeframe))
                || constituents.isEmpty() && (products.contains(Product.COMPANY) || products.contains(Product.NEWS))
                || products.contains(Product.CHAIN) && !options())
            throw new IllegalArgumentException("Invalid Dhan roster, reference or option plan");
    }

    boolean options() { return nearestExpiries > 0 || monthlyExpiries > 0 || !expiries.isEmpty(); }
}
