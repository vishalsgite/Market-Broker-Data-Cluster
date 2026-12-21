package com.marketdata.observation;

/** Stable SQL tie breakers, including exact receipt preserved alongside rounded timestamptz. */
public final class ObservationOrder {
    private ObservationOrder() {}

    /** Never cache a negative schema check across a rolling migration. */
    public static boolean registry(org.springframework.jdbc.core.JdbcOperations jdbc) {
        Integer state = jdbc.queryForObject("""
                SELECT (to_regclass('market_tick_deliveries') IS NOT NULL)::int
                     + (to_regclass('market_tick_observations') IS NOT NULL)::int
                """, Integer.class);
        if (state == null || state == 1) throw new IllegalStateException("Incomplete delivery schema");
        return state == 2;
    }

    // JSON writers use either epoch decimals or ISO UTC. Do not compare JSON type order.
    private static String nanos(String key) {
        String expr = "(observation_provenance->>'" + key + "')";
        return "(CASE WHEN " + expr + " LIKE '%T%' THEN "
                + "extract(epoch from split_part(split_part(" + expr + ",'.',1),'Z',1)::timestamp)"
                + " + COALESCE(('0.' || substring(" + expr + " from '[.]([0-9]+)'))::numeric,0)"
                + " ELSE " + expr + "::numeric END)";
    }

    public static String effective() {
        return "coalesce(" + nanos("effectiveExchange") + "," + nanos("receipt") + ",extract(epoch from time))";
    }

    public static String sql(boolean descending) {
        String direction = descending ? " DESC" : " ASC";
        return java.util.stream.Stream.of("time", effective(), "system_ingress_time",
                "coalesce(" + nanos("receipt") + ",extract(epoch from system_ingress_time))",
                "observation_provenance #>> '{wire,delivery,provider}'",
                "observation_provenance #>> '{wire,delivery,generation}'",
                "(observation_provenance #>> '{wire,delivery,frame}')::bigint",
                "(observation_provenance #>> '{wire,packetIndex}')::integer",
                "(observation_provenance #>> '{wire,delivery,component}')::integer", "tick_id")
                .map(column -> column + direction).collect(java.util.stream.Collectors.joining(", "));
    }
}
