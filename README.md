# Market Broker Data Cluster (MBDC)

This service is part of **Veryathis**. Develop from `C:\Users\vshls\Veryathis\Market-Broker-Data-Cluster` and publish through `origin` to [the primary GitHub repository](https://github.com/vishalsgite/Market-Broker-Data-Cluster). Keep owner-local configuration and evidence out of Git.

MBDC is the platform's configuration-driven market-data and broker connectivity service. It normalizes and qualifies observations, resolves canonical identities, publishes Kafka events, maintains live quotes and candles, and provides independent historical ingestion and research access. QFAE owns quantitative analytics. Feature engineering, prediction and order placement are outside this service.

The first controlled gateway follows the [single-underlying deployment policy](docs/09-operations/CONFIGURATION_REFERENCE.md#single-underlying-deployment) with NIFTY 50 spot, configured NIFTY futures and CE/PE options, and India VIX. The default remains the unrestricted legacy selector with multiple underlyings. BANKNIFTY code and historical paths remain available and live activation is deferred until NIFTY qualification.

Start with the [documentation index](docs/README.md). For deployment use the [restricted gateway runbook](docs/09-operations/RUNBOOKS.md#nifty-first-restricted-gateway), [configuration](docs/09-operations/CONFIGURATION_REFERENCE.md) and [current status](docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary). AI agents read [AGENTS.md](AGENTS.md).

The verified BSS integration is frozen for ordinary development. The [engineering closure](docs/08-testing/BSS_RELEASE_CLOSURE.md) pins the tested applications and records the isolated, live and shutdown evidence. The production qualification gates remain in [current status](docs/01-overview/IMPLEMENTATION_STATUS.md#current-release-boundary).

Use Java 21. Run `mvn test` for the main module and `mvn -f flink-datalake/pom.xml test` for historical data-lake changes. Local Compose reuses Kafka, TimescaleDB, Redis and optional historical services. Start from the [.env template](.env.example), use purpose-specific fixture credentials or the authorized secret store, and follow the [deployment topology](docs/09-operations/DEPLOYMENT_TOPOLOGY.md). The Kite gateway consumes a session from [BSS](https://github.com/vishal-gite/broker-session-service). Use the [BSS manual authentication procedure](https://github.com/vishal-gite/broker-session-service/blob/main/docs/OPERATIONS.md#manual-login) for owner-approved live checks.
