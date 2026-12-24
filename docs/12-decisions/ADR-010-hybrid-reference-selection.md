# ADR-010 | Hybrid acquisition and current reference selection

## Decision

Use one existing gateway owner for both captures. Keep distinct provider delivery identities and choose current reference fields through a versioned policy. Retain each decision with its source and temporal bounds. Kite remains the only legacy tick and candle writer. The [operational contract](../verification/VYT-E2E-07/04-CONFIGURATION-AND-REMAINING-GAPS.md) requires explicit opt-in.

## Reason and consequences

Neither feed supplies a demonstrated shared exchange execution identifier. Equal prices, quantities and timestamps cannot prove one economic event. Selecting one writer prevents a second contribution from the other broker. A source change may provide a fresh reference while tick and candle coverage remains unresolved. No consumer can infer uninterrupted acquisition from the reference response. A restricted deployment still requires explicit manifest authority.
