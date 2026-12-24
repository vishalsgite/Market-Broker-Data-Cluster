# Architecture Decision Records — Index

Each ADR documents a decision's context, alternatives considered (where
historically recoverable), the decision, rationale, consequences, and
current status. Rationale reconstructed from historical documents rather than
directly observed in a discussion is labeled **(inferred)**.

| ADR | Title | Status |
|---|---|---|
| [ADR-001](ADR-001-broker-abstraction.md) | Single-live-broker abstraction with multi-provider decoding | Accepted |
| [ADR-002](ADR-002-canonical-instrument-identity.md) | Point-in-time canonical instrument identity | Accepted |
| [ADR-003](ADR-003-java-implementation.md) | Java/Spring Boot as the primary implementation language | Accepted |
| [ADR-004](ADR-004-transactional-outbox.md) | Transactional outbox for correction publication | Accepted |
| [ADR-005](ADR-005-iceberg-rowdelta-corrections.md) | Iceberg RowDelta for atomic correction replacement | Accepted |
| [ADR-006](ADR-006-dataset-versioning.md) | Content-hashed immutable dataset revisions | Accepted |
| [ADR-007](ADR-007-export-architecture.md) | Asynchronous Parquet export with presigned-URL download | Accepted |
| [ADR-008](ADR-008-service-boundaries.md) | S1/S2/S3 service boundary (no pricing/features/forecasting in S1) | Accepted |
| [ADR-009](ADR-009-rust-sidecar-deferred.md) | Rust sidecar decoder deferred / not integrated | Deferred |
| [ADR-010](ADR-010-hybrid-reference-selection.md) | Hybrid acquisition and current reference selection | Implemented offline |

## Preserving decisions not yet written up as a full ADR

Several decisions are documented in detail inside
`docs/archive/service-1-phase5/D1_D9_DECISION_REGISTER.md` and
`docs/archive/service-1-phase5/TARGET_ARCHITECTURE_FINAL.md`. Those documents
remain the detailed historical record; the ADRs above summarize the subset
with lasting architectural significance for new engineers/agents. Do not
duplicate the full decision register here — link to it instead.
