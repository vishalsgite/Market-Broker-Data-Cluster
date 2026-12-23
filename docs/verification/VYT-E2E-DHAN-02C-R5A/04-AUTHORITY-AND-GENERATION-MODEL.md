# Authority inventory

| Identity | Issuer, lifetime and validation | Durable boundary |
|---|---|---|
| Deployment | Operator selects one PostgreSQL authority and isolated topics. No horizontal scope division. | Shared database and deployment configuration |
| Application owner | Random UUID per gateway bean. Never sorted or used to infer time. | Singleton and execution key |
| Gateway generation | High water plus one inside a serialized transaction. Non-expiring until operator disposition. | PostgreSQL counter, registration and execution history |
| Provider and account | Configured provider and BSS allocation scope. No independent owner per account. | Provider configuration and BSS |
| Credential | BSS session generation. Revocation, validation and rotation belong to BSS. | BSS session records |
| Socket allocation | Consumer ID and exact instance UUID with bounded slots. | BSS claim, independent of database epoch |
| Socket attempt | Current transport and listener fencing. | Connection manager, never reused as a SQL credential |
| Capture | Delivery incarnation UUID and frame sequence plus provider, packet and component. | Original spool, Kafka and SQL |
| Mapping | Master UUID, revision, binding and immutable interpretation fingerprint. | Native capture and original authority |
| Replay | Current operator-approved gateway checks the recovered bytes with original capture coordinates. | Private custody and committed recovery |
| Historical | Non-live role, zero live admission. | Separate jobs and historical transactions |

A transfer changes neither economic time nor first knowledge. A clock adjustment cannot create a successor. Restore to an older internally consistent database is undetectable using that database alone. Freeze deployment and verify against independently retained fencing records first.
