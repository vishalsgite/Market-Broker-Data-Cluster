# Custody transitions

1. The listener owns transient bytes until NativeSpool.admit succeeds. Capacity or role refusal is observable. A caller must treat refusal as unresolved. A Kite live Java offer is a separate disposition.
2. Java owns the synced immutable file while Rust resolves and sends. Memory reservations and socket writes grant no retirement. Partial successes retry the whole frame. The Kafka producer requires All on the configured shadow broker. No second Rust owner is created.
3. Only a complete acknowledged response retires a pending file. At that point Kafka retention, replication and continuous group custody matter. A single embedded broker establishes no multi-node durability.
4. NativeInbox inserts V53 packet evidence, compares exact redelivery or fails on conflict, then appends typed components to V51. One DB transaction covers both. Nonprojectable controls and invalid packets remain in V53. A synchronous RECORD-mode offset commit follows successful listener return. An exception stops the listener. No skip handler.
5. V51 asOf rebuilds SHADOW. There is no bridge back to legacy economic effects. The live normalized Kafka path, its R2 volatile reservations, fallback spool, circuit breaker and committed listener remain separate.

The test gate demonstrates one delivery effect per identity while the SQL evidence and coordinates survive. No exactly-once transport claim. Native topic recreation, offset retention loss, consumer ownership replacement, malicious input and multi-node disaster recovery remain open.
