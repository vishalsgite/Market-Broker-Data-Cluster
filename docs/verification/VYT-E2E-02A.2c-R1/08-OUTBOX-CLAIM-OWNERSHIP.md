# Historical archive SQL ownership

V59 stores claim_generation per logical event. Both claims atomically take eligible PENDING or expired DISPATCHING rows and increment the generation. Batch selection uses FOR UPDATE SKIP LOCKED. Every claimant carries the returned generation. Zero denotes a pre-upgrade row and cannot complete.

Renewal, publication and failure each require the logical ID, positive matching generation, DISPATCHING and a database last_attempt_at inside the lease. The database wall clock governs both expiration and renewal. A zero-row update returns false. The dispatcher logs a rejected result and performs no send on failed renewal. An expired batch tail remains reclaimable. Interrupting a sweep stops the next send.

Only the active owner can record success or increment the failure count. A failure returns to PENDING or reaches FAILED at the configured maximum. Published and failed rows are terminal. A broker acknowledgement lost before a confirmed update can require another physical send. Generation checks protect the metadata transition. The broker does not participate in that transaction. SQL obligations and downstream business selection are independently reconciled.

See 09 for the four interleavings. The focused expiry check also covers the interval after expiration and before a successor takes over. The tests advance the stored lease timestamp while the first worker is latched. No timing race or wall-clock wait decides ownership. A real send is exercised separately with a deliberately rejected status update and child process termination.
