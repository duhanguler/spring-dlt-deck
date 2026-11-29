# ADR-007: Cluster-Wide Blast-Radius & Idempotency Coordination, Safe Retention Purge & Fail-Closed Streamable HTTP MCP

- **Status:** Accepted
- **Date:** 2026-11-29
- **Context:** Eliminating single-JVM operational silos in multi-pod Kubernetes clusters and exposing a zero-bloat, fail-closed Streamable HTTP MCP endpoint directly consumable by AI coding/incident agents.

## Decision

1. **Cluster-Wide `BlastRadiusCoordinator` & `IdempotencyKeyStore` SPIs:**
   - In `v0.1.0`, `BlastRadiusGuard` and `DltDeckIdempotentReplayFilter` kept state in JVM-local memory, splitting visibility across pods when Pod A replayed a message and Pod B ingested its correlated re-DLT.
   - `dlt-deck-core` now defines `BlastRadiusCoordinator` and `IdempotencyKeyStore` SPIs with three tiered implementations automatically selected by Spring Boot auto-configuration:
     1. **Redis (`dlt.deck.redis.enabled=true`):** Atomic Lua sliding window (`blast_radius.lua`, Sorted Set + monotonic sequence counter) and `SET NX EX` (`RedisIdempotencyKeyStore`).
     2. **JDBC (default persistent fallback):** `dlt_deck_blast_radius_events` and `dlt_deck_idempotency_keys` tables (`V002`), giving true multi-pod consistency even in PostgreSQL-only deployments.
     3. **In-Memory:** Single-node/test fallback (`BlastRadiusGuard` and `BoundedInMemoryKeyStore`).
   - Post-insert re-DLT correlation runs strictly against the exact UUIDs newly inserted by `ingestBatchReturningInsertedIds(...)`, preventing Kafka rebalance duplicate offsets from double-counting re-DLT ratios.

2. **Plan Lifecycle Governance (`PAUSED`, `CANCELLED`, Blast-Radius Resume):**
   - Operators may pause (`RUNNING -> PAUSED`), resume manually paused plans (`PAUSED -> RUNNING`), or cancel active/pending plans (`-> CANCELLED`).
   - Resuming a `PAUSED_BLAST_RADIUS` plan is fail-closed: it requires `APPROVER` role, non-blank root-cause justification, frozen `planSpecHash` TOCTOU verification, and explicit `blastRadiusCoordinator.reset(planId)` before reopening stripes.

3. **Advisory-Locked Terminal-Only Retention Purge (`DltRetentionPurgeScheduler`):**
   - Scheduled virtual-thread cleanup acquires a PostgreSQL advisory lock (`JdbcRetentionLock` using `pg_try_advisory_lock`) so only one pod purges at a time.
   - By default (`retention-purge-terminal-only=true`), purge deletes strictly terminal statuses (`PUBLISHED`, `DISCARDED`, `QUARANTINED`), expired idempotency keys, and old blast-radius telemetry — never deleting `CLAIMED`, `INDETERMINATE`, `NEW`, or `BLOCKED_BY_PRIOR_KEY_FAILURE` records.

4. **Zero-SDK-Bloat Fail-Closed Streamable HTTP MCP (`dlt-deck-mcp`):**
   - Removes the unused `io.modelcontextprotocol.sdk:mcp` transitive graph and implements the MCP Streamable HTTP JSON-RPC 2.0 protocol (`initialize`, `notifications/initialized`, `ping`, `tools/list` with tool annotations, `tools/call`) directly over isolated WebMvc.fn `RouterFunction` (`POST ${basePath}/mcp`).
   - Strictly opt-in (`dlt.deck.mcp.enabled=false` default), protected by `Origin` DNS-rebinding validation, an isolated `@Order(HIGHEST_PRECEDENCE + 15)` stateless `SecurityFilterChain` supporting constant-time Bearer `apiToken` or `ROLE_DLT_MCP`/`ROLE_ADMIN`, and `ScopedValue<ActorContext>` forcing `ActorRole.MCP_AGENT` on every tool call.
   - `McpSecurityArchitectureTest` proves at build time that `dlt-deck-mcp` never invokes `approveReplayPlan`, `rejectReplayPlan`, `pauseReplayPlan`, `resumeReplayPlan`, `cancelReplayPlan`, `executeApprovedPlan`, `executePlan`, `resolveIndeterminate`, or `discardMessage`, and never registers a global `WebMvcConfigurer`.
