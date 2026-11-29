# ADR-009: Enterprise OIDC/JWT Identity, SQL-Pushdown Fail-Closed Topic RBAC & Cluster-Deduplicated Incident Alerting

- **Status:** Accepted
- **Date:** 2026-11-29
- **Context:** Multi-team organizations running a shared `spring-dlt-deck` cluster require enterprise SSO (Keycloak, Okta, Auth0, Entra ID), strict topic-level tenant isolation across UI, REST, CSV, SSE, Audit, and MCP without pagination leaks, and noise-free incident alerting across multi-pod deployments without leaking PII to external webhooks.

## Decision

1. **Zero-Interference OIDC / OAuth2 / JWT Identity (`OAuth2ClaimExtractor` & `StandaloneSecurityConfiguration`):**
   - `dlt-deck-spring-boot-starter` keeps `spring-security-oauth2-client` and `spring-security-oauth2-resource-server` strictly `<optional>true</optional>`, inspecting `JwtAuthenticationToken`, `OidcUser`, and `OAuth2AuthenticatedPrincipal` behind `ClassUtils.isPresent(...)` guards so host apps without OAuth2 on the classpath experience zero bean or classloading side effects.
   - Supports flat and nested dot-path claims (e.g., Keycloak `realm_access.roles`, Okta/Entra `groups`) for mapping `ROLE_DLT_VIEWER`, `ROLE_DLT_OPERATOR`, `ROLE_DLT_APPROVER`, and `ActorContext.groups()` (bounded to `MAX_GROUPS = 64`).
   - `dlt-deck-standalone` introduces explicit `dlt.deck.standalone.auth.mode` (`BASIC | OIDC | JWT | HYBRID`) with fail-closed startup validation per mode, dedicated `/oauth2/**`, `/login/oauth2/**`, `/login`, and `/logout` routing in `OIDC`/`HYBRID` chains, and **Bearer-only CSRF bypass** (cookie/session and HTTP Basic mutations strictly retain CSRF validation).

2. **SQL-Pushdown Fail-Closed Topic-Scoped RBAC (`TopicAccessPolicy`):**
   - Disabled by default (`dlt.deck.security.topic-rbac.enabled=false`) for 100% backwards compatibility. When enabled, `RuleBasedTopicAccessPolicy` evaluates pre-compiled `Pattern` rules (`group` x `topicPattern` x `permissions` + `adminGroups`), **failing closed (`false`)** when no rule matches.
   - **Zero Empty Pages & Zero Cursor Oracle Leaks:** Before executing `searchMessages`, `DltDeckControlPlaneService` resolves the actor's allowed readable `dlt_topic` set (using a short 5-second distinct-topic cache) and pushes `dlt_topic IN (...)` directly into the PostgreSQL/H2 keyset `WHERE` clause (`JdbcDltMessageRepository.searchMessages(criteria, allowedTopics, ...)`). Every page returns full, exact counts and signed cursors scoped strictly to authorized topics.
   - **End-to-End Multi-Tenant Isolation:**
     - `overview()`, `exportMessagesCsv(...)`, and `verifyAuditChain()`/`listAudit(...)` are scoped per-actor (never sharing the global 2-second overview cache across restricted tenants, and recording `dlt_topic` on `dlt_deck_audit_ledger` via `V003`).
     - `draftReplayPlan(...)` resolves `targetMessageId` from the database before checking `REPLAY_DRAFT` on the message's real `dlt_topic`, and enforces `REPLAY_TARGET` on the destination `targetTopic` so cross-tenant replay injection is blocked.
     - `DltDeckSseBroadcaster` switches to lightweight refresh-only signals (`event: refresh`, zero topic/payload metadata) when Topic RBAC is active so cross-tenant data cannot leak over shared SSE streams.
     - **MCP Identity & Scope Propagation:** `dlt-deck-mcp` preserves the locked `"mcp-agent"` / `ActorRole.MCP_AGENT` maker-checker identity invariant while intersecting caller OIDC/JWT groups with static `dlt.deck.mcp.allowed-topics` / `dlt.deck.mcp.groups` restrictions.

3. **PII-Redacted, Cluster-Deduplicated Async Incident Alerting (`DltDeckAlertNotifier` & `AsyncDeduplicatingAlertDispatcher`):**
   - Core SPI `DltDeckAlertNotifier` emits structured `DltAlertEvent` notifications for `CLUSTER_SPIKE`, `BLAST_RADIUS_TRIPPED`, `PLAN_CANARY_FAILED`, `PLAN_CANARY_PROMOTED`, `INDETERMINATE_DETECTED`, `INGESTION_DEGRADED`, and `TEST_ALERT`.
   - **Multi-Pod Deduplication:** Reuses `IdempotencyKeyStore.claimIfAbsent(...)` with time-bucketed keys (`alert:<channel>:<dedupeKey>:<epochBucket>`) so an N-pod cluster sends exactly one incident notification per `dedupeWindow` (default `5m`).
   - **Mandatory PII Redaction & Non-Blocking Delivery:** Every event title, summary, and metadata value passes through `PiiRedactor` prior to serialization. Delivery runs on a bounded `ArrayBlockingQueue` + virtual-thread worker using pure JDK 25 `HttpClient` across **Webhook (HMAC-SHA256 `X-Dlt-Deck-Signature`)**, **Slack Block Kit**, **PagerDuty Events API v2**, and **Microsoft Teams Adaptive Cards**, with topic-regex, severity, and event-type channel routing plus an `APPROVER`-only `POST /api/alerts/test` direct probe and Micrometer `dlt.deck.alerts.{dispatched,deduplicated,dropped}` counters.
