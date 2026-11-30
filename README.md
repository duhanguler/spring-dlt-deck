<p align="center">
  <img src="docs/assets/logo.svg" alt="spring-dlt-deck — Dead-Letter Topic Control Plane for Spring Boot 4.2 and Apache Kafka 4.4" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/duhanguler/spring-dlt-deck/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/duhanguler/spring-dlt-deck/ci.yml?branch=main&style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://github.com/duhanguler/spring-dlt-deck/releases/tag/v0.3.0"><img src="https://img.shields.io/github/v/release/duhanguler/spring-dlt-deck?style=flat-square&color=18181b&label=Release" alt="Release v0.3.0" /></a>
  <img src="https://img.shields.io/badge/Java-25%20LTS-18181b?style=flat-square&logo=openjdk&logoColor=white" alt="Java 25 LTS" />
  <img src="https://img.shields.io/badge/Spring%20Boot-4.2.0-18181b?style=flat-square&logo=springboot&logoColor=white" alt="Spring Boot 4.2.0" />
  <img src="https://img.shields.io/badge/Apache%20Kafka-4.4.0%20KRaft-18181b?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka 4.4.0" />
  <img src="https://img.shields.io/badge/Core%20Coverage-94.7%25%20Line%20%7C%2089.3%25%20Branch-18181b?style=flat-square" alt="Coverage" />
  <img src="https://img.shields.io/badge/CSP-Strict%20Nonce%20%280%20unsafe--inline%29-18181b?style=flat-square" alt="Strict Nonce CSP" />
  <img src="https://img.shields.io/badge/NullAway%20%2B%20ArchUnit-Verified-18181b?style=flat-square" alt="NullAway + ArchUnit" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-18181b?style=flat-square" alt="Apache 2.0 License" /></a>
</p>

<h3 align="center">
  Kafka UIs show you broken messages. <code>spring-dlt-deck</code> decodes, redacts, dry-runs, four-eyes approves, canary-soaks, and key-ordered replays them.<br />
  <sub>OIDC/JWT + SQL-Pushdown Topic RBAC · Confluent &amp; Apicurio Schema Registry · Progressive Canary · Two Short TXs + Fencing Token · Cluster Alerting · Fail-Closed MCP</sub>
</h3>

---

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/dashboard-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/dashboard-light.png" />
    <img src="docs/assets/dashboard-dark.png" alt="spring-dlt-deck Carbon Dark & Swiss Light Operations Workbench" width="100%" />
  </picture>
</p>

<table>
  <tr>
    <td width="50%">
      <strong>Four-Eyes Approval &amp; Progressive Canary Queue (<code>/dlt-deck</code>)</strong><br />
      <sub>Frozen <code>planSpecHash</code> TOCTOU lock, progressive canary soak gates, RFC 7396 merge patch diff chips, maker≠checker enforcement &amp; key-striped replay telemetry.</sub>
      <img src="docs/assets/approvals-dark.png" alt="spring-dlt-deck Four-Eyes Maker-Checker Approval Queue" width="100%" />
    </td>
    <td width="50%">
      <strong>Messages Grid, Bulk Ops &amp; Schema-Aware Poison-Pill Inspector</strong><br />
      <sub>Checksum-verified <code>PII REDACTED</code> preview, Confluent &amp; Apicurio Avro/Protobuf/JSON Schema decoding &amp; drift diagnostics, Merkle bulk discard/resolve &amp; 3-Tier Dry-Run.</sub>
      <img src="docs/assets/inspector-drawer-dark.png" alt="spring-dlt-deck Messages Grid and Slide-Over Poison-Pill Inspector Drawer" width="100%" />
    </td>
  </tr>
</table>

## Why `spring-dlt-deck` Exists

When a production Spring Kafka consumer hits a poison pill, schema drift, or downstream 503 outage, thousands of events pile up in `*.dlt` topics. Generic Kafka browsers only let you inspect raw bytes or blindly re-produce them — leaving teams exposed to **HikariCP starvation**, **silent double-replays after mid-publish pod crashes**, **per-key out-of-order state corruption**, **unredacted PII leaks**, and **Confluent Avro/Protobuf binary corruption**.

`spring-dlt-deck` is a **Java 25 LTS + Spring Boot 4.2 + Apache Kafka 4.4** control plane built with honest distributed-systems invariants — deployable either as a **zero-interference embedded Spring Boot Starter** or as a **standalone control plane** (Docker / Kubernetes Helm).

### How It Compares

| Capability | Generic Kafka UI / AKHQ | Ad-Hoc Replay Scripts | **`spring-dlt-deck`** |
| :--- | :---: | :---: | :---: |
| **Two Short TXs + Fencing Token + Honest `INDETERMINATE`** *(zero DB conn held during Kafka I/O; never silently double-replays crashes)* | No | No | **Yes** ([ADR-001](docs/adr/ADR-001-two-short-tx-fencing-and-indeterminate.md)) |
| **Multi-Pod Key-Ordered Stripe Leasing + Per-Key HoL Barrier** | No | No | **Yes** ([ADR-002](docs/adr/ADR-002-deterministic-stripe-leasing-and-hol-barrier.md)) |
| **`ErrorHandlingDeserializer` Raw Poison-Pill Recovery** *(JEP 290/415 `ObjectInputFilter`)* | Partial | Manual | **Yes** |
| **Confluent `0x00` Wire Format `NOT_PATCHABLE` Guard & Tombstone Support** | Partial | No | **Yes** |
| **3-Table Hot/Cold/Deduplicated PostgreSQL Schema** *(50k duplicates = 8 KB stacktrace)* | N/A | No | **Yes** ([ADR-003](docs/adr/ADR-003-hot-cold-schema-and-batch-merkle-audit.md)) |
| **Checksum-Verified PII Redaction** *(TCKN, IBAN, Luhn PAN, JWT, email, phone)* | No | No | **Yes** |
| **Honest 3-Tier Dry-Run** *(Validate / Host SPI / Canary Topic)* + **RFC 7396 Merge Patch** | No | No | **Yes** |
| **Four-Eyes Maker-Checker Approval + Frozen `planSpecHash` (TOCTOU Defense)** | No | No | **Yes** |
| **Tamper-Evident SHA-256 Audit Chain + Batch Merkle Checkpoints** | No | No | **Yes** |
| **Zero-Bloat Schema Registry Decoding & Drift Gate** *(Confluent & Apicurio v2/v3, Avro/Protobuf/JSON Schema, zero Confluent SDK / Jackson 2)* | Partial | No | **Yes** ([ADR-008](docs/adr/ADR-008-zero-bloat-schema-registry-and-progressive-canary.md)) |
| **Crash-Safe Progressive Canary Replay + Soak Gate & Merkle Bulk Ops** | No | No | **Yes** ([ADR-008](docs/adr/ADR-008-zero-bloat-schema-registry-and-progressive-canary.md)) |
| **Enterprise OIDC/JWT SSO + SQL-Pushdown Fail-Closed Topic-Scoped RBAC** | Partial | No | **Yes** ([ADR-009](docs/adr/ADR-009-oidc-topic-scoped-rbac-and-deduplicated-alerting.md)) |
| **PII-Redacted Cluster-Deduplicated Incident Alerting** *(HMAC Webhook, Slack, PagerDuty v2, Teams)* | No | No | **Yes** ([ADR-009](docs/adr/ADR-009-oidc-topic-scoped-rbac-and-deduplicated-alerting.md)) |
| **Zero-Interference Embedded Spring Boot 4.2 Starter** *(Zero global `WebMvcConfigurer`)* | N/A | N/A | **Yes** ([ADR-004](docs/adr/ADR-004-strict-spring-boot-starter-isolation.md)) |
| **ArchUnit-Verified Fail-Closed HITL MCP Server for AI Incident Triage** | No | No | **Yes** ([ADR-005](docs/adr/ADR-005-fail-closed-mcp-and-jep290-hardening.md)) |

---

## Architecture & Honest Replay State Machines

```mermaid
flowchart TB
    subgraph Host["Host Spring Boot 4.2 App (Zero Interference)"]
        KL["@KafkaListener / @RetryableTopic\n(ErrorHandlingDeserializer)"] -->|"Retries exhausted / Poison pill"| DLT[("Kafka *.dlt Topics\n(Apache Kafka 4.4 KRaft)")]
    end

    subgraph ControlPlane["spring-dlt-deck v0.3.0 (Java 25 LTS + Spring Boot 4.2)"]
        DLT -->|"KIP-848 Batch Poll (ByteArrayDeserializer)\nManual Post-DB Commit + Backpressure\nConnect / Streams Headers"| ING["Self-Healing Batch Ingestion Engine\n(Stream Gatherers + Cluster Spike Detector)"]
        ING -->|"Hot Index + Deduplicated Fingerprint\n+ Cold Payload (GZIP / Blob SPI)"| DB[("PostgreSQL 17\ndlt_deck_* (JdbcClient)\nAdvisory-Locked Migrator V001-V003")]

        UI["Zero-Node Workbench /dlt-deck\n(Strict Nonce CSP + CSRF + SSE)"] --> SEC["Fail-Closed SecurityFilterChain\nOIDC / JWT / BASIC / HYBRID\nScopedValue<ActorContext> + Topic RBAC"]
        MCP["Optional dlt-deck-mcp\n(Locked mcp-agent + Topic Scope\nArchUnit-Blocked Approval/Bulk/Alerts)"] --> SEC
        SEC --> API["Isolated WebMvc.fn Router + Private Jackson 3\nSQL-Pushdown Keyset Cursors + Merkle Bulk Ops"]
        API --> DB
        SR[("Confluent / Apicurio v2-v3\nSchema Registry (Pure JDK HttpClient)")] -.->|"Avro / Protobuf / JSON Schema\nPII-Redacted Decode + Drift Gate"| API
        API -->|"Tier 1 (Schema-Aware) / 2 / 3"| DR["Honest 3-Tier Dry-Run\n(Validate / Host SPI / Canary)"]
        API -->|"Frozen plan_spec_hash\nMaker != Checker"| MC["Four-Eyes Approval Engine"]
        MC -->|"Deterministic Stripe Leases\nCanary -> Soak -> Atomic Promote"| REP["Key-Striped Virtual-Thread Replay\nTX1 Lease -> Kafka I/O -> TX2 Fenced Commit\nHoL Barrier + Blast-Radius Guard + Redis Lua"]
        REP -->|"Sanitized Headers + Idempotency Key"| SRC[("Validated Original / Canary Topics")]
        REP -->|"Control Events + Batch Merkle Roots"| AUD[("SHA-256 Audit Ledger")]
        ING & REP -->|"Cluster-Deduplicated & PII-Redacted"| ALT["Async Incident Alerting\n(HMAC Webhook / Slack / PagerDuty / Teams)"]
    end
```

### Message Lifecycle

```mermaid
stateDiagram-v2
    [*] --> NEW: Batch Ingest (DB Commit -> Manual Offset Commit)
    NEW --> QUARANTINED: replayHops >= maxReplayHops
    NEW --> DISCARDED: Single / Merkle Bulk Discard (Audited)
    NEW --> CLAIMED: Short TX1 (Stripe Lease + fencing_token++)
    CLAIMED --> PUBLISHED: Kafka ACK -> Short TX2 (fencing_token match)
    CLAIMED --> FAILED_PUBLISH: Broker/Serialization Error (Safe to Retry)
    CLAIMED --> INDETERMINATE: Pod Crash / Ambiguous Timeout After Unknown Publish
    INDETERMINATE --> NEW: Approver Single / Bulk Resolve
    INDETERMINATE --> PUBLISHED: Approver Verified Published
    INDETERMINATE --> DISCARDED: Approver Verified Discarded
    PUBLISHED --> RE_DLT_DETECTED: Correlated Re-Ingestion (Feeds Blast-Radius / Canary Gate)
    NEW --> BLOCKED_BY_PRIOR_KEY_FAILURE: Prior Event for Same Key Failed/Indeterminate
```

### Progressive Canary Replay Plan Lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING_APPROVAL: Draft Plan (Frozen planSpecHash)
    PENDING_APPROVAL --> APPROVED: Four-Eyes Approval (Maker != Checker)
    PENDING_APPROVAL --> REJECTED: Approver Rejects
    APPROVED --> CANARY_RUNNING: canaryCount > 0 (Atomic Canary Budget)
    APPROVED --> RUNNING: canaryCount == 0 (Full Replay)
    CANARY_RUNNING --> CANARY_SOAKING: Canary Published Cleanly (Wait canarySoakSeconds)
    CANARY_RUNNING --> PAUSED_BLAST_RADIUS: Zero-Tolerance Canary Failure / Re-DLT
    CANARY_SOAKING --> RUNNING: Single-TX Atomic Promote + Stripe Reset
    CANARY_SOAKING --> PAUSED_BLAST_RADIUS: Re-DLT During Soak Window
    RUNNING --> PAUSED: Operator Pause
    RUNNING --> PAUSED_BLAST_RADIUS: Cluster Blast-Radius Threshold Exceeded
    PAUSED --> RUNNING: Resume
    PAUSED_BLAST_RADIUS --> CANARY_RUNNING: Approver Resume (skipCanary=false default)
    PAUSED_BLAST_RADIUS --> RUNNING: Approver Resume (skipCanary=true)
    RUNNING --> COMPLETED: All Eligible Records Processed
    CANARY_RUNNING --> CANCELLED: Cancel
    CANARY_SOAKING --> CANCELLED: Cancel
    PAUSED --> CANCELLED: Cancel
    PAUSED_BLAST_RADIUS --> CANCELLED: Cancel
```

---

## 60-Second Quickstart

### Option A: Live Full-Stack Demo (Docker Compose)

Spin up **Apache Kafka 4.0 KRaft + PostgreSQL 17 + Redis 7 + Prometheus + Grafana + `dlt-deck-demo`** (packaged with **Java 25 AOT Cache JEP 514/515 + `-XX:+UseCompactObjectHeaders` JEP 519**):

```bash
git clone https://github.com/duhanguler/spring-dlt-deck.git
cd spring-dlt-deck/dlt-deck-demo
docker compose up -d --build
```

1. **Trigger all 5 production chaos scenarios** (same-key ordered chain `Created -> Authorized -> Captured`, `ErrorHandlingDeserializer` corrupt JSON with TCKN/IBAN/PAN PII, Confluent `0x00` binary `#42`, 5 patchable validation failures, and a hop-3 replay loop):
   ```bash
   curl -X POST http://localhost:8080/api/chaos/trigger
   ```
2. **Open the embedded Precision Workbench:** `http://localhost:8080/dlt-deck`
   - `viewer` / `viewer123` (`ROLE_DLT_VIEWER`) — read-only, PII masked
   - `operator` / `operator123` (`ROLE_DLT_OPERATOR`) — RFC 7396 patch, 3-Tier Dry-Run, draft replay plans
   - `approver` / `approver123` (`ROLE_DLT_APPROVER`) — four-eyes approval, audited PII unmask, `INDETERMINATE` resolution
3. **Inspect live observability:** `/actuator/dltdeck`, `/actuator/health`, `/actuator/prometheus`, Grafana at `http://localhost:3000` (`admin`/`admin`).

*(If ports `5432`, `6379`, `8080`, or `9092` are already in use on your host, override via `DLT_DECK_APP_PORT`, `DLT_DECK_PG_PORT`, `DLT_DECK_REDIS_PORT`, `DLT_DECK_KAFKA_PORT`, `DLT_DECK_PROM_PORT`, `DLT_DECK_GRAFANA_PORT`.)*

---

### Option B: Standalone Production Container (Polyglot / Spring Boot 3.x / Java 17-21 Teams)

Run the lean, fail-closed `dlt-deck-standalone` container (Java 25 AOT Cache + Compact Object Headers, zero JPA/Hibernate/Flyway overhead) against any Kafka cluster (including `SASL_SSL`, SCRAM, mTLS, MSK IAM, and Confluent Cloud) — including Kafka Connect and Kafka Streams DLQs:

```bash
docker run --rm -p 8080:8080 \
  -e SPRING_DATASOURCE_URL="jdbc:postgresql://postgres:5432/dltdeck" \
  -e SPRING_DATASOURCE_USERNAME="dltdeck" \
  -e SPRING_DATASOURCE_PASSWORD="<db-password>" \
  -e SPRING_KAFKA_BOOTSTRAP_SERVERS="kafka:9092" \
  -e DLT_DECK_STORAGE_CURSOR_HMAC_SECRET="$(openssl rand -hex 32)" \
  -e DLT_DECK_STANDALONE_USERS_OPERATOR_PASSWORD="<operator-pass>" \
  -e DLT_DECK_STANDALONE_USERS_APPROVER_PASSWORD="<approver-pass>" \
  ghcr.io/duhanguler/spring-dlt-deck:0.3.0
```

Or deploy on Kubernetes with Helm (`existingSecret` + non-root `readOnlyRootFilesystem: true`, supporting `BASIC`, `OIDC`, `JWT`, or `HYBRID` SSO):

```bash
helm upgrade --install dlt-deck deploy/helm/spring-dlt-deck \
  --set existingSecret=dlt-deck-secrets \
  --set image.tag=0.3.0
```

---

### Option C: Drop-In Spring Boot 4.2 Starter (Zero Host Interference)

Add the starter (and optionally `dlt-deck-schema-registry` for Avro/Protobuf/JSON Schema decoding & drift checks) to your Spring Boot 4.2 application:

```xml
<dependency>
    <groupId>io.github.duhanguler</groupId>
    <artifactId>dlt-deck-spring-boot-starter</artifactId>
    <version>0.3.0</version>
</dependency>
<!-- Optional: zero-bloat Confluent & Apicurio v2/v3 Schema Registry integration -->
<dependency>
    <groupId>io.github.duhanguler</groupId>
    <artifactId>dlt-deck-schema-registry</artifactId>
    <version>0.3.0</version>
</dependency>
```

Configure in `application.yml`:

```yaml
dlt:
  deck:
    enabled: true
    base-path: /dlt-deck
    kafka:
      inherit-spring-kafka-properties: true   # Automatically inherits spring.kafka.security/ssl/properties (SASL_SSL/mTLS/MSK IAM)
    ingestion:
      topic-patterns:
        - ".*\\.dlt$"
      max-replay-hops: 3
    replay:
      stripe-count: 8
      plan-poll-interval: 2s                  # Distributed multi-pod failover, stripe sharing & progressive canary soak promotion
      publish-timeout: 10s                    # Ambiguous timeouts fail-closed to INDETERMINATE
      require-four-eyes-approval: true
      validate-target-topic-exists: true
    storage:
      auto-migrate: true                      # Isolated dlt_deck_schema_history via pg_advisory_lock (V001 -> V002 -> V003)
      gzip-compression: true
      retention-purge-enabled: true           # Advisory-locked terminal-only purge (never deletes CLAIMED/INDETERMINATE)
      cursor-hmac-secret: "${DLT_DECK_CURSOR_SECRET}"
    security:
      oidc:
        groups-claims: ["groups", "roles", "realm_access.roles"]  # Supports nested dot-paths (Keycloak, Okta, Entra ID)
      topic-rbac:
        enabled: false                        # Opt-in SQL-pushdown fail-closed topic-scoped RBAC
    schema-registry:
      enabled: false                          # Opt-in Confluent / Apicurio v2/v3 decoding + Tier-1 breaking-drift guard
      urls: ["https://schema-registry.internal:8081"]
    alerts:
      enabled: false                          # Opt-in PII-redacted cluster-deduplicated Webhook/Slack/PagerDuty/Teams alerts
    redis:
      enabled: false                          # Set true with dlt-deck-storage-redis for Redis Lua rate limit, blast-radius & idempotency
    mcp:
      enabled: false                          # Opt-in fail-closed Streamable HTTP MCP at POST /dlt-deck/mcp (with dlt-deck-mcp)
```

Optional consumer-side deduplication for end-to-end effective exactly-once across `INDETERMINATE` manual recoveries (automatically backed by Redis `SET NX EX` -> JDBC `dlt_deck_idempotency_keys` -> Bounded In-Memory):

```java
@KafkaListener(topics = "payments.events")
public void onPayment(ConsumerRecord<String, String> record) {
    if (!idempotentReplayFilter.shouldProcess(record)) {
        return; // Deduplicated via x-dlt-deck-idempotency-key
    }
    // ... business logic
}
```

Optional opt-in **Tier-2 Dry-Run SPI** for domain validation without side effects:

```java
@Component
public class PaymentDryRunHandler implements DltDryRunHandler {
    @Override
    public boolean supports(String targetTopic) {
        return "payments.events".equals(targetTopic);
    }

    @Override
    public HandlerResult dryRun(String targetTopic, DltMessageDetail message, byte @Nullable [] candidatePayload) {
        // Side-effect-free domain invariant checks
        return new HandlerResult(true, "Payment payload valid", List.of());
    }
}
```

---

## Enterprise Capabilities (`v0.3.0`)

### 1. OIDC / JWT SSO & SQL-Pushdown Fail-Closed Topic-Scoped RBAC

Enable enterprise identity (Keycloak, Okta, Auth0, Microsoft Entra ID) and multi-team tenant isolation with zero empty pages or cursor oracle leaks — allowed `dlt_topic IN (...)` clauses are pushed directly into PostgreSQL/H2 keyset pagination, while `overview`, CSV export, audit queries, SSE (`event: refresh`), and MCP (`dlt.deck.mcp.allowed-topics` / `groups`) all enforce strict per-tenant isolation:

```yaml
dlt:
  deck:
    standalone:
      auth:
        mode: HYBRID                          # BASIC | OIDC | JWT | HYBRID (Bearer-only CSRF bypass; Basic/cookie keep CSRF)
    security:
      oidc:
        username-claims: ["preferred_username", "email", "sub"]
        groups-claims: ["groups", "realm_access.roles", "cognito:groups"]
        approver-groups: ["dlt-approvers", "sre-leads"]
        operator-groups: ["dlt-operators"]
        viewer-groups: ["dlt-viewers"]
      topic-rbac:
        enabled: true                         # Fail-closed when enabled: unmatched topics are denied
        bypass-groups: ["platform-admins"]
        rules:
          - name: orders-team
            topic-pattern: "^orders\\..*\\.dlt$"
            target-topic-pattern: "^orders\\..*$"
            allowed-groups: ["team-orders"]
            permissions: ["READ", "OPERATE", "APPROVE", "REPLAY_TARGET"]
          - name: payments-auditors
            topic-pattern: "^payments\\..*\\.dlt$"
            allowed-groups: ["team-payments"]
            permissions: ["READ", "UNMASK_PII"]
```

### 2. Zero-Bloat Schema Registry (`Confluent` & `Apicurio v2/v3`)

Add `io.github.duhanguler:dlt-deck-schema-registry` to decode Avro, Protobuf (zero-`protoc` pure-Java `.proto` AST + Google WKT), and JSON Schema poison pills with **mandatory `PiiRedactor` on decoded JSON**, authentic Avro `SchemaCompatibility` breaking-drift detection, and automatic **Tier-1 Dry-Run rejection on breaking drift** — with **zero `io.confluent.*` SDK or Jackson 2 dependencies**:

```yaml
dlt:
  deck:
    schema-registry:
      enabled: true
      type: CONFLUENT                         # CONFLUENT | APICURIO (v2/v3)
      urls: ["https://schema-registry.internal:8081"]
      wire-id-handler: LEGACY_4BYTE           # LEGACY_4BYTE (Confluent 5B) | APICURIO_8BYTE (9B / headers)
      username: "${SCHEMA_REGISTRY_USER}"
      password: "${SCHEMA_REGISTRY_PASSWORD}"
      cache-ttl: 10m
      negative-cache-ttl: 30s
```

### 3. Progressive Canary Replay & Merkle-Audited Bulk Operations

Draft a replay plan with an automated canary batch and soak window — any single failure, `INDETERMINATE`, or correlated re-DLT during `CANARY_RUNNING` or `CANARY_SOAKING` trips the plan immediately to `PAUSED_BLAST_RADIUS`; clean soak expiry atomically promotes the plan to `RUNNING` and resets stripe leases in a single database transaction:

```bash
# Draft a progressive canary replay plan (test 10 messages, soak 120s, zero failure tolerance)
curl -X POST http://localhost:8080/dlt-deck/api/plans \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{
    "name": "orders-v2-canary-recovery",
    "dltTopicFilter": "orders.events.dlt",
    "targetTopic": "orders.events",
    "orderingMode": "STRICT_PER_KEY",
    "maxRecords": 5000,
    "canaryCount": 10,
    "canarySoakSeconds": 120,
    "canaryMaxFailures": 0
  }'

# Merkle-audited bulk discard (OPERATOR/APPROVER, <= 500 per request)
curl -X POST http://localhost:8080/dlt-deck/api/messages/bulk-discard \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"dltTopic": "orders.events.dlt", "fingerprint": "<sha256>", "limit": 200, "reason": "Duplicate test traffic"}'

# Merkle-audited bulk INDETERMINATE resolution (APPROVER only)
curl -X POST http://localhost:8080/dlt-deck/api/messages/bulk-resolve \
  -H "Authorization: Bearer $APPROVER_TOKEN" -H "Content-Type: application/json" \
  -d '{"messageIds": ["<uuid-1>", "<uuid-2>"], "targetStatus": "NEW", "justification": "Verified absent on broker"}'
```

### 4. PII-Redacted, Cluster-Deduplicated Incident Alerting

Emit cluster-deduplicated notifications (`IdempotencyKeyStore` time-bucket keys across all pods) for `CLUSTER_SPIKE`, `BLAST_RADIUS_TRIPPED`, `PLAN_CANARY_FAILED`, `PLAN_CANARY_PROMOTED`, `INDETERMINATE_DETECTED`, and `INGESTION_DEGRADED` — with mandatory `PiiRedactor` sanitization and an `APPROVER`-only `POST /dlt-deck/api/alerts/test` direct probe:

```yaml
dlt:
  deck:
    alerts:
      enabled: true
      dedup-cooldown: 5m
      cluster-spike-threshold: 50
      external-base-url: "https://dlt-deck.internal"
      channels:
        - name: oncall-webhook
          type: WEBHOOK                       # Sends X-Dlt-Deck-Signature: sha256=<hmac>
          url: "https://alerts.internal/dlt-deck"
          secret: "${ALERT_WEBHOOK_HMAC_SECRET}"
          min-severity: WARN
          topic-patterns: ["^orders\\..*$"]
        - name: sre-slack
          type: SLACK                         # Slack Block Kit
          url: "${SLACK_WEBHOOK_URL}"
          min-severity: WARN
        - name: critical-pagerduty
          type: PAGERDUTY                     # PagerDuty Events API v2
          url: "https://events.pagerduty.com/v2/enqueue"
          routing-key: "${PAGERDUTY_ROUTING_KEY}"
          min-severity: CRITICAL
        - name: ops-teams
          type: TEAMS                         # Microsoft Teams Adaptive Card
          url: "${TEAMS_WEBHOOK_URL}"
          min-severity: WARN
```

---

## Multi-Module Architecture

| Module | Purpose | Isolation / Key Tech |
| :--- | :--- | :--- |
| [`dlt-deck-bom`](dlt-deck-bom) | Bill of Materials | Clean downstream version alignment |
| [`dlt-deck-core`](dlt-deck-core) | Pure Java 25 domain engine | **Zero** Spring/Servlet/JDBC/JPA/Kafka/Avro/Protobuf imports; `ScopedValue` (JEP 506), `Stream.gather` (JEP 485), JEP 513, JFR Events, `TopicAccessPolicy`, `SchemaRegistryInspector`, `DltDeckAlertNotifier`, `BlastRadiusCoordinator` & `IdempotencyKeyStore` SPIs |
| [`dlt-deck-storage-jdbc`](dlt-deck-storage-jdbc) | 3-table hot/cold/dedup persistence | Spring `JdbcClient` + `batchUpdate()`, advisory-locked `DltDeckSchemaMigrator` (`V001`/`V002`/`V003`), SQL-pushdown Topic RBAC keyset search, atomic `claimForReplayWithBudget` & `promoteCanaryToRunningAndResetStripes`, SQL HoL guard, atomic PG `RETURNING` lease sweep, JDBC Blast-Radius/Idempotency/RetentionLock |
| [`dlt-deck-storage-redis`](dlt-deck-storage-redis) | Optional cluster-wide Redis coordination | Atomic Lua token-bucket rate limiter, Lua sliding-window `RedisLuaBlastRadiusCoordinator`, `SET NX EX` `RedisIdempotencyKeyStore` |
| [`dlt-deck-schema-registry`](dlt-deck-schema-registry) | Optional zero-bloat Schema Registry | Pure JDK 25 `HttpClient` Confluent & Apicurio v2/v3 (SSRF-pinned + positive/negative LRU cache), DoS-hardened Avro decoder + `SchemaCompatibility` drift detection, zero-`protoc` pure-Java Protobuf `.proto` AST + WKT decoder, JSON Schema validator — ArchUnit-verified zero `io.confluent.*` / Jackson 2 imports |
| [`dlt-deck-spring-boot-starter`](dlt-deck-spring-boot-starter) | Drop-in Spring Boot 4.2 starter | Isolated WebMvc.fn router, private Jackson 3, `@Qualifier("dltDeckInternal")` Kafka 4.4 KIP-848 engine, OIDC/JWT + SQL-pushdown Topic RBAC, Progressive Canary replay, Merkle bulk ops, cluster-deduplicated PII-redacted Alerting (Webhook/Slack/PagerDuty/Teams), SLO Prometheus gauges, zero-Node Strict Nonce CSP UI, AOT `RuntimeHints` |
| [`dlt-deck-mcp`](dlt-deck-mcp) | Optional fail-closed Streamable HTTP MCP server | Zero external SDK bloat; opt-in `POST ${basePath}/mcp`, Origin DNS-rebinding guard, Bearer/RBAC `SecurityFilterChain`, locked `"mcp-agent"` identity with caller group/topic RBAC scoping, ArchUnit-blocked approval/bulk/alert/lifecycle/unmasking |
| [`dlt-deck-standalone`](dlt-deck-standalone) | Lean standalone production container | Zero JPA/Hibernate/Flyway/chaos; `BASIC \| OIDC \| JWT \| HYBRID` auth modes with fail-closed startup & Bearer-only CSRF bypass, bundled `dlt-deck-schema-registry`, Java 25 AOT Cache + Compact Object Headers multi-arch GHCR image |
| [`dlt-deck-test-support`](dlt-deck-test-support) | JUnit 6 + AssertJ CI guardrails | `assertNoPoisonPills`, `assertKeyOrderPreserved`, `assertAuditChainIntact`, `assertNoIndeterminateOrDuplicates` |
| [`dlt-deck-benchmarks`](dlt-deck-benchmarks) | JMH 1.37 microbenchmarks | Standard vs. Java 25 `-XX:+UseCompactObjectHeaders` (JEP 519) |
| [`dlt-deck-demo`](dlt-deck-demo) | E-Commerce/Payments showcase | Spring Framework 7 Native API Versioning, Hibernate 7 + Flyway side-by-side, 5-scenario Chaos Sim, Java 25 AOT Cache Dockerfile + Compose |
| [`deploy/helm`](deploy/helm/spring-dlt-deck) | Production Kubernetes Helm chart (`0.3.0`) | HPA, PDB, NetworkPolicy, `existingSecret`, OIDC/JWT/RBAC/Schema Registry/Alerting config, non-root `readOnlyRootFilesystem` + `/tmp` `emptyDir`, ServiceMonitor |

---

## Real Measured Benchmarks & Verification

Measured directly on **OpenJDK 25.0.5.1 (Ubuntu 24.04 x86_64)** with **JMH 1.37** (see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):

| Operation | Standard Headers | `-XX:+UseCompactObjectHeaders` (JEP 519) | Throughput |
| :--- | :---: | :---: | :---: |
| Confluent `0x00` binary sniff + `NOT_PATCHABLE` guard | `0.186 µs/op` | **`0.178 µs/op`** | **~5.6M ops/s** |
| Strict UTF-8 + Jackson 3 JSON sniff | `1.720 µs/op` | `1.788 µs/op` | **~560k ops/s** |
| Exception SHA-256 fingerprinting & stack normalization | `18.320 µs/op` | `18.596 µs/op` | **~54k ops/s** |
| Checksum-verified PII redaction (TCKN/IBAN/PAN/JWT) | `51.784 µs/op` | **`49.991 µs/op`** | **~20k ops/s** |
| 50-record SHA-256 Merkle batch checkpoint | `70.602 µs/op` | **`65.277 µs/op`** | **~765k msgs/s** |

### Run Full Verification Locally

```bash
# Static analysis (ErrorProne 2.53 + NullAway 0.14.4 JSpecify), Spotless, Unit + jqwik Fuzzing,
# ArchUnit JUnit 6, JaCoCo (>=85% line / >=80% branch), CycloneDX SBOM, and
# Live Testcontainers 2.0.5 (Apache Kafka 4 KRaft + PostgreSQL 17 + Redis 7) Fault-Injection ITs:
./mvnw clean verify -Psbom
```

---

## Architecture Decision Records (ADRs)

- [ADR-001: Two Short Transactions + Fencing Token + `INDETERMINATE` Crash Semantics](docs/adr/ADR-001-two-short-tx-fencing-and-indeterminate.md)
- [ADR-002: Deterministic Multi-Pod Stripe Leasing + Per-Key Head-of-Line Barrier](docs/adr/ADR-002-deterministic-stripe-leasing-and-hol-barrier.md)
- [ADR-003: 3-Table Hot/Cold/Deduplicated PostgreSQL Schema & Batch Merkle Audit](docs/adr/ADR-003-hot-cold-schema-and-batch-merkle-audit.md)
- [ADR-004: Strict Spring Boot 4.2 Starter Isolation Boundary](docs/adr/ADR-004-strict-spring-boot-starter-isolation.md)
- [ADR-005: Fail-Closed HITL MCP Governance & JEP 290/415 `ObjectInputFilter` Hardening](docs/adr/ADR-005-fail-closed-mcp-and-jep290-hardening.md)
- [ADR-006: Distributed Plan Polling, Atomic SQL Budget Reservation & Ambiguous-Send `INDETERMINATE`](docs/adr/ADR-006-distributed-plan-polling-atomic-budget-and-ambiguous-send.md)
- [ADR-007: Cluster-Wide Blast-Radius & Idempotency Coordination, Safe Retention Purge & Fail-Closed Streamable HTTP MCP](docs/adr/ADR-007-cluster-blast-radius-and-streamable-http-mcp.md)
- [ADR-008: Zero-Bloat Schema Registry Integration & Crash-Safe Progressive Canary Replay](docs/adr/ADR-008-zero-bloat-schema-registry-and-progressive-canary.md)
- [ADR-009: Enterprise OIDC/JWT Identity, SQL-Pushdown Fail-Closed Topic RBAC & Cluster-Deduplicated Incident Alerting](docs/adr/ADR-009-oidc-topic-scoped-rbac-and-deduplicated-alerting.md)

---

## Security & Contributing

- **Security:** See [SECURITY.md](SECURITY.md) for responsible disclosure and built-in controls (OIDC/JWT SSO, SQL-pushdown fail-closed Topic RBAC, Strict Nonce CSP, Bearer-only CSRF bypass, `Cache-Control: no-store`, TOCTOU `planSpecHash`, SSRF-pinned Schema Registry client, JEP 290 `ObjectInputFilter`, HMAC keyset cursors, PII-redacted HMAC-SHA256 alerting, CSV formula neutralization).
- **Contributing:** PRs and architectural discussions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md).
- **License:** Licensed under the [Apache License, Version 2.0](LICENSE).
