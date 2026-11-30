<p align="center">
  <img src="docs/assets/logo.svg" alt="spring-dlt-deck" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/duhanguler/spring-dlt-deck/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/duhanguler/spring-dlt-deck/ci.yml?branch=main&style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://github.com/duhanguler/spring-dlt-deck/releases/latest"><img src="https://img.shields.io/github/v/release/duhanguler/spring-dlt-deck?style=flat-square&color=18181b&label=Release" alt="Release" /></a>
  <img src="https://img.shields.io/badge/Java-25-18181b?style=flat-square&logo=openjdk&logoColor=white" alt="Java 25" />
  <img src="https://img.shields.io/badge/Spring%20Boot-4.2-18181b?style=flat-square&logo=springboot&logoColor=white" alt="Spring Boot 4.2" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-18181b?style=flat-square" alt="Apache 2.0" /></a>
</p>

Dead-letter topic triage, inspection, and replay control plane for Apache Kafka (Spring Boot 4.2 / Java 25). Run it embedded inside a Spring Boot service or deploy the standalone container next to any Kafka cluster.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/dashboard-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/dashboard-light.png" />
    <img src="docs/assets/dashboard-dark.png" alt="Operations overview" width="100%" />
  </picture>
</p>

<table>
  <tr>
    <td width="50%">
      <strong>Approval &amp; Canary Queue</strong>
      <img src="docs/assets/approvals-dark.png" alt="Approval queue" width="100%" />
    </td>
    <td width="50%">
      <strong>Message Inspector &amp; Dry-Run</strong>
      <img src="docs/assets/inspector-drawer-dark.png" alt="Message inspector" width="100%" />
    </td>
  </tr>
</table>

## What it does

- **Crash-safe, key-ordered replay.** Claims work in short DB transactions with monotonic fencing tokens so no database connection is held during Kafka I/O. Ambiguous broker timeouts or mid-publish pod crashes transition to `INDETERMINATE` instead of silently double-replaying. Multi-pod replay uses deterministic key stripes with a SQL-level per-key head-of-line barrier ([ADR-001](docs/adr/ADR-001-two-short-tx-fencing-and-indeterminate.md), [ADR-002](docs/adr/ADR-002-deterministic-stripe-leasing-and-hol-barrier.md)).
- **Poison-pill & schema inspection.** Recovers raw payloads from `ErrorHandlingDeserializer`, Kafka Connect (`__connect.errors.*`), and Kafka Streams (`__streams.errors.*`). Optional `dlt-deck-schema-registry` decodes Avro, Protobuf, and JSON Schema via Confluent or Apicurio (v2/v3) over JDK `HttpClient` without pulling the Confluent SDK or Jackson 2, and blocks Tier-1 dry-runs on breaking Avro drift ([ADR-008](docs/adr/ADR-008-zero-bloat-schema-registry-and-progressive-canary.md)).
- **PII redaction & governance.** Masks TCKN, IBAN, Luhn PAN, JWT, email, and phone fields across raw and schema-decoded previews (unmasking requires `APPROVER` and writes an audit entry). Replay plans support RFC 7396 JSON patches, 3-tier dry-runs, four-eyes approval against a frozen `planSpecHash`, progressive canary + soak promotion, cluster blast-radius circuit breaking, and Merkle-audited bulk discard/resolve.
- **Multi-team access & alerting.** Optional OIDC/JWT auth (`BASIC | OIDC | JWT | HYBRID`) with SQL-pushdown topic-scoped RBAC (pushed directly into keyset pagination so tenants never see empty pages or other teams' stats/audit/CSV/SSE data). Cluster-deduplicated incident alerts for HMAC-signed Webhooks, Slack, PagerDuty v2, and Teams ([ADR-009](docs/adr/ADR-009-oidc-topic-scoped-rbac-and-deduplicated-alerting.md)).
- **Embedded or standalone.** The starter isolates its WebMvc.fn router, private Jackson 3 mapper, and Kafka clients without touching host `WebMvcConfigurer` beans ([ADR-004](docs/adr/ADR-004-strict-spring-boot-starter-isolation.md)). The standalone image runs as a non-root read-only Alpine JRE 25 container with AOT cache (`ghcr.io/duhanguler/spring-dlt-deck`). An optional `dlt-deck-mcp` module exposes read/dry-run/draft-only tools over Streamable HTTP ([ADR-005](docs/adr/ADR-005-fail-closed-mcp-and-jep290-hardening.md)).

## Architecture

```mermaid
flowchart LR
    DLT[("Kafka *.dlt")] --> ING["Batch Ingestor"]
    ING --> DB[("PostgreSQL\nHot / Cold / Audit")]
    SR[("Schema Registry\nConfluent / Apicurio")] -.-> API
    UI["Web UI / REST / MCP"] --> SEC["Auth & Topic RBAC\nOIDC / JWT / Basic"]
    SEC --> API["Control Plane\nDry-Run / Approval / Bulk"]
    API --> DB
    API --> REP["Key-Striped Replay\nCanary -> Soak -> Full"]
    REP --> SRC[("Target Topics")]
    ING & REP --> ALT["Alert Dispatcher\nWebhook / Slack / PD / Teams"]
```

Message states flow from `NEW` -> `CLAIMED` (short TX1 + fencing token) -> `PUBLISHED` (short TX2) or `FAILED_PUBLISH` / `INDETERMINATE` (ambiguous send or pod crash) -> `RE_DLT_DETECTED` (feeds the canary gate and blast-radius breaker). Plans with `canaryCount > 0` progress through `PENDING_APPROVAL -> APPROVED -> CANARY_RUNNING -> CANARY_SOAKING -> RUNNING -> COMPLETED`, tripping immediately to `PAUSED_BLAST_RADIUS` on any canary failure or re-DLT.

## Quickstart

### 1. Local demo (Docker Compose)

Starts Kafka 4 KRaft, PostgreSQL 17, Redis 7, Prometheus, Grafana, and `dlt-deck-demo`:

```bash
git clone https://github.com/duhanguler/spring-dlt-deck.git
cd spring-dlt-deck/dlt-deck-demo
docker compose up -d --build

# Seed sample DLT traffic (ordered key chain, malformed PII JSON, Confluent binary, replay loop)
curl -X POST http://localhost:8080/api/chaos/trigger
```

Open `http://localhost:8080/dlt-deck`:

- `viewer` / `viewer123` (read-only, masked PII)
- `operator` / `operator123` (patch, dry-run, draft plans, bulk discard)
- `approver` / `approver123` (approve plans, unmask PII, resolve `INDETERMINATE`)

Override default ports with `DLT_DECK_{APP,PG,REDIS,KAFKA,PROM,GRAFANA}_PORT` if needed.

### 2. Standalone container or Helm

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

```bash
helm upgrade --install dlt-deck deploy/helm/spring-dlt-deck \
  --set existingSecret=dlt-deck-secrets \
  --set image.tag=0.3.0
```

### 3. Spring Boot 4.2 starter

```xml
<dependency>
    <groupId>io.github.duhanguler</groupId>
    <artifactId>dlt-deck-spring-boot-starter</artifactId>
    <version>0.3.0</version>
</dependency>
<!-- Optional: Confluent & Apicurio Schema Registry decoding + drift checks -->
<dependency>
    <groupId>io.github.duhanguler</groupId>
    <artifactId>dlt-deck-schema-registry</artifactId>
    <version>0.3.0</version>
</dependency>
```

```yaml
dlt:
  deck:
    base-path: /dlt-deck
    kafka:
      inherit-spring-kafka-properties: true
    ingestion:
      topic-patterns: [".*\\.dlt$"]
      max-replay-hops: 3
    replay:
      stripe-count: 8
      publish-timeout: 10s
      require-four-eyes-approval: true
    storage:
      auto-migrate: true
      retention-purge-enabled: true
      cursor-hmac-secret: "${DLT_DECK_CURSOR_SECRET}"
```

Optional consumer-side deduplication across manual `INDETERMINATE` recoveries:

```java
@KafkaListener(topics = "payments.events")
public void onPayment(ConsumerRecord<String, String> record) {
    if (!idempotentReplayFilter.shouldProcess(record)) {
        return; // already processed (x-dlt-deck-idempotency-key)
    }
    // handle message
}
```

## Configuration Reference

<details>
<summary><strong>OIDC / JWT &amp; Topic-Scoped RBAC</strong></summary>

```yaml
dlt:
  deck:
    standalone:
      auth:
        mode: HYBRID # BASIC | OIDC | JWT | HYBRID
    security:
      oidc:
        username-claims: ["preferred_username", "email", "sub"]
        groups-claims: ["groups", "realm_access.roles", "cognito:groups"]
        approver-groups: ["dlt-approvers"]
        operator-groups: ["dlt-operators"]
        viewer-groups: ["dlt-viewers"]
      topic-rbac:
        enabled: true
        bypass-groups: ["platform-admins"]
        rules:
          - name: orders-team
            topic-pattern: "^orders\\..*\\.dlt$"
            target-topic-pattern: "^orders\\..*$"
            allowed-groups: ["team-orders"]
            permissions: ["READ", "OPERATE", "APPROVE", "REPLAY_TARGET"]
```

</details>

<details>
<summary><strong>Schema Registry (Confluent &amp; Apicurio v2/v3)</strong></summary>

```yaml
dlt:
  deck:
    schema-registry:
      enabled: true
      type: CONFLUENT # CONFLUENT | APICURIO
      urls: ["https://schema-registry.internal:8081"]
      wire-id-handler: LEGACY_4BYTE # LEGACY_4BYTE | APICURIO_8BYTE
      username: "${SCHEMA_REGISTRY_USER}"
      password: "${SCHEMA_REGISTRY_PASSWORD}"
      cache-ttl: 10m
      negative-cache-ttl: 30s
```

</details>

<details>
<summary><strong>Progressive Canary Replay &amp; Bulk API</strong></summary>

```bash
# Draft a canary plan (10 canary messages, 120s soak, 0 allowed failures)
curl -X POST http://localhost:8080/dlt-deck/api/plans \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{
    "name": "orders-canary",
    "dltTopicFilter": "orders.events.dlt",
    "targetTopic": "orders.events",
    "orderingMode": "STRICT_PER_KEY",
    "maxRecords": 5000,
    "canaryCount": 10,
    "canarySoakSeconds": 120,
    "canaryMaxFailures": 0
  }'

# Bulk discard (OPERATOR/APPROVER, max 500)
curl -X POST http://localhost:8080/dlt-deck/api/messages/bulk-discard \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"dltTopic": "orders.events.dlt", "fingerprint": "<sha256>", "limit": 200, "reason": "Duplicate traffic"}'

# Bulk resolve INDETERMINATE (APPROVER only)
curl -X POST http://localhost:8080/dlt-deck/api/messages/bulk-resolve \
  -H "Authorization: Bearer $APPROVER_TOKEN" -H "Content-Type: application/json" \
  -d '{"messageIds": ["<uuid-1>", "<uuid-2>"], "targetStatus": "NEW", "justification": "Verified absent on broker"}'
```

</details>

<details>
<summary><strong>Incident Alerting (Webhook / Slack / PagerDuty / Teams)</strong></summary>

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
          type: WEBHOOK # signs X-Dlt-Deck-Signature: sha256=<hmac>
          url: "https://alerts.internal/dlt-deck"
          secret: "${ALERT_WEBHOOK_HMAC_SECRET}"
          min-severity: WARN
          topic-patterns: ["^orders\\..*$"]
        - name: sre-slack
          type: SLACK
          url: "${SLACK_WEBHOOK_URL}"
          min-severity: WARN
        - name: critical-pd
          type: PAGERDUTY
          url: "https://events.pagerduty.com/v2/enqueue"
          routing-key: "${PAGERDUTY_ROUTING_KEY}"
          min-severity: CRITICAL
```

Test configured channels directly with `POST /dlt-deck/api/alerts/test` (`APPROVER` role).

</details>

<details>
<summary><strong>Tier-2 Dry-Run SPI (Optional Host Validator)</strong></summary>

```java
@Component
public class PaymentDryRunHandler implements DltDryRunHandler {
    @Override
    public boolean supports(String targetTopic) {
        return "payments.events".equals(targetTopic);
    }

    @Override
    public HandlerResult dryRun(String targetTopic, DltMessageDetail message, byte @Nullable [] candidatePayload) {
        return new HandlerResult(true, "Valid", List.of());
    }
}
```

</details>

## Modules

| Module | Role |
| :--- | :--- |
| [`dlt-deck-bom`](dlt-deck-bom) | Maven BOM for module version alignment |
| [`dlt-deck-core`](dlt-deck-core) | Pure Java 25 domain model, policies, PII redaction, and SPIs (no Spring/Kafka/JDBC deps) |
| [`dlt-deck-storage-jdbc`](dlt-deck-storage-jdbc) | PostgreSQL & H2 repositories, schema migrator (`V001`–`V003`), stripe leases, and JDBC coordination |
| [`dlt-deck-storage-redis`](dlt-deck-storage-redis) | Optional Redis Lua rate limiter, blast-radius window, and idempotency store |
| [`dlt-deck-schema-registry`](dlt-deck-schema-registry) | Optional Confluent & Apicurio v2/v3 client and Avro/Protobuf/JSON Schema decoders |
| [`dlt-deck-spring-boot-starter`](dlt-deck-spring-boot-starter) | Embedded Spring Boot 4.2 starter (Kafka engine, WebMvc.fn API, security, alerting, UI, AOT hints) |
| [`dlt-deck-mcp`](dlt-deck-mcp) | Optional opt-in Streamable HTTP MCP server (read, dry-run, and draft only) |
| [`dlt-deck-standalone`](dlt-deck-standalone) | Standalone Spring Boot server & Alpine JRE 25 AOT container image |
| [`dlt-deck-test-support`](dlt-deck-test-support) | JUnit / AssertJ helpers for DLT invariants in CI |
| [`dlt-deck-benchmarks`](dlt-deck-benchmarks) | JMH 1.37 microbenchmarks |
| [`dlt-deck-demo`](dlt-deck-demo) | Full-stack Docker Compose demo with chaos endpoints |
| [`deploy/helm`](deploy/helm/spring-dlt-deck) | Kubernetes Helm chart |

## Benchmarks & Local Build

JMH 1.37 on OpenJDK 25.0.5.1 (Ubuntu 24.04 x86_64; full output in [docs/BENCHMARKS.md](docs/BENCHMARKS.md)):

| Operation | Default | `-XX:+UseCompactObjectHeaders` | Throughput |
| :--- | :---: | :---: | :---: |
| Confluent `0x00` sniff | `0.186 µs/op` | `0.178 µs/op` | ~5.6M ops/s |
| UTF-8 + Jackson 3 JSON sniff | `1.720 µs/op` | `1.788 µs/op` | ~560k ops/s |
| Exception SHA-256 fingerprint | `18.320 µs/op` | `18.596 µs/op` | ~54k ops/s |
| Checksum-verified PII redaction | `51.784 µs/op` | `49.991 µs/op` | ~20k ops/s |
| 50-record Merkle batch checkpoint | `70.602 µs/op` | `65.277 µs/op` | ~765k msgs/s |

Run the full suite (ErrorProne + NullAway, Spotless, unit + jqwik + ArchUnit, JaCoCo, Testcontainers Kafka 4 / PostgreSQL 17 / Redis 7, CycloneDX SBOM):

```bash
./mvnw clean verify -Psbom
```

## Architecture Decision Records

- [ADR-001: Two Short Transactions, Fencing Tokens & `INDETERMINATE`](docs/adr/ADR-001-two-short-tx-fencing-and-indeterminate.md)
- [ADR-002: Stripe Leasing & Per-Key Head-of-Line Barrier](docs/adr/ADR-002-deterministic-stripe-leasing-and-hol-barrier.md)
- [ADR-003: Hot/Cold/Deduplicated Schema & Batch Merkle Audit](docs/adr/ADR-003-hot-cold-schema-and-batch-merkle-audit.md)
- [ADR-004: Spring Boot Starter Isolation](docs/adr/ADR-004-strict-spring-boot-starter-isolation.md)
- [ADR-005: Fail-Closed MCP & JEP 290 `ObjectInputFilter`](docs/adr/ADR-005-fail-closed-mcp-and-jep290-hardening.md)
- [ADR-006: Distributed Plan Polling, Atomic Budget & Ambiguous-Send Handling](docs/adr/ADR-006-distributed-plan-polling-atomic-budget-and-ambiguous-send.md)
- [ADR-007: Cluster Blast-Radius, Safe Retention Purge & Streamable HTTP MCP](docs/adr/ADR-007-cluster-blast-radius-and-streamable-http-mcp.md)
- [ADR-008: Schema Registry Integration & Progressive Canary Replay](docs/adr/ADR-008-zero-bloat-schema-registry-and-progressive-canary.md)
- [ADR-009: OIDC/JWT, Topic-Scoped RBAC & Deduplicated Alerting](docs/adr/ADR-009-oidc-topic-scoped-rbac-and-deduplicated-alerting.md)

## Security & License

- Security policy & built-in controls: [SECURITY.md](SECURITY.md)
- Contributing: [CONTRIBUTING.md](CONTRIBUTING.md)
- License: [Apache 2.0](LICENSE)
