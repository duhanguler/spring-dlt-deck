package io.github.duhanguler.dltdeck.starter.it;

import static org.assertj.core.api.Assertions.assertThat;

import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.codec.DefaultPayloadCodec;
import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
import io.github.duhanguler.dltdeck.core.model.DryRunOutcome;
import io.github.duhanguler.dltdeck.core.model.DryRunTier;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.SchemaInspectionResult;
import io.github.duhanguler.dltdeck.core.patch.JsonPayloadPatcher;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.ReplayHeaderSanitizer;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
import io.github.duhanguler.dltdeck.schemaregistry.DefaultSchemaRegistryInspector;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryHttpClient;
import io.github.duhanguler.dltdeck.schemaregistry.SchemaRegistryProperties;
import io.github.duhanguler.dltdeck.starter.alert.AsyncDeduplicatingAlertDispatcher;
import io.github.duhanguler.dltdeck.starter.config.DltDeckProperties;
import io.github.duhanguler.dltdeck.starter.kafka.DltBatchIngestionEngine;
import io.github.duhanguler.dltdeck.starter.kafka.KeyStripedReplayExecutor;
import io.github.duhanguler.dltdeck.starter.kafka.SafeSpringHeaderExtractor;
import io.github.duhanguler.dltdeck.starter.kafka.TargetTopicValidator;
import io.github.duhanguler.dltdeck.starter.kafka.TieredDryRunService;
import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import io.github.duhanguler.dltdeck.starter.service.LocalRateLimitCoordinator;
import io.github.duhanguler.dltdeck.storage.jdbc.codec.PayloadStorageCodec;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckSchemaMigrator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcAuditLedgerRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcBlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcDltMessageRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcIdempotencyKeyStore;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcReplayPlanRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcStripeLeaseStore;
import java.io.ByteArrayOutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Live PostgreSQL 17 + Kafka 4.2 KRaft + embedded JDK HttpServer IT proving v0.3.0 Milestones 3 &amp; 4:
 * <ul>
 *   <li>T9: Mandatory PII redaction before leaving JVM across Webhook, Slack, PagerDuty v2, and Teams.</li>
 *   <li>HMAC-SHA256 webhook signature verification, topic/severity channel routing, and cluster-wide
 *       PostgreSQL {@code IdempotencyKeyStore} alert storm deduplication (50 events -> 1 delivery).</li>
 *   <li>Real Apache Avro {@code SchemaCompatibility} breaking drift detection during Tier-1 Dry-Run
 *       ({@code passed=false}) and PII-redacted Avro binary decoding inside {@code inspectMessage}.</li>
 * </ul>
 */
class AlertingAndSchemaRegistryDryRunIT {

    private static final String AVRO_WRITER_V1 = """
            {"type":"record","name":"OrderAvro","namespace":"com.example","fields":[
              {"name":"orderId","type":"string"},
              {"name":"customerEmail","type":"string"}
            ]}
            """;

    private static final String AVRO_READER_V2_BREAKING = """
            {"type":"record","name":"OrderAvro","namespace":"com.example","fields":[
              {"name":"orderId","type":"string"},
              {"name":"customerEmail","type":"string"},
              {"name":"mandatoryRegion","type":"string"}
            ]}
            """;

    @Test
    void provesPiiRedactedClusterDeduplicatedAlertingAndSchemaAwareTier1DryRun() throws Exception {
        List<CapturedRequest> webhookReqs = new CopyOnWriteArrayList<>();
        List<CapturedRequest> slackReqs = new CopyOnWriteArrayList<>();
        List<CapturedRequest> pdReqs = new CopyOnWriteArrayList<>();
        List<CapturedRequest> teamsReqs = new CopyOnWriteArrayList<>();

        JsonMapper mapper = JsonMapper.builder().build();
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        try {
            server.createContext("/webhook", ex -> captureAndReply(ex, webhookReqs));
            server.createContext("/slack", ex -> captureAndReply(ex, slackReqs));
            server.createContext("/pagerduty", ex -> captureAndReply(ex, pdReqs));
            server.createContext("/teams", ex -> captureAndReply(ex, teamsReqs));
            server.createContext("/schemas/ids/101", ex -> {
                String json = mapper.writeValueAsString(Map.of("schema", AVRO_WRITER_V1, "schemaType", "AVRO"));
                sendJson(ex, 200, json);
            });
            server.createContext("/subjects/orders-avro-value/versions/latest", ex -> {
                String json = mapper.writeValueAsString(Map.of(
                        "subject", "orders-avro-value",
                        "id", 102,
                        "version", 2,
                        "schemaType", "AVRO",
                        "schema", AVRO_READER_V2_BREAKING));
                sendJson(ex, 200, json);
            });
            server.start();

            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();

            HikariConfig hc = new HikariConfig();
            hc.setJdbcUrl(SharedContainers.POSTGRES.getJdbcUrl());
            hc.setUsername(SharedContainers.POSTGRES.getUsername());
            hc.setPassword(SharedContainers.POSTGRES.getPassword());
            hc.setMaximumPoolSize(8);

            try (HikariDataSource ds = new HikariDataSource(hc);
                    AdminClient admin = AdminClient.create(Map.of(
                            CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()))) {
                Clock clock = Clock.systemUTC();
                new DltDeckSchemaMigrator(ds, clock).migrate();
                SharedContainers.truncateDltDeckTables(new JdbcTemplate(ds));

                DltDeckProperties props = new DltDeckProperties();
                props.setPodId("pod-alert-it");
                props.getAlerts().setEnabled(true);
                props.getAlerts().setDedupCooldown(Duration.ofMinutes(5));
                props.getAlerts().setExternalBaseUrl("https://ops.example.internal");

                DltDeckProperties.AlertChannel webhookCh = new DltDeckProperties.AlertChannel();
                webhookCh.setName("orders-webhook");
                webhookCh.setType(DltDeckProperties.AlertChannelType.WEBHOOK);
                webhookCh.setUrl(baseUrl + "/webhook");
                webhookCh.setSecret("webhook-hmac-secret-2026");
                webhookCh.setMinSeverity(DltAlertEvent.AlertSeverity.WARN);
                webhookCh.setTopicPatterns(List.of("^orders\\.dlt$"));

                DltDeckProperties.AlertChannel slackCh = new DltDeckProperties.AlertChannel();
                slackCh.setName("ops-slack");
                slackCh.setType(DltDeckProperties.AlertChannelType.SLACK);
                slackCh.setUrl(baseUrl + "/slack");
                slackCh.setMinSeverity(DltAlertEvent.AlertSeverity.INFO);

                DltDeckProperties.AlertChannel pdCh = new DltDeckProperties.AlertChannel();
                pdCh.setName("oncall-pd");
                pdCh.setType(DltDeckProperties.AlertChannelType.PAGERDUTY);
                pdCh.setUrl(baseUrl + "/pagerduty");
                pdCh.setRoutingKey("pd-rk-999");
                pdCh.setMinSeverity(DltAlertEvent.AlertSeverity.CRITICAL);

                DltDeckProperties.AlertChannel teamsCh = new DltDeckProperties.AlertChannel();
                teamsCh.setName("ops-teams");
                teamsCh.setType(DltDeckProperties.AlertChannelType.TEAMS);
                teamsCh.setUrl(baseUrl + "/teams");
                teamsCh.setMinSeverity(DltAlertEvent.AlertSeverity.WARN);

                props.getAlerts().setChannels(List.of(webhookCh, slackCh, pdCh, teamsCh));

                var idempotencyStore = new JdbcIdempotencyKeyStore(
                        ds, DltDeckDatabaseDialect.POSTGRESQL, clock, Duration.ofHours(1));
                var piiRedactor = new PiiRedactor();
                var dispatcher = new AsyncDeduplicatingAlertDispatcher(
                        props, piiRedactor, mapper, idempotencyStore, clock);
                dispatcher.start();

                try {
                    // =========================================================================
                    // Part A: 50-event storm -> 1 webhook (cluster dedup), HMAC verified, PII redacted
                    // =========================================================================
                    Instant now = Instant.now(clock);
                    for (int i = 0; i < 50; i++) {
                        dispatcher.notify(new DltAlertEvent(
                                UUID.randomUUID(),
                                DltAlertEvent.AlertType.CLUSTER_SPIKE,
                                DltAlertEvent.AlertSeverity.WARN,
                                "spike:orders.dlt:fp-1",
                                "Spike for alice.secret@example.com",
                                "Customer TCKN 10000000146 failed validation",
                                "orders.dlt",
                                null,
                                Map.of("token", "super-secret-value", "customer", "alice.secret@example.com"),
                                now));
                    }

                    // Wait for async virtual thread to drain
                    long deadline = System.currentTimeMillis() + 5000;
                    while (System.currentTimeMillis() < deadline
                            && (webhookReqs.isEmpty() || slackReqs.isEmpty() || teamsReqs.isEmpty()
                                    || dispatcher.deduplicatedTotal() < 100)) {
                        Thread.sleep(50);
                    }

                    assertThat(webhookReqs).hasSize(1);
                    assertThat(slackReqs).hasSize(1);
                    assertThat(teamsReqs).hasSize(1);
                    assertThat(pdReqs).isEmpty(); // WARN < CRITICAL

                    CapturedRequest wh = webhookReqs.getFirst();
                    String expectedSig = "sha256="
                            + AsyncDeduplicatingAlertDispatcher.hmacSha256Hex(
                                    "webhook-hmac-secret-2026", wh.body().getBytes(StandardCharsets.UTF_8));
                    assertThat(wh.headers().get("x-dlt-deck-signature")).isEqualTo(expectedSig);
                    assertThat(wh.headers().get("x-dlt-deck-event")).isEqualTo("CLUSTER_SPIKE");

                    // T9: Zero raw PII or secrets leaked in any outbound channel payload
                    for (String body : List.of(wh.body(), slackReqs.getFirst().body(), teamsReqs.getFirst().body())) {
                        assertThat(body).doesNotContain("10000000146");
                        assertThat(body).doesNotContain("alice.secret@example.com");
                        assertThat(body).doesNotContain("super-secret-value");
                        assertThat(body).contains("[REDACTED_TCKN]");
                        assertThat(body).contains("a***@example.com");
                    }

                    // CRITICAL event on payments.dlt triggers PagerDuty v2 and does NOT match orders-webhook topicPattern
                    dispatcher.notify(new DltAlertEvent(
                            UUID.randomUUID(),
                            DltAlertEvent.AlertType.PLAN_CANARY_FAILED,
                            DltAlertEvent.AlertSeverity.CRITICAL,
                            "canary-fail:payments",
                            "Canary failed on payments.dlt",
                            "Re-DLT detected",
                            "payments.dlt",
                            UUID.randomUUID(),
                            Map.of(),
                            now));
                    long pdDeadline = System.currentTimeMillis() + 5000;
                    while (System.currentTimeMillis() < pdDeadline && pdReqs.isEmpty()) {
                        Thread.sleep(50);
                    }
                    assertThat(pdReqs).hasSize(1);
                    assertThat(pdReqs.getFirst().body())
                            .contains("\"routing_key\":\"pd-rk-999\"")
                            .contains("\"event_action\":\"trigger\"")
                            .contains("\"severity\":\"critical\"");
                    assertThat(webhookReqs).hasSize(1); // Still 1 because payments.dlt != ^orders\.dlt$

                    // =========================================================================
                    // Part B: Schema Registry Avro Breaking Drift Tier-1 Dry-Run & PII-Redacted Inspect
                    // =========================================================================
                    SchemaRegistryProperties srProps = new SchemaRegistryProperties();
                    srProps.setEnabled(true);
                    srProps.setUrls(List.of(baseUrl));
                    var srClient = new SchemaRegistryHttpClient(srProps, mapper, clock);
                    var schemaInspector = new DefaultSchemaRegistryInspector(srClient, srProps, mapper);

                    AuditHashChain auditHashChain = new AuditHashChain();
                    var msgRepo = new JdbcDltMessageRepository(
                            ds,
                            DltDeckDatabaseDialect.POSTGRESQL,
                            new PayloadStorageCodec(1_048_576, 4096, true, null),
                            new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8)),
                            mapper);
                    var planRepo = new JdbcReplayPlanRepository(ds);
                    var stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.POSTGRESQL);
                    var auditRepo = new JdbcAuditLedgerRepository(ds, DltDeckDatabaseDialect.POSTGRESQL, auditHashChain);
                    var blastCoordinator = new JdbcBlastRadiusCoordinator(ds, clock, 10, 0.25, Duration.ofMinutes(10));
                    var validator = new TargetTopicValidator(admin, false);
                    var kafkaTemplate = new KafkaTemplate<byte[], byte[]>(new DefaultKafkaProducerFactory<>(Map.of(
                            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers(),
                            ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                            ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class)));

                    var dryRunService = new TieredDryRunService(
                            msgRepo,
                            new JsonPayloadPatcher(mapper, 1_048_576, 32),
                            new DefaultPayloadCodec(mapper),
                            mapper,
                            null,
                            List.of(),
                            validator,
                            new ReplayHeaderSanitizer(clock),
                            kafkaTemplate,
                            schemaInspector);
                    var engine = new DltBatchIngestionEngine(
                            Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()),
                            admin, props, new SafeSpringHeaderExtractor(), new DefaultPayloadCodec(mapper),
                            new ExceptionFingerprinter(), msgRepo, planRepo, stripeStore, blastCoordinator, clock);
                    var executor = new KeyStripedReplayExecutor(
                            kafkaTemplate, msgRepo, planRepo, stripeStore, auditRepo,
                            new LocalRateLimitCoordinator(clock), validator,
                            new JsonPayloadPatcher(mapper, 1_048_576, 32), new ReplayHeaderSanitizer(clock),
                            new MakerCheckerPolicy(), blastCoordinator, auditHashChain, props, clock);

                    var service = new DltDeckControlPlaneService(
                            msgRepo, planRepo, stripeStore, auditRepo, blastCoordinator, engine, executor,
                            dryRunService, validator, new DefaultPayloadCodec(mapper), piiRedactor,
                            new JsonPayloadPatcher(mapper, 1_048_576, 32), new MakerCheckerPolicy(),
                            props, mapper, clock, TopicAccessPolicy.ALLOW_ALL, schemaInspector,
                            dispatcher, auditHashChain);

                    byte[] avroWire = encodeConfluentAvro(101, "ORD-AVRO-9", "vip.buyer@example.com");
                    UUID avroMsgId = UUID.randomUUID();
                    msgRepo.ingestBatch(List.of(new IngestedDltMessage(
                            avroMsgId, "orders-avro.dlt", 0, 1L, "orders-avro", 0, 1L, "cg-avro",
                            "k-avro".getBytes(StandardCharsets.UTF_8), 1, "kfp-avro",
                            avroWire, PayloadFormat.CONFLUENT_SCHEMA_REGISTRY, 101, avroWire.length,
                            "fp-avro", "org.apache.avro.AvroTypeException", "org.apache.avro.AvroTypeException",
                            "Missing mandatoryRegion", "stack", FailureCategory.SCHEMA_MISMATCH,
                            "Upgrade producer schema", 0, MessageStatus.NEW, null, Map.of(), now)));

                    // Inspect message: decoded JSON is PII-redacted, breaking drift detected, patchable=false
                    var inspected = service.inspectMessage(avroMsgId, false);
                    assertThat(inspected.patchable()).isFalse();
                    SchemaInspectionResult sr = java.util.Objects.requireNonNull(inspected.schemaInspection());
                    assertThat(sr.schemaType()).isEqualTo(SchemaInspectionResult.SchemaType.AVRO);
                    assertThat(sr.breakingDrift()).isTrue();
                    assertThat(sr.driftDiagnostics())
                            .anyMatch(d -> d.contains("READER_FIELD_MISSING_DEFAULT_VALUE"));
                    assertThat(sr.decodedJson())
                            .contains("ORD-AVRO-9")
                            .contains("v***@example.com")
                            .doesNotContain("vip.buyer@example.com");

                    // Tier-1 Dry-Run fails honestly on breaking Avro drift
                    DryRunOutcome dryRun = service.dryRun(avroMsgId, DryRunTier.TIER_1_VALIDATE, "orders-avro", null);
                    assertThat(dryRun.passed()).isFalse();
                    assertThat(dryRun.diagnostics()).anyMatch(d -> d.contains("READER_FIELD_MISSING_DEFAULT_VALUE"));

                    // APPROVER sendTestAlert bypasses dedup and delivers directly to all 4 channels
                    var testAlert = ActorContext.callAs(
                            new ActorContext("app-sre", ActorRole.APPROVER, "c-test"),
                            service::sendTestAlert);
                    assertThat(testAlert.alertingConfigured()).isTrue();
                    assertThat(testAlert.deliveries()).hasSize(4).allMatch(AsyncDeduplicatingAlertDispatcher.DeliveryResult::delivered);
                } finally {
                    dispatcher.stop();
                }
            }
        } finally {
            server.stop(0);
        }
    }

    private static byte[] encodeConfluentAvro(int schemaId, String orderId, String email) throws Exception {
        Schema schema = new Schema.Parser().parse(AVRO_WRITER_V1);
        GenericRecord rec = new GenericData.Record(schema);
        rec.put("orderId", orderId);
        rec.put("customerEmail", email);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(0);
        out.write(ByteBuffer.allocate(4).putInt(schemaId).array());
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(rec, enc);
        enc.flush();
        return out.toByteArray();
    }

    private static void captureAndReply(com.sun.net.httpserver.HttpExchange ex, List<CapturedRequest> target)
            throws java.io.IOException {
        byte[] raw = ex.getRequestBody().readAllBytes();
        Map<String, String> flatHeaders = new java.util.LinkedHashMap<>();
        ex.getRequestHeaders().forEach((k, v) -> {
            if (!v.isEmpty()) {
                flatHeaders.put(k.toLowerCase(java.util.Locale.ROOT), v.getFirst());
            }
        });
        target.add(new CapturedRequest(new String(raw, StandardCharsets.UTF_8), flatHeaders));
        byte[] ok = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(200, ok.length);
        ex.getResponseBody().write(ok);
        ex.close();
    }

    private static void sendJson(com.sun.net.httpserver.HttpExchange ex, int status, String json)
            throws java.io.IOException {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().add("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    private record CapturedRequest(String body, Map<String, String> headers) {}
}
