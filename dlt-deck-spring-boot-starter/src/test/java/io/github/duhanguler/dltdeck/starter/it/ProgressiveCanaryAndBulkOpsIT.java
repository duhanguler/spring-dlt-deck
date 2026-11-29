package io.github.duhanguler.dltdeck.starter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.codec.DefaultPayloadCodec;
import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.exception.ForbiddenActionException;
import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.model.AuditEntry;
import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.patch.JsonPayloadPatcher;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.ReplayHeaderSanitizer;
import io.github.duhanguler.dltdeck.core.spi.DltDeckAlertNotifier;
import io.github.duhanguler.dltdeck.core.spi.SchemaRegistryInspector;
import io.github.duhanguler.dltdeck.core.spi.TopicAccessPolicy;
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
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcReplayPlanRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcStripeLeaseStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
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
 * Live PostgreSQL 17 + Kafka 4.2 KRaft IT proving v0.3.0 Milestone 1 invariants:
 * <ul>
 *   <li>T4: Progressive Canary -> soak -> atomic single-TX promote + reset of ALL stripes -> 0 skipped records.</li>
 *   <li>T5: Zero-tolerance canary gate trips immediately on single re-DLT during soak (bypassing minSampleSize)
 *       and APPROVER resume safely re-runs canary without mutating frozen {@code planSpecHash}.</li>
 *   <li>Merkle-audited {@code bulkDiscardMessages} (OPERATOR) and {@code bulkResolveIndeterminate} (APPROVER only).</li>
 * </ul>
 */
class ProgressiveCanaryAndBulkOpsIT {

    @Test
    void provesCanarySoakAtomicPromoteZeroToleranceFailureGateAndMerkleBulkOps() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String dltTopicOk = "canary-ok-" + suffix + ".dlt";
        String targetTopicOk = "canary-ok-" + suffix;
        String dltTopicFail = "canary-fail-" + suffix + ".dlt";
        String targetTopicFail = "canary-fail-" + suffix;
        SharedContainers.createTopics(
                Map.of(dltTopicOk, 2, targetTopicOk, 2, dltTopicFail, 2, targetTopicFail, 2));

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(SharedContainers.POSTGRES.getJdbcUrl());
        hc.setUsername(SharedContainers.POSTGRES.getUsername());
        hc.setPassword(SharedContainers.POSTGRES.getPassword());
        hc.setMaximumPoolSize(10);

        try (HikariDataSource ds = new HikariDataSource(hc);
                AdminClient admin = AdminClient.create(
                        Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()))) {
            Clock clock = Clock.systemUTC();
            new DltDeckSchemaMigrator(ds, clock).migrate();
            SharedContainers.truncateDltDeckTables(new JdbcTemplate(ds));

            JsonMapper mapper = JsonMapper.builder().build();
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
            var blastCoordinator = new JdbcBlastRadiusCoordinator(ds, clock, 20, 0.25, Duration.ofMinutes(10));
            var validator = new TargetTopicValidator(admin, true);
            var kafkaTemplate = new KafkaTemplate<byte[], byte[]>(new DefaultKafkaProducerFactory<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers(),
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)));

            DltDeckProperties props = new DltDeckProperties();
            props.setPodId("pod-canary-it");
            props.getReplay().setStripeCount(4);
            props.getReplay().setMaxConcurrentStripes(2);
            props.getReplay().setRequireFourEyesApproval(true);
            props.getReplay().setDefaultRateLimitPerSec(500);

            List<DltAlertEvent> capturedAlerts = new CopyOnWriteArrayList<>();
            DltDeckAlertNotifier alertRecorder = capturedAlerts::add;

            var executor = new KeyStripedReplayExecutor(
                    kafkaTemplate,
                    msgRepo,
                    planRepo,
                    stripeStore,
                    auditRepo,
                    new LocalRateLimitCoordinator(clock),
                    validator,
                    new JsonPayloadPatcher(mapper, 1_048_576, 32),
                    new ReplayHeaderSanitizer(clock),
                    new MakerCheckerPolicy(),
                    blastCoordinator,
                    auditHashChain,
                    props,
                    clock);
            executor.setAlertNotifier(alertRecorder);

            var engine = new DltBatchIngestionEngine(
                    Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()),
                    admin,
                    props,
                    new SafeSpringHeaderExtractor(),
                    new DefaultPayloadCodec(mapper),
                    new ExceptionFingerprinter(),
                    msgRepo,
                    planRepo,
                    stripeStore,
                    blastCoordinator,
                    clock);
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
                    SchemaRegistryInspector.NO_OP);
            var service = new DltDeckControlPlaneService(
                    msgRepo,
                    planRepo,
                    stripeStore,
                    auditRepo,
                    blastCoordinator,
                    engine,
                    executor,
                    dryRunService,
                    validator,
                    new DefaultPayloadCodec(mapper),
                    new PiiRedactor(),
                    new JsonPayloadPatcher(mapper, 1_048_576, 32),
                    new MakerCheckerPolicy(),
                    props,
                    mapper,
                    clock,
                    TopicAccessPolicy.ALLOW_ALL,
                    SchemaRegistryInspector.NO_OP,
                    alertRecorder,
                    auditHashChain);

            ActorContext operator = new ActorContext("op-alice", ActorRole.OPERATOR, "c-1");
            ActorContext approver = new ActorContext("app-bob", ActorRole.APPROVER, "c-2");

            // =========================================================================
            // 1. T4: Canary (3 of 12) -> CANARY_SOAKING -> atomic promote + stripe reset -> all 12 PUBLISHED
            // =========================================================================
            seedMessages(msgRepo, dltTopicOk, targetTopicOk, 12, MessageStatus.NEW);

            ReplayPlan okDraft = ActorContext.callAs(
                    operator,
                    () -> service.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "Canary Happy Path",
                            null,
                            dltTopicOk,
                            targetTopicOk,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER,
                            null,
                            500,
                            12,
                            null,
                            null,
                            null,
                            3,
                            2,
                            0)));
            assertThat(okDraft.status()).isEqualTo(ReplayPlanStatus.PENDING_APPROVAL);
            assertThat(okDraft.canaryCount()).isEqualTo(3);

            ReplayPlan afterCanaryWave = ActorContext.callAs(
                    approver, () -> service.approveReplayPlan(okDraft.id(), okDraft.planSpecHash(), false));
            assertThat(afterCanaryWave.status()).isEqualTo(ReplayPlanStatus.CANARY_SOAKING);
            assertThat(afterCanaryWave.totalClaimed()).isEqualTo(3);
            assertThat(afterCanaryWave.totalPublished()).isEqualTo(3);
            assertThat(afterCanaryWave.canaryPassed()).isFalse();

            // Wait past 2s soak deadline, evaluate promotion + run remaining full batch
            Thread.sleep(2200L);
            ReplayPlan promoted = executor.evaluateCanarySoakingPlan(okDraft.id(), Instant.now(clock));
            assertThat(promoted.status()).isEqualTo(ReplayPlanStatus.RUNNING);
            assertThat(promoted.canaryPassed()).isTrue();

            ReplayPlan completed = executor.executePlan(okDraft.id(), props.getPodId());
            assertThat(completed.status()).isEqualTo(ReplayPlanStatus.COMPLETED);
            assertThat(completed.totalClaimed()).isEqualTo(12);
            assertThat(completed.totalPublished()).isEqualTo(12);
            assertThat(capturedAlerts).anyMatch(e -> e.type() == DltAlertEvent.AlertType.PLAN_CANARY_PROMOTED);

            // =========================================================================
            // 2. T5: Zero-Tolerance Canary Failure Gate during soak & Re-Canary Resume
            // =========================================================================
            seedMessages(msgRepo, dltTopicFail, targetTopicFail, 8, MessageStatus.NEW);
            ReplayPlan failDraft = ActorContext.callAs(
                    operator,
                    () -> service.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "Canary Failure Gate",
                            null,
                            dltTopicFail,
                            targetTopicFail,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER,
                            null,
                            500,
                            8,
                            null,
                            null,
                            null,
                            2,
                            10,
                            0)));
            ReplayPlan soakingFail = ActorContext.callAs(
                    approver, () -> service.approveReplayPlan(failDraft.id(), failDraft.planSpecHash(), false));
            assertThat(soakingFail.status()).isEqualTo(ReplayPlanStatus.CANARY_SOAKING);
            assertThat(soakingFail.totalPublished()).isEqualTo(2);

            // Single re-DLT arrives during soak (< BlastRadius minSampleSize=20, yet trips zero-tolerance canary!)
            planRepo.incrementCounters(failDraft.id(), 0, 0, 0, 0, 0, 1);
            ReplayPlan tripped = executor.evaluateCanarySoakingPlan(failDraft.id(), Instant.now(clock));
            assertThat(tripped.status()).isEqualTo(ReplayPlanStatus.PAUSED_BLAST_RADIUS);
            assertThat(capturedAlerts).anyMatch(e -> e.type() == DltAlertEvent.AlertType.PLAN_CANARY_FAILED
                    && e.severity() == DltAlertEvent.AlertSeverity.CRITICAL);

            // APPROVER resumes WITHOUT skipCanary -> safely re-runs canary wave (2 more records -> total 4) without mutating planSpecHash!
            ReplayPlan rerunCanary = ActorContext.callAs(
                    approver,
                    () -> service.resumeReplayPlan(
                            failDraft.id(),
                            failDraft.planSpecHash(),
                            "Fixed downstream dependency; re-running canary",
                            false,
                            false));
            assertThat(rerunCanary.status()).isEqualTo(ReplayPlanStatus.CANARY_SOAKING);
            assertThat(rerunCanary.totalClaimed()).isEqualTo(4);
            assertThat(rerunCanary.totalPublished()).isEqualTo(4);
            assertThat(rerunCanary.canaryBaselineReDlt()).isEqualTo(1);
            assertThat(rerunCanary.planSpecHash()).isEqualTo(failDraft.planSpecHash());

            // =========================================================================
            // 3. Merkle-Audited Bulk Discard (OPERATOR) & Bulk Resolve (APPROVER only)
            // =========================================================================
            List<UUID> discardIds = seedMessages(msgRepo, dltTopicFail, targetTopicFail, 4, MessageStatus.NEW);
            List<UUID> indetIds = seedMessages(msgRepo, dltTopicFail, targetTopicFail, 3, MessageStatus.INDETERMINATE);

            DltDeckControlPlaneService.BulkActionResult discardRes = ActorContext.callAs(
                    operator,
                    () -> service.bulkDiscardMessages(new DltDeckControlPlaneService.BulkDiscardRequest(
                            discardIds, null, null, null, "Duplicate test records")));
            assertThat(discardRes.updatedCount()).isEqualTo(4);
            assertThat(discardRes.merkleRoot()).isNotBlank().hasSize(64);

            // OPERATOR cannot bulk-resolve INDETERMINATE
            assertThatThrownBy(() -> ActorContext.callAs(
                            operator,
                            () -> service.bulkResolveIndeterminate(new DltDeckControlPlaneService.BulkResolveRequest(
                                    indetIds, null, null, null, MessageStatus.NEW, "Operator attempt"))))
                    .isInstanceOf(ForbiddenActionException.class);

            // APPROVER bulk-resolves INDETERMINATE -> NEW with Merkle audit root
            DltDeckControlPlaneService.BulkActionResult resolveRes = ActorContext.callAs(
                    approver,
                    () -> service.bulkResolveIndeterminate(new DltDeckControlPlaneService.BulkResolveRequest(
                            indetIds, null, null, null, MessageStatus.NEW, "Verified not published on broker")));
            assertThat(resolveRes.updatedCount()).isEqualTo(3);
            assertThat(resolveRes.merkleRoot()).isNotBlank().hasSize(64);

            List<AuditEntry> audits = auditRepo.findAllOrdered();
            assertThat(audits).anyMatch(a -> "BULK_DISCARD".equals(a.action())
                    && java.util.Objects.equals(discardRes.merkleRoot(), a.merkleRoot()));
            assertThat(audits).anyMatch(a -> "BULK_RESOLVE_INDETERMINATE".equals(a.action())
                    && java.util.Objects.equals(resolveRes.merkleRoot(), a.merkleRoot()));
            assertThat(auditRepo.verifyIntegrity().valid()).isTrue();
        }
    }

    private static List<UUID> seedMessages(
            JdbcDltMessageRepository msgRepo,
            String dltTopic,
            String origTopic,
            int count,
            MessageStatus status) {
        List<IngestedDltMessage> batch = new ArrayList<>(count);
        List<UUID> ids = new ArrayList<>(count);
        long baseOffset = Math.abs(UUID.randomUUID().getMostSignificantBits() % 1_000_000L);
        Instant now = Instant.now();
        for (int i = 0; i < count; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            byte[] payload = ("{\"seq\":" + i + ",\"topic\":\"" + origTopic + "\"}").getBytes(StandardCharsets.UTF_8);
            byte[] key = ("k-" + i).getBytes(StandardCharsets.UTF_8);
            batch.add(new IngestedDltMessage(
                    id,
                    dltTopic,
                    i % 2,
                    baseOffset + i,
                    origTopic,
                    i % 2,
                    baseOffset + i,
                    "cg-canary",
                    key,
                    i,
                    "kfp-" + i,
                    payload,
                    PayloadFormat.JSON,
                    null,
                    payload.length,
                    "fp-" + dltTopic,
                    "java.lang.RuntimeException",
                    "java.lang.RuntimeException",
                    "Transient downstream timeout",
                    "stack",
                    FailureCategory.TRANSIENT_DOWNSTREAM,
                    "Retry after fix",
                    0,
                    status,
                    null,
                    Map.of(),
                    now.plusMillis(i)));
        }
        msgRepo.ingestBatch(batch);
        return ids;
    }
}
