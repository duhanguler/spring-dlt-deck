package io.github.duhanguler.dltdeck.starter.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.codec.DefaultPayloadCodec;
import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.exception.ForbiddenActionException;
import io.github.duhanguler.dltdeck.core.exception.ValidationDomainException;
import io.github.duhanguler.dltdeck.core.fingerprint.ExceptionFingerprinter;
import io.github.duhanguler.dltdeck.core.masking.PiiRedactor;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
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
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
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
 * Fault-injection IT proving v0.2.0 distributed replay invariants on PostgreSQL 17 + Kafka 4 KRaft:
 * <ul>
 *   <li>B1: Atomic multi-pod {@code max_records} budget enforcement under concurrent execution.</li>
 *   <li>B2: Distributed plan coordinator poller failover when Pod A stalls/dies mid-plan.</li>
 *   <li>B3: Ambiguous send {@link TimeoutException} fails closed to {@code INDETERMINATE} + {@code lastErrorReason} + HoL barrier.</li>
 *   <li>Plan lifecycle: {@code PAUSED} / {@code RESUME} / {@code PAUSED_BLAST_RADIUS} (APPROVER-only) / {@code CANCELLED}, plus single-message &amp; key-chain targeted plans.</li>
 * </ul>
 */
class MultiPodPlanFailoverAndLifecycleIT {

    @Test
    void enforcesAtomicBudgetDistributedFailoverAmbiguousTimeoutIndeterminateAndPlanLifecycle() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String dltTopic = "v020-orders-" + suffix + ".dlt";
        String targetTopic = "v020-orders-" + suffix;
        SharedContainers.createTopics(Map.of(dltTopic, 2, targetTopic, 2));

        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl(SharedContainers.POSTGRES.getJdbcUrl());
        hc.setUsername(SharedContainers.POSTGRES.getUsername());
        hc.setPassword(SharedContainers.POSTGRES.getPassword());
        hc.setMaximumPoolSize(12);

        try (HikariDataSource ds = new HikariDataSource(hc);
                AdminClient admin = AdminClient.create(
                        Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()))) {
            Clock clock = Clock.systemUTC();
            new DltDeckSchemaMigrator(ds, clock).migrate();
            SharedContainers.truncateDltDeckTables(new JdbcTemplate(ds));

            JsonMapper mapper = JsonMapper.builder().build();
            var msgRepo = new JdbcDltMessageRepository(
                    ds, DltDeckDatabaseDialect.POSTGRESQL,
                    new PayloadStorageCodec(1_048_576, 4096, true, null),
                    new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8)), mapper);
            var planRepo = new JdbcReplayPlanRepository(ds);
            var stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.POSTGRESQL);
            var auditRepo = new JdbcAuditLedgerRepository(ds, DltDeckDatabaseDialect.POSTGRESQL, new AuditHashChain());
            var blastCoordinator = new JdbcBlastRadiusCoordinator(ds, clock, 4, 0.25, Duration.ofMinutes(10));
            var validator = new TargetTopicValidator(admin, true);
            var kafkaTemplate = new KafkaTemplate<byte[], byte[]>(new DefaultKafkaProducerFactory<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers(),
                    ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                    ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)));

            DltDeckProperties propsA = baseProps("pod-a");
            DltDeckProperties propsB = baseProps("pod-b");

            var execA = newExecutor(kafkaTemplate, msgRepo, planRepo, stripeStore, auditRepo, validator, blastCoordinator, propsA, clock, mapper);
            var execB = newExecutor(kafkaTemplate, msgRepo, planRepo, stripeStore, auditRepo, validator, blastCoordinator, propsB, clock, mapper);
            var engineA = new DltBatchIngestionEngine(
                    Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, SharedContainers.KAFKA.getBootstrapServers()),
                    admin, propsA, new SafeSpringHeaderExtractor(), new DefaultPayloadCodec(mapper),
                    new ExceptionFingerprinter(), msgRepo, planRepo, stripeStore, blastCoordinator, clock);
            var serviceA = new DltDeckControlPlaneService(
                    msgRepo, planRepo, stripeStore, auditRepo, blastCoordinator, engineA, execA,
                    new TieredDryRunService(
                            msgRepo, new JsonPayloadPatcher(mapper, 1_048_576, 32), new DefaultPayloadCodec(mapper),
                            mapper, null, List.of(), validator, new ReplayHeaderSanitizer(clock), kafkaTemplate),
                    validator, new DefaultPayloadCodec(mapper), new PiiRedactor(),
                    new JsonPayloadPatcher(mapper, 1_048_576, 32), new MakerCheckerPolicy(), propsA, mapper, clock);

            // --- Scenario 1 (B1): 2 pods race on a plan with maxRecords=5 over 12 eligible messages ---
            Instant now = Instant.now(clock);
            List<IngestedDltMessage> batch1 = new ArrayList<>();
            for (int i = 0; i < 12; i++) {
                String k = "budget-key-" + i;
                batch1.add(record(UUID.randomUUID(), dltTopic, 0, i, targetTopic, k, "fp-budget", i, now.plusMillis(i)));
            }
            msgRepo.ingestBatch(batch1);

            ReplayPlan budgetPlan = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "Budget Cap 5", "fp-budget", dltTopic, targetTopic,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 200, 5)));
            planRepo.approve(budgetPlan.id(), "checker", Instant.now(clock));
            planRepo.updateStatus(budgetPlan.id(), ReplayPlanStatus.APPROVED, ReplayPlanStatus.RUNNING, null);
            stripeStore.initializeStripes(budgetPlan.id(), budgetPlan.stripeCount());

            // Pod A and Pod B concurrently execute stripes of the RUNNING plan with strict maxRecords=5 budget
            java.util.concurrent.CountDownLatch startGate = new java.util.concurrent.CountDownLatch(1);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                Future<ReplayPlan> fA = pool.submit(() -> {
                    startGate.await();
                    return execA.executePlan(budgetPlan.id(), "pod-a");
                });
                Future<ReplayPlan> fB = pool.submit(() -> {
                    startGate.await();
                    return execB.executePlan(budgetPlan.id(), "pod-b");
                });
                startGate.countDown();
                fA.get();
                fB.get();
            }
            ReplayPlan finishedBudget = planRepo.findById(budgetPlan.id()).orElseThrow();
            assertThat(finishedBudget.status()).isEqualTo(ReplayPlanStatus.COMPLETED);
            assertThat(finishedBudget.totalClaimed()).isEqualTo(5);
            assertThat(finishedBudget.totalPublished()).isEqualTo(5);

            // --- Scenario 2 (B2): Pod A leaves RUNNING plan with expired stripe -> Pod B poller auto-recovers ---
            UUID f1 = UUID.randomUUID();
            UUID f2 = UUID.randomUUID();
            msgRepo.ingestBatch(List.of(
                    record(f1, dltTopic, 0, 100L, targetTopic, "failover-k1", "fp-failover", 0, now.plusSeconds(1)),
                    record(f2, dltTopic, 0, 101L, targetTopic, "failover-k2", "fp-failover", 1, now.plusSeconds(2))));

            ReplayPlan failoverPlan = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "Failover Plan", "fp-failover", dltTopic, targetTopic,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 200, 10)));
            planRepo.approve(failoverPlan.id(), "checker", Instant.now(clock));
            planRepo.updateStatus(failoverPlan.id(), ReplayPlanStatus.APPROVED, ReplayPlanStatus.RUNNING, null);
            stripeStore.initializeStripes(failoverPlan.id(), failoverPlan.stripeCount());
            // Simulate Pod A acquired stripe 0 and crashed (lease already expired in the past)
            stripeStore.acquireNextStripe(failoverPlan.id(), "dead-pod-a", now.minusSeconds(10), now.minusSeconds(60));

            // Pod B poller discovers the RUNNING plan and completes all remaining stripes!
            execB.pollActivePlansOnce();
            long deadline = System.currentTimeMillis() + 15_000L;
            while (System.currentTimeMillis() < deadline
                    && planRepo.findById(failoverPlan.id()).orElseThrow().status() != ReplayPlanStatus.COMPLETED) {
                Thread.sleep(150L);
            }
            ReplayPlan recoveredPlan = planRepo.findById(failoverPlan.id()).orElseThrow();
            assertThat(recoveredPlan.status()).isEqualTo(ReplayPlanStatus.COMPLETED);
            assertThat(recoveredPlan.totalPublished()).isEqualTo(2);

            // --- Scenario 3 (B3 + B5): Ambiguous TimeoutException -> INDETERMINATE + lastErrorReason + HoL Barrier ---
            UUID t1 = UUID.randomUUID();
            UUID t2 = UUID.randomUUID();
            msgRepo.ingestBatch(List.of(
                    record(t1, dltTopic, 0, 200L, targetTopic, "timeout-key", "fp-timeout", 0, now.plusSeconds(5)),
                    record(t2, dltTopic, 0, 201L, targetTopic, "timeout-key", "fp-timeout", 0, now.plusSeconds(6))));

            execA.setFaultHook(new KeyStripedReplayExecutor.FaultInjectionHook() {
                @Override
                public void beforeKafkaSend(io.github.duhanguler.dltdeck.core.model.DltMessageDetail detail, long fencingToken) {
                    if (detail.summary().id().equals(t1)) {
                        throw new org.springframework.kafka.KafkaException(
                                "timeout", new TimeoutException("Simulated Kafka broker ACK timeout"));
                    }
                }
            });
            try {
                ReplayPlan timeoutPlan = ActorContext.callAs(
                        new ActorContext("maker", ActorRole.OPERATOR, null),
                        () -> serviceA.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                                "Timeout Safety", "fp-timeout", dltTopic, targetTopic,
                                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 10)));
                ReplayPlan doneTimeout = ActorContext.callAs(
                        new ActorContext("checker", ActorRole.APPROVER, null),
                        () -> serviceA.approveReplayPlan(timeoutPlan.id(), timeoutPlan.planSpecHash(), false));
                assertThat(doneTimeout.totalIndeterminate()).isEqualTo(1);
                assertThat(doneTimeout.totalBlockedHol()).isEqualTo(1);

                var t1Detail = msgRepo.findDetailById(t1).orElseThrow();
                var t2Detail = msgRepo.findDetailById(t2).orElseThrow();
                assertThat(t1Detail.summary().status()).isEqualTo(MessageStatus.INDETERMINATE);
                assertThat(t1Detail.summary().lastErrorReason()).contains("KAFKA_SEND_TIMEOUT");
                assertThat(t2Detail.summary().status()).isEqualTo(MessageStatus.BLOCKED_BY_PRIOR_KEY_FAILURE);
            } finally {
                execA.setFaultHook(null);
            }

            // --- Scenario 4: Targeted Single-Message Plan + Pause / Resume / PAUSED_BLAST_RADIUS (APPROVER) / Cancel ---
            UUID singleTarget = UUID.randomUUID();
            UUID bystander = UUID.randomUUID();
            msgRepo.ingestBatch(List.of(
                    record(singleTarget, dltTopic, 0, 300L, targetTopic, "single-k", "fp-life", 0, now.plusSeconds(10)),
                    record(bystander, dltTopic, 0, 301L, targetTopic, "other-k", "fp-life", 1, now.plusSeconds(11))));

            ReplayPlan singlePlan = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "Single Record Replay", null, dltTopic, targetTopic,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 1, singleTarget, null)));
            assertThat(singlePlan.snapshotCount()).isEqualTo(1);
            assertThat(singlePlan.targetMessageId()).isEqualTo(singleTarget);

            // Simulate RUNNING -> PAUSED -> RUNNING lifecycle
            planRepo.approve(singlePlan.id(), "checker", Instant.now(clock));
            planRepo.updateStatus(singlePlan.id(), ReplayPlanStatus.APPROVED, ReplayPlanStatus.RUNNING, null);
            stripeStore.initializeStripes(singlePlan.id(), singlePlan.stripeCount());

            ReplayPlan paused = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.pauseReplayPlan(singlePlan.id(), "Investigating latency"));
            assertThat(paused.status()).isEqualTo(ReplayPlanStatus.PAUSED);

            // Simulate PAUSED_BLAST_RADIUS -> OPERATOR forbidden, APPROVER without justification rejected, APPROVER with justification succeeds!
            planRepo.updateStatus(singlePlan.id(), ReplayPlanStatus.PAUSED, ReplayPlanStatus.PAUSED_BLAST_RADIUS, null);
            assertThatThrownBy(() -> ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.resumeReplayPlan(singlePlan.id(), singlePlan.planSpecHash(), "operator attempt", false)))
                    .isInstanceOf(ForbiddenActionException.class);
            assertThatThrownBy(() -> ActorContext.callAs(
                    new ActorContext("checker", ActorRole.APPROVER, null),
                    () -> serviceA.resumeReplayPlan(singlePlan.id(), singlePlan.planSpecHash(), "   ", false)))
                    .isInstanceOf(ValidationDomainException.class);

            ReplayPlan resumedCompleted = ActorContext.callAs(
                    new ActorContext("checker", ActorRole.APPROVER, null),
                    () -> serviceA.resumeReplayPlan(singlePlan.id(), singlePlan.planSpecHash(), "Downstream fixed", false));
            assertThat(resumedCompleted.status()).isEqualTo(ReplayPlanStatus.COMPLETED);
            assertThat(resumedCompleted.totalPublished()).isEqualTo(1);
            assertThat(msgRepo.findDetailById(singleTarget).orElseThrow().summary().status()).isEqualTo(MessageStatus.PUBLISHED);
            assertThat(msgRepo.findDetailById(bystander).orElseThrow().summary().status()).isEqualTo(MessageStatus.NEW);

            // Cancel draft plan
            ReplayPlan toCancel = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.draftReplayPlan(new DltDeckControlPlaneService.DraftPlanRequest(
                            "To Cancel", "fp-life", dltTopic, targetTopic,
                            ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 5)));
            ReplayPlan cancelled = ActorContext.callAs(
                    new ActorContext("maker", ActorRole.OPERATOR, null),
                    () -> serviceA.cancelReplayPlan(toCancel.id(), "No longer needed"));
            assertThat(cancelled.status()).isEqualTo(ReplayPlanStatus.CANCELLED);

            serviceA.destroy();
            assertThat(auditRepo.verifyIntegrity().valid()).isTrue();
        }
    }

    private static DltDeckProperties baseProps(String podId) {
        DltDeckProperties props = new DltDeckProperties();
        props.setPodId(podId);
        props.getReplay().setStripeCount(4);
        props.getReplay().setMaxConcurrentStripes(2);
        props.getReplay().setStripeLeaseDuration(Duration.ofSeconds(15));
        props.getReplay().setPublishTimeout(Duration.ofSeconds(10));
        return props;
    }

    private static KeyStripedReplayExecutor newExecutor(
            KafkaTemplate<byte[], byte[]> kt,
            JdbcDltMessageRepository msgRepo,
            JdbcReplayPlanRepository planRepo,
            JdbcStripeLeaseStore stripeStore,
            JdbcAuditLedgerRepository auditRepo,
            TargetTopicValidator validator,
            JdbcBlastRadiusCoordinator blastCoordinator,
            DltDeckProperties props,
            Clock clock,
            JsonMapper mapper) {
        return new KeyStripedReplayExecutor(
                kt, msgRepo, planRepo, stripeStore, auditRepo, new LocalRateLimitCoordinator(clock),
                validator, new JsonPayloadPatcher(mapper, 1_048_576, 32), new ReplayHeaderSanitizer(clock),
                new MakerCheckerPolicy(), blastCoordinator, new AuditHashChain(), props, clock);
    }

    private static IngestedDltMessage record(
            UUID id,
            String dltTopic,
            int partition,
            long offset,
            String originalTopic,
            String rawKey,
            String fp,
            int stripeKey,
            Instant ingestedAt) {
        byte[] payload = ("{\"seq\":" + offset + "}").getBytes(StandardCharsets.UTF_8);
        return new IngestedDltMessage(
                id, dltTopic, partition, offset, originalTopic, partition, offset, "cg-orders",
                rawKey.getBytes(StandardCharsets.UTF_8), stripeKey, MessageSearchCriteria.hashKeyForLookup(rawKey),
                payload, PayloadFormat.JSON, null, payload.length,
                fp, "ValidationException", "ValidationException", "bad input", "stack",
                FailureCategory.VALIDATION, "fix", 0, MessageStatus.NEW, null, Map.of(), ingestedAt);
    }
}
