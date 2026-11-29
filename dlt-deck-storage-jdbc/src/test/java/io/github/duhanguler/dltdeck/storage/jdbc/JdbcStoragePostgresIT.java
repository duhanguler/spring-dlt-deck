package io.github.duhanguler.dltdeck.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.PlanStripeLease;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.storage.jdbc.codec.PayloadStorageCodec;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckSchemaMigrator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcAuditLedgerRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcDltMessageRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcReplayPlanRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcStripeLeaseStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
class JdbcStoragePostgresIT {

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @Test
    void runsAdvisoryLockedMigrationsStripeSkipLockedAndMicrosecondExactAuditOnPostgres17() throws Exception {
        Instant now = Instant.parse("2026-11-24T12:34:56.789123456Z");
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(POSTGRES.getJdbcUrl());
        cfg.setUsername(POSTGRES.getUsername());
        cfg.setPassword(POSTGRES.getPassword());
        cfg.setMaximumPoolSize(8);

        try (HikariDataSource ds = new HikariDataSource(cfg)) {
            DltDeckSchemaMigrator migrator = new DltDeckSchemaMigrator(ds, Clock.fixed(now, ZoneOffset.UTC));
            assertThat(migrator.dialect()).isEqualTo(DltDeckDatabaseDialect.POSTGRESQL);

            // Concurrent multi-pod startup migration guarded by pg_advisory_lock
            try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Callable<Void>> tasks = List.of(
                        () -> {
                            migrator.migrate();
                            return null;
                        },
                        () -> {
                            migrator.migrate();
                            return null;
                        },
                        () -> {
                            migrator.migrate();
                            return null;
                        });
                for (var f : exec.invokeAll(tasks)) {
                    f.get();
                }
            }

            JsonMapper mapper = JsonMapper.builder().build();
            PayloadStorageCodec storageCodec = new PayloadStorageCodec(1_048_576, 512, true, null);
            KeysetCursorCodec cursorCodec =
                    new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
            JdbcDltMessageRepository msgRepo =
                    new JdbcDltMessageRepository(ds, DltDeckDatabaseDialect.POSTGRESQL, storageCodec, cursorCodec, mapper);
            JdbcReplayPlanRepository planRepo = new JdbcReplayPlanRepository(ds);
            JdbcStripeLeaseStore stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.POSTGRESQL);
            JdbcAuditLedgerRepository auditRepo =
                    new JdbcAuditLedgerRepository(ds, DltDeckDatabaseDialect.POSTGRESQL, new AuditHashChain());

            UUID m1 = UUID.randomUUID();
            UUID m2 = UUID.randomUUID();
            IngestedDltMessage d1 = new IngestedDltMessage(
                    m1, "payments.dlt", 0, 10L, "payments", 0, 1L, "cg", "key-a".getBytes(StandardCharsets.UTF_8),
                    10, "kfp-a", "{\"seq\":1}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 9,
                    "fp-pg", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                    0, MessageStatus.NEW, null, Map.of("traceparent", "00-1-2-01"), now);
            IngestedDltMessage d2 = new IngestedDltMessage(
                    m2, "payments.dlt", 0, 11L, "payments", 0, 2L, "cg", "key-a".getBytes(StandardCharsets.UTF_8),
                    10, "kfp-a", "{\"seq\":2}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 9,
                    "fp-pg", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                    0, MessageStatus.NEW, null, Map.of(), now.plusSeconds(1));

            assertThat(msgRepo.ingestBatch(List.of(d1, d2))).isEqualTo(2);
            assertThat(msgRepo.ingestBatch(List.of(d1, d2))).isZero(); // ON CONFLICT DO NOTHING

            UUID planId = UUID.randomUUID();
            String specHash = new MakerCheckerPolicy()
                    .computePlanSpecHash("pg-plan", "fp-pg", "payments.dlt", "payments", ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 20, 100, 2);
            planRepo.save(new ReplayPlan(
                    planId, "pg-plan", "fp-pg", "payments.dlt", "payments", ReplayOrderingMode.PRESERVE_KEY_ORDER, null,
                    20, 100, 2, specHash, ReplayPlanStatus.APPROVED, true, "op", "approver", null,
                    0, 0, 0, 0, 0, 0, now, now, null));
            stripeStore.initializeStripes(planId, 2);

            PlanStripeLease s0 = stripeStore.acquireNextStripe(planId, "pod-a", now.plusSeconds(30), now).orElseThrow();
            PlanStripeLease s1 = stripeStore.acquireNextStripe(planId, "pod-b", now.plusSeconds(30), now).orElseThrow();
            assertThat(s0.stripeId()).isNotEqualTo(s1.stripeId());
            assertThat(stripeStore.acquireNextStripe(planId, "pod-c", now.plusSeconds(30), now)).isEmpty();

            // HoL barrier check
            int blocked = msgRepo.blockSubsequentForKey(planId, "payments.dlt", "kfp-a", null, now.plusSeconds(5));
            assertThat(blocked).isEqualTo(2);

            // Microsecond-truncated TIMESTAMPTZ audit chain verification on PostgreSQL 17
            auditRepo.append(UUID.randomUUID(), "op", "OPERATOR", "DRAFT", "PLAN", planId.toString(), null, "{}", now);
            auditRepo.append(
                    UUID.randomUUID(), "approver", "APPROVER", "APPROVE", "PLAN", planId.toString(),
                    new AuditHashChain().computeMerkleRoot(List.of(m1, m2)), "{\"ok\":true}", now.plusMillis(250));
            var verification = auditRepo.verifyIntegrity();
            assertThat(verification.valid()).isTrue();
            assertThat(verification.totalChecked()).isEqualTo(2);

            // V002 PostgreSQL-specific verification: atomic budget, RETURNING lease sweep, pg_try_advisory_lock,
            // 2-pod JDBC Blast-Radius, and JDBC IdempotencyKeyStore
            var fixedClock = Clock.fixed(now, ZoneOffset.UTC);
            var idemStore = new io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcIdempotencyKeyStore(
                    ds, DltDeckDatabaseDialect.POSTGRESQL, fixedClock, java.time.Duration.ofHours(1));
            var brPodA = new io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcBlastRadiusCoordinator(
                    ds, fixedClock, 4, 0.25, java.time.Duration.ofMinutes(10));
            var brPodB = new io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcBlastRadiusCoordinator(
                    ds, fixedClock, 4, 0.25, java.time.Duration.ofMinutes(10));
            var retentionLock = new io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcRetentionLock(
                    ds, DltDeckDatabaseDialect.POSTGRESQL);

            UUID m3 = UUID.randomUUID();
            UUID m4 = UUID.randomUUID();
            var insertedIds = msgRepo.ingestBatchReturningInsertedIds(List.of(
                    new IngestedDltMessage(
                            m3, "payments.dlt", 0, 20L, "payments", 0, 20L, "cg", "key-b".getBytes(StandardCharsets.UTF_8),
                            1, "kfp-b", "{\"seq\":3}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 9,
                            "fp-pg", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                            0, MessageStatus.NEW, null, Map.of(), now),
                    new IngestedDltMessage(
                            m4, "payments.dlt", 0, 21L, "payments", 0, 21L, "cg", "key-c".getBytes(StandardCharsets.UTF_8),
                            2, "kfp-c", "{\"seq\":4}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 9,
                            "fp-pg", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                            0, MessageStatus.PUBLISHED, null, Map.of(), now.minus(java.time.Duration.ofDays(60)))));
            assertThat(insertedIds).containsExactlyInAnyOrder(m3, m4);

            assertThat(planRepo.updateStatus(planId, ReplayPlanStatus.APPROVED, ReplayPlanStatus.RUNNING, null)).isTrue();
            var claimedM3 = msgRepo.claimForReplayWithBudget(m3, planId, "pod-a", now.plusSeconds(5), now);
            assertThat(claimedM3).isPresent();
            // Atomic PostgreSQL UPDATE ... FOR UPDATE SKIP LOCKED RETURNING * lease sweep
            var swept = msgRepo.sweepExpiredLeasesToIndeterminate(now.plusSeconds(30), 10);
            assertThat(swept).extracting(io.github.duhanguler.dltdeck.core.model.DltMessageSummary::id).containsExactly(m3);
            assertThat(swept.getFirst().lastErrorReason()).isEqualTo("LEASE_EXPIRED_BEFORE_TX2");

            assertThat(idemStore.markIfAbsent("pg-idem-1")).isTrue();
            assertThat(idemStore.markIfAbsent("pg-idem-1")).isFalse();

            brPodA.recordPublished(planId);
            brPodA.recordPublished(planId);
            brPodB.recordCorrelatedReDlt(planId);
            assertThat(brPodB.recordCorrelatedReDlt(planId).tripped()).isTrue();

            boolean lockAcquired = retentionLock.tryExecuteLocked(() -> {
                int purged = msgRepo.purgeOlderThan(
                        now.minus(java.time.Duration.ofDays(30)),
                        java.util.Set.of(MessageStatus.PUBLISHED, MessageStatus.DISCARDED, MessageStatus.QUARANTINED),
                        100);
                assertThat(purged).isEqualTo(1);
            });
            assertThat(lockAcquired).isTrue();
            assertThat(msgRepo.findDetailById(m4)).isEmpty();
            assertThat(msgRepo.findDetailById(m3)).isPresent();

            // V003 PostgreSQL 17 verification: topic-pushdown RBAC, bulkUpdateStatus, canary budget & atomic promotion
            UUID c1 = UUID.randomUUID();
            UUID c2 = UUID.randomUUID();
            msgRepo.ingestBatch(List.of(
                    new IngestedDltMessage(
                            c1, "orders.dlt", 0, 1L, "orders", 0, 1L, "cg", "ok1".getBytes(StandardCharsets.UTF_8),
                            0, "kfp-ok1", "{\"n\":1}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 7,
                            "fp-ord", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                            0, MessageStatus.NEW, null, Map.of(), now.plusSeconds(10)),
                    new IngestedDltMessage(
                            c2, "orders.dlt", 0, 2L, "orders", 0, 2L, "cg", "ok2".getBytes(StandardCharsets.UTF_8),
                            1, "kfp-ok2", "{\"n\":2}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 7,
                            "fp-ord", "Ex", "Ex", "err", "stack", FailureCategory.TRANSIENT_DOWNSTREAM, "retry",
                            0, MessageStatus.NEW, null, Map.of(), now.plusSeconds(11))));
            assertThat(msgRepo.listDistinctTopics()).contains("payments.dlt", "orders.dlt");
            assertThat(msgRepo.searchMessages(
                            io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria.basic(null, null, null),
                            java.util.Set.of("orders.dlt"),
                            null,
                            10)
                    .items())
                    .hasSize(2)
                    .allMatch(s -> "orders.dlt".equals(s.dltTopic()));

            UUID canaryPlanId = UUID.randomUUID();
            String canaryHash = new MakerCheckerPolicy()
                    .computePlanSpecHash(
                            "pg-canary", "fp-ord", "orders.dlt", "orders",
                            ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 20, 2, 2, null, null, 1, 15, 0);
            planRepo.save(new ReplayPlan(
                    canaryPlanId, "pg-canary", "fp-ord", "orders.dlt", "orders",
                    ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 20, 2, 2, canaryHash,
                    ReplayPlanStatus.CANARY_RUNNING, true, "op", "approver", null,
                    0, 0, 0, 0, 0, 0, now, now, null, 2, null, null, 1, 15, 0, null, 0, 1, false));
            stripeStore.initializeStripes(canaryPlanId, 2);
            assertThat(msgRepo.claimForReplayWithBudget(c1, canaryPlanId, "pod-a", now.plusSeconds(30), now)).isPresent();
            assertThat(msgRepo.claimForReplayWithBudget(c2, canaryPlanId, "pod-a", now.plusSeconds(30), now)).isEmpty();
            assertThat(planRepo.enterCanarySoaking(canaryPlanId, now.plusSeconds(15), 0)).isTrue();
            assertThat(planRepo.promoteCanaryToRunningAndResetStripes(canaryPlanId, now.plusSeconds(20))).isTrue();
            assertThat(msgRepo.claimForReplayWithBudget(c2, canaryPlanId, "pod-a", now.plusSeconds(40), now.plusSeconds(21)))
                    .isPresent();

            auditRepo.append(UUID.randomUUID(), "op", "OPERATOR", "BULK_DISCARD", "MESSAGE", "batch", null, "{}", now.plusSeconds(22), "orders.dlt");
            assertThat(auditRepo.listRecentForTopics(java.util.Set.of("orders.dlt"), 10)).hasSize(1);
            assertThat(msgRepo.bulkUpdateStatus(
                            List.of(m3), java.util.Set.of(MessageStatus.INDETERMINATE), MessageStatus.DISCARDED, "resolved", now.plusSeconds(25)))
                    .isEqualTo(1);
        }
    }
}
