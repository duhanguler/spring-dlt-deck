package io.github.duhanguler.dltdeck.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageAggregateStats;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.storage.jdbc.codec.PayloadStorageCodec;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckDatabaseDialect;
import io.github.duhanguler.dltdeck.storage.jdbc.migration.DltDeckSchemaMigrator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcBlastRadiusCoordinator;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcDltMessageRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcIdempotencyKeyStore;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcReplayPlanRepository;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcRetentionLock;
import io.github.duhanguler.dltdeck.storage.jdbc.repository.JdbcStripeLeaseStore;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class JdbcV020StorageH2Test {

    private HikariDataSource ds;
    private JdbcDltMessageRepository messageRepo;
    private JdbcReplayPlanRepository planRepo;
    private JdbcStripeLeaseStore stripeStore;
    private JdbcIdempotencyKeyStore idempotencyKeyStore;
    private JdbcBlastRadiusCoordinator blastRadiusPodA;
    private JdbcBlastRadiusCoordinator blastRadiusPodB;
    private JdbcRetentionLock retentionLock;
    private Instant now;

    @BeforeEach
    void setUp() {
        now = Instant.parse("2026-11-29T12:00:00Z");
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl("jdbc:h2:mem:dltdeck_v020_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        cfg.setUsername("sa");
        cfg.setPassword("");
        cfg.setMaximumPoolSize(8);
        ds = new HikariDataSource(cfg);

        DltDeckSchemaMigrator migrator = new DltDeckSchemaMigrator(ds, Clock.fixed(now, ZoneOffset.UTC));
        migrator.migrate();
        migrator.migrate(); // Idempotent V001 + V002 verification

        JsonMapper mapper = JsonMapper.builder().build();
        PayloadStorageCodec storageCodec = new PayloadStorageCodec(1_048_576, 256, true, null);
        KeysetCursorCodec cursorCodec =
                new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8));
        Clock fixedClock = Clock.fixed(now, ZoneOffset.UTC);
        messageRepo = new JdbcDltMessageRepository(ds, DltDeckDatabaseDialect.H2, storageCodec, cursorCodec, mapper);
        planRepo = new JdbcReplayPlanRepository(ds);
        stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.H2);
        idempotencyKeyStore = new JdbcIdempotencyKeyStore(ds, DltDeckDatabaseDialect.H2, fixedClock, Duration.ofHours(1));
        blastRadiusPodA = new JdbcBlastRadiusCoordinator(ds, fixedClock, 4, 0.25, Duration.ofMinutes(10));
        blastRadiusPodB = new JdbcBlastRadiusCoordinator(ds, fixedClock, 4, 0.25, Duration.ofMinutes(10));
        retentionLock = new JdbcRetentionLock(ds, DltDeckDatabaseDialect.H2);
    }

    @AfterEach
    void tearDown() {
        if (ds != null) {
            ds.close();
        }
    }

    @Test
    void aggregateStatsCountsBeyond200WithoutCapAndTracksOldestUnprocessed() {
        List<IngestedDltMessage> batch = new ArrayList<>();
        Instant oldestNew = now.minusSeconds(600);
        for (int i = 0; i < 215; i++) {
            batch.add(msg(
                    UUID.randomUUID(), "orders.dlt", 0, i, "k-" + i,
                    FailureCategory.VALIDATION, "cg-orders",
                    MessageStatus.INDETERMINATE, now.minusSeconds(300 - i)));
        }
        batch.add(msg(UUID.randomUUID(), "orders.dlt", 0, 500, "k-old", FailureCategory.VALIDATION, "cg-orders", MessageStatus.NEW, oldestNew));
        batch.add(msg(UUID.randomUUID(), "orders.dlt", 0, 501, "k-q", FailureCategory.REPLAY_LOOP, "cg-orders", MessageStatus.QUARANTINED, now));
        batch.add(msg(UUID.randomUUID(), "orders.dlt", 0, 502, "k-hol", FailureCategory.VALIDATION, "cg-orders", MessageStatus.BLOCKED_BY_PRIOR_KEY_FAILURE, now));

        Set<UUID> inserted = messageRepo.ingestBatchReturningInsertedIds(batch);
        assertThat(inserted).hasSize(218);
        // Re-ingesting exact same offsets returns EMPTY set (prevents double-counted re-DLTs!)
        assertThat(messageRepo.ingestBatchReturningInsertedIds(batch)).isEmpty();

        MessageAggregateStats stats = messageRepo.aggregateStats();
        assertThat(stats.totalMessages()).isEqualTo(218);
        assertThat(stats.indeterminateCount()).isEqualTo(215);
        assertThat(stats.actionableMessages()).isEqualTo(1);
        assertThat(stats.quarantinedCount()).isEqualTo(1);
        assertThat(stats.blockedHolCount()).isEqualTo(1);
        assertThat(stats.oldestUnprocessedIngestedAt()).isEqualTo(oldestNew);
        assertThat(stats.oldestUnprocessedAgeSeconds(now)).isEqualTo(600.0);
    }

    @Test
    void atomicBudgetReservationEnforcesMaxRecordsUnderConcurrentClaims() throws Exception {
        List<UUID> ids = new ArrayList<>();
        List<IngestedDltMessage> batch = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            UUID id = UUID.randomUUID();
            ids.add(id);
            batch.add(msg(id, "payments.dlt", 0, i, "key-" + i, FailureCategory.TRANSIENT_DOWNSTREAM, "cg-pay", MessageStatus.NEW, now.plusSeconds(i)));
        }
        messageRepo.ingestBatch(batch);

        UUID planId = UUID.randomUUID();
        String hash = new MakerCheckerPolicy().computePlanSpecHash(
                "Budgeted", null, "payments.dlt", "payments", ReplayOrderingMode.UNORDERED_FAST, null, 100, 3, 3);
        planRepo.save(new ReplayPlan(
                planId, "Budgeted", null, "payments.dlt", "payments", ReplayOrderingMode.UNORDERED_FAST, null,
                100, 3, 3, hash, ReplayPlanStatus.RUNNING, true, "op", "approver", null,
                0, 0, 0, 0, 0, 0, now, now, null, 4, null, null));

        AtomicInteger claimedCount = new AtomicInteger();
        try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (UUID id : ids) {
                tasks.add(() -> {
                    if (messageRepo.claimForReplayWithBudget(id, planId, "pod-race", now.plusSeconds(30), now).isPresent()) {
                        claimedCount.incrementAndGet();
                    }
                    return null;
                });
            }
            for (var f : exec.invokeAll(tasks)) {
                f.get();
            }
        }

        assertThat(claimedCount.get()).isEqualTo(3);
        assertThat(planRepo.findById(planId).orElseThrow().totalClaimed()).isEqualTo(3);
    }

    @Test
    void sqlHolGuardSearchFiltersBlastRadiusIdempotencyAndTerminalOnlyPurgeWork() {
        String kfpA = MessageSearchCriteria.hashKeyForLookup("order-A");
        String kfpB = MessageSearchCriteria.hashKeyForLookup("order-B");
        UUID failedHead = UUID.randomUUID();
        UUID blockedTail = UUID.randomUUID();
        UUID healthyOther = UUID.randomUUID();
        UUID oldPublished = UUID.randomUUID();
        UUID oldIndeterminate = UUID.randomUUID();

        messageRepo.ingestBatch(List.of(
                msg(failedHead, "orders.dlt", 0, 1L, "order-A", FailureCategory.VALIDATION, "cg-alpha", MessageStatus.FAILED_PUBLISH, now.minusSeconds(100)),
                msg(blockedTail, "orders.dlt", 0, 2L, "order-A", FailureCategory.VALIDATION, "cg-alpha", MessageStatus.NEW, now.minusSeconds(90)),
                msg(healthyOther, "orders.dlt", 0, 3L, "order-B", FailureCategory.DESERIALIZATION, "cg-beta", MessageStatus.NEW, now.minusSeconds(80)),
                msg(oldPublished, "orders.dlt", 0, 4L, "order-C", FailureCategory.VALIDATION, "cg-alpha", MessageStatus.PUBLISHED, now.minus(Duration.ofDays(40))),
                msg(oldIndeterminate, "orders.dlt", 0, 5L, "order-D", FailureCategory.VALIDATION, "cg-alpha", MessageStatus.INDETERMINATE, now.minus(Duration.ofDays(40)))));

        // HoL SQL NOT EXISTS guard blocks blockedTail (same key as failedHead), allows healthyOther!
        var eligible = messageRepo.findEligibleForStripe("orders.dlt", null, null, null, true, 1, 0, 50);
        assertThat(eligible).extracting(m -> m.id()).contains(healthyOther).doesNotContain(blockedTail);

        // Indexed searchMessages by keyFingerprint, failureCategory, consumerGroup, offset range, and time window
        var byKey = messageRepo.searchMessages(
                new MessageSearchCriteria("orders.dlt", null, null, null, kfpB, "cg-beta", 2L, 5L, now.minusSeconds(95), now),
                null, 20);
        assertThat(byKey.items()).hasSize(1);
        assertThat(byKey.items().getFirst().id()).isEqualTo(healthyOther);

        // Targeted single-message & key-chain countEligibleForPlan
        assertThat(messageRepo.countEligibleForPlan("orders.dlt", null, healthyOther, null, 10)).isEqualTo(1);
        assertThat(messageRepo.countEligibleForPlan("orders.dlt", null, null, kfpA, 10)).isEqualTo(2);

        // Two-pod JDBC BlastRadiusCoordinator + reset
        UUID planId = UUID.randomUUID();
        String hash = new MakerCheckerPolicy().computePlanSpecHash(
                "BR", null, "orders.dlt", "orders", ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 10, 10, 2);
        planRepo.save(new ReplayPlan(
                planId, "BR", null, "orders.dlt", "orders", ReplayOrderingMode.PRESERVE_KEY_ORDER, null,
                10, 10, 2, hash, ReplayPlanStatus.RUNNING, true, "op", "approver", null,
                0, 0, 0, 0, 0, 0, now, now, null, 4, null, null));
        blastRadiusPodA.recordPublished(planId);
        blastRadiusPodA.recordPublished(planId);
        blastRadiusPodB.recordCorrelatedReDlt(planId);
        assertThat(blastRadiusPodB.recordCorrelatedReDlt(planId).tripped()).isTrue();
        blastRadiusPodA.reset(planId);
        assertThat(blastRadiusPodB.recordPublished(planId).tripped()).isFalse();

        // Plan pause/resume/cancel + stripe resume
        stripeStore.initializeStripes(planId, 2);
        stripeStore.pauseAllStripes(planId);
        assertThat(planRepo.updateStatus(planId, ReplayPlanStatus.RUNNING, ReplayPlanStatus.PAUSED, null)).isTrue();
        assertThat(stripeStore.resumePausedStripes(planId)).isEqualTo(2);
        assertThat(stripeStore.hasWorkableStripes(planId, now)).isTrue();
        assertThat(planRepo.resume(planId, ReplayPlanStatus.PAUSED)).isTrue();
        assertThat(planRepo.cancel(planId, "op", "stop", now)).isTrue();
        assertThat(planRepo.countByStatus()).containsEntry(ReplayPlanStatus.CANCELLED, 1L);

        // JDBC IdempotencyKeyStore
        assertThat(idempotencyKeyStore.markIfAbsent("idem-1")).isTrue();
        assertThat(idempotencyKeyStore.markIfAbsent("idem-1")).isFalse();
        assertThat(idempotencyKeyStore.purgeExpired(now.plus(Duration.ofHours(2)), 100)).isEqualTo(1);
        assertThat(idempotencyKeyStore.markIfAbsent("idem-1")).isTrue();

        // Terminal-only purge guarded by JdbcRetentionLock
        AtomicInteger purged = new AtomicInteger();
        boolean ran = retentionLock.tryExecuteLocked(() -> {
            int deleted = messageRepo.purgeOlderThan(
                    now.minus(Duration.ofDays(30)),
                    Set.of(MessageStatus.PUBLISHED, MessageStatus.DISCARDED, MessageStatus.QUARANTINED),
                    100);
            purged.set(deleted);
        });
        assertThat(ran).isTrue();
        assertThat(purged.get()).isEqualTo(1);
        assertThat(messageRepo.findDetailById(oldPublished)).isEmpty();
        assertThat(messageRepo.findDetailById(oldIndeterminate)).isPresent();
    }

    private static IngestedDltMessage msg(
            UUID id,
            String topic,
            int partition,
            long offset,
            String rawKey,
            FailureCategory category,
            String consumerGroup,
            MessageStatus status,
            Instant ingestedAt) {
        byte[] keyBytes = rawKey.getBytes(StandardCharsets.UTF_8);
        String kfp = MessageSearchCriteria.hashKeyForLookup(rawKey);
        return new IngestedDltMessage(
                id, topic, partition, offset, "orders", partition, offset, consumerGroup,
                keyBytes, 0, kfp, "{}".getBytes(StandardCharsets.UTF_8), PayloadFormat.JSON, null, 2,
                "fp-" + category.name(), "Ex", "Ex", "err", "stack", category, "fix",
                0, status, null, Map.of(), ingestedAt);
    }
}
