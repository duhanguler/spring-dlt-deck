package io.github.duhanguler.dltdeck.storage.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.duhanguler.dltdeck.core.policy.KeysetCursorCodec;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.IngestedDltMessage;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.PlanStripeLease;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class JdbcV030StorageH2Test {

    @Test
    void supportsV003CanaryBudgetAtomicPromotionTopicPushdownAndBulkUpdatesOnH2() {
        HikariConfig hc = new HikariConfig();
        hc.setJdbcUrl("jdbc:h2:mem:v030_h2_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        hc.setUsername("sa");
        hc.setPassword("");

        try (HikariDataSource ds = new HikariDataSource(hc)) {
            Clock clock = Clock.systemUTC();
            DltDeckSchemaMigrator migrator = new DltDeckSchemaMigrator(ds, clock);
            migrator.migrate();
            migrator.migrate(); // idempotent V001+V002+V003 checksum verification

            JsonMapper mapper = JsonMapper.builder().build();
            var msgRepo = new JdbcDltMessageRepository(
                    ds,
                    DltDeckDatabaseDialect.H2,
                    new PayloadStorageCodec(1_048_576, 4096, true, null),
                    new KeysetCursorCodec("0123456789abcdef0123456789abcdef".getBytes(StandardCharsets.UTF_8)),
                    mapper);
            var planRepo = new JdbcReplayPlanRepository(ds);
            var stripeStore = new JdbcStripeLeaseStore(ds, DltDeckDatabaseDialect.H2);
            var auditRepo = new JdbcAuditLedgerRepository(ds, DltDeckDatabaseDialect.H2, new AuditHashChain());

            Instant t0 = Instant.parse("2026-11-29T10:00:00Z");
            UUID o1 = UUID.randomUUID();
            UUID o2 = UUID.randomUUID();
            UUID o3 = UUID.randomUUID();
            UUID p1 = UUID.randomUUID();
            UUID p2 = UUID.randomUUID();

            msgRepo.ingestBatch(List.of(
                    msg(o1, "orders.dlt", 0, 1L, "fp-o", t0.plusSeconds(1)),
                    msg(o2, "orders.dlt", 0, 2L, "fp-o", t0.plusSeconds(2)),
                    msg(o3, "orders.dlt", 0, 3L, "fp-o", t0.plusSeconds(3)),
                    msg(p1, "payments.dlt", 0, 1L, "fp-p", t0.plusSeconds(10)),
                    msg(p2, "payments.dlt", 0, 2L, "fp-p", t0.plusSeconds(11))));

            // 1. SQL-pushdown Topic RBAC pagination (even when payments.dlt rows are newer, orders.dlt gets full page!)
            assertThat(msgRepo.listDistinctTopics()).containsExactlyInAnyOrder("orders.dlt", "payments.dlt");
            var ordersPage = msgRepo.searchMessages(
                    MessageSearchCriteria.basic(null, null, null), Set.of("orders.dlt"), null, 2);
            assertThat(ordersPage.items()).hasSize(2);
            assertThat(ordersPage.items()).allMatch(m -> m.dltTopic().equals("orders.dlt"));
            assertThat(ordersPage.hasMore()).isTrue();
            var ordersPage2 = msgRepo.searchMessages(
                    MessageSearchCriteria.basic(null, null, null), Set.of("orders.dlt"), ordersPage.nextCursor(), 2);
            assertThat(ordersPage2.items()).hasSize(1);
            assertThat(ordersPage2.hasMore()).isFalse();

            assertThat(msgRepo.listClusters(null, Set.of("orders.dlt"), 10))
                    .extracting(c -> c.fingerprint())
                    .containsExactly("fp-o");
            assertThat(msgRepo.aggregateStatsForTopics(Set.of("orders.dlt")).totalMessages()).isEqualTo(3L);
            assertThat(msgRepo.aggregateStatsForTopics(Set.of()).totalMessages()).isZero();

            // 2. Progressive Canary budget enforcement + CANARY_SOAKING lock + atomic stripe reset promotion
            MakerCheckerPolicy mc = new MakerCheckerPolicy();
            String hash = mc.computePlanSpecHash(
                    "Orders Canary", "fp-o", "orders.dlt", "orders",
                    ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 3, 3, null, null, 2, 30, 0);
            UUID planId = UUID.randomUUID();
            planRepo.save(new ReplayPlan(
                    planId, "Orders Canary", "fp-o", "orders.dlt", "orders",
                    ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 100, 3, 3, hash,
                    ReplayPlanStatus.CANARY_RUNNING, true, "maker", "checker", null,
                    0, 0, 0, 0, 0, 0, t0, t0, null, 2, null, null, 2, 30, 0, null, 0, 2, false));
            stripeStore.initializeStripes(planId, 2);

            // Claim 1 and 2 succeed under canary_target_claimed = 2; claim 3 MUST be blocked by canary cap!
            assertThat(msgRepo.claimForReplayWithBudget(o1, planId, "pod-a", t0.plusSeconds(60), t0)).isPresent();
            assertThat(msgRepo.claimForReplayWithBudget(o2, planId, "pod-a", t0.plusSeconds(60), t0)).isPresent();
            assertThat(msgRepo.claimForReplayWithBudget(o3, planId, "pod-a", t0.plusSeconds(60), t0)).isEmpty();

            // Mark stripe 0 COMPLETED (simulating canary cap completion on stripe 0)
            var lease0 = stripeStore.acquireNextStripe(planId, "pod-a", t0.plusSeconds(60), t0).orElseThrow();
            stripeStore.markCompleted(planId, lease0.stripeId(), "pod-a", lease0.fencingToken());

            // Enter CANARY_SOAKING -> cannot promote before soakUntil, cannot claim during soak!
            Instant soakUntil = t0.plusSeconds(30);
            assertThat(planRepo.enterCanarySoaking(planId, soakUntil, 0)).isTrue();
            assertThat(msgRepo.claimForReplayWithBudget(o3, planId, "pod-a", t0.plusSeconds(60), t0)).isEmpty();
            assertThat(planRepo.promoteCanaryToRunningAndResetStripes(planId, t0.plusSeconds(10))).isFalse();

            // Promote once now >= soakUntil -> status RUNNING, canaryPassed=true, ALL stripes reset to PENDING with fencing_token++!
            assertThat(planRepo.promoteCanaryToRunningAndResetStripes(planId, t0.plusSeconds(31))).isTrue();
            ReplayPlan promoted = planRepo.findById(planId).orElseThrow();
            assertThat(promoted.status()).isEqualTo(ReplayPlanStatus.RUNNING);
            assertThat(promoted.canaryPassed()).isTrue();
            assertThat(promoted.canarySoakUntil()).isNull();
            List<PlanStripeLease> stripes = stripeStore.findStripes(planId);
            assertThat(stripes).allMatch(s -> s.status() == PlanStripeLease.StripeStatus.PENDING);
            assertThat(stripes.getFirst().fencingToken()).isGreaterThan(lease0.fencingToken());

            // Now claim 3 succeeds up to maxRecords=3!
            assertThat(msgRepo.claimForReplayWithBudget(o3, planId, "pod-a", t0.plusSeconds(90), t0.plusSeconds(32))).isPresent();

            // 3. Topic-scoped audit entries + bulk status update
            auditRepo.append(UUID.randomUUID(), "alice", "OPERATOR", "BULK_DISCARD", "MESSAGE", "batch", "mroot", "{}", t0, "orders.dlt");
            auditRepo.append(UUID.randomUUID(), "bob", "APPROVER", "UNMASK_PII", "MESSAGE", p1.toString(), null, "{}", t0.plusSeconds(1), "payments.dlt");
            assertThat(auditRepo.listRecentForTopics(Set.of("orders.dlt"), 20))
                    .hasSize(1)
                    .allMatch(e -> "orders.dlt".equals(e.dltTopic()));
            assertThat(auditRepo.verifyIntegrity().valid()).isTrue();

            var bulkCandidates = msgRepo.findBulkCandidatesByFilter(
                    "payments.dlt", null, Set.of("payments.dlt"), Set.of(MessageStatus.NEW), 10);
            assertThat(bulkCandidates).hasSize(2);
            int updated = msgRepo.bulkUpdateStatus(
                    List.of(p1, p2), Set.of(MessageStatus.NEW), MessageStatus.DISCARDED, "bulk cleanup", t0.plusSeconds(40));
            assertThat(updated).isEqualTo(2);
            assertThat(msgRepo.findDetailById(p1).orElseThrow().summary().status()).isEqualTo(MessageStatus.DISCARDED);
            assertThat(msgRepo.findDetailById(p1).orElseThrow().summary().lastErrorReason()).isEqualTo("bulk cleanup");

            // Topic-scoped plan counts
            assertThat(planRepo.listRecentForTopics(Set.of("orders.dlt"), 10)).hasSize(1);
            assertThat(planRepo.listRecentForTopics(Set.of("payments.dlt"), 10)).isEmpty();
            assertThat(planRepo.countByStatusForTopics(Set.of("orders.dlt")).get(ReplayPlanStatus.RUNNING)).isEqualTo(1L);
        }
    }

    private static IngestedDltMessage msg(UUID id, String topic, int part, long offset, String fp, Instant ts) {
        byte[] payload = "{\"v\":1}".getBytes(StandardCharsets.UTF_8);
        return new IngestedDltMessage(
                id, topic, part, offset, topic.replace(".dlt", ""), part, offset, "cg-1",
                ("k-" + offset).getBytes(StandardCharsets.UTF_8), (int) offset, MessageSearchCriteria.hashKeyForLookup("k-" + offset),
                payload, PayloadFormat.JSON, null, payload.length, fp,
                "IllegalStateException", "IllegalStateException", "boom", "stack",
                FailureCategory.TRANSIENT_DOWNSTREAM, "retry", 0, MessageStatus.NEW, null, Map.of(), ts);
    }
}
