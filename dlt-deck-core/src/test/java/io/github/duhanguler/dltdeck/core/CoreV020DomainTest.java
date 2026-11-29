package io.github.duhanguler.dltdeck.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.duhanguler.dltdeck.core.context.ActorContext;
import io.github.duhanguler.dltdeck.core.context.ActorRole;
import io.github.duhanguler.dltdeck.core.exception.PlanConflictException;
import io.github.duhanguler.dltdeck.core.model.DltMessageSummary;
import io.github.duhanguler.dltdeck.core.model.FailureCategory;
import io.github.duhanguler.dltdeck.core.model.MessageAggregateStats;
import io.github.duhanguler.dltdeck.core.model.MessageSearchCriteria;
import io.github.duhanguler.dltdeck.core.model.MessageStatus;
import io.github.duhanguler.dltdeck.core.model.PayloadFormat;
import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.policy.BlastRadiusGuard;
import io.github.duhanguler.dltdeck.core.policy.MakerCheckerPolicy;
import io.github.duhanguler.dltdeck.core.policy.ReplayHeaderSanitizer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class CoreV020DomainTest {

    @Test
    void replayPlanStatusTransitionsCoverPausedAndCancelled() {
        assertThat(ReplayPlanStatus.RUNNING.isPausable()).isTrue();
        assertThat(ReplayPlanStatus.PAUSED.isPausable()).isFalse();
        assertThat(ReplayPlanStatus.PAUSED.isResumable()).isTrue();
        assertThat(ReplayPlanStatus.PAUSED_BLAST_RADIUS.isResumable()).isTrue();
        assertThat(ReplayPlanStatus.COMPLETED.isResumable()).isFalse();

        assertThat(ReplayPlanStatus.PENDING_APPROVAL.isCancellable()).isTrue();
        assertThat(ReplayPlanStatus.APPROVED.isCancellable()).isTrue();
        assertThat(ReplayPlanStatus.RUNNING.isCancellable()).isTrue();
        assertThat(ReplayPlanStatus.PAUSED.isCancellable()).isTrue();
        assertThat(ReplayPlanStatus.PAUSED_BLAST_RADIUS.isCancellable()).isTrue();
        assertThat(ReplayPlanStatus.COMPLETED.isCancellable()).isFalse();
        assertThat(ReplayPlanStatus.REJECTED.isCancellable()).isFalse();
        assertThat(ReplayPlanStatus.CANCELLED.isCancellable()).isFalse();
        assertThat(ReplayPlanStatus.CANCELLED.isTerminal()).isTrue();
        assertThat(ReplayPlanStatus.PAUSED.isTerminal()).isFalse();
        assertThat(ReplayPlanStatus.PAUSED.isExecutable()).isFalse();
    }

    @Test
    void planSpecHashPreservesV010BitCompatibilityAndHashesTargetedFilters() {
        MakerCheckerPolicy policy = new MakerCheckerPolicy();
        String v010Hash = policy.computePlanSpecHash(
                "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10);
        String v020UntargetedHash = policy.computePlanSpecHash(
                "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, null, null);
        assertThat(v020UntargetedHash).isEqualTo(v010Hash);

        UUID targetMsgId = UUID.randomUUID();
        String singleMsgHash = policy.computePlanSpecHash(
                "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, targetMsgId, null);
        String keyChainHash = policy.computePlanSpecHash(
                "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, null, "kfp-123");
        assertThat(singleMsgHash).isNotEqualTo(v010Hash);
        assertThat(keyChainHash).isNotEqualTo(v010Hash);
        assertThat(singleMsgHash).isNotEqualTo(keyChainHash);

        Instant now = Instant.parse("2026-11-29T10:00:00Z");
        ReplayPlan plan = new ReplayPlan(
                UUID.randomUUID(), "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, singleMsgHash,
                ReplayPlanStatus.PAUSED_BLAST_RADIUS, true, "op", "approver", null,
                0, 0, 0, 0, 0, 0, now, now, null, 12, targetMsgId, null);
        assertThat(plan.stripeCount()).isEqualTo(12);
        assertThat(plan.targetMessageId()).isEqualTo(targetMsgId);

        policy.verifyPlanSpecIntegrity(plan, singleMsgHash);
        policy.verifyPlanSpecIntegrity(plan, null);
        assertThatThrownBy(() -> policy.verifyPlanSpecIntegrity(plan, "wrong-hash"))
                .isInstanceOf(PlanConflictException.class)
                .extracting("errorCode")
                .isEqualTo("EXPECTED_SPEC_HASH_MISMATCH");

        ReplayPlan tampered = new ReplayPlan(
                plan.id(), "Plan A", "fp1", "orders.dlt", "orders.tampered",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, singleMsgHash,
                ReplayPlanStatus.PAUSED_BLAST_RADIUS, true, "op", "approver", null,
                0, 0, 0, 0, 0, 0, now, now, null, 12, targetMsgId, null);
        assertThatThrownBy(() -> policy.verifyPlanSpecIntegrity(tampered, singleMsgHash))
                .isInstanceOf(PlanConflictException.class)
                .extracting("errorCode")
                .isEqualTo("PLAN_SPEC_HASH_MISMATCH");

        // Backward-compat 25-arg constructor defaults stripeCount to 8
        ReplayPlan legacy = new ReplayPlan(
                UUID.randomUUID(), "Plan A", "fp1", "orders.dlt", "orders",
                ReplayOrderingMode.PRESERVE_KEY_ORDER, null, 50, 100, 10, v010Hash,
                ReplayPlanStatus.PENDING_APPROVAL, true, "op", null, null,
                0, 0, 0, 0, 0, 0, now, null, null);
        assertThat(legacy.stripeCount()).isEqualTo(8);
        assertThat(legacy.targetMessageId()).isNull();
        assertThat(legacy.keyFingerprintFilter()).isNull();
        policy.verifyApprovalAllowed(legacy, new ActorContext("approver", ActorRole.APPROVER, null), v010Hash);
    }

    @Test
    void blastRadiusGuardStaticEvaluatorAndResetWork() {
        Instant now = Instant.parse("2026-11-29T10:00:00Z");
        BlastRadiusGuard guard = new BlastRadiusGuard(Clock.fixed(now, ZoneOffset.UTC), 4, 0.25, Duration.ofMinutes(5));
        UUID planId = UUID.randomUUID();

        guard.recordPublished(planId);
        guard.recordPublished(planId);
        guard.recordCorrelatedReDlt(planId);
        BlastRadiusGuard.BlastRadiusDecision breached = guard.recordCorrelatedReDlt(planId);
        assertThat(breached.tripped()).isTrue();
        assertThat(breached.observedRatio()).isEqualTo(0.5);

        guard.reset(planId);
        BlastRadiusGuard.BlastRadiusDecision afterReset = guard.recordPublished(planId);
        assertThat(afterReset.tripped()).isFalse();
        assertThat(afterReset.sampleCount()).isEqualTo(1);

        // Direct static evaluation helper
        assertThat(BlastRadiusGuard.evaluateFlags(planId, List.of(false, false, true, true), 4, 0.25).tripped()).isTrue();
        assertThat(BlastRadiusGuard.evaluateFlags(planId, List.of(true, true), 4, 0.25).tripped()).isFalse();
        assertThat(BlastRadiusGuard.evaluateFlags(planId, List.of(), 4, 0.25).sampleCount()).isZero();
        assertThatThrownBy(() -> BlastRadiusGuard.validateConfig(0, 0.25, Duration.ofMinutes(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BlastRadiusGuard.validateConfig(4, 1.5, Duration.ofMinutes(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> BlastRadiusGuard.validateConfig(4, 0.25, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void replayHeaderSanitizerStripsConnectAndStreamsErrorHeaders() {
        Instant now = Instant.parse("2026-11-29T10:00:00Z");
        ReplayHeaderSanitizer sanitizer = new ReplayHeaderSanitizer(Clock.fixed(now, ZoneOffset.UTC));

        Map<String, String> original = Map.of(
                "__connect.errors.topic", "orders",
                "__connect.errors.exception.stacktrace", "java.lang.IllegalStateException...",
                "__streams.errors.exception", "org.apache.kafka.streams.errors.StreamsException",
                "kafka_dlt-exception-fqcn", "java.lang.RuntimeException",
                "x-tenant-id", "acme-corp",
                "traceparent", "00-abc-def-01");

        Map<String, String> sanitized = sanitizer.sanitizeAndStamp(
                original,
                UUID.randomUUID(),
                new io.github.duhanguler.dltdeck.core.model.MessageCoordinates("orders.dlt", 0, 42L),
                1L,
                0);

        assertThat(sanitized)
                .containsEntry("x-tenant-id", "acme-corp")
                .containsEntry("traceparent", "00-abc-def-01")
                .doesNotContainKeys(
                        "__connect.errors.topic",
                        "__connect.errors.exception.stacktrace",
                        "__streams.errors.exception",
                        "kafka_dlt-exception-fqcn")
                .containsKey(ReplayHeaderSanitizer.HEADER_IDEMPOTENCY_KEY);
    }

    @Test
    void messageAggregateStatsSearchCriteriaAndSummaryLastErrorReasonWork() {
        Instant now = Instant.parse("2026-11-29T10:10:00Z");
        assertThat(MessageAggregateStats.empty().oldestUnprocessedAgeSeconds(now)).isZero();

        MessageAggregateStats stats = new MessageAggregateStats(10, 4, 2, 1, 1, 3, now.minusSeconds(125));
        assertThat(stats.oldestUnprocessedAgeSeconds(now)).isEqualTo(125.0);

        MessageAggregateStats futureStats = new MessageAggregateStats(1, 1, 0, 0, 0, 1, now.plusSeconds(10));
        assertThat(futureStats.oldestUnprocessedAgeSeconds(now)).isZero();

        assertThat(MessageSearchCriteria.empty().dltTopic()).isNull();
        assertThat(MessageSearchCriteria.basic("orders.dlt", "fp", MessageStatus.NEW).status())
                .isEqualTo(MessageStatus.NEW);
        assertThat(MessageSearchCriteria.hashKeyForLookup(null)).isNull();
        assertThat(MessageSearchCriteria.hashKeyForLookup("")).isNull();
        assertThat(MessageSearchCriteria.hashKeyForLookup("order-42")).hasSize(64);

        DltMessageSummary legacySummary = new DltMessageSummary(
                UUID.randomUUID(), "orders.dlt", 0, 1L, "orders", 0, 1L, "cg",
                7, "kfp", PayloadFormat.JSON, null, 128, "fp", FailureCategory.VALIDATION,
                0, MessageStatus.NEW, null, 0L, null, null, null, null, now, now);
        assertThat(legacySummary.lastErrorReason()).isNull();

        DltMessageSummary withError = new DltMessageSummary(
                UUID.randomUUID(), "orders.dlt", 0, 2L, "orders", 0, 2L, "cg",
                7, "kfp", PayloadFormat.JSON, null, 128, "fp", FailureCategory.VALIDATION,
                0, MessageStatus.INDETERMINATE, null, 1L, null, null, null, null, now, now,
                "TimeoutException: broker ack timed out");
        assertThat(withError.lastErrorReason()).contains("TimeoutException");
    }
}
