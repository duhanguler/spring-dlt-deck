package io.github.duhanguler.dltdeck.storage.jdbc.repository;

import io.github.duhanguler.dltdeck.core.model.ReplayOrderingMode;
import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import io.github.duhanguler.dltdeck.core.policy.AuditHashChain;
import io.github.duhanguler.dltdeck.core.spi.ReplayPlanRepository;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

public final class JdbcReplayPlanRepository implements ReplayPlanRepository {

    private final JdbcClient jdbcClient;
    private final TransactionTemplate txTemplate;

    public JdbcReplayPlanRepository(DataSource dataSource) {
        this.jdbcClient = JdbcClient.create(dataSource);
        this.txTemplate = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @Override
    public ReplayPlan save(ReplayPlan plan) {
        txTemplate.executeWithoutResult(_ -> jdbcClient
                .sql("""
                        INSERT INTO dlt_deck_replay_plans (
                            id, name, fingerprint_filter, dlt_topic_filter, target_topic,
                            ordering_mode, payload_patch_json, rate_limit_per_sec, max_records,
                            snapshot_count, plan_spec_hash, status, requires_approval,
                            created_by, approved_by, rejection_reason,
                            total_claimed, total_published, total_failed,
                            total_indeterminate, total_blocked_hol, total_re_dlt,
                            created_at, approved_at, completed_at,
                            stripe_count, target_message_id, key_fingerprint_filter,
                            canary_count, canary_soak_seconds, canary_max_failures,
                            canary_soak_until, canary_baseline_re_dlt, canary_target_claimed, canary_passed
                        ) VALUES (
                            :id, :name, :fpFilter, :topicFilter, :targetTopic,
                            :orderingMode, :patchJson, :rateLimit, :maxRecords,
                            :snapshotCount, :specHash, :status, :requiresApproval,
                            :createdBy, :approvedBy, :rejectionReason,
                            :claimed, :published, :failed, :indeterminate, :blockedHol, :reDlt,
                            :createdAt, :approvedAt, :completedAt,
                            :stripeCount, :targetMessageId, :keyFingerprintFilter,
                            :canaryCount, :canarySoakSeconds, :canaryMaxFailures,
                            :canarySoakUntil, :canaryBaselineReDlt, :canaryTargetClaimed, :canaryPassed
                        )
                        """)
                .param("id", plan.id())
                .param("name", plan.name())
                .param("fpFilter", plan.fingerprintFilter())
                .param("topicFilter", plan.dltTopicFilter())
                .param("targetTopic", plan.targetTopic())
                .param("orderingMode", plan.orderingMode().name())
                .param("patchJson", plan.payloadPatchJson())
                .param("rateLimit", plan.rateLimitPerSec())
                .param("maxRecords", plan.maxRecords())
                .param("snapshotCount", plan.snapshotCount())
                .param("specHash", plan.planSpecHash())
                .param("status", plan.status().name())
                .param("requiresApproval", plan.requiresApproval())
                .param("createdBy", plan.createdBy())
                .param("approvedBy", plan.approvedBy())
                .param("rejectionReason", plan.rejectionReason())
                .param("claimed", plan.totalClaimed())
                .param("published", plan.totalPublished())
                .param("failed", plan.totalFailed())
                .param("indeterminate", plan.totalIndeterminate())
                .param("blockedHol", plan.totalBlockedHol())
                .param("reDlt", plan.totalReDlt())
                .param("createdAt", Timestamp.from(AuditHashChain.normalizeTimestamp(plan.createdAt())))
                .param("approvedAt", toNullableTs(plan.approvedAt()))
                .param("completedAt", toNullableTs(plan.completedAt()))
                .param("stripeCount", plan.stripeCount())
                .param("targetMessageId", plan.targetMessageId())
                .param("keyFingerprintFilter", plan.keyFingerprintFilter())
                .param("canaryCount", plan.canaryCount())
                .param("canarySoakSeconds", plan.canarySoakSeconds())
                .param("canaryMaxFailures", plan.canaryMaxFailures())
                .param("canarySoakUntil", toNullableTs(plan.canarySoakUntil()))
                .param("canaryBaselineReDlt", plan.canaryBaselineReDlt())
                .param("canaryTargetClaimed", plan.effectiveCanaryTargetClaimed())
                .param("canaryPassed", plan.canaryPassed())
                .update());
        return plan;
    }

    @Override
    public Optional<ReplayPlan> findById(UUID planId) {
        return jdbcClient
                .sql("SELECT * FROM dlt_deck_replay_plans WHERE id = :id")
                .param("id", planId)
                .query(JdbcReplayPlanRepository::mapPlan)
                .optional();
    }

    @Override
    public List<ReplayPlan> listRecent(int limit) {
        return jdbcClient
                .sql("SELECT * FROM dlt_deck_replay_plans ORDER BY created_at DESC LIMIT :limit")
                .param("limit", Math.clamp(limit, 1, 200))
                .query(JdbcReplayPlanRepository::mapPlan)
                .list();
    }

    @Override
    public List<ReplayPlan> listRecentForTopics(java.util.Set<String> allowedTopics, int limit) {
        if (allowedTopics.isEmpty()) {
            return List.of();
        }
        return jdbcClient
                .sql("""
                        SELECT * FROM dlt_deck_replay_plans
                        WHERE dlt_topic_filter IN (:topics)
                        ORDER BY created_at DESC
                        LIMIT :limit
                        """)
                .param("topics", List.copyOf(allowedTopics))
                .param("limit", Math.clamp(limit, 1, 200))
                .query(JdbcReplayPlanRepository::mapPlan)
                .list();
    }

    @Override
    public List<ReplayPlan> findByStatus(ReplayPlanStatus status) {
        return jdbcClient
                .sql("SELECT * FROM dlt_deck_replay_plans WHERE status = :status ORDER BY created_at ASC")
                .param("status", status.name())
                .query(JdbcReplayPlanRepository::mapPlan)
                .list();
    }

    @Override
    public java.util.Map<ReplayPlanStatus, Long> countByStatus() {
        java.util.Map<ReplayPlanStatus, Long> counts = new java.util.EnumMap<>(ReplayPlanStatus.class);
        jdbcClient
                .sql("SELECT status, COUNT(*) AS cnt FROM dlt_deck_replay_plans GROUP BY status")
                .query((rs, _) -> {
                    ReplayPlanStatus status = ReplayPlanStatus.valueOf(rs.getString("status"));
                    counts.put(status, rs.getLong("cnt"));
                    return status;
                })
                .list();
        return counts;
    }

    @Override
    public java.util.Map<ReplayPlanStatus, Long> countByStatusForTopics(java.util.Set<String> allowedTopics) {
        if (allowedTopics.isEmpty()) {
            return java.util.Map.of();
        }
        java.util.Map<ReplayPlanStatus, Long> counts = new java.util.EnumMap<>(ReplayPlanStatus.class);
        jdbcClient
                .sql("""
                        SELECT status, COUNT(*) AS cnt
                        FROM dlt_deck_replay_plans
                        WHERE dlt_topic_filter IN (:topics)
                        GROUP BY status
                        """)
                .param("topics", List.copyOf(allowedTopics))
                .query((rs, _) -> {
                    ReplayPlanStatus status = ReplayPlanStatus.valueOf(rs.getString("status"));
                    counts.put(status, rs.getLong("cnt"));
                    return status;
                })
                .list();
        return counts;
    }

    @Override
    public boolean approve(UUID planId, String approvedBy, Instant approvedAt) {
        Boolean ok = txTemplate.execute(_ -> jdbcClient
                        .sql("""
                                UPDATE dlt_deck_replay_plans
                                SET status = 'APPROVED',
                                    approved_by = :approvedBy,
                                    approved_at = :approvedAt
                                WHERE id = :id AND status = 'PENDING_APPROVAL'
                                """)
                        .param("approvedBy", approvedBy)
                        .param("approvedAt", Timestamp.from(AuditHashChain.normalizeTimestamp(approvedAt)))
                        .param("id", planId)
                        .update()
                > 0);
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean reject(UUID planId, String rejectedBy, String reason, Instant rejectedAt) {
        Boolean ok = txTemplate.execute(_ -> jdbcClient
                        .sql("""
                                UPDATE dlt_deck_replay_plans
                                SET status = 'REJECTED',
                                    approved_by = :rejectedBy,
                                    rejection_reason = :reason,
                                    completed_at = :rejectedAt
                                WHERE id = :id AND status = 'PENDING_APPROVAL'
                                """)
                        .param("rejectedBy", rejectedBy)
                        .param("reason", reason)
                        .param("rejectedAt", Timestamp.from(AuditHashChain.normalizeTimestamp(rejectedAt)))
                        .param("id", planId)
                        .update()
                > 0);
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean cancel(UUID planId, String cancelledBy, String reason, Instant cancelledAt) {
        Boolean ok = txTemplate.execute(_ -> jdbcClient
                        .sql("""
                                UPDATE dlt_deck_replay_plans
                                SET status = 'CANCELLED',
                                    rejection_reason = :reason,
                                    completed_at = :cancelledAt
                                WHERE id = :id
                                  AND status IN ('PENDING_APPROVAL', 'APPROVED', 'CANARY_RUNNING', 'CANARY_SOAKING', 'RUNNING', 'PAUSED', 'PAUSED_BLAST_RADIUS')
                                """)
                        .param("reason", "Cancelled by " + cancelledBy + ": " + reason)
                        .param("cancelledAt", Timestamp.from(AuditHashChain.normalizeTimestamp(cancelledAt)))
                        .param("id", planId)
                        .update()
                > 0);
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean resume(UUID planId, ReplayPlanStatus expectedCurrent) {
        return resumeToStatus(planId, expectedCurrent, ReplayPlanStatus.RUNNING, false);
    }

    @Override
    public boolean resumeToStatus(
            UUID planId, ReplayPlanStatus expectedCurrent, ReplayPlanStatus targetStatus, boolean markCanaryPassed) {
        if (!expectedCurrent.isResumable()
                || (targetStatus != ReplayPlanStatus.RUNNING && targetStatus != ReplayPlanStatus.CANARY_RUNNING)) {
            return false;
        }
        Boolean ok = txTemplate.execute(_ -> {
            if (targetStatus == ReplayPlanStatus.CANARY_RUNNING) {
                return jdbcClient
                                .sql("""
                                        UPDATE dlt_deck_replay_plans
                                        SET status = 'CANARY_RUNNING',
                                            completed_at = NULL,
                                            canary_soak_until = NULL,
                                            canary_baseline_re_dlt = total_re_dlt,
                                            canary_target_claimed = CASE
                                                WHEN total_claimed + canary_count < max_records THEN total_claimed + canary_count
                                                ELSE max_records
                                            END
                                        WHERE id = :id AND status = :expectedCurrent
                                        """)
                                .param("id", planId)
                                .param("expectedCurrent", expectedCurrent.name())
                                .update()
                        > 0;
            }
            return jdbcClient
                            .sql("""
                                    UPDATE dlt_deck_replay_plans
                                    SET status = 'RUNNING',
                                        completed_at = NULL,
                                        canary_soak_until = NULL,
                                        canary_passed = CASE WHEN :markPassed = true THEN TRUE ELSE canary_passed END
                                    WHERE id = :id AND status = :expectedCurrent
                                    """)
                            .param("markPassed", markCanaryPassed)
                            .param("id", planId)
                            .param("expectedCurrent", expectedCurrent.name())
                            .update()
                    > 0;
        });
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean enterCanarySoaking(UUID planId, Instant soakUntil, int baselineReDlt) {
        Boolean ok = txTemplate.execute(_ -> jdbcClient
                        .sql("""
                                UPDATE dlt_deck_replay_plans
                                SET status = 'CANARY_SOAKING',
                                    canary_soak_until = :soakUntil,
                                    canary_baseline_re_dlt = :baselineReDlt
                                WHERE id = :id AND status = 'CANARY_RUNNING'
                                """)
                        .param("soakUntil", Timestamp.from(AuditHashChain.normalizeTimestamp(soakUntil)))
                        .param("baselineReDlt", Math.max(0, baselineReDlt))
                        .param("id", planId)
                        .update()
                > 0);
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean promoteCanaryToRunningAndResetStripes(UUID planId, Instant now) {
        Boolean ok = txTemplate.execute(_ -> {
            int promoted = jdbcClient
                    .sql("""
                            UPDATE dlt_deck_replay_plans
                            SET status = 'RUNNING',
                                canary_passed = TRUE,
                                canary_soak_until = NULL
                            WHERE id = :id
                              AND status = 'CANARY_SOAKING'
                              AND (canary_soak_until IS NULL OR canary_soak_until <= :now)
                            """)
                    .param("id", planId)
                    .param("now", Timestamp.from(AuditHashChain.normalizeTimestamp(now)))
                    .update();
            if (promoted == 0) {
                return false;
            }
            // Atomically reset ALL stripes (including those COMPLETED under the canary cap) with bumped fencing_token
            jdbcClient
                    .sql("""
                            UPDATE dlt_deck_plan_stripes
                            SET status = 'PENDING',
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                fencing_token = fencing_token + 1
                            WHERE plan_id = :id
                            """)
                    .param("id", planId)
                    .update();
            return true;
        });
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public boolean updateStatus(
            UUID planId,
            ReplayPlanStatus expectedCurrent,
            ReplayPlanStatus newStatus,
            @Nullable Instant completedAt) {
        Boolean ok = txTemplate.execute(_ -> jdbcClient
                        .sql("""
                                UPDATE dlt_deck_replay_plans
                                SET status = :newStatus,
                                    completed_at = COALESCE(:completedAt, completed_at)
                                WHERE id = :id AND status = :expectedCurrent
                                """)
                        .param("newStatus", newStatus.name())
                        .param("completedAt", toNullableTs(completedAt))
                        .param("id", planId)
                        .param("expectedCurrent", expectedCurrent.name())
                        .update()
                > 0);
        return Boolean.TRUE.equals(ok);
    }

    @Override
    public void incrementCounters(
            UUID planId,
            int claimedDelta,
            int publishedDelta,
            int failedDelta,
            int indeterminateDelta,
            int blockedHolDelta,
            int reDltDelta) {
        txTemplate.executeWithoutResult(_ -> jdbcClient
                .sql("""
                        UPDATE dlt_deck_replay_plans
                        SET total_claimed = total_claimed + :claimed,
                            total_published = total_published + :published,
                            total_failed = total_failed + :failed,
                            total_indeterminate = total_indeterminate + :indeterminate,
                            total_blocked_hol = total_blocked_hol + :blockedHol,
                            total_re_dlt = total_re_dlt + :reDlt
                        WHERE id = :id
                        """)
                .param("claimed", claimedDelta)
                .param("published", publishedDelta)
                .param("failed", failedDelta)
                .param("indeterminate", indeterminateDelta)
                .param("blockedHol", blockedHolDelta)
                .param("reDlt", reDltDelta)
                .param("id", planId)
                .update());
    }

    private static @Nullable Timestamp toNullableTs(@Nullable Instant instant) {
        return instant == null ? null : Timestamp.from(AuditHashChain.normalizeTimestamp(instant));
    }

    private static ReplayPlan mapPlan(ResultSet rs, int rowNum) throws SQLException {
        return new ReplayPlan(
                JdbcDltMessageRepository.readUuid(rs, "id"),
                rs.getString("name"),
                rs.getString("fingerprint_filter"),
                rs.getString("dlt_topic_filter"),
                rs.getString("target_topic"),
                ReplayOrderingMode.valueOf(rs.getString("ordering_mode")),
                rs.getString("payload_patch_json"),
                rs.getInt("rate_limit_per_sec"),
                rs.getInt("max_records"),
                rs.getInt("snapshot_count"),
                rs.getString("plan_spec_hash"),
                ReplayPlanStatus.valueOf(rs.getString("status")),
                rs.getBoolean("requires_approval"),
                rs.getString("created_by"),
                rs.getString("approved_by"),
                rs.getString("rejection_reason"),
                rs.getInt("total_claimed"),
                rs.getInt("total_published"),
                rs.getInt("total_failed"),
                rs.getInt("total_indeterminate"),
                rs.getInt("total_blocked_hol"),
                rs.getInt("total_re_dlt"),
                JdbcDltMessageRepository.readInstant(rs, "created_at"),
                JdbcDltMessageRepository.readNullableInstant(rs, "approved_at"),
                JdbcDltMessageRepository.readNullableInstant(rs, "completed_at"),
                rs.getInt("stripe_count"),
                JdbcDltMessageRepository.readNullableUuid(rs, "target_message_id"),
                rs.getString("key_fingerprint_filter"),
                rs.getInt("canary_count"),
                rs.getInt("canary_soak_seconds"),
                rs.getInt("canary_max_failures"),
                JdbcDltMessageRepository.readNullableInstant(rs, "canary_soak_until"),
                rs.getInt("canary_baseline_re_dlt"),
                rs.getInt("canary_target_claimed"),
                rs.getBoolean("canary_passed"));
    }
}
