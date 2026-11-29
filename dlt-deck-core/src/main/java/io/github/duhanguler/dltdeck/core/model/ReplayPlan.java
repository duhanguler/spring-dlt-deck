package io.github.duhanguler.dltdeck.core.model;

import java.time.Instant;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Governance & execution plan for DLT replay, bound to an immutable {@code planSpecHash} for TOCTOU defense.
 */
public record ReplayPlan(
        UUID id,
        String name,
        @Nullable String fingerprintFilter,
        @Nullable String dltTopicFilter,
        String targetTopic,
        ReplayOrderingMode orderingMode,
        @Nullable String payloadPatchJson,
        int rateLimitPerSec,
        int maxRecords,
        int snapshotCount,
        String planSpecHash,
        ReplayPlanStatus status,
        boolean requiresApproval,
        String createdBy,
        @Nullable String approvedBy,
        @Nullable String rejectionReason,
        int totalClaimed,
        int totalPublished,
        int totalFailed,
        int totalIndeterminate,
        int totalBlockedHol,
        int totalReDlt,
        Instant createdAt,
        @Nullable Instant approvedAt,
        @Nullable Instant completedAt,
        int stripeCount,
        @Nullable UUID targetMessageId,
        @Nullable String keyFingerprintFilter,
        int canaryCount,
        int canarySoakSeconds,
        int canaryMaxFailures,
        @Nullable Instant canarySoakUntil,
        int canaryBaselineReDlt,
        int canaryTargetClaimed,
        boolean canaryPassed) {

    public static final int DEFAULT_STRIPE_COUNT = 8;

    public ReplayPlan {
        if (stripeCount <= 0) {
            stripeCount = DEFAULT_STRIPE_COUNT;
        }
        if (canaryCount < 0) {
            canaryCount = 0;
        }
        if (canarySoakSeconds < 0) {
            canarySoakSeconds = 0;
        }
        if (canaryMaxFailures < 0) {
            canaryMaxFailures = 0;
        }
        if (canaryBaselineReDlt < 0) {
            canaryBaselineReDlt = 0;
        }
        if (canaryTargetClaimed <= 0 && canaryCount > 0) {
            canaryTargetClaimed = Math.min(canaryCount, maxRecords);
        } else if (canaryTargetClaimed < 0) {
            canaryTargetClaimed = 0;
        }
    }

    public boolean hasCanaryStage() {
        return canaryCount > 0;
    }

    public int effectiveCanaryTargetClaimed() {
        if (canaryCount <= 0) {
            return 0;
        }
        int target = canaryTargetClaimed > 0 ? canaryTargetClaimed : canaryCount;
        return Math.min(maxRecords, target);
    }

    public ReplayPlan(
            UUID id,
            String name,
            @Nullable String fingerprintFilter,
            @Nullable String dltTopicFilter,
            String targetTopic,
            ReplayOrderingMode orderingMode,
            @Nullable String payloadPatchJson,
            int rateLimitPerSec,
            int maxRecords,
            int snapshotCount,
            String planSpecHash,
            ReplayPlanStatus status,
            boolean requiresApproval,
            String createdBy,
            @Nullable String approvedBy,
            @Nullable String rejectionReason,
            int totalClaimed,
            int totalPublished,
            int totalFailed,
            int totalIndeterminate,
            int totalBlockedHol,
            int totalReDlt,
            Instant createdAt,
            @Nullable Instant approvedAt,
            @Nullable Instant completedAt,
            int stripeCount,
            @Nullable UUID targetMessageId,
            @Nullable String keyFingerprintFilter) {
        this(
                id,
                name,
                fingerprintFilter,
                dltTopicFilter,
                targetTopic,
                orderingMode,
                payloadPatchJson,
                rateLimitPerSec,
                maxRecords,
                snapshotCount,
                planSpecHash,
                status,
                requiresApproval,
                createdBy,
                approvedBy,
                rejectionReason,
                totalClaimed,
                totalPublished,
                totalFailed,
                totalIndeterminate,
                totalBlockedHol,
                totalReDlt,
                createdAt,
                approvedAt,
                completedAt,
                stripeCount,
                targetMessageId,
                keyFingerprintFilter,
                0,
                0,
                0,
                null,
                0,
                0,
                false);
    }

    public ReplayPlan(
            UUID id,
            String name,
            @Nullable String fingerprintFilter,
            @Nullable String dltTopicFilter,
            String targetTopic,
            ReplayOrderingMode orderingMode,
            @Nullable String payloadPatchJson,
            int rateLimitPerSec,
            int maxRecords,
            int snapshotCount,
            String planSpecHash,
            ReplayPlanStatus status,
            boolean requiresApproval,
            String createdBy,
            @Nullable String approvedBy,
            @Nullable String rejectionReason,
            int totalClaimed,
            int totalPublished,
            int totalFailed,
            int totalIndeterminate,
            int totalBlockedHol,
            int totalReDlt,
            Instant createdAt,
            @Nullable Instant approvedAt,
            @Nullable Instant completedAt) {
        this(
                id,
                name,
                fingerprintFilter,
                dltTopicFilter,
                targetTopic,
                orderingMode,
                payloadPatchJson,
                rateLimitPerSec,
                maxRecords,
                snapshotCount,
                planSpecHash,
                status,
                requiresApproval,
                createdBy,
                approvedBy,
                rejectionReason,
                totalClaimed,
                totalPublished,
                totalFailed,
                totalIndeterminate,
                totalBlockedHol,
                totalReDlt,
                createdAt,
                approvedAt,
                completedAt,
                DEFAULT_STRIPE_COUNT,
                null,
                null,
                0,
                0,
                0,
                null,
                0,
                0,
                false);
    }
}
