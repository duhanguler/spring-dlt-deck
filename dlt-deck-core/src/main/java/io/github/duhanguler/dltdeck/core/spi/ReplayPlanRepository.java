package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.model.ReplayPlan;
import io.github.duhanguler.dltdeck.core.model.ReplayPlanStatus;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

public interface ReplayPlanRepository {

    ReplayPlan save(ReplayPlan plan);

    Optional<ReplayPlan> findById(UUID planId);

    List<ReplayPlan> listRecent(int limit);

    default List<ReplayPlan> listRecentForTopics(Set<String> allowedTopics, int limit) {
        return allowedTopics.isEmpty() ? List.of() : listRecent(limit);
    }

    List<ReplayPlan> findByStatus(ReplayPlanStatus status);

    Map<ReplayPlanStatus, Long> countByStatus();

    default Map<ReplayPlanStatus, Long> countByStatusForTopics(Set<String> allowedTopics) {
        return allowedTopics.isEmpty() ? Map.of() : countByStatus();
    }

    boolean approve(UUID planId, String approvedBy, Instant approvedAt);

    boolean reject(UUID planId, String rejectedBy, String reason, Instant rejectedAt);

    boolean cancel(UUID planId, String cancelledBy, String reason, Instant cancelledAt);

    boolean resume(UUID planId, ReplayPlanStatus expectedCurrent);

    default boolean resumeToStatus(
            UUID planId, ReplayPlanStatus expectedCurrent, ReplayPlanStatus targetStatus, boolean markCanaryPassed) {
        return targetStatus == ReplayPlanStatus.RUNNING && resume(planId, expectedCurrent);
    }

    boolean updateStatus(UUID planId, ReplayPlanStatus expectedCurrent, ReplayPlanStatus newStatus, @Nullable Instant completedAt);

    /**
     * Atomically transitions a plan from {@code CANARY_RUNNING} to {@code CANARY_SOAKING},
     * persisting the crash-safe {@code canarySoakUntil} deadline and baseline {@code total_re_dlt} counter.
     */
    default boolean enterCanarySoaking(UUID planId, Instant soakUntil, int baselineReDlt) {
        return false;
    }

    /**
     * Single-transaction promotion from {@code CANARY_SOAKING} to {@code RUNNING} once {@code now >= canary_soak_until}:
     * sets {@code canary_passed = TRUE} and atomically resets ALL plan stripes back to {@code PENDING} with
     * incremented fencing tokens so stripes completed during the canary cap are never silently skipped.
     */
    default boolean promoteCanaryToRunningAndResetStripes(UUID planId, Instant now) {
        return false;
    }

    void incrementCounters(
            UUID planId,
            int claimedDelta,
            int publishedDelta,
            int failedDelta,
            int indeterminateDelta,
            int blockedHolDelta,
            int reDltDelta);
}
