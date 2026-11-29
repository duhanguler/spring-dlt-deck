package io.github.duhanguler.dltdeck.starter.observability;

import io.github.duhanguler.dltdeck.starter.service.DltDeckControlPlaneService;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * Surfaces live DLT ingestion lag, subscribed topics, indeterminate alerts, and blast-radius circuit trips.
 */
public final class DltDeckHealthIndicator implements HealthIndicator {

    private final DltDeckControlPlaneService controlPlaneService;

    public DltDeckHealthIndicator(DltDeckControlPlaneService controlPlaneService) {
        this.controlPlaneService = controlPlaneService;
    }

    @Override
    public Health health() {
        var overview = controlPlaneService.cachedOverview();
        boolean degraded = overview.pausedBlastRadiusPlans() > 0 || overview.ingestionConsecutiveErrors() > 0;
        Health.Builder builder = degraded ? Health.status("DEGRADED") : Health.up();
        return builder.withDetail("ingestionRunning", overview.ingestionRunning())
                .withDetail("ingestionConsecutiveErrors", overview.ingestionConsecutiveErrors())
                .withDetail("totalIngestionLag", overview.totalIngestionLag())
                .withDetail("subscribedTopics", overview.subscribedTopics())
                .withDetail("actionableMessages", overview.actionableMessages())
                .withDetail("indeterminateCount", overview.indeterminateCount())
                .withDetail("blockedHolCount", overview.blockedHolCount())
                .withDetail("quarantinedCount", overview.quarantinedCount())
                .withDetail("oldestUnprocessedAgeSeconds", overview.oldestUnprocessedAgeSeconds())
                .withDetail("pausedPlans", overview.pausedPlans())
                .withDetail("pausedBlastRadiusPlans", overview.pausedBlastRadiusPlans())
                .build();
    }
}
